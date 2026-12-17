#include "muon/instrument/instrument_coordinator.hh"

#include <algorithm>
#include <chrono>
#include <string>
#include <thread>

#include <asio/post.hpp>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::instrument {

namespace {

using Json = nlohmann::json;

}  // namespace

void InstrumentCoordinator::BridgeCycle(const StationSnapshot& snap) {
  // Runs on the poller aggregator thread: ConditionsBridge is internally synchronized and its
  // fsync'd SQLite writes stay off the coordinator strand. Only FRESH values are persisted.
  if (conditions_bridge_.IsOpen()) {
    const bool is_replay =
        (options_.topology.safety.time_source == StationTimeSource::kReplay);
    auto pick_ts = [is_replay, &snap](std::int64_t domain_utc_ns) noexcept -> std::int64_t {
      if (domain_utc_ns > 0) return domain_utc_ns;
      return is_replay ? 0 : snap.taken_utc_ns;
    };

    std::string run_id;
    AttitudeInput attitude{};
    std::optional<RingPositionInput> ring_pos{};
    {
      std::lock_guard<std::mutex> lk(bridge_mu_);
      run_id = bridge_run_id_;
      if (snap.pose.configured && snap.pose.fresh) {
        const auto& ps = snap.pose.value;
        latest_attitude_.observed_utc_ns = pick_ts(ps.observed_utc_ns);
        latest_attitude_.roll_deg = ps.roll_deg;
        latest_attitude_.pitch_deg = ps.pitch_deg;
        latest_attitude_.yaw_deg = ps.yaw_deg;
        latest_attitude_.tare_locked = ps.tare_locked;
        latest_attitude_.tilt_shifted = ps.tilt_shifted;
      }
      if (snap.context.configured && snap.context.fresh && snap.context.value.has_ring_no) {
        RingPositionInput rp{};
        rp.valid = true;
        rp.ring_no = snap.context.value.ring_no;
        rp.has_chainage_m = snap.context.value.has_chainage_m;
        rp.chainage_m = snap.context.value.chainage_m;
        rp.position_source = "tbm_ring_log";
        rp.revision = 1;
        rp.valid_from_utc_ns = pick_ts(snap.context.value.observed_utc_ns);
        latest_ring_pos_ = rp;
      }
      attitude = latest_attitude_;
      ring_pos = latest_ring_pos_;
    }

    std::uint64_t errors = 0;
    auto note = [&errors](bool ok) {
      if (!ok) ++errors;
    };

    // GasGainEnv(t) from fresh env/internal + gas + hv only.
    const bool have_env = snap.env_internal.configured && snap.env_internal.fresh;
    const bool have_gas = snap.gas.configured && snap.gas.fresh;
    const bool have_hv = snap.hv.configured && snap.hv.fresh;
    if (have_env || have_gas || have_hv) {
      GasGainBridgeSample gg{};
      gg.observed_utc_ns = 0;
      if (have_env) {
        const auto& e = snap.env_internal.value;
        gg.box_temperature_c = e.temperature_c;
        gg.box_humidity_rh = e.humidity_rh;
        if (e.has_pressure_kpa) gg.ambient_baro_kpa = e.pressure_kpa;
        gg.observed_utc_ns = std::max(gg.observed_utc_ns, e.observed_utc_ns);
      } else if (snap.env_external.configured && snap.env_external.fresh &&
                 snap.env_external.value.has_pressure_kpa) {
        gg.ambient_baro_kpa = snap.env_external.value.pressure_kpa;
      }
      if (have_gas) {
        gg.box_pressure_gauge_kpa = snap.gas.value.box_pressure_kpa;
        gg.observed_utc_ns = std::max(gg.observed_utc_ns, snap.gas.value.observed_utc_ns);
      }
      if (have_hv) {
        for (const auto& ch : snap.hv.value.channels) {
          if (ch.role == "drift") {
            gg.drift_voltage_v = ch.voltage_v;
          } else {
            gg.mesh_voltages_v.push_back(ch.voltage_v);
          }
        }
        gg.observed_utc_ns = std::max(gg.observed_utc_ns, snap.hv.value.observed_utc_ns);
      }
      gg.observed_utc_ns = pick_ts(gg.observed_utc_ns);
      if (gg.observed_utc_ns > 0) {
        bool emitted = false;
        std::string sha, err;
        note(conditions_bridge_.MaybeRecordGasGainEnv(gg, options_.campaign_id, run_id, emitted,
                                                      sha, err));
      }
    }

    if (snap.pose.configured && snap.pose.fresh && attitude.observed_utc_ns > 0) {
      bool emitted = false;
      std::string sha, err;
      note(conditions_bridge_.MaybeRecordDetectorAttitude(attitude, options_.campaign_id, run_id,
                                                          emitted, sha, err));
    }
    if ((snap.pose.configured && snap.pose.fresh) || ring_pos.has_value()) {
      if (attitude.observed_utc_ns == 0) {
        attitude.observed_utc_ns =
            (ring_pos.has_value() && ring_pos->valid_from_utc_ns > 0)
                ? ring_pos->valid_from_utc_ns
                : pick_ts(0);
      }
      if (attitude.observed_utc_ns > 0) {
        const bool shock = snap.vibration_internal.configured && snap.vibration_internal.fresh &&
                           snap.vibration_internal.value.shock_detected;
        const auto ext = extrinsics_synth_.Synthesize(attitude, ring_pos);
        bool emitted = false;
        std::string sha, err;
        note(conditions_bridge_.MaybeRecordStationExtrinsics(ext, options_.campaign_id, run_id,
                                                             /*force_write=*/shock, emitted, sha,
                                                             err));
      }
    }

    // Reconciled rev >= 2 backfill fetched off-strand by the context poll thread.
    if (poller_) {
      for (const auto& bf : poller_->DrainBackfill()) {
        for (const auto& ci : bf.context_intervals) {
          std::string sha, err;
          note(conditions_bridge_.RecordContextInterval(ci, run_id, sha, err));
        }
        for (const auto& ri : bf.ring_intervals) {
          AttitudeInput att = attitude;
          if (att.observed_utc_ns == 0) att.observed_utc_ns = ri.valid_from_utc_ns;
          const auto ext = extrinsics_synth_.Synthesize(att, ri);
          bool emitted = false;
          std::string sha, err;
          note(conditions_bridge_.MaybeRecordStationExtrinsics(
              ext, options_.campaign_id, run_id, /*force_write=*/true, emitted, sha, err));
        }
      }
    }
    if (errors > 0U) {
      std::lock_guard<std::mutex> lk(bridge_mu_);
      bridge_write_errors_ += errors;
    }
  }

  asio::post(strand_, [this, snap]() { OnStationSnapshot(snap); });
}

}  // namespace muon::instrument
