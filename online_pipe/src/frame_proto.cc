#include "muon/online_pipe/frame_proto.hh"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <unistd.h>
#if defined(__linux__)
#include <sys/timex.h>
#endif

#include <nlohmann/json.hpp>

#include "muon/edm/canonical_tracks.hh"
#include "muon/edm/planar_edm.hh"
#include "muon/edm/reflection.hh"

namespace muon::online_pipe {

namespace {

const std::string& HostBootId() {
  static const std::string id = []() {
    char buf[128]{};
    if (::gethostname(buf, sizeof(buf) - 1U) == 0) {
      return std::string(buf);
    }
    return std::string("host");
  }();
  return id;
}

std::uint32_t AxisCharToProto(char axis) noexcept {
  return (axis == 'Y' || axis == 'y') ? 1U : 0U;
}

class TapJsonRowVisitor final : public muon::edm::ReflectedRowVisitor {
 public:
  TapJsonRowVisitor() : rows_(nlohmann::json::array()) {}

  void BeginRow(std::size_t /*row_index*/) override { cur_ = nlohmann::json::object(); }
  void VisitBool(const char* name, bool value) override { cur_[name] = value; }
  void VisitChar(const char* name, char value) override {
    cur_[name] = std::string(1U, value);
  }
  void VisitInt64(const char* name, std::int64_t value) override { cur_[name] = value; }
  void VisitUint64(const char* name, std::uint64_t value) override { cur_[name] = value; }
  void VisitDouble(const char* name, double value) override {
    if (std::isfinite(value)) {
      cur_[name] = value;
    } else {
      cur_[name] = nullptr;
    }
  }
  void VisitString(const char* name, std::string_view value) override {
    cur_[name] = std::string(value);
  }
  void VisitOneToOne(const char* name, std::uint32_t index) override {
    if (index == muon::edm::kInvalidIndex) {
      cur_[name] = nullptr;
    } else {
      cur_[name] = index;
    }
  }
  void VisitOneToMany(const char* name,
                      std::uint32_t offset,
                      std::uint32_t count) override {
    cur_[name] = nlohmann::json{{"offset", offset}, {"count", count}};
  }
  void EndRow(std::size_t /*row_index*/) override { rows_.push_back(std::move(cur_)); }

  [[nodiscard]] nlohmann::json TakeRows() { return std::move(rows_); }

 private:
  nlohmann::json rows_;
  nlohmann::json cur_{};
};

}  // namespace

void FillHostTimestamp(muon::v1::Timestamp& out) noexcept {
  const auto utc = std::chrono::duration_cast<std::chrono::nanoseconds>(
                       std::chrono::system_clock::now().time_since_epoch())
                       .count();
  const auto mono = std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now().time_since_epoch())
                        .count();
  out.set_utc_ns(utc > 0 ? static_cast<std::uint64_t>(utc) : 0ULL);
  out.set_mono_ns(mono > 0 ? static_cast<std::uint64_t>(mono) : 0ULL);
  out.set_boot_id(HostBootId());
  out.set_uncertainty_ns(5000000U);
  muon::v1::SyncState ss = muon::v1::SYNC_STATE_UNSYNCED;
#if defined(__linux__)
  struct timex tx{};
  const int rc = ::adjtimex(&tx);
  if (rc >= 0 && rc != TIME_ERROR && (tx.status & STA_UNSYNC) == 0) {
    ss = muon::v1::SYNC_STATE_NTP;
  }
#endif
  out.set_sync_state(ss);
}

void PopulateTapSampleFromFrame(const muon::edm::BatchFrame& frame,
                                const muon::edm::BatchSchema& schema,
                                std::string_view stage_id,
                                std::string_view run_id,
                                std::uint64_t seq_id,
                                muon::v1::PipelineTapSample& out,
                                std::size_t max_rows_per_collection,
                                const std::vector<std::string>& collections_filter,
                                std::size_t max_sample_bytes) {
  using namespace muon::edm;
  out.Clear();
  out.set_stage_id(std::string(stage_id));
  out.set_run_id(std::string(run_id));
  out.set_seq_id(seq_id);
  FillHostTimestamp(*out.mutable_observed_at());

  std::uint32_t frame_count = 0U;
  std::uint64_t total_rows = 0ULL;
  std::size_t payload_bytes_used = 0U;

  bool digis_from_calib = false;
  bool digis_from_primary_calib = false;
  bool tracks_from_track = false;
  bool tracks_from_primary_track = false;

  for (const auto& sp : schema.specs()) {
    if (!frame.SlotWritten(sp.slot)) {
      continue;
    }
    const auto* raw_col = frame.RawConstSlot(sp.slot);
    if (raw_col == nullptr) {
      continue;
    }
    out.add_collections_present(sp.tag);
    const std::size_t n_rows = raw_col->RowCount();
    total_rows += n_rows;

    if (sp.type_name == RawBytesSlice::kTypeName) {
      const auto& col = frame.ConstColumn<RawBytesSlice>(sp.slot);
      for (const auto& sl : col.rows()) {
        frame_count += sl.frame_count;
      }
    } else if (sp.type_name == Fx3FrameRef::kTypeName && frame_count == 0U) {
      frame_count = static_cast<std::uint32_t>(n_rows);
    }

    const bool match_filter =
        collections_filter.empty() ||
        std::find(collections_filter.begin(), collections_filter.end(), sp.tag) !=
            collections_filter.end();
    if (!match_filter) {
      continue;
    }

    const std::size_t requested_lim =
        (max_rows_per_collection == 0U) ? n_rows : std::min(n_rows, max_rows_per_collection);

    std::string rows_str;
    std::size_t visit_lim = 0U;
    bool trunc = (n_rows > 0U);
    if (max_sample_bytes > 0U && payload_bytes_used >= max_sample_bytes) {
      rows_str = "[]";
      visit_lim = 0U;
      trunc = (n_rows > 0U);
    } else {
      TapJsonRowVisitor visitor;
      raw_col->VisitRows(requested_lim, visitor);
      nlohmann::json rows_j = visitor.TakeRows();
      rows_str = rows_j.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
      visit_lim = rows_j.is_array() ? rows_j.size() : requested_lim;
      trunc = (visit_lim < n_rows);
      if (max_sample_bytes > 0U && payload_bytes_used + rows_str.size() > max_sample_bytes &&
          rows_j.is_array() && !rows_j.empty()) {
        const std::size_t remaining = max_sample_bytes - payload_bytes_used;
        auto dump_prefix = [&](std::size_t count) -> std::string {
          nlohmann::json sub = nlohmann::json::array();
          for (std::size_t ri = 0; ri < count; ++ri) {
            sub.push_back(rows_j[ri]);
          }
          return sub.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
        };
        std::size_t lo = 0U;
        std::size_t hi = rows_j.size();
        std::string best_str = "[]";
        while (lo + 1U < hi) {
          const std::size_t mid = lo + (hi - lo) / 2U;
          std::string cand = dump_prefix(mid);
          if (cand.size() <= remaining) {
            lo = mid;
            best_str = std::move(cand);
          } else {
            hi = mid;
          }
        }
        rows_str = std::move(best_str);
        visit_lim = lo;
        trunc = (visit_lim < n_rows);
      }
    }
    payload_bytes_used += rows_str.size();

    auto* cp = out.add_column_payloads();
    cp->set_column_tag(sp.tag);
    cp->set_edm_type(sp.type_name);
    cp->set_total_rows(static_cast<std::uint64_t>(n_rows));
    cp->set_truncated(trunc);
    cp->set_rows_json(std::move(rows_str));

    if (sp.type_name == RawDigi::kTypeName && out.digis_size() == 0) {
      const auto& col = frame.ConstColumn<RawDigi>(sp.slot);
      const std::size_t lim = std::min(col.size(), visit_lim);
      for (std::size_t i = 0; i < lim; ++i) {
        const auto& r = col[i];
        auto* d = out.add_digis();
        d->set_adm(r.adm);
        d->set_chip(r.chip);
        d->set_channel(r.ch);
        d->set_adc_signed(r.adc_signed);
        d->set_adc_calibrated(0.0);
      }
    } else if (sp.type_name == CalibDigi::kTypeName &&
               (!digis_from_primary_calib && (!digis_from_calib || sp.tag == "digis.calib"))) {
      const auto& col = frame.ConstColumn<CalibDigi>(sp.slot);
      const std::size_t lim = std::min(col.size(), visit_lim);
      out.clear_digis();
      digis_from_calib = true;
      if (sp.tag == "digis.calib") {
        digis_from_primary_calib = true;
      }
      for (std::size_t i = 0; i < lim; ++i) {
        const auto& c = col[i];
        auto* d = out.add_digis();
        d->set_adm(c.adm);
        d->set_chip(c.chip);
        d->set_channel(c.ch);
        d->set_adc_signed(c.adc_signed);
        d->set_adc_calibrated(static_cast<double>(c.signal_adc));
      }
    } else if (sp.type_name == StripHit::kTypeName && out.hits_size() == 0) {
      const auto& col = frame.ConstColumn<StripHit>(sp.slot);
      const std::size_t lim = std::min(col.size(), visit_lim);
      for (std::size_t i = 0; i < lim; ++i) {
        const auto& h = col[i];
        auto* sh = out.add_hits();
        sh->set_layer(h.layer >= 0 ? static_cast<std::uint32_t>(h.layer) : 0U);
        sh->set_axis(AxisCharToProto(h.axis));
        sh->set_strip(h.strip >= 0 ? static_cast<std::uint32_t>(h.strip) : 0U);
        sh->set_coord_mm(static_cast<double>(h.strip_pos_mm));
        sh->set_charge(static_cast<double>(h.charge_fc));
      }
    } else if (sp.type_name == Cluster1D::kTypeName && out.clusters_size() == 0) {
      const auto& col = frame.ConstColumn<Cluster1D>(sp.slot);
      const std::size_t lim = std::min(col.size(), visit_lim);
      for (std::size_t i = 0; i < lim; ++i) {
        const auto& cl = col[i];
        auto* tc = out.add_clusters();
        tc->set_layer(cl.layer >= 0 ? static_cast<std::uint32_t>(cl.layer) : 0U);
        tc->set_axis(AxisCharToProto(cl.axis));
        tc->set_center_mm(static_cast<double>(cl.pos_local_mm));
        tc->set_charge_sum(static_cast<double>(cl.total_charge_fc));
        tc->set_width(cl.strip_count);
      }
    } else if (sp.type_name == SpacePoint::kTypeName && out.spacepoints_size() == 0) {
      const auto& col = frame.ConstColumn<SpacePoint>(sp.slot);
      const std::size_t lim = std::min(col.size(), visit_lim);
      for (std::size_t i = 0; i < lim; ++i) {
        const auto& spt = col[i];
        auto* tsp = out.add_spacepoints();
        tsp->set_event_key(spt.event_key);
        tsp->set_layer(spt.layer);
        tsp->set_x_mm(spt.x_mm);
        tsp->set_y_mm(spt.y_mm);
        tsp->set_z_mm(spt.z_mm);
        tsp->set_charge_fc(static_cast<double>(spt.charge_fc));
        tsp->set_subdet_kind(spt.subdet_kind);
      }
    } else if (sp.type_name == Track::kTypeName &&
               (!tracks_from_primary_track && (!tracks_from_track || sp.tag == "tracks"))) {
      const auto& col = frame.ConstColumn<Track>(sp.slot);
      const std::size_t lim = std::min(col.size(), visit_lim);
      out.clear_tracks();
      tracks_from_track = true;
      if (sp.tag == "tracks") {
        tracks_from_primary_track = true;
      }
      for (std::size_t i = 0; i < lim; ++i) {
        const auto& tr = col[i];
        auto* tt = out.add_tracks();
        tt->set_event_key(tr.event_key);
        tt->set_ref_z_mm(tr.ref_z_mm);
        tt->set_x0_mm(tr.x0_mm);
        tt->set_y0_mm(tr.y0_mm);
        tt->set_kx(tr.kx);
        tt->set_ky(tr.ky);
        tt->set_theta_deg(tr.theta_deg);
        tt->set_phi_deg(tr.phi_deg);
        tt->set_chi2(tr.chi2);
        tt->set_ndf(tr.ndf);
        tt->set_n_layers(static_cast<std::uint32_t>(tr.n_layers_x) +
                         static_cast<std::uint32_t>(tr.n_layers_y));
        tt->set_rmse_mm(std::hypot(tr.rmse_x_mm, tr.rmse_y_mm));
        tt->set_timestamp_ns(tr.t0_ns);
        tt->set_quality_flags(tr.quality_flags);
      }
    } else if (sp.type_name == FusedEvent::kTypeName && out.tracks_size() == 0) {
      const auto& col = frame.ConstColumn<FusedEvent>(sp.slot);
      const std::size_t lim = std::min(col.size(), visit_lim);
      for (std::size_t i = 0; i < lim; ++i) {
        const auto& fe = col[i];
        auto* tt = out.add_tracks();
        tt->set_event_key(fe.event_key);
        tt->set_ref_z_mm(fe.world_z0_mm);
        tt->set_x0_mm(fe.world_x0_mm);
        tt->set_y0_mm(fe.world_y0_mm);
        if (fe.dir_z != 0.0) {
          tt->set_kx(fe.dir_x / fe.dir_z);
          tt->set_ky(fe.dir_y / fe.dir_z);
        }
        tt->set_n_layers(fe.n_layers);
        tt->set_rmse_mm(fe.rmse_mm);
        tt->set_timestamp_ns(fe.t0_ns);
      }
    }
  }

  out.set_frame_count_in_batch(frame_count == 0U ? 1U : frame_count);
  out.set_total_rows_in_batch(static_cast<std::uint32_t>(
      std::min<std::uint64_t>(total_rows, 0xFFFFFFFFULL)));
}

void FilterTapSampleTracksByWorkingPoint(const muon::v1::PipelineTapSample& src,
                                         bool tier2_mva_category,
                                         muon::v1::PipelineTapSample& out) {
  out.Clear();
  out.set_stage_id(src.stage_id());
  out.set_run_id(src.run_id());
  out.set_seq_id(src.seq_id());
  if (src.has_observed_at()) {
    *out.mutable_observed_at() = src.observed_at();
  }
  out.set_frame_count_in_batch(src.frame_count_in_batch());
  for (const auto& c : src.collections_present()) {
    if (c == "events" || c == "tracks" || c == "tracks.world") {
      out.add_collections_present(c);
    }
  }

  const auto keep_qf = [tier2_mva_category](std::uint8_t qf) noexcept -> bool {
    return tier2_mva_category ? muon::edm::TrackPassesTier2Mva(qf)
                              : muon::edm::TrackPassesTier1Tight(qf);
  };

  for (const auto& tr : src.tracks()) {
    if (keep_qf(static_cast<std::uint8_t>(tr.quality_flags()))) {
      *out.add_tracks() = tr;
    }
  }

  for (const auto& cp : src.column_payloads()) {
    if (cp.edm_type() != muon::edm::Track::kTypeName) {
      if (cp.column_tag() == "events") {
        *out.add_column_payloads() = cp;
      }
      continue;
    }
    nlohmann::json parsed = nlohmann::json::parse(cp.rows_json(), nullptr, false);
    if (!parsed.is_array()) {
      continue;
    }
    nlohmann::json filtered = nlohmann::json::array();
    for (auto& row : parsed) {
      const auto qf = static_cast<std::uint8_t>(row.value("quality_flags", 0U));
      if (keep_qf(qf)) {
        filtered.push_back(std::move(row));
      }
    }
    auto* dst = out.add_column_payloads();
    dst->set_column_tag(cp.column_tag());
    dst->set_edm_type(cp.edm_type());
    dst->set_total_rows(static_cast<std::uint64_t>(filtered.size()));
    dst->set_truncated(cp.truncated());
    dst->set_rows_json(
        filtered.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace));
  }
  out.set_total_rows_in_batch(static_cast<std::uint32_t>(out.tracks_size()));
}

}  // namespace muon::online_pipe
