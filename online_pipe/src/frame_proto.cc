#include "muon/online_pipe/frame_proto.hh"

#include <algorithm>
#include <chrono>
#include <unistd.h>

#include "muon/edm/canonical_tracks.hh"
#include "muon/edm/planar_edm.hh"

namespace muon::online {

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
  out.set_sync_state(muon::v1::SYNC_STATE_UNSYNCED);
}

void PopulateTapSampleFromFrame(const muon::edm::BatchFrame& frame,
                                const muon::edm::BatchSchema& schema,
                                std::string_view stage_id,
                                std::string_view run_id,
                                std::uint64_t seq_id,
                                muon::v1::PipelineTapSample& out,
                                std::size_t max_rows_per_collection) {
  using namespace muon::edm;
  out.Clear();
  out.set_stage_id(std::string(stage_id));
  out.set_run_id(std::string(run_id));
  out.set_seq_id(seq_id);
  FillHostTimestamp(*out.mutable_observed_at());

  std::uint32_t frame_count = 0U;
  std::uint64_t total_rows = 0ULL;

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
    } else if (sp.type_name == RawDigi::kTypeName && out.digis_size() == 0) {
      const auto& col = frame.ConstColumn<RawDigi>(sp.slot);
      const std::size_t lim = std::min(col.size(), max_rows_per_collection);
      for (std::size_t i = 0; i < lim; ++i) {
        const auto& r = col[i];
        auto* d = out.add_digis();
        d->set_adm(r.adm);
        d->set_chip(r.chip);
        d->set_channel(r.ch);
        d->set_adc_signed(r.adc_signed);
        d->set_adc_calibrated(0.0);
      }
    } else if (sp.type_name == CalibDigi::kTypeName) {
      const auto& col = frame.ConstColumn<CalibDigi>(sp.slot);
      const std::size_t lim = std::min(col.size(), max_rows_per_collection);
      out.clear_digis();
      for (std::size_t i = 0; i < lim; ++i) {
        const auto& c = col[i];
        auto* d = out.add_digis();
        d->set_adm(c.adm);
        d->set_chip(c.chip);
        d->set_channel(c.ch);
        d->set_adc_signed(c.adc_signed);
        d->set_adc_calibrated(static_cast<double>(c.signal_adc));
      }
    } else if (sp.type_name == StripHit::kTypeName) {
      const auto& col = frame.ConstColumn<StripHit>(sp.slot);
      const std::size_t lim = std::min(col.size(), max_rows_per_collection);
      for (std::size_t i = 0; i < lim; ++i) {
        const auto& h = col[i];
        auto* sh = out.add_hits();
        sh->set_layer(h.layer >= 0 ? static_cast<std::uint32_t>(h.layer) : 0U);
        sh->set_axis(AxisCharToProto(h.axis));
        sh->set_strip(h.strip >= 0 ? static_cast<std::uint32_t>(h.strip) : 0U);
        sh->set_coord_mm(static_cast<double>(h.strip_pos_mm));
        sh->set_charge(static_cast<double>(h.charge_fc));
      }
    } else if (sp.type_name == Cluster1D::kTypeName) {
      const auto& col = frame.ConstColumn<Cluster1D>(sp.slot);
      const std::size_t lim = std::min(col.size(), max_rows_per_collection);
      for (std::size_t i = 0; i < lim; ++i) {
        const auto& cl = col[i];
        auto* tc = out.add_clusters();
        tc->set_layer(cl.layer >= 0 ? static_cast<std::uint32_t>(cl.layer) : 0U);
        tc->set_axis(AxisCharToProto(cl.axis));
        tc->set_center_mm(static_cast<double>(cl.pos_local_mm));
        tc->set_charge_sum(static_cast<double>(cl.total_charge_fc));
        tc->set_width(cl.strip_count);
      }
    } else if (sp.type_name == Track::kTypeName) {
      const auto& col = frame.ConstColumn<Track>(sp.slot);
      const std::size_t lim = std::min(col.size(), max_rows_per_collection);
      out.clear_tracks();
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
      }
    } else if (sp.type_name == FusedEvent::kTypeName && out.tracks_size() == 0) {
      const auto& col = frame.ConstColumn<FusedEvent>(sp.slot);
      const std::size_t lim = std::min(col.size(), max_rows_per_collection);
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
      }
    }
  }

  out.set_frame_count_in_batch(frame_count == 0U ? 1U : frame_count);
  out.set_total_rows_in_batch(static_cast<std::uint32_t>(
      std::min<std::uint64_t>(total_rows, 0xFFFFFFFFULL)));
}

}  // namespace muon::online
