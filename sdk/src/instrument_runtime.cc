#include "muon/sdk/instrument_runtime.hh"
#include "muon/sdk/instrument_sdk.h"

#include "sdk_internal.hh"

#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <google/protobuf/util/json_util.h>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

#include "muon/backbone/backbone.hh"
#include "muon/conditions/v3/builtin_types.hh"
#include "muon/conditions/v3/document.hh"
#include "muon/conditions/v3/inspector_editor.hh"
#include "muon/conditions/v3/provider.hh"
#include "muon/conditions/v3/registry.hh"
#include "muon/conditions/v3/store.hh"
#include "muon/conditions/v3/types.hh"
#include "muon/config_service/station_config_service.hh"
#include "muon/daq/core/daq_daemon.hh"
#include "muon/daq/hardware/board_variant_registry.hh"
#include "muon/domains/domain_backend.hh"
#include "muon/domains/domain_server.hh"
#include "muon/domains/gen1_modbus_adapters.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/instrument/domain_clients.hh"
#include "muon/instrument/instrument_server.hh"
#include "muon/instrument/overview_helpers.hh"
#include "muon/instrument_core/instrument_core.hh"
#include "muon/instrument_core/types.hh"
#include "muon/io/mcap_io.hh"
#include "muon/online_pipe/frame_proto.hh"
#include "muon/online_pipe/online_pipe_app.hh"
#include "muon/pipeline/stage_registry.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/instrument_control.pb.h"
#include "muon/v1/telemetry.pb.h"
#include "muon/wire/fx3/codec.hh"
#include "muon/wire/fx3/protocol.hh"

namespace muon::sdk {

namespace {

namespace fs = std::filesystem;
using Json = nlohmann::json;

std::uint64_t NextInstanceSeq() noexcept {
  static std::atomic<std::uint64_t> s_seq{1ULL};
  return s_seq.fetch_add(1ULL, std::memory_order_relaxed);
}

std::uint64_t NowUtcNs() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

std::uint64_t NowMonoNs() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

void AppendBe16(std::vector<std::byte>& buf, std::uint16_t v) {
  buf.push_back(static_cast<std::byte>((v >> 8U) & 0xFFU));
  buf.push_back(static_cast<std::byte>(v & 0xFFU));
}

void AppendBe24(std::vector<std::byte>& buf, std::uint32_t v) {
  buf.push_back(static_cast<std::byte>((v >> 16U) & 0xFFU));
  buf.push_back(static_cast<std::byte>((v >> 8U) & 0xFFU));
  buf.push_back(static_cast<std::byte>(v & 0xFFU));
}

void AppendBe32(std::vector<std::byte>& buf, std::uint32_t v) {
  buf.push_back(static_cast<std::byte>((v >> 24U) & 0xFFU));
  buf.push_back(static_cast<std::byte>((v >> 16U) & 0xFFU));
  buf.push_back(static_cast<std::byte>((v >> 8U) & 0xFFU));
  buf.push_back(static_cast<std::byte>(v & 0xFFU));
}

struct HitSpec {
  std::uint8_t chip_id{0};
  std::uint8_t channel_id{1};
  std::uint32_t adc_raw{muon::wire::fx3::kPedestalCenter};
};

std::vector<std::byte> EncodeSyntheticAdmUsbFrame(std::uint8_t adm_idx,
                                                  std::uint8_t trigger_mode,
                                                  std::uint16_t frame_index,
                                                  std::uint32_t trigger_id,
                                                  std::uint32_t sync_id,
                                                  std::uint32_t ts_ticks,
                                                  const std::vector<HitSpec>& hits) {
  std::array<std::vector<HitSpec>, 8> by_chip{};
  for (const auto& h : hits) {
    if (h.chip_id < 8U && h.channel_id >= 1U && h.channel_id <= 128U) {
      by_chip[h.chip_id].push_back(h);
    }
  }

  std::vector<std::byte> adm_payload;
  for (std::uint8_t c = 0; c < 8U; ++c) {
    if (by_chip[c].empty()) {
      continue;
    }
    const auto& ch_hits = by_chip[c];
    const auto word_count = static_cast<std::uint8_t>(4U + ch_hits.size());
    adm_payload.push_back(std::byte{0xFA});
    adm_payload.push_back(static_cast<std::byte>(c));
    adm_payload.push_back(std::byte{0x00});
    adm_payload.push_back(static_cast<std::byte>(word_count));
    AppendBe16(adm_payload, 0x000AU);
    AppendBe16(adm_payload, 0x5E10U);
    for (const auto& h : ch_hits) {
      adm_payload.push_back(static_cast<std::byte>(h.channel_id));
      AppendBe24(adm_payload, h.adc_raw & 0x00FFFFFFU);
    }
    adm_payload.push_back(std::byte{0x81});
    adm_payload.push_back(std::byte{0x05});
    AppendBe16(adm_payload, 0xC120U);
    adm_payload.push_back(std::byte{0x82});
    AppendBe24(adm_payload, muon::wire::fx3::kDefaultReg0);
    adm_payload.push_back(std::byte{0x83});
    AppendBe24(adm_payload, muon::wire::fx3::kDefaultReg1);
  }

  if (adm_payload.empty()) {
    adm_payload.push_back(std::byte{0xFA});
    adm_payload.push_back(std::byte{0x00});
    adm_payload.push_back(std::byte{0x00});
    adm_payload.push_back(std::byte{5U});
    AppendBe16(adm_payload, 0x000AU);
    AppendBe16(adm_payload, 0x5E10U);
    adm_payload.push_back(std::byte{1});
    AppendBe24(adm_payload, muon::wire::fx3::kPedestalCenter);
    adm_payload.push_back(std::byte{0x81});
    adm_payload.push_back(std::byte{0x05});
    AppendBe16(adm_payload, 0xC120U);
    adm_payload.push_back(std::byte{0x82});
    AppendBe24(adm_payload, muon::wire::fx3::kDefaultReg0);
    adm_payload.push_back(std::byte{0x83});
    AppendBe24(adm_payload, muon::wire::fx3::kDefaultReg1);
  }

  const auto adm_byte_len = static_cast<std::uint32_t>(adm_payload.size());
  const auto adm_len_words = static_cast<std::uint16_t>(adm_byte_len / 4U + 5U);

  std::vector<std::byte> frame;
  frame.reserve(44U + adm_byte_len);
  frame.push_back(std::byte{0xFF});
  frame.push_back(std::byte{0xAB});
  frame.push_back(std::byte{0x53});
  frame.push_back(static_cast<std::byte>(trigger_mode));
  AppendBe16(frame, frame_index);
  frame.push_back(std::byte{0xD4});
  frame.push_back(static_cast<std::byte>(adm_idx));
  AppendBe32(frame, sync_id);

  AppendBe16(frame, muon::wire::fx3::kAdmHeaderPrefixBe);
  AppendBe16(frame, adm_len_words);
  AppendBe32(frame, trigger_id);
  AppendBe32(frame, sync_id);
  AppendBe32(frame, adm_byte_len);

  frame.insert(frame.end(), adm_payload.begin(), adm_payload.end());

  AppendBe32(frame, muon::wire::fx3::kAdmTrailerBe);
  AppendBe32(frame, ts_ticks);
  AppendBe32(frame, muon::wire::fx3::kUsbTrailerBe);
  const std::uint32_t crc =
      muon::wire::fx3::ComputeCrc32Mpeg2(muon::wire::fx3::ByteSpan{frame.data(), frame.size()});
  AppendBe32(frame, crc);
  return frame;
}

bool EnsureStandaloneSdkConditionsStore(const fs::path& pkg_dir,
                                        const fs::path& cond_dir,
                                        const std::string& station_id,
                                        const std::vector<double>& plane_z_mm,
                                        double active_area_mm,
                                        double strip_pitch_mm,
                                        std::string& err_out) {
  std::error_code ec;
  fs::create_directories(pkg_dir, ec);
  if (ec) {
    err_out = "failed to create sdk package dir: " + ec.message();
    return false;
  }
  fs::create_directories(cond_dir, ec);
  if (ec) {
    err_out = "failed to create sdk conditions dir: " + ec.message();
    return false;
  }

  const fs::path db_path = cond_dir / "conditions.db";
  if (fs::is_regular_file(db_path, ec)) {
    return true;
  }

  const double z0 = !plane_z_mm.empty() ? plane_z_mm[0] : 150.0;
  const double z1 = plane_z_mm.size() >= 3U ? plane_z_mm[2] : 0.0;
  const double z2 = plane_z_mm.size() >= 5U ? plane_z_mm[4] : -147.0;
  const double eff_area = active_area_mm > 10.0 ? active_area_mm : 409.6;
  const double eff_pitch = strip_pitch_mm > 0.05 ? strip_pitch_mm : 1.6;
  const double half = 0.5 * eff_area;

  auto write_file = [&](const char* fname, const std::string& body) {
    std::ofstream ofs(pkg_dir / fname, std::ios::binary | std::ios::trunc);
    ofs.write(body.data(), static_cast<std::streamsize>(body.size()));
  };

  write_file("condition_package.toml",
             "[package]\npackage_id = \"sdk-shentie\"\ndetector_model = \"shentie\"\n"
             "[[payloads]]\ncondition_type = \"planar.geometry\"\nfile = \"planar.geometry.cond.toml\"\n"
             "[[payloads]]\ncondition_type = \"planar.channel_map\"\nfile = \"planar.channel_map.cond.ecsv\"\n"
             "[[payloads]]\ncondition_type = \"planar.pedestal\"\nfile = \"planar.pedestal.cond.ecsv\"\n"
             "[[payloads]]\ncondition_type = \"planar.trigger_threshold\"\nfile = \"planar.trigger_threshold.cond.ecsv\"\n");

  std::ostringstream geom;
  geom << "format = \"muon.condition.v1\"\ncondition_type = \"planar.geometry\"\n"
       << "schema_id = \"planar.geometry.v1\"\n"
       << "[meta]\nauthor = \"instrument_sdk\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
       << "detector_model = \"shentie\"\npedigree = \"COMMISSIONED\"\n"
       << "[params]\nframe_id = \"detector_local\"\n";
  const double zvals[3] = {z0, z1, z2};
  for (int ch = 0; ch < 3; ++ch) {
    geom << "[[params.chambers]]\nchamber_id = " << ch << "\nz_center_mm = " << zvals[ch]
         << "\ndrift_gap_mm = 5.0\n"
         << "[params.chambers.apertures]\nreadout = [" << -half << ", " << half << ", " << -half << ", " << half << "]\n"
         << "fiducial = [" << (-half + 4.8) << ", " << (half - 4.8) << ", " << (-half + 4.8) << ", " << (half - 4.8) << "]\n"
         << "calib_core = [" << (-half + 15.0) << ", " << (half - 15.0) << ", " << (-half + 15.0) << ", " << (half - 15.0) << "]\n"
         << "[[params.chambers.views]]\nview_id = \"X\"\nkind = \"strip_1d\"\nz_offset_mm = 0.0\n"
         << "angle_deg = " << (ch == 2 ? 180.0 : 0.0)
         << "\nn_channels = 256\npitch_mm = " << eff_pitch << "\noffset_mm = " << -half << "\n"
         << "[[params.chambers.views]]\nview_id = \"Y\"\nkind = \"strip_1d\"\nz_offset_mm = 0.0\n"
         << "angle_deg = 90.0\nn_channels = 256\npitch_mm = " << eff_pitch << "\noffset_mm = " << -half << "\n";
  }
  write_file("planar.geometry.cond.toml", geom.str());

  std::ostringstream cmap_ecsv, ped_ecsv, th_ecsv;
  cmap_ecsv
      << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
      << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"mux_idx\"},"
      << "{\"datatype\": \"bool\", \"name\": \"connected\"},"
      << "{\"datatype\": \"int16\", \"name\": \"chamber\"},"
      << "{\"datatype\": \"string\", \"name\": \"view\"},"
      << "{\"datatype\": \"int32\", \"name\": \"channel_idx\"}], "
      << "\"meta\": {\"condition_type\": \"planar.channel_map\", \"format\": \"muon.condition.v1\", "
      << "\"meta\": {\"author\": \"instrument_sdk\", \"created_utc\": \"2026-12-22T00:00:00Z\", \"detector_model\": \"shentie\", \"pedigree\": \"COMMISSIONED\"}, "
      << "\"params\": {\"adc_fc_per_lsb\": [0.0047591424, 0.0047591424, 0.0047591424], "
      << "\"adm_count\": 3, \"channels_per_chip\": 128, \"chips_per_adm_list\": [6, 6, 6]}, "
      << "\"schema_id\": \"planar.channel_map.v1\"}}\n"
      << "adm,chip,ch,mux_idx,connected,chamber,view,channel_idx\n";
  ped_ecsv
      << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
      << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
      << "{\"datatype\": \"float64\", \"name\": \"mean_adc\"},"
      << "{\"datatype\": \"float64\", \"name\": \"sigma_adc\"},"
      << "{\"datatype\": \"string\", \"name\": \"status\"}], "
      << "\"meta\": {\"condition_type\": \"planar.pedestal\", \"format\": \"muon.condition.v1\", "
      << "\"meta\": {\"author\": \"instrument_sdk\", \"created_utc\": \"2026-12-22T00:00:00Z\", \"detector_model\": \"shentie\", \"pedigree\": \"COMMISSIONED\"}, "
      << "\"params\": {\"polarity\": \"negative\"}, \"schema_id\": \"planar.pedestal.v1\"}}\n"
      << "adm,chip,ch,mean_adc,sigma_adc,status\n";
  th_ecsv
      << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
      << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
      << "{\"datatype\": \"float64\", \"name\": \"pedestal_mean_adc\"},"
      << "{\"datatype\": \"float64\", \"name\": \"threshold_delta_adc\"},"
      << "{\"datatype\": \"bool\", \"name\": \"masked\"},"
      << "{\"datatype\": \"string\", \"name\": \"mask_reason\"}], "
      << "\"meta\": {\"condition_type\": \"planar.trigger_threshold\", \"format\": \"muon.condition.v1\", "
      << "\"meta\": {\"author\": \"instrument_sdk\", \"created_utc\": \"2026-12-22T00:00:00Z\", \"detector_model\": \"shentie\", \"pedigree\": \"COMMISSIONED\"}, "
      << "\"params\": {}, \"schema_id\": \"planar.trigger_threshold.v1\"}}\n"
      << "adm,chip,ch,pedestal_mean_adc,threshold_delta_adc,masked,mask_reason\n";

  for (int adm = 0; adm < 3; ++adm) {
    for (int chip = 0; chip < 6; ++chip) {
      for (int ch = 0; ch < 128; ++ch) {
        const bool is_y = (chip == 0 || chip == 1);
        const bool is_x = (chip == 3 || chip == 4);
        const bool conn = (is_y || is_x);
        const int strip = is_y ? (chip * 128 + ch) : (is_x ? ((chip - 3) * 128 + ch) : -1);
        cmap_ecsv << adm << "," << chip << "," << ch << ",0," << (conn ? "true" : "false") << ","
                  << (conn ? adm : -1) << "," << (is_x ? "X" : (is_y ? "Y" : "")) << "," << strip
                  << "\n";
        ped_ecsv << adm << "," << chip << "," << ch << ",16384.0,20.0,ok\n";
        th_ecsv << adm << "," << chip << "," << ch << ",16384.0,128.0,false,\n";
      }
    }
  }
  write_file("planar.channel_map.cond.ecsv", cmap_ecsv.str());
  write_file("planar.pedestal.cond.ecsv", ped_ecsv.str());
  write_file("planar.trigger_threshold.cond.ecsv", th_ecsv.str());

  muon::conditions::v3::RegisterBuiltinConditionTypes();
  return muon::conditions::v3::ConditionsEditor::InitStore(
      db_path.string(), pkg_dir.string(), station_id, "instrument_sdk", err_out, "standalone");
}

std::string MakeDefaultSdkPipelineTopologyToml(const std::string& cond_db_path) {
  std::ostringstream oss;
  oss << "[pipeline]\n"
      << "name = \"T1_standard_muon\"\n"
      << "workers = 1\n"
      << "readout_depot_capacity = 16\n"
      << "event_depot_capacity = 16\n"
      << "max_inflight = 4\n"
      << "metrics = \"physics_hist\"\n\n"
      << "[pipeline.tuning]\n"
      << "signal_polarity = \"negative\"\n"
      << "seed_sn = 3.0\n"
      << "neighbor_sn = 2.0\n"
      << "min_signal_adc = 20.0\n"
      << "max_track_rmse_mm = 3.5\n\n"
      << "[conditions.sources.base]\n"
      << "db = \"" << cond_db_path << "\"\n\n"
      << "[conditions.defaults]\n"
      << "source = \"base\"\n"
      << "set = \"LIVE_ONLINE\"\n"
      << "eval_mode = \"step_hold\"\n"
      << "missing_policy = \"allow_synthetic_defaults\"\n\n"
      << "[[sources]]\n"
      << "id = \"primary\"\n"
      << "kind = \"raw_dat\"\n"
      << "batch_frames = 32\n\n"
      << "[[stages]]\n"
      << "id = \"fx3_framer\"\n"
      << "type = \"Fx3PacketFramer\"\n"
      << "from = [\"primary\"]\n\n"
      << "[[stages]]\n"
      << "id = \"decoder\"\n"
      << "type = \"Adas1128Decoder\"\n"
      << "from = [\"fx3_framer\"]\n\n"
      << "[[stages]]\n"
      << "id = \"ped_sub\"\n"
      << "type = \"PedestalSubtractor\"\n"
      << "from = [\"decoder\"]\n\n"
      << "[[stages]]\n"
      << "id = \"cm_filter\"\n"
      << "type = \"CommonModeFilter\"\n"
      << "from = [\"ped_sub\"]\n\n"
      << "[[stages]]\n"
      << "id = \"gain_norm\"\n"
      << "type = \"GasGainNormalizer\"\n"
      << "from = [\"cm_filter\"]\n\n"
      << "[[stages]]\n"
      << "id = \"zero_suppress\"\n"
      << "type = \"ZeroSuppressor\"\n"
      << "from = [\"gain_norm\"]\n\n"
      << "[[stages]]\n"
      << "id = \"direct_mapper\"\n"
      << "type = \"DirectChannelMapper\"\n"
      << "from = [\"zero_suppress\"]\n\n"
      << "[[stages]]\n"
      << "id = \"strip_cluster\"\n"
      << "type = \"StripClusterFinder\"\n"
      << "from = [\"direct_mapper\"]\n\n"
      << "[[stages]]\n"
      << "id = \"centroid_fitter\"\n"
      << "type = \"ClusterCentroidFitter\"\n"
      << "from = [\"strip_cluster\"]\n\n"
      << "[[stages]]\n"
      << "id = \"event_builder\"\n"
      << "type = \"TriggerEventBuilder\"\n"
      << "from = [\"centroid_fitter\"]\n"
      << "params = { window_triggers = 64, events_per_frame = 8 }\n\n"
      << "[[stages]]\n"
      << "id = \"spacepoint_builder\"\n"
      << "type = \"PlanarSpacePointBuilder\"\n"
      << "from = [\"event_builder\"]\n\n"
      << "[[stages]]\n"
      << "id = \"track_fitter\"\n"
      << "type = \"RansacWeightedTrackFitter\"\n"
      << "from = [\"spacepoint_builder\"]\n\n"
      << "[[stages]]\n"
      << "id = \"site_transform\"\n"
      << "type = \"SiteFrameTransformer\"\n"
      << "from = [\"track_fitter\"]\n\n"
      << "[[outputs]]\n"
      << "id = \"default\"\n"
      << "kind = \"jsonl\"\n"
      << "from = \"site_transform\"\n";
  return oss.str();
}

template <typename TProto>
Json ProtoToJsonObj(const TProto& msg) {
  google::protobuf::util::JsonPrintOptions opt;
  opt.always_print_primitive_fields = true;
  opt.preserve_proto_field_names = true;
  std::string jstr;
  if (google::protobuf::util::MessageToJsonString(msg, &jstr, opt).ok()) {
    auto parsed = Json::parse(jstr, nullptr, false);
    if (!parsed.is_discarded()) {
      return parsed;
    }
  }
  return Json::object();
}

muon::instrument_core::DomainLeaseInfo ToSdkCoreLease(std::string dom,
                                                      const muon::instrument::DaqLeaseDto& d) {
  muon::instrument_core::DomainLeaseInfo out{};
  out.ok = d.ok;
  out.domain = std::move(dom);
  out.holder = d.owner;
  out.token = d.lease_id;
  out.active = d.active;
  out.locked_by_other = d.locked_by_other;
  out.ttl_seconds =
      d.remaining_seconds > 0.0 ? static_cast<std::uint32_t>(d.remaining_seconds) : 30U;
  out.message = d.error;
  return out;
}

class SdkDaqPortAdapter final : public muon::instrument_core::IDaqPort {
 public:
  explicit SdkDaqPortAdapter(muon::instrument::IDaqServiceClient* client) : client_(client) {}

  muon::instrument_core::DaqPortStatus GetStatus() override {
    muon::instrument_core::DaqPortStatus out{};
    if (!client_) return out;
    const auto st = client_->GetStatus();
    out.configured = true;
    out.ok = st.ok;
    out.fresh = st.ok;
    out.error = st.error;
    out.state = st.state;
    out.health = st.health;
    out.link_state = st.link_state;
    out.storage_state = st.storage_state;
    out.valid_frames = st.valid_frames;
    out.dropped_frames = st.dropped_frames;
    out.crc_errors = st.crc_errors;
    out.current_run_id = st.run_id;
    out.current_run_dir = st.run_dir;
    out.current_run_type = st.run_type;
    out.has_lease = st.has_lease;
    out.lease_holder = st.lease_holder;
    out.lease_expires_utc_ns = st.lease_expires_utc_ns;
    out.lease_remaining_seconds = st.lease_remaining_seconds;
    out.maintenance_bypass_active = st.maintenance_bypass_active;
    out.maintenance_bypass_reason = st.maintenance_bypass_reason;
    out.maintenance_bypass_issued_by = st.maintenance_bypass_issued_by;
    out.maintenance_bypass_remaining_seconds = st.maintenance_bypass_remaining_seconds;
    return out;
  }

  muon::instrument_core::DaqPortRunManifest GetCurrentRun() override {
    muon::instrument_core::DaqPortRunManifest out{};
    if (!client_) return out;
    const auto rm = client_->GetCurrentRun();
    out.ok = rm.ok;
    out.error = rm.error;
    out.run_id = rm.run_id;
    out.run_dir = rm.run_dir;
    out.campaign_id = rm.campaign_id;
    out.run_type = rm.run_type;
    out.threshold_epoch_id = rm.threshold_epoch_id;
    return out;
  }

  muon::instrument_core::DomainLeaseInfo AcquireLease(const std::string& holder,
                                                      std::uint32_t ttl_seconds,
                                                      const std::string& existing_token) override {
    if (!client_) return {};
    return ToSdkCoreLease(
        "daq", client_->AcquireLease(holder, static_cast<double>(ttl_seconds), existing_token));
  }

  muon::instrument_core::DomainLeaseInfo RenewLease(const std::string& token,
                                                    std::uint32_t ttl_seconds) override {
    if (!client_) return {};
    return ToSdkCoreLease("daq", client_->RenewLease(token, static_cast<double>(ttl_seconds)));
  }

  muon::instrument_core::DomainLeaseInfo ReleaseLease(const std::string& token) override {
    if (!client_) return {};
    return ToSdkCoreLease("daq", client_->ReleaseLease(token));
  }

  muon::instrument_core::DomainLeaseInfo GetLeaseStatus() override {
    if (!client_) return {};
    return ToSdkCoreLease("daq", client_->GetLeaseStatus());
  }

  muon::instrument_core::DomainLeaseInfo ForceReclaimLease(const std::string& holder,
                                                           std::uint32_t ttl_seconds) override {
    if (!client_) return {};
    return ToSdkCoreLease("daq",
                          client_->ForceReclaimLease(holder, static_cast<double>(ttl_seconds)));
  }

  muon::instrument_core::DaqPortCommandResult Connect(const std::string& lease_token) override {
    if (!client_) return {};
    const auto r = client_->Connect(lease_token);
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

  muon::instrument_core::DaqPortCommandResult Configure(
      const muon::instrument_core::DaqPortConfigureParams& params,
      const std::string& lease_token) override {
    if (!client_) return {};
    muon::instrument::DaqConfigureParams p{};
    p.work_mode = params.work_mode;
    p.fired_strips = params.fired_strips;
    p.trigger_layers = params.trigger_layers;
    p.threshold_file = params.threshold_file;
    p.campaign_id = params.campaign_id;
    p.run_type = params.run_type;
    p.trigger_threshold_config_sha256 = params.trigger_threshold_config_sha256;
    p.threshold_epoch_id = params.threshold_epoch_id;
    p.threshold_convention = params.threshold_convention;
    p.chips_per_adm_list = params.chips_per_adm_list;
    p.adm_enable_mask = params.adm_enable_mask;
    p.detector_id = params.detector_id;
    p.site_id = params.site_id;
    p.device_id = params.device_id;
    const auto r = client_->Configure(p, lease_token);
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

  muon::instrument_core::DaqPortCommandResult Start(const std::string& lease_token) override {
    if (!client_) return {};
    const auto r = client_->Start(lease_token);
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

  muon::instrument_core::DaqPortCommandResult Stop(const std::string& lease_token) override {
    if (!client_) return {};
    const auto r = client_->Stop(lease_token);
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

  muon::instrument_core::DaqPortCommandResult Abort(const std::string& lease_token) override {
    if (!client_) return {};
    const auto r = client_->Abort(lease_token);
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

  muon::instrument_core::DaqPortCommandResult Reset(const std::string& lease_token) override {
    if (!client_) return {};
    const auto r = client_->Reset(lease_token);
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

  muon::instrument_core::DaqPortCommandResult ExecuteDaqDomainCommand(
      const muon::v1::DomainCommandRequest& req,
      const std::string& lease_token) override {
    if (!client_) return {};
    const auto r = client_->ExecuteDomainCommand(req, lease_token);
    if (r.status_code == 501) {
      return muon::instrument_core::IDaqPort::ExecuteDaqDomainCommand(req, lease_token);
    }
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

 private:
  muon::instrument::IDaqServiceClient* client_;
};

class SdkDqmPortAdapter final : public muon::instrument_core::IDqmPort {
 public:
  explicit SdkDqmPortAdapter(muon::instrument::IDqmServiceClient* client) : client_(client) {}

  muon::instrument_core::DqmPortStatus GetStatus() override {
    muon::instrument_core::DqmPortStatus out{};
    if (!client_) return out;
    const auto d = client_->GetStatus();
    out.ok = d.ok;
    out.error = d.error;
    out.health = d.health;
    out.regime_label = "quiet";
    out.muon_intrinsic_noise_level = d.muon_intrinsic_noise_level;
    out.regime_source = d.regime_source;
    out.frames = d.frames;
    out.valid_frames = d.valid_frames;
    out.triggers = d.triggers;
    out.crc_errors = d.crc_errors;
    out.dropped_chunks = d.dropped_chunks;
    out.trigger_rate_1s_hz = d.trigger_rate_1s_hz;
    out.trigger_rate_10s_hz = d.trigger_rate_10s_hz;
    out.coherent_burst_count = d.coherent_burst_count;
    out.live_qc_usability_status = d.live_qc_usability_status;
    return out;
  }

  bool ReloadConditions(std::string_view reason) override {
    if (!client_) return true;
    return client_->ReloadConditions(reason);
  }

 private:
  muon::instrument::IDqmServiceClient* client_;
};

class SdkHvPortAdapter final : public muon::instrument_core::IDomainPort {
 public:
  explicit SdkHvPortAdapter(muon::instrument::IHvDomainClient* hv) : hv_(hv) {}

  std::string domain_id() const override { return "hv"; }

  muon::instrument_core::DomainLeaseInfo ManageLease(muon::v1::LeaseAction action,
                                                     const std::string& holder,
                                                     std::uint32_t ttl_seconds,
                                                     const std::string& token,
                                                     const std::string&) override {
    if (!hv_) return {};
    return ToSdkCoreLease("hv", hv_->ManageLease(static_cast<int>(action), holder,
                                                 static_cast<double>(ttl_seconds), token));
  }

  muon::instrument_core::DomainPortCommandResult ExecuteDomainCommand(
      const muon::v1::DomainCommandRequest& req,
      const std::string& lease_token) override {
    if (!hv_) return {};
    const std::string actor = "muon_instrument_core";
    auto map_res = [](const muon::instrument::DomainCommandOutcomeDto& d) {
      muon::instrument_core::DomainPortCommandResult r{};
      r.ok = d.ok;
      r.locked_by_other = d.lease_locked;
      r.status_code = d.status_code;
      r.error_code = d.error_code;
      r.message = d.message;
      r.previous_state = d.previous_state;
      r.state = d.state;
      r.action_summary = d.action_summary;
      r.result_json = d.result_json;
      return r;
    };
    if (req.has_hv_set_channel()) {
      const auto& c = req.hv_set_channel();
      return map_res(hv_->SetChannel(c.channel_id(), c.has_enable(), c.enable(),
                                     c.has_setpoint_v(), c.setpoint_v(), lease_token,
                                     c.issued_by().empty() ? actor : c.issued_by()));
    }
    if (req.has_hv_ramp_all_off()) {
      const auto& c = req.hv_ramp_all_off();
      return map_res(hv_->RampAllOff(c.reason(), lease_token,
                                     c.issued_by().empty() ? actor : c.issued_by()));
    }
    if (req.has_hv_clear_trip()) {
      const auto& c = req.hv_clear_trip();
      return map_res(hv_->ClearTrip(c.channel_id(), c.reason(), lease_token,
                                    c.issued_by().empty() ? actor : c.issued_by()));
    }
    if (req.has_generic()) {
      return map_res(hv_->GenericCommand(req.generic().command(), req.generic().json_params(),
                                         lease_token, actor));
    }
    return {false, false, 400, "UNSUPPORTED_DOMAIN_COMMAND", "Unsupported HV DomainCommand", "",
            "", ""};
  }

  muon::instrument_core::DomainPortCommandResult SafetyPreempt(
      muon::v1::SafetyPreemptionVerb verb,
      const std::string&,
      const std::string& reason) override {
    if (!hv_) return {true, false, 200, "", "", "", "", ""};
    const bool abort = (verb == muon::v1::SAFETY_PREEMPTION_ABORT);
    const auto s = abort ? hv_->Abort(reason) : hv_->SafeStandby(reason);
    return {s.ok, s.status_code == 423, s.status_code != 0 ? s.status_code : (s.ok ? 200 : 409),
            "", s.error, "", "", ""};
  }

  muon::instrument_core::DomainPortCommandResult SetBypass(const muon::v1::SetBypassRequest& req,
                                                           const std::string&) override {
    if (!hv_) return {true, false, 200, "", "", "", "", ""};
    const std::uint32_t ttl = req.enable() ? req.ttl_seconds() : 0U;
    const auto s = hv_->SetMaintenanceBypass(ttl, req.reason());
    return {s.ok, s.status_code == 423, s.status_code != 0 ? s.status_code : (s.ok ? 200 : 409),
            "", s.error, "", "", ""};
  }

 private:
  muon::instrument::IHvDomainClient* hv_{nullptr};
};

}  // namespace

struct InstrumentRuntime::Impl {
  InstrumentRuntimeConfig cfg;
  std::uint64_t instance_seq{NextInstanceSeq()};
  std::shared_ptr<detail::RuntimeSessionBridge> session_bridge{
      std::make_shared<detail::RuntimeSessionBridge>()};

  std::string rpc_ep;
  std::string internal_domains_rpc_ep;
  std::string internal_daq_rpc_ep;
  std::string state_ep;
  std::string pipe_rpc_ep;
  std::string pipe_state_ep;
  std::string slab_ep;

  fs::path temp_work_dir;
  bool owns_temp_work_dir{false};
  fs::path resolved_config_dir;
  fs::path resolved_conditions_dir;

  mutable std::mutex err_mu;
  std::string last_err;

  std::unique_ptr<muon::backbone::BackboneContext> bb_ctx;
  std::unique_ptr<muon::backbone::ControlNodeHost> node_host;
  muon::backbone::ControlServer* shared_rpc_ep{nullptr};
  muon::backbone::ControlServer* domains_rpc_ep_ptr{nullptr};
  muon::backbone::ControlServer* daq_rpc_ep_ptr{nullptr};
  std::unique_ptr<muon::backbone::StatePublisher> state_pub;
  std::shared_ptr<muon::backbone::SlabPool> slab_store;
  std::shared_ptr<muon::backbone::DataPublisher> slab_pub;

  std::mutex proxy_mu;
  std::unique_ptr<muon::backbone::ControlClient> domains_proxy_client;
  std::unique_ptr<muon::backbone::ControlClient> daq_proxy_client;
  std::unique_ptr<muon::backbone::ControlClient> pipe_proxy_client;

  std::unique_ptr<muon::domains::IDomainServer> hv_server;
  std::unique_ptr<muon::daq::DaqDaemon> daq_daemon;
  std::unique_ptr<muon::config_service::StationConfigService> config_service;
  std::unique_ptr<muon::instrument::IInstrumentServer> inst_server;
  std::unique_ptr<muon::online_pipe::OnlinePipeApp> pipe_app;

  std::unique_ptr<muon::instrument::IDaqServiceClient> daq_client;
  std::unique_ptr<muon::instrument::IDqmServiceClient> dqm_client;
  std::unique_ptr<muon::instrument::IHvDomainClient> hv_client;
  std::shared_ptr<muon::instrument_core::IDaqPort> daq_port;
  std::unique_ptr<muon::instrument_core::InstrumentCore> core;

  std::unique_ptr<muon::backbone::StateSubscriber> overview_sub;
  mutable std::mutex cache_mu;
  std::map<std::string, std::string> cached_topic_bytes;

  muon::conditions::v3::PlanarChannelMap synth_cmap;
  bool has_synth_cmap{false};

  mutable std::mutex run_mu;
  std::string cached_daq_lease_token;
  std::atomic<bool> running{false};
  std::atomic<bool> stopping{false};
  std::atomic<std::uint64_t> frames_published{0ULL};
  std::atomic<std::uint64_t> bytes_published{0ULL};
  std::atomic<std::uint64_t> pedestal_runs{0ULL};
  std::array<std::uint16_t, 3> adm_frame_idx{{0U, 0U, 0U}};
  std::uint32_t next_trigger_id{1U};

  std::thread worker_thread;

  explicit Impl(InstrumentRuntimeConfig c) : cfg(std::move(c)) {
    if (cfg.station_id.empty()) {
      cfg.station_id = "lab-desktop-bench";
    }
    if (!cfg.replay_file_path.empty() && cfg.frame_source_mode == "synthetic_cosmic") {
      cfg.frame_source_mode = "file_replay";
    }
    const std::string base =
        "inproc://muon/sdk/" + std::to_string(instance_seq) + "/" + cfg.station_id;
    rpc_ep = base + "/rpc";
    internal_domains_rpc_ep = base + "/domains_rpc";
    internal_daq_rpc_ep = base + "/daq_rpc";
    state_ep = base + "/state";
    pipe_rpc_ep = base + "/pipe_rpc";
    pipe_state_ep = base + "/pipe_state";
    slab_ep = base + "/slab";
  }

  void RecordError(std::string msg, std::string* out_ptr = nullptr) {
    if (out_ptr != nullptr) {
      *out_ptr = msg;
    }
    std::lock_guard<std::mutex> lk(err_mu);
    last_err = std::move(msg);
  }

  bool IsDaqRunningNow() const noexcept {
    if (!daq_daemon || !running.load(std::memory_order_acquire)) {
      return false;
    }
    const auto st = daq_daemon->proto_status().state();
    return st == muon::v1::DAQ_STATE_RUNNING || st == muon::v1::DAQ_STATE_STARTING;
  }

  muon::v1::HvStatus QueryHvStatusBestEffort() const {
    muon::v1::HvStatus out;
    if (!cfg.enable_hv_controller || !running.load(std::memory_order_acquire)) {
      return out;
    }
    {
      std::lock_guard<std::mutex> lk(cache_mu);
      const auto it = cached_topic_bytes.find("state/domain/hv/status");
      if (it != cached_topic_bytes.end() && out.ParseFromString(it->second)) {
        return out;
      }
    }
    if (!bb_ctx) return out;
    muon::backbone::ControlClient cli(*bb_ctx, internal_domains_rpc_ep);
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(300);
    muon::v1::GetStatusRequest req;
    req.set_request_id("sdk-hv-status");
    const auto res =
        cli.call<muon::v1::GetStatusRequest, muon::v1::HvStatus>("hv", "GetStatus", req, ropts);
    cli.stop();
    if (res.status.ok) {
      out = res.reply;
    }
    return out;
  }

  double MaxHvAbsVolts(const muon::v1::HvStatus& hs) const {
    double vmax = 0.0;
    for (const auto& ch : hs.channels()) {
      vmax = std::max(vmax, std::abs(ch.voltage_v()));
      if (ch.state() == muon::v1::HV_STATE_ON || ch.state() == muon::v1::HV_STATE_RAMPING_UP) {
        vmax = std::max(vmax, std::abs(ch.setpoint_v()));
      }
    }
    return vmax;
  }

  muon::v1::DaqStatus BuildDaqStatusProto() const {
    if (daq_daemon) {
      return daq_daemon->proto_status();
    }
    muon::v1::DaqStatus ds;
    ds.mutable_identity()->set_domain("daq");
    ds.mutable_identity()->set_instance_id(cfg.station_id + "-daq");
    ds.mutable_identity()->set_target_id(cfg.station_id);
    ds.set_health(muon::v1::HEALTH_OK);
    ds.set_state(muon::v1::DAQ_STATE_OFFLINE);
    return ds;
  }

  std::string BuildOverviewProtoBytes() const {
    muon::v1::StationOverview ov;
    if (core) {
      *ov.mutable_instrument() = core->GetStatus();
    }
    muon::instrument::UpsertSnapshotDaq(ov, BuildDaqStatusProto());
    if (cfg.enable_hv_controller) {
      muon::instrument::UpsertSnapshotHv(ov, QueryHvStatusBestEffort());
    }
    if (hv_server) {
      for (auto& ds : *ov.mutable_snapshots()) {
        if (ds.instance_id() == "hv") {
          const std::string ct = hv_server->ReadCustomTelemetryJson();
          if (!ct.empty()) ds.set_custom_telemetry_json(ct);
        }
      }
    }
    std::string out;
    (void)ov.SerializeToString(&out);
    return out;
  }

  void FeedCoreObservation(std::uint64_t cycle) {
    if (!core || !running.load(std::memory_order_acquire)) return;
    muon::instrument_core::StationHealthObservation obs{};
    obs.observed_utc_ns = static_cast<std::int64_t>(NowUtcNs());
    obs.cycle = cycle;
    obs.dispatch_domain_safety = true;
    if (daq_daemon) {
      muon::v1::DomainSnapshot ds;
      ds.set_kind("daq");
      ds.set_instance_id("daq");
      ds.set_state_topic("state/daq/status");
      *ds.mutable_daq() = daq_daemon->proto_status();
      ds.set_health(ds.daq().health());
      obs.domain_snapshots.push_back(std::move(ds));
    }
    if (cfg.enable_hv_controller) {
      const auto hs = QueryHvStatusBestEffort();
      bool ramping = false;
      bool tripped = false;
      for (const auto& ch : hs.channels()) {
        ramping = ramping || ch.state() == muon::v1::HV_STATE_RAMPING_UP ||
                  ch.state() == muon::v1::HV_STATE_RAMPING_DOWN;
        tripped = tripped || ch.tripped() || ch.state() == muon::v1::HV_STATE_TRIPPED;
      }
      obs.hv_ramping = ramping;
      obs.hv_tripped = tripped;
    }
    if (pipe_app) {
      muon::v1::PipelineMetricsSnapshot pm;
      if (pipe_app->GetStatusSnapshot(pm)) {
        obs.trigger_rate_1s_hz = pm.event_rate_hz();
        obs.trigger_rate_10s_hz = pm.window_event_rate_hz();
      }
    }
    core->OnStationObservation(obs);
  }

  std::string AcquireOrReadCoreDaqLeaseToken() {
    if (core) {
      const std::string ctok = core->CurrentDomainLeaseToken("daq");
      if (!ctok.empty()) {
        std::lock_guard<std::mutex> lk(run_mu);
        cached_daq_lease_token = ctok;
        return ctok;
      }
    }
    std::lock_guard<std::mutex> lk(run_mu);
    if (daq_port) {
      const auto l = daq_port->AcquireLease("muon_instrument_core", 60U, cached_daq_lease_token);
      if (l.ok && !l.token.empty()) {
        cached_daq_lease_token = l.token;
      }
    }
    return cached_daq_lease_token;
  }

  bool InjectWireBytes(const void* data,
                       std::size_t size_bytes,
                       std::uint64_t ts_ns,
                       std::uint32_t frame_count_delta,
                       std::string* err_out = nullptr) {
    if (!daq_daemon || !running.load(std::memory_order_acquire)) {
      RecordError("InstrumentRuntime is not started", err_out);
      return false;
    }
    if (!daq_daemon->InjectExternalRawBytes(data, size_bytes, ts_ns)) {
      RecordError("DaqDaemon::InjectExternalRawBytes failed (SlabPool backpressure)", err_out);
      return false;
    }
    bytes_published.fetch_add(size_bytes, std::memory_order_relaxed);
    if (frame_count_delta > 0U) {
      frames_published.fetch_add(frame_count_delta, std::memory_order_relaxed);
    }
    return true;
  }

  std::vector<std::byte> GenerateOneSyntheticSixPlaneEvent(std::mt19937& rng, bool baseline_mode) {
    std::uint32_t trig_id = 0U;
    std::array<std::uint16_t, 3> fidx{};
    {
      std::lock_guard<std::mutex> lk(run_mu);
      trig_id = next_trigger_id++;
      for (std::size_t a = 0; a < 3U; ++a) {
        fidx[a] = adm_frame_idx[a]++;
      }
    }
    const std::uint32_t ts_ticks = trig_id * 2500U;
    const std::uint8_t wire_mode =
        baseline_mode ? muon::wire::fx3::kUsbModeBaseline : muon::wire::fx3::kUsbModeCosmic;

    std::uniform_real_distribution<double> u_pos(-120.0, 120.0);
    std::normal_distribution<double> slope_dist(0.0, 0.22);
    std::normal_distribution<double> ped_noise(0.0, 6.0);
    std::uniform_real_distribution<double> charge_dist(950.0, 2100.0);

    const double x0 = u_pos(rng);
    const double y0 = u_pos(rng);
    const double kx = std::clamp(slope_dist(rng), -0.75, 0.75);
    const double ky = std::clamp(slope_dist(rng), -0.75, 0.75);

    const double z_layers[3] = {150.0, 0.0, -147.0};
    const double pitch = cfg.strip_pitch_mm > 0.05 ? cfg.strip_pitch_mm : 1.6;
    const double half_area = 0.5 * (cfg.active_area_mm > 10.0 ? cfg.active_area_mm : 409.6);

    auto lookup_hw = [&](int layer, char axis, int strip, std::uint8_t& chip_out,
                         std::uint8_t& wire_ch_out) -> bool {
      const int clamped_strip = std::clamp(strip, 0, 255);
      if (has_synth_cmap) {
        const std::string want_view(1U, axis);
        for (const auto& e : synth_cmap.entries) {
          if (e.connected && e.adm == static_cast<std::uint8_t>(layer) && e.view == want_view &&
              e.channel_idx == clamped_strip) {
            chip_out = e.chip;
            wire_ch_out = static_cast<std::uint8_t>(e.ch + 1U);
            return true;
          }
        }
      }
      chip_out = static_cast<std::uint8_t>((axis == 'X' ? 3 : 0) + (clamped_strip / 128));
      wire_ch_out = static_cast<std::uint8_t>((clamped_strip % 128) + 1);
      return true;
    };

    std::vector<std::byte> batch_bytes;
    batch_bytes.reserve(512U);
    for (int lyr = 0; lyr < 3; ++lyr) {
      std::vector<HitSpec> hits;
      if (baseline_mode) {
        const std::array<std::uint8_t, 4> active_chips{{0U, 1U, 3U, 4U}};
        for (const std::uint8_t chip : active_chips) {
          for (int k = 0; k < 4; ++k) {
            const auto ch = static_cast<std::uint8_t>(1 + ((trig_id * 7 + k * 29) % 128));
            const int adc = std::clamp(
                static_cast<int>(muon::wire::fx3::kPedestalCenter) +
                    static_cast<int>(std::llround(ped_noise(rng))),
                1000, 32000);
            hits.push_back(HitSpec{chip, ch, static_cast<std::uint32_t>(adc)});
          }
        }
      } else {
        const double x_mm = x0 + kx * z_layers[lyr];
        const double y_mm = y0 + ky * z_layers[lyr];
        const int sx_center =
            std::clamp(static_cast<int>(std::llround((x_mm + half_area) / pitch)), 2, 253);
        const int sy_center =
            std::clamp(static_cast<int>(std::llround((y_mm + half_area) / pitch)), 2, 253);
        const double peak_q = charge_dist(rng);

        for (int ds = -1; ds <= 1; ++ds) {
          const double w = (ds == 0) ? 1.0 : 0.42;
          const int pulse = static_cast<int>(std::llround(peak_q * w + ped_noise(rng)));
          const auto adc_raw = static_cast<std::uint32_t>(
              std::clamp(static_cast<int>(muon::wire::fx3::kPedestalCenter) - pulse, 512, 16300));
          std::uint8_t cx = 0, chx = 1;
          if (lookup_hw(lyr, 'X', sx_center + ds, cx, chx)) {
            hits.push_back(HitSpec{cx, chx, adc_raw});
          }
          std::uint8_t cy = 2, chy = 1;
          if (lookup_hw(lyr, 'Y', sy_center + ds, cy, chy)) {
            hits.push_back(HitSpec{cy, chy, adc_raw});
          }
        }
      }

      auto adm_frame = EncodeSyntheticAdmUsbFrame(
          static_cast<std::uint8_t>(lyr), wire_mode, fidx[static_cast<std::size_t>(lyr)], trig_id,
          trig_id, ts_ticks, hits);
      batch_bytes.insert(batch_bytes.end(), adm_frame.begin(), adm_frame.end());
    }
    return batch_bytes;
  }

  void BackgroundLoop() {
    std::mt19937 rng(0x4D554F4EU ^ static_cast<std::uint32_t>(instance_seq));
    std::vector<std::byte> file_cache;
    std::size_t file_offset = 0U;
    bool file_loaded = false;
    std::uint64_t obs_cycle = 1ULL;

    auto last_domain_tick = std::chrono::steady_clock::now();
    while (!stopping.load(std::memory_order_acquire)) {
      const auto now = std::chrono::steady_clock::now();
      if (std::chrono::duration_cast<std::chrono::milliseconds>(now - last_domain_tick).count() >=
          80) {
        if (hv_server) {
          (void)hv_server->TickOnce(0.08);
        }
        FeedCoreObservation(obs_cycle++);
        if (inst_server) {
          inst_server->PublishCurrentState();
        }
        last_domain_tick = now;
      }

      if (!IsDaqRunningNow() || cfg.frame_source_mode == "external_push" ||
          cfg.frame_source_mode == "fx3_usb") {
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
        continue;
      }

      const bool is_baseline =
          daq_daemon && daq_daemon->proto_status().mode() == muon::v1::DAQ_MODE_BASELINE;

      if (cfg.frame_source_mode == "file_replay" && !cfg.replay_file_path.empty()) {
        if (!file_loaded) {
          file_loaded = true;
          const fs::path rpath(cfg.replay_file_path);
          if (rpath.extension() == ".mcap") {
            muon::io::McapChunkSource msrc(rpath.string());
            if (msrc.Open()) {
              muon::preprocess::RawStreamChunk chunk;
              while (msrc.Read(chunk, 50) == muon::preprocess::RawReadStatus::kOk) {
                const auto* b = reinterpret_cast<const std::byte*>(chunk.bytes.data());
                file_cache.insert(file_cache.end(), b, b + chunk.bytes.size());
              }
              msrc.Close();
            }
          } else {
            std::ifstream ifs(rpath, std::ios::binary | std::ios::ate);
            if (ifs) {
              const auto sz = static_cast<std::size_t>(ifs.tellg());
              file_cache.resize(sz);
              ifs.seekg(0, std::ios::beg);
              if (sz > 0U) {
                ifs.read(reinterpret_cast<char*>(file_cache.data()),
                         static_cast<std::streamsize>(sz));
              }
            }
          }
        }
        if (!file_cache.empty()) {
          const std::size_t step = std::min<std::size_t>(16384U, file_cache.size() - file_offset);
          if (step > 0U) {
            (void)InjectWireBytes(file_cache.data() + file_offset, step, NowMonoNs(), 8U);
            file_offset += step;
          }
          if (file_offset >= file_cache.size()) {
            if (cfg.replay_loop) {
              file_offset = 0U;
            }
          }
          const int sleep_ms = std::clamp(
              static_cast<int>(std::round(25.0 / std::max(0.1, cfg.replay_speedup))), 2, 100);
          std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
          continue;
        }
      }

      const double rate_hz = std::clamp(cfg.synthetic_rate_hz, 1.0, 2000.0);
      const int events_per_tick = (rate_hz >= 50.0) ? 4 : 2;
      std::vector<std::byte> burst;
      for (int i = 0; i < events_per_tick; ++i) {
        auto ev = GenerateOneSyntheticSixPlaneEvent(rng, is_baseline);
        burst.insert(burst.end(), ev.begin(), ev.end());
      }
      (void)InjectWireBytes(burst.data(), burst.size(), NowMonoNs(),
                            static_cast<std::uint32_t>(events_per_tick * 3));
      const int delay_ms = std::clamp(
          static_cast<int>(std::round((1000.0 * events_per_tick) / rate_hz)), 4, 200);
      std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
    }
  }
};

InstrumentRuntime::InstrumentRuntime(InstrumentRuntimeConfig config)
    : impl_(std::make_unique<Impl>(std::move(config))) {}

InstrumentRuntime::~InstrumentRuntime() { Stop(); }

bool InstrumentRuntime::Start() {
  std::string ignored;
  return Start(ignored);
}

bool InstrumentRuntime::Start(std::string& error_out) {
  if (impl_->running.load(std::memory_order_acquire)) {
    return true;
  }
  impl_->stopping.store(false, std::memory_order_release);

  try {
    // 1. Prepare workspace / config / v3 conditions SQLite store.
    if (impl_->cfg.config_dir.empty()) {
      impl_->temp_work_dir =
          fs::path("/tmp") /
          ("muon_sdk_rt_" + std::to_string(::getpid()) + "_" + std::to_string(impl_->instance_seq));
      fs::create_directories(impl_->temp_work_dir);
      impl_->owns_temp_work_dir = true;
      impl_->resolved_config_dir = impl_->temp_work_dir / "config";
    } else {
      impl_->resolved_config_dir = fs::path(impl_->cfg.config_dir);
      impl_->temp_work_dir = impl_->resolved_config_dir / ".sdk_work";
    }
    fs::create_directories(impl_->resolved_config_dir);
    fs::create_directories(impl_->temp_work_dir);

    if (!impl_->cfg.conditions_dir.empty()) {
      impl_->resolved_conditions_dir = fs::path(impl_->cfg.conditions_dir);
    } else {
      impl_->resolved_conditions_dir = impl_->resolved_config_dir / "conditions";
    }
    const fs::path pkg_dir = impl_->temp_work_dir / "pkg_shentie";
    if (!EnsureStandaloneSdkConditionsStore(pkg_dir, impl_->resolved_conditions_dir,
                                            impl_->cfg.station_id, impl_->cfg.plane_z_mm,
                                            impl_->cfg.active_area_mm, impl_->cfg.strip_pitch_mm,
                                            error_out)) {
      impl_->RecordError(error_out);
      return false;
    }

    {
      namespace v3 = muon::conditions::v3;
      v3::RegisterBuiltinConditionTypes();
      std::string cm_err;
      std::unique_ptr<v3::SqliteConditionsStoreV3> ro_store;
      std::optional<v3::EffectiveWindow> win;
      v3::ConditionDocument doc;
      if (v3::SqliteConditionsStoreV3::OpenReadOnly(
              (impl_->resolved_conditions_dir / "conditions.db").string(), ro_store, cm_err, true) &&
          ro_store->Resolve(v3::PlanarChannelMap::kTypeId, v3::kTimelineOnline, false,
                            v3::kOpenEndedValidToNs - 1, win, cm_err) &&
          win.has_value() &&
          ro_store->LoadDocument(win->payload_sha256, win->calibration_json, doc, cm_err)) {
        if (const auto codec = v3::ConditionTypeRegistry::Instance().FindCodec(
                v3::PlanarChannelMap::kTypeId)) {
          v3::CompiledPayloadPtr compiled;
          if (codec->Compile(doc, compiled, cm_err) && compiled) {
            impl_->synth_cmap = *std::static_pointer_cast<const v3::PlanarChannelMap>(compiled);
            impl_->has_synth_cmap = true;
          }
        }
      }
    }

    const fs::path topo_file = impl_->resolved_config_dir / "station_topology.toml";
    if (!fs::exists(topo_file)) {
      std::ofstream ofs(topo_file, std::ios::trunc);
      ofs << "schema_version = 1\n"
          << "machine_id = \"" << impl_->cfg.station_id << "\"\n"
          << "[domains.daq]\n"
          << "presence = \"required\"\n"
          << "rpc_endpoint = \"" << impl_->rpc_ep << "\"\n"
          << "[domains.dqm]\n"
          << "presence = \"required\"\n"
          << "rpc_endpoint = \"" << impl_->pipe_rpc_ep << "\"\n"
          << "state_endpoint = \"" << impl_->pipe_state_ep << "\"\n"
          << "[domains.hv]\n"
          << "presence = \"" << (impl_->cfg.enable_hv_controller ? "optional" : "disabled")
          << "\"\n"
          << "rpc_endpoint = \"" << impl_->rpc_ep << "\"\n";
    }
    const fs::path ext_file = impl_->resolved_config_dir / "station.extrinsics.cond.toml";
    if (!fs::exists(ext_file)) {
      std::ofstream ofs(ext_file, std::ios::trunc);
      ofs << "format = \"muon.condition.v1\"\n"
          << "condition_type = \"station.extrinsics\"\n"
          << "schema_id = \"station.extrinsics.v1\"\n"
          << "[meta]\nauthor = \"instrument_sdk\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
          << "pedigree = \"COMMISSIONED\"\n"
          << "[params]\nparent_frame_id = \"site_metric\"\nchild_frame_id = \"detector_local\"\n"
          << "site_origin_id = \"lab-bench\"\nposition_source = \"static_survey\"\n"
          << "t_m = [0.0, 0.0, 0.0]\nq_xyzw = [0.0, 0.0, 0.0, 1.0]\n"
          << "[params.site_origin_wgs84]\nlat_deg = 22.543096\nlon_deg = 114.057865\nheight_m = 20.0\n";
    }

    // 2. Single zero-port `inproc://` BackboneContext (`io_threads = 0`).
    impl_->bb_ctx = std::make_unique<muon::backbone::BackboneContext>(0);
    impl_->node_host = std::make_unique<muon::backbone::ControlNodeHost>(*impl_->bb_ctx);
    impl_->shared_rpc_ep = &impl_->node_host->add_endpoint("sdk_station", impl_->rpc_ep);
    impl_->domains_rpc_ep_ptr =
        &impl_->node_host->add_endpoint("sdk_domains", impl_->internal_domains_rpc_ep);
    impl_->daq_rpc_ep_ptr =
        &impl_->node_host->add_endpoint("sdk_daq", impl_->internal_daq_rpc_ep);
    impl_->state_pub =
        std::make_unique<muon::backbone::StatePublisher>(*impl_->bb_ctx, impl_->state_ep);
    impl_->slab_store = std::make_shared<muon::backbone::SlabPool>(128U, 65536U);
    impl_->slab_pub = std::make_shared<muon::backbone::DataPublisher>(
        *impl_->bb_ctx, *impl_->slab_store, impl_->slab_ep);

    // 3. Optional HvController on internal `inproc://` endpoint with core-held lease enforcement.
    if (impl_->cfg.enable_hv_controller) {
      muon::domains::DomainServerConfig dcfg{};
      dcfg.domain_instance = "hv";
      dcfg.target_id = impl_->cfg.station_id;
      dcfg.shared_context = impl_->bb_ctx.get();
      dcfg.shared_rpc_endpoint = impl_->domains_rpc_ep_ptr;
      dcfg.shared_state_pub = impl_->state_pub.get();
      dcfg.rpc_endpoint = impl_->internal_domains_rpc_ep;
      dcfg.state_endpoint = impl_->state_ep;
      dcfg.enable_background_loop = false;
      dcfg.require_lease_for_commands = true;

      muon::domains::DomainAdaptersBinding adapters{};
      if (!impl_->cfg.hv_bus_uri.empty()) {
        std::shared_ptr<muon::hal::IModbusClient> cli =
            muon::hal::MakeModbusClient(impl_->cfg.hv_bus_uri, 250);
        adapters.hv_modbus = std::make_shared<muon::domains::Gen1HvModbusAdapter>(
            std::move(cli), impl_->cfg.hv_unit_id);
      }
      impl_->hv_server = muon::domains::MakeBackboneDomainServer(dcfg, std::move(adapters));
      if (!impl_->hv_server || !impl_->hv_server->Start(error_out)) {
        impl_->RecordError(error_out);
        Stop();
        return false;
      }
    }

    // 4. Real embedded `muon::daq::DaqDaemon` (`Muon::DaqCore`, 0 libusb unless `fx3_usb` requested).
    {
      const bool want_fx3_usb = (impl_->cfg.frame_source_mode == "fx3_usb");
      if (want_fx3_usb &&
          !muon::daq::BoardVariantRegistry::Instance().HasVariant("fx3_adas1128")) {
        error_out =
            "frame_source_mode='fx3_usb' requires Muon::InstrumentSdk::Fx3 (libmuon_daq_fx3.so)";
        impl_->RecordError(error_out);
        Stop();
        return false;
      }
      muon::daq::DaqDaemonConfig daq_cfg{};
      daq_cfg.mode = want_fx3_usb ? muon::daq::DaqBoardMode::kFx3 : muon::daq::DaqBoardMode::kMock;
      daq_cfg.board_variant = want_fx3_usb ? "fx3_adas1128" : "mock_fx3";
      daq_cfg.backbone.shared_context = impl_->bb_ctx.get();
      daq_cfg.backbone.shared_rpc_endpoint = impl_->daq_rpc_ep_ptr;
      daq_cfg.backbone.shared_state_pub = impl_->state_pub.get();
      daq_cfg.backbone.shared_slab_store = impl_->slab_store;
      daq_cfg.backbone.shared_slab_pub = impl_->slab_pub;
      daq_cfg.backbone.rpc_endpoint = impl_->internal_daq_rpc_ep;
      daq_cfg.backbone.state_endpoint = impl_->state_ep;
      daq_cfg.backbone.slab_endpoint = impl_->slab_ep;
      daq_cfg.backbone.instance_id = "daq";
      daq_cfg.backbone.target_id = impl_->cfg.station_id;
      daq_cfg.backbone.rpc_worker_threads = 1U;
      daq_cfg.backbone.telemetry_publish_ms =
          std::max<std::uint32_t>(50U, impl_->cfg.telemetry_period_ms);
      daq_cfg.output_dir = impl_->cfg.daq_output_dir;
      daq_cfg.storage_profile = impl_->cfg.daq_output_dir.empty() ? "disabled" : "emmc_only";
      daq_cfg.device_id = impl_->cfg.station_id;
      daq_cfg.require_lease_for_commands = true;
      impl_->daq_daemon = std::make_unique<muon::daq::DaqDaemon>(std::move(daq_cfg));
    }

    // 5. StationConfigService on shared `inproc://` endpoint with live run/HV safety lock.
    muon::config_service::StationConfigServiceOptions cs_opts{};
    cs_opts.config_dir = impl_->resolved_config_dir.string();
    cs_opts.conditions_dir = impl_->resolved_conditions_dir.string();
    cs_opts.default_station_id = impl_->cfg.station_id;
    cs_opts.safety_lock_callback = [this]() {
      muon::v1::ConfigSafetyLock lk;
      const bool daq_on =
          impl_->IsDaqRunningNow() ||
          (impl_->core && impl_->core->GetStatus().lifecycle() != muon::v1::LIFECYCLE_STATE_IDLE);
      const auto hs = impl_->QueryHvStatusBestEffort();
      const double vmax = impl_->MaxHvAbsVolts(hs);
      lk.set_daq_active(daq_on);
      lk.set_max_hv_abs_v(vmax);
      lk.set_hv_active(vmax > 50.0);
      lk.set_locked(daq_on || vmax > 50.0);
      if (lk.locked()) {
        lk.set_reason(daq_on ? "Acquisition run is active"
                             : "HV energized above 50 V safety threshold");
      } else {
        lk.set_reason("idle");
      }
      return lk;
    };
    cs_opts.profile_published_callback = [this](const muon::v1::ApprovedProfileEntry& entry) {
      if (!impl_->core) return;
      std::string sync_err;
      if (entry.kind() == "recipe") {
        muon::instrument_core::RecipeDefinition parsed{};
        muon::v1::ValidateRecipeResponse vrep;
        if (muon::instrument_core::ValidateRecipeToml(
                entry.content_toml(), muon::v1::PRODUCT_PROFILE_UNSPECIFIED, &parsed, vrep)) {
          if (parsed.recipe_id.empty()) parsed.recipe_id = entry.profile_id();
          (void)impl_->core->RegisterOrUpdateRecipe(parsed, sync_err);
        }
      } else if (entry.kind() == "deployment_profile") {
        muon::instrument_core::DeploymentProfileDefinition dp{};
        std::vector<muon::component::Diagnostic> diags;
        if (muon::instrument_core::ValidateDeploymentProfileToml(entry.content_toml(), dp, diags)) {
          if (dp.profile_id.empty()) dp.profile_id = entry.profile_id();
          (void)impl_->core->RegisterOrUpdateDeploymentProfile(dp, sync_err);
        }
      }
    };
    cs_opts.profile_applied_callback =
        [this](const std::string& dep_prof, const std::string& rec_id, const std::string& author) {
          if (!impl_->core) return;
          std::string perr;
          (void)impl_->core->SetDeploymentProfile(dep_prof, rec_id, author, perr);
        };
    impl_->config_service =
        std::make_unique<muon::config_service::StationConfigService>(std::move(cs_opts));
    muon::config_service::RegisterConfigServiceRpcHandlers(*impl_->shared_rpc_ep,
                                                           *impl_->config_service);

    // 6. Real `BackboneInstrumentServer` exposing all 20 `InstrumentControlService` RPCs!
    muon::instrument::InstrumentServerConfig isrv_cfg{};
    isrv_cfg.rpc_endpoint = impl_->rpc_ep;
    isrv_cfg.state_endpoint = impl_->state_ep;
    isrv_cfg.instance_id = impl_->cfg.station_id;
    isrv_cfg.shared_context = impl_->bb_ctx.get();
    isrv_cfg.shared_rpc_endpoint = impl_->shared_rpc_ep;
    isrv_cfg.shared_state_pub = impl_->state_pub.get();

    muon::instrument::InstrumentServerCallbacks icb{};
    icb.fill_overview_proto_bytes = [this]() { return impl_->BuildOverviewProtoBytes(); };
    impl_->inst_server =
        muon::instrument::MakeBackboneInstrumentServer(isrv_cfg, std::move(icb));
    if (!impl_->inst_server->Start(error_out)) {
      impl_->RecordError(error_out);
      Stop();
      return false;
    }

    // Fallback proxy on `shared_rpc_ep` forwarding domain/DAQ status & leased calls safely.
    impl_->shared_rpc_ep->set_fallback_handler(
        [this](const muon::backbone::ControlContext& rctx,
               const std::string& req_bytes) -> muon::backbone::RawControlResponse {
          const bool is_daq =
              (rctx.service == "daq" || rctx.service == "muon.v1.DaqService" ||
               rctx.service.rfind("daq/", 0U) == 0U);
          const bool is_pipe =
              (rctx.service == "pipeline" || rctx.service == "muon.v1.PipelineService" ||
               rctx.service.rfind("pipeline/", 0U) == 0U);
          muon::backbone::ControlClient* proxy = nullptr;
          {
            std::lock_guard<std::mutex> plk(impl_->proxy_mu);
            proxy = is_daq ? impl_->daq_proxy_client.get()
                           : (is_pipe ? impl_->pipe_proxy_client.get()
                                      : impl_->domains_proxy_client.get());
          }
          if (proxy == nullptr) {
            return {muon::backbone::ControlStatus::Error(503, "UNAVAILABLE", "SDK internal proxy not ready"),
                    {}};
          }
          muon::backbone::ControlCallOptions opts{};
          opts.timeout = std::chrono::milliseconds(3000);
          opts.request_id = rctx.request_id;
          opts.lease_token = rctx.lease_token;
          opts.caller = rctx.caller;
          opts.principal = rctx.principal;
          opts.role = rctx.role;
          opts.auth_source = rctx.auth_source;
          opts.peer_uid = rctx.peer_uid;
          opts.peer_gid = rctx.peer_gid;
          auto is_internal = [](std::string_view v) noexcept {
            return v == "service" || v == "ROLE_KIND_SERVICE" || v == "muon_instrument_core" ||
                   v == "instrument_core" || v == "coordinator";
          };
          if (is_internal(opts.role)) opts.role.clear();
          if (is_internal(opts.caller)) opts.caller.clear();
          if (is_internal(opts.principal)) opts.principal.clear();
          return proxy->call_raw(rctx.service, rctx.method, req_bytes, opts);
        });

    // 7. Bind ALL `inproc://` publishers & RPC servers BEFORE starting clients/subscribers!
    impl_->state_pub->start();
    impl_->slab_pub->start();
    impl_->node_host->start_all();
    if (!impl_->daq_daemon->Start()) {
      error_out = "Embedded DaqDaemon::Start failed";
      impl_->RecordError(error_out);
      Stop();
      return false;
    }

    // 8. Start OnlinePipeApp (`MuonCore`) on the shared `inproc://` BackboneContext.
    muon::online_pipe::OnlinePipeConfig pcfg{};
    pcfg.shared_context = impl_->bb_ctx.get();
    pcfg.conditions_db_dir = impl_->resolved_conditions_dir.string();
    pcfg.detector = impl_->cfg.detector_model;
    if (!impl_->cfg.topology_toml.empty()) {
      pcfg.topology_toml = impl_->cfg.topology_toml;
    } else if (!impl_->cfg.pipeline_config_path.empty()) {
      pcfg.config_path = impl_->cfg.pipeline_config_path;
    } else {
      pcfg.topology_toml = MakeDefaultSdkPipelineTopologyToml(
          (impl_->resolved_conditions_dir / "conditions.db").string());
    }
    pcfg.slab_endpoint = impl_->slab_ep;
    pcfg.state_pub_endpoint = impl_->pipe_state_ep;
    pcfg.rpc_endpoint = impl_->pipe_rpc_ep;
    pcfg.daq_state_endpoint = impl_->state_ep;
    pcfg.workers = std::max<std::uint32_t>(1U, impl_->cfg.pipeline_workers);
    pcfg.telemetry_period_ms = std::max<std::uint32_t>(50U, impl_->cfg.telemetry_period_ms);
    pcfg.quiet = true;

    impl_->pipe_app = std::make_unique<muon::online_pipe::OnlinePipeApp>(std::move(pcfg));
    if (!impl_->pipe_app->Start(error_out)) {
      impl_->RecordError(error_out);
      Stop();
      return false;
    }

    {
      std::lock_guard<std::mutex> plk(impl_->proxy_mu);
      impl_->daq_proxy_client =
          std::make_unique<muon::backbone::ControlClient>(*impl_->bb_ctx, impl_->internal_daq_rpc_ep);
      impl_->domains_proxy_client =
          std::make_unique<muon::backbone::ControlClient>(*impl_->bb_ctx, impl_->internal_domains_rpc_ep);
      impl_->pipe_proxy_client =
          std::make_unique<muon::backbone::ControlClient>(*impl_->bb_ctx, impl_->pipe_rpc_ep);
    }

    impl_->overview_sub =
        std::make_unique<muon::backbone::StateSubscriber>(*impl_->bb_ctx, impl_->state_ep);
    impl_->overview_sub->subscribe("state/domain/");
    impl_->overview_sub->subscribe("state/daq/");
    impl_->overview_sub->set_handler([this](std::string_view topic, std::string_view payload) {
      std::lock_guard<std::mutex> lk(impl_->cache_mu);
      impl_->cached_topic_bytes[std::string(topic)] = std::string(payload);
    });
    impl_->overview_sub->start();

    if (impl_->hv_server) {
      (void)impl_->hv_server->TickOnce(0.05);
    }
    impl_->daq_daemon->SyncTelemetryNow();

    // 9. Start real `Muon::InstrumentCore` (`lab` or `daq_only` deployment profile).
    impl_->daq_client = muon::instrument::MakeBackboneDaqServiceClient(
        *impl_->bb_ctx, impl_->internal_daq_rpc_ep, 3000, impl_->state_ep);
    impl_->dqm_client = muon::instrument::MakeBackboneDqmServiceClient(
        *impl_->bb_ctx, impl_->pipe_rpc_ep, 1000, impl_->pipe_state_ep);
    if (impl_->cfg.enable_hv_controller) {
      impl_->hv_client = muon::instrument::MakeBackboneHvDomainClient(
          *impl_->bb_ctx, impl_->internal_domains_rpc_ep, 1000, "hv");
    }

    muon::instrument_core::InstrumentCoreOptions copts{};
    copts.identity.instance_id = impl_->cfg.station_id;
    copts.identity.station_id = impl_->cfg.station_id;
    copts.identity.campaign_id = impl_->cfg.station_id;
    copts.work_dir = (impl_->temp_work_dir / "instrument_core").string();
    copts.conditions_db_dir = impl_->resolved_conditions_dir.string();
    copts.daq_output_dir = impl_->cfg.daq_output_dir;
    copts.active_deployment_profile =
        !impl_->cfg.deployment_profile.empty()
            ? impl_->cfg.deployment_profile
            : (impl_->cfg.enable_hv_controller ? std::string("lab") : std::string("daq_only"));
    copts.default_recipe_id = "cosmic_run";
    copts.startup_baseline_override = true;
    copts.startup_baseline_value = false;
    copts.require_lease_for_domains = true;
    copts.poll_interval_ms = 100U;
    copts.baseline_poll_step_ms = 50U;
    copts.canary_poll_step_ms = 50U;
    copts.device_id = impl_->cfg.station_id;

    muon::instrument_core::InstrumentCorePorts cports{};
    impl_->daq_port = std::make_shared<SdkDaqPortAdapter>(impl_->daq_client.get());
    cports.daq = impl_->daq_port;
    cports.dqm = std::make_shared<SdkDqmPortAdapter>(impl_->dqm_client.get());
    if (impl_->hv_client) {
      cports.hv = std::make_shared<SdkHvPortAdapter>(impl_->hv_client.get());
    }
    cports.external_components_provider = []() {
      std::vector<muon::v1::ComponentDescriptor> out;
      const auto& creg = muon::pipeline::StageRegistry::Instance().component_registry();
      for (const auto& m : creg.ListMetadata()) {
        out.push_back(muon::instrument_core::ToProtoComponentDescriptor(m, "pipeline_stage"));
      }
      for (const auto& m : muon::domains::DomainBackendRegistry::Global().ListMetadata()) {
        out.push_back(muon::instrument_core::ToProtoComponentDescriptor(m, "domain_backend"));
      }
      return out;
    };
    cports.domain_capabilities_provider = [this]() {
      std::map<std::string, muon::v1::DomainBackendCapabilities> out;
      if (impl_->hv_server) {
        out.emplace("hv", impl_->hv_server->DescribeBackendCapabilities());
      }
      return out;
    };

    impl_->core =
        std::make_unique<muon::instrument_core::InstrumentCore>(std::move(copts), std::move(cports));
    if (!impl_->core->Start(error_out)) {
      impl_->RecordError(error_out);
      Stop();
      return false;
    }

    impl_->running.store(true, std::memory_order_release);
    impl_->FeedCoreObservation(0ULL);
    impl_->inst_server->AttachCore(impl_->core.get());
    impl_->inst_server->PublishCurrentState();

    if (impl_->session_bridge) {
      std::lock_guard<std::mutex> blk(impl_->session_bridge->mu);
      impl_->session_bridge->runtime = this;
      impl_->session_bridge->bb_ctx = impl_->bb_ctx.get();
      impl_->session_bridge->rpc_ep = impl_->rpc_ep;
      impl_->session_bridge->pipe_rpc_ep = impl_->pipe_rpc_ep;
      impl_->session_bridge->state_ep = impl_->state_ep;
      impl_->session_bridge->pipe_state_ep = impl_->pipe_state_ep;
    }
    impl_->worker_thread = std::thread([this]() { impl_->BackgroundLoop(); });
    return true;
  } catch (const std::exception& ex) {
    error_out = ex.what();
    impl_->RecordError(error_out);
    Stop();
    return false;
  }
}

void InstrumentRuntime::Stop() noexcept {
  impl_->stopping.store(true, std::memory_order_release);
  impl_->running.store(false, std::memory_order_release);

  if (impl_->session_bridge) {
    std::vector<std::shared_ptr<detail::IAttachedInprocSession>> active_sessions;
    {
      std::lock_guard<std::mutex> blk(impl_->session_bridge->mu);
      impl_->session_bridge->runtime = nullptr;
      impl_->session_bridge->bb_ctx = nullptr;
      auto& vec = impl_->session_bridge->sessions;
      vec.erase(std::remove_if(vec.begin(), vec.end(),
                               [&](const std::weak_ptr<detail::IAttachedInprocSession>& wp) {
                                 if (auto sp = wp.lock()) {
                                   active_sessions.push_back(std::move(sp));
                                   return false;
                                 }
                                 return true;
                               }),
                vec.end());
    }
    for (auto& s : active_sessions) {
      s->OnRuntimeStopping();
    }
  }

  if (impl_->worker_thread.joinable()) {
    impl_->worker_thread.join();
  }
  if (impl_->overview_sub) {
    impl_->overview_sub->stop();
    impl_->overview_sub.reset();
  }
  if (impl_->shared_rpc_ep) {
    impl_->shared_rpc_ep->set_fallback_handler(nullptr);
    impl_->shared_rpc_ep->stop();
  }
  if (impl_->inst_server) {
    impl_->inst_server->AttachCore(nullptr);
  }
  if (impl_->core) {
    impl_->core->Shutdown();
    impl_->core.reset();
  }
  impl_->daq_port.reset();
  impl_->hv_client.reset();
  impl_->dqm_client.reset();
  impl_->daq_client.reset();
  {
    std::lock_guard<std::mutex> plk(impl_->proxy_mu);
    if (impl_->pipe_proxy_client) {
      impl_->pipe_proxy_client->stop();
      impl_->pipe_proxy_client.reset();
    }
    if (impl_->daq_proxy_client) {
      impl_->daq_proxy_client->stop();
      impl_->daq_proxy_client.reset();
    }
    if (impl_->domains_proxy_client) {
      impl_->domains_proxy_client->stop();
      impl_->domains_proxy_client.reset();
    }
  }
  if (impl_->pipe_app) {
    impl_->pipe_app->Stop();
    impl_->pipe_app.reset();
  }
  if (impl_->daq_daemon) {
    impl_->daq_daemon->Stop();
    impl_->daq_daemon.reset();
  }
  if (impl_->node_host) {
    impl_->node_host->stop_all();
    impl_->node_host.reset();
  }
  impl_->shared_rpc_ep = nullptr;
  impl_->domains_rpc_ep_ptr = nullptr;
  impl_->daq_rpc_ep_ptr = nullptr;
  if (impl_->inst_server) {
    impl_->inst_server->Stop();
    impl_->inst_server.reset();
  }
  if (impl_->hv_server) {
    impl_->hv_server->Stop();
    impl_->hv_server.reset();
  }
  impl_->config_service.reset();
  if (impl_->slab_pub) {
    impl_->slab_pub->stop();
    impl_->slab_pub.reset();
  }
  impl_->slab_store.reset();
  if (impl_->state_pub) {
    impl_->state_pub->stop();
    impl_->state_pub.reset();
  }
  if (impl_->bb_ctx) {
    impl_->bb_ctx->shutdown();
    impl_->bb_ctx.reset();
  }
  {
    std::lock_guard<std::mutex> lk(impl_->run_mu);
    impl_->cached_daq_lease_token.clear();
  }
  if (impl_->owns_temp_work_dir && !impl_->temp_work_dir.empty()) {
    std::error_code ec;
    fs::remove_all(impl_->temp_work_dir, ec);
    impl_->owns_temp_work_dir = false;
  }
}

bool InstrumentRuntime::is_running() const noexcept {
  return impl_->running.load(std::memory_order_acquire);
}

bool InstrumentRuntime::is_run_active() const noexcept {
  if (!is_running()) return false;
  if (impl_->IsDaqRunningNow()) return true;
  return impl_->core && impl_->core->has_active_core_recipe();
}

const InstrumentRuntimeConfig& InstrumentRuntime::config() const noexcept { return impl_->cfg; }

std::string InstrumentRuntime::last_error() const {
  std::lock_guard<std::mutex> lk(impl_->err_mu);
  return impl_->last_err;
}

bool InstrumentRuntime::StartRun(std::string_view run_id,
                                 std::string_view mode,
                                 std::string* error_out) {
  if (!is_running() || !impl_->daq_daemon || !impl_->bb_ctx) {
    impl_->RecordError("Cannot StartRun: InstrumentRuntime is not started", error_out);
    return false;
  }
  const std::string eff_mode =
      (mode == "baseline" || mode == "pedestal") ? "baseline" : "cosmic";
  const std::string eff_run_id =
      !run_id.empty() ? std::string(run_id)
                      : ("sdk-" + eff_mode + "-" + std::to_string(NowUtcNs() / 1000000ULL));

  const std::string tok = impl_->AcquireOrReadCoreDaqLeaseToken();
  auto wait_state = [&](std::initializer_list<muon::v1::DaqFsmState> targets, int timeout_ms) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
      const auto st = impl_->daq_daemon->proto_status().state();
      for (const auto t : targets) {
        if (st == t) return true;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    const auto st = impl_->daq_daemon->proto_status().state();
    for (const auto t : targets) {
      if (st == t) return true;
    }
    return false;
  };

  if (impl_->daq_daemon->proto_status().state() == muon::v1::DAQ_STATE_OFFLINE) {
    if (!impl_->daq_port) {
      impl_->RecordError("DAQ port unavailable", error_out);
      return false;
    }
    const auto cres = impl_->daq_port->Connect(tok);
    if (!cres.ok) {
      impl_->RecordError("DAQ Prepare failed: " + cres.message, error_out);
      return false;
    }
    (void)wait_state({muon::v1::DAQ_STATE_IDLE, muon::v1::DAQ_STATE_CONFIGURED}, 2000);
  }

  if (impl_->daq_daemon->proto_status().state() != muon::v1::DAQ_STATE_RUNNING) {
    muon::instrument_core::DaqPortConfigureParams cp{};
    cp.work_mode = eff_mode;
    cp.run_type = (eff_mode == "baseline") ? "baseline_calib" : "cosmic";
    cp.campaign_id = impl_->cfg.station_id;
    cp.device_id = impl_->cfg.station_id;
    const auto cfg_res = impl_->daq_port->Configure(cp, tok);
    if (!cfg_res.ok) {
      impl_->RecordError("DAQ Configure failed: " + cfg_res.message, error_out);
      return false;
    }
    if (!wait_state({muon::v1::DAQ_STATE_CONFIGURED}, 2000)) {
      impl_->RecordError("DAQ did not reach CONFIGURED state", error_out);
      return false;
    }
  }

  muon::backbone::ControlClient cli(*impl_->bb_ctx, impl_->internal_daq_rpc_ep);
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(2000);
  ropts.lease_token = tok;
  ropts.caller = "muon_instrument_core";
  ropts.role = "service";
  muon::v1::DaqStartRunRequest sreq;
  sreq.set_run_id(eff_run_id);
  sreq.set_mode(eff_mode == "baseline" ? muon::v1::DAQ_MODE_BASELINE : muon::v1::DAQ_MODE_COSMIC);
  sreq.set_record_mcap(!impl_->cfg.daq_output_dir.empty());
  sreq.set_lease_token(tok);
  const auto sres = cli.call<muon::v1::DaqStartRunRequest, muon::v1::CommandResponse>(
      "daq", "StartRun", sreq, ropts);
  cli.stop();
  if (!sres.status.ok || !sres.reply.accepted()) {
    impl_->RecordError(!sres.status.ok ? sres.status.detail : sres.reply.message(), error_out);
    return false;
  }
  if (!wait_state({muon::v1::DAQ_STATE_RUNNING}, 2500)) {
    impl_->RecordError("DAQ did not reach RUNNING state", error_out);
    return false;
  }
  if (impl_->pipe_app) {
    impl_->pipe_app->NotifyActiveRunContext(eff_run_id, eff_mode == "baseline");
  }
  impl_->daq_daemon->SyncTelemetryNow();
  impl_->FeedCoreObservation(0ULL);
  if (impl_->inst_server) impl_->inst_server->PublishCurrentState();
  return true;
}

bool InstrumentRuntime::StopRun(std::string* error_out) {
  if (!is_running() || !impl_->daq_daemon) {
    impl_->RecordError("Cannot StopRun: InstrumentRuntime is not started", error_out);
    return false;
  }
  if (impl_->core && impl_->core->has_active_core_recipe()) {
    std::string temp_tok;
    if (impl_->core->GetStatus().authority().kind() == muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
      muon::v1::RequestAuthorityRequest areq;
      areq.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
      areq.set_principal("muon_sdk");
      areq.set_reason("sdk_stop_run");
      temp_tok = impl_->core->RequestAuthority(areq, "operator", true).authority_token;
    }
    muon::v1::StopRecipeRequest sreq;
    sreq.set_authority_token(temp_tok);
    sreq.set_reason("sdk_stop_run");
    (void)impl_->core->StopRecipe(sreq, "muon_sdk", "operator");
    if (!temp_tok.empty()) {
      muon::v1::ReleaseAuthorityRequest rel;
      rel.set_authority_token(temp_tok);
      rel.set_reason("sdk_stop_run_complete");
      (void)impl_->core->ReleaseAuthority(rel, "muon_sdk", "operator");
    }
  }
  if (impl_->IsDaqRunningNow()) {
    const std::string tok = impl_->AcquireOrReadCoreDaqLeaseToken();
    if (impl_->daq_port) {
      const auto r = impl_->daq_port->Stop(tok);
      if (!r.ok && r.status_code != 409) {
        impl_->RecordError("DAQ Stop failed: " + r.message, error_out);
        return false;
      }
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(2500);
    while (std::chrono::steady_clock::now() < deadline && impl_->IsDaqRunningNow()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
  }
  impl_->daq_daemon->SyncTelemetryNow();
  impl_->FeedCoreObservation(0ULL);
  if (impl_->inst_server) impl_->inst_server->PublishCurrentState();
  return true;
}

bool InstrumentRuntime::RunPedestal(std::uint32_t duration_ms, std::string* error_out) {
  if (!is_running()) {
    impl_->RecordError("Cannot RunPedestal: InstrumentRuntime is not started", error_out);
    return false;
  }
  if (is_run_active()) {
    impl_->RecordError("Cannot RunPedestal while an acquisition run is active", error_out);
    return false;
  }

  const std::uint32_t eff_ms = std::clamp<std::uint32_t>(duration_ms == 0U ? 250U : duration_ms,
                                                         40U, 10000U);
  if (!StartRun("", "baseline", error_out)) {
    return false;
  }
  std::mt19937 rng(0x50454430U ^ static_cast<std::uint32_t>(impl_->pedestal_runs.load() + 1U));
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(eff_ms);
  int emitted_events = 0;
  while (std::chrono::steady_clock::now() < deadline || emitted_events < 4) {
    auto ev = impl_->GenerateOneSyntheticSixPlaneEvent(rng, /*baseline_mode=*/true);
    if (!impl_->InjectWireBytes(ev.data(), ev.size(), NowMonoNs(), 3U, error_out)) {
      (void)StopRun();
      return false;
    }
    ++emitted_events;
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  if (!StopRun(error_out)) {
    return false;
  }
  impl_->pedestal_runs.fetch_add(1ULL, std::memory_order_relaxed);
  if (impl_->core) {
    impl_->core->UpdateActiveThresholdSnapshot(
        "", "", 1ULL + impl_->pedestal_runs.load(std::memory_order_relaxed));
  }
  return true;
}

bool InstrumentRuntime::SetHv(std::string_view channel_id,
                              double setpoint_v,
                              bool enable,
                              std::string* error_out) {
  if (!is_running() || !impl_->core) {
    impl_->RecordError("Cannot SetHv: InstrumentRuntime is not started", error_out);
    return false;
  }
  if (!impl_->cfg.enable_hv_controller || !impl_->hv_server) {
    impl_->RecordError("HV controller is not enabled on this InstrumentRuntime", error_out);
    return false;
  }
  std::string eff_ch = channel_id.empty() ? "mesh_top" : std::string(channel_id);
  if (eff_ch == "drift") eff_ch = "drift_cathode";
  else if (eff_ch == "mesh_l0") eff_ch = "mesh_top";
  else if (eff_ch == "mesh_l1") eff_ch = "mesh_mid";
  else if (eff_ch == "mesh_l2") eff_ch = "mesh_bot";

  const double abs_v = std::abs(setpoint_v);
  const double eff_limit_v =
      (eff_ch == "drift_cathode") ? std::max(2500.0, impl_->cfg.bench_hv_limit_v * 2.65)
                                  : impl_->cfg.bench_hv_limit_v;
  if (abs_v > eff_limit_v) {
    impl_->RecordError("Requested |HV|=" + std::to_string(abs_v) +
                           " V exceeds bench_hv_limit_v=" +
                           std::to_string(eff_limit_v) + " V",
                       error_out);
    return false;
  }

  std::string temp_tok;
  if (impl_->core->GetStatus().authority().kind() == muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
    muon::v1::RequestAuthorityRequest areq;
    areq.set_kind(muon::v1::AUTHORITY_KIND_MAINTENANCE);
    areq.set_principal("muon_sdk");
    areq.set_reason("sdk_set_hv");
    areq.add_scopes("hv");
    const auto a = impl_->core->RequestAuthority(areq, "engineer", true);
    if (!a.ok) {
      impl_->RecordError(a.message, error_out);
      return false;
    }
    temp_tok = a.authority_token;
  }

  muon::v1::DomainCommandRequest dreq;
  dreq.set_instance_id("hv");
  dreq.set_authority_token(temp_tok);
  dreq.set_reason("sdk_set_hv");
  auto* hv_cmd = dreq.mutable_hv_set_channel();
  hv_cmd->set_channel_id(eff_ch);
  hv_cmd->set_setpoint_v(enable ? abs_v : 0.0);
  hv_cmd->set_enable(enable);
  hv_cmd->set_ramp_v_per_s(500.0);
  hv_cmd->set_ramp_up_v_per_s(500.0);
  hv_cmd->set_ramp_down_v_per_s(500.0);
  hv_cmd->set_issued_by("muon_sdk");
  const auto res = impl_->core->DomainCommand(dreq, "muon_sdk", "engineer");

  if (!temp_tok.empty()) {
    muon::v1::ReleaseAuthorityRequest rel;
    rel.set_authority_token(temp_tok);
    rel.set_reason("sdk_set_hv_done");
    (void)impl_->core->ReleaseAuthority(rel, "muon_sdk", "engineer");
  }

  if (!res.ok) {
    impl_->RecordError(res.message, error_out);
    return false;
  }
  const double target_abs_v = enable ? abs_v : 0.0;
  for (int i = 0; i < 160; ++i) {
    (void)impl_->hv_server->TickOnce(1.0);
    if (i >= 3 && (i % 4 == 3)) {
      const auto hs = impl_->QueryHvStatusBestEffort();
      bool settled = false;
      for (const auto& ch : hs.channels()) {
        if (ch.channel_id() == eff_ch &&
            std::abs(std::abs(ch.voltage_v()) - target_abs_v) < 0.25 &&
            ch.state() != muon::v1::HV_STATE_RAMPING_UP &&
            ch.state() != muon::v1::HV_STATE_RAMPING_DOWN) {
          settled = true;
          break;
        }
      }
      if (settled) break;
    }
  }
  return true;
}

bool InstrumentRuntime::RampAllHvOff(std::string* error_out) {
  if (!is_running() || !impl_->cfg.enable_hv_controller || !impl_->hv_server || !impl_->core) {
    return true;
  }
  std::string temp_tok;
  if (impl_->core->GetStatus().authority().kind() == muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
    muon::v1::RequestAuthorityRequest areq;
    areq.set_kind(muon::v1::AUTHORITY_KIND_MAINTENANCE);
    areq.set_principal("muon_sdk");
    areq.set_reason("sdk_ramp_all_off");
    areq.add_scopes("hv");
    const auto a = impl_->core->RequestAuthority(areq, "engineer", true);
    if (a.ok) temp_tok = a.authority_token;
  }
  muon::v1::DomainCommandRequest dreq;
  dreq.set_instance_id("hv");
  dreq.set_authority_token(temp_tok);
  dreq.set_reason("sdk_ramp_all_off");
  auto* ramp_cmd = dreq.mutable_hv_ramp_all_off();
  ramp_cmd->set_issued_by("muon_sdk");
  ramp_cmd->set_reason("sdk_ramp_all_off");
  const auto res = impl_->core->DomainCommand(dreq, "muon_sdk", "engineer");
  if (!temp_tok.empty()) {
    muon::v1::ReleaseAuthorityRequest rel;
    rel.set_authority_token(temp_tok);
    rel.set_reason("sdk_ramp_all_off_done");
    (void)impl_->core->ReleaseAuthority(rel, "muon_sdk", "engineer");
  }
  if (!res.ok) {
    impl_->RecordError(res.message, error_out);
    return false;
  }
  for (int i = 0; i < 160; ++i) {
    (void)impl_->hv_server->TickOnce(1.0);
    if (i >= 3 && (i % 4 == 3)) {
      const auto hs = impl_->QueryHvStatusBestEffort();
      if (impl_->MaxHvAbsVolts(hs) < 0.25) break;
    }
  }
  return true;
}

bool InstrumentRuntime::PushWireFx3(const void* data,
                                    std::size_t size_bytes,
                                    std::uint64_t timestamp_ns,
                                    std::string* error_out) {
  if (data == nullptr || size_bytes == 0U) {
    impl_->RecordError("PushWireFx3 requires non-null data and size_bytes > 0", error_out);
    return false;
  }
  return impl_->InjectWireBytes(data, size_bytes, timestamp_ns, 1U, error_out);
}

void InstrumentRuntime::AdvanceOnlineRunEpoch(std::string_view wire_run_id) {
  if (is_running() && impl_->pipe_app && !wire_run_id.empty()) {
    impl_->pipe_app->NotifyActiveRunContext(wire_run_id, false);
  }
}

bool InstrumentRuntime::CanCloseSafely(SafetyCloseCheck* detail_out) const {
  SafetyCloseCheck chk{};
  if (!is_running()) {
    chk.can_close_safely = true;
    chk.reason = "stopped";
    if (detail_out != nullptr) *detail_out = std::move(chk);
    return true;
  }
  chk.run_active = is_run_active();
  if (impl_->cfg.enable_hv_controller) {
    const auto hs = impl_->QueryHvStatusBestEffort();
    chk.max_hv_abs_v = impl_->MaxHvAbsVolts(hs);
    chk.hv_energized = (chk.max_hv_abs_v > 50.0);
  }
  chk.can_close_safely = (!chk.run_active && !chk.hv_energized);
  if (!chk.can_close_safely) {
    if (chk.run_active && chk.hv_energized) {
      chk.reason =
          "Active acquisition run and energized HV (> 50 V); stop run and ramp HV off first";
    } else if (chk.run_active) {
      chk.reason = "Active acquisition run in progress; stop run before closing";
    } else {
      chk.reason = "HV channels energized above 50 V; ramp HV to safe standby before closing";
    }
  } else {
    chk.reason = "idle_and_hv_safe";
  }
  const bool ok = chk.can_close_safely;
  if (detail_out != nullptr) {
    *detail_out = std::move(chk);
  }
  return ok;
}

std::string InstrumentRuntime::GetStatusJson() const {
  SafetyCloseCheck close_chk{};
  (void)CanCloseSafely(&close_chk);

  muon::v1::PipelineMetricsSnapshot pm;
  if (impl_->pipe_app && is_running()) {
    (void)impl_->pipe_app->GetStatusSnapshot(pm);
  }
  const muon::v1::HvStatus hs = impl_->QueryHvStatusBestEffort();
  const muon::v1::DaqStatus ds = impl_->BuildDaqStatusProto();
  const muon::v1::InstrumentStatus is =
      (impl_->core && is_running()) ? impl_->core->GetStatus() : muon::v1::InstrumentStatus{};

  const std::string rmode =
      (ds.mode() == muon::v1::DAQ_MODE_BASELINE) ? "baseline" : "cosmic";

  Json out = {
      {"station_id", impl_->cfg.station_id},
      {"running", is_running()},
      {"run_active", close_chk.run_active},
      {"run_id", ds.run_id()},
      {"run_mode", rmode},
      {"frame_source_mode", impl_->cfg.frame_source_mode},
      {"frames_published",
       std::max<std::uint64_t>(ds.valid_frames(),
                               impl_->frames_published.load(std::memory_order_relaxed))},
      {"bytes_published",
       std::max<std::uint64_t>(ds.total_bytes(),
                               impl_->bytes_published.load(std::memory_order_relaxed))},
      {"pipeline_total_frames", pm.total_frames()},
      {"pipeline_total_events", pm.total_events()},
      {"pipeline_total_tracks", pm.total_tracks()},
      {"pedestal_runs", impl_->pedestal_runs.load(std::memory_order_relaxed)},
      {"can_close_safely", close_chk.can_close_safely},
      {"safety_close_check",
       {
           {"can_close_safely", close_chk.can_close_safely},
           {"run_active", close_chk.run_active},
           {"hv_energized", close_chk.hv_energized},
           {"max_hv_abs_v", close_chk.max_hv_abs_v},
           {"reason", close_chk.reason},
       }},
      {"endpoints",
       {
           {"rpc", impl_->rpc_ep},
           {"state", impl_->state_ep},
           {"pipe_rpc", impl_->pipe_rpc_ep},
           {"pipe_state", impl_->pipe_state_ep},
           {"slab", impl_->slab_ep},
       }},
      {"instrument", ProtoToJsonObj(is)},
      {"daq", ProtoToJsonObj(ds)},
      {"hv", ProtoToJsonObj(hs)},
      {"pipeline", ProtoToJsonObj(pm)},
  };
  return out.dump(2);
}

bool InstrumentRuntime::CallRpcJson(std::string_view service,
                                    std::string_view method,
                                    std::string_view request_json,
                                    std::string& response_json_out,
                                    std::string* error_out) {
  if (!is_running() || !impl_->bb_ctx) {
    impl_->RecordError("CallRpcJson failed: InstrumentRuntime is not started", error_out);
    return false;
  }

  detail::ResolvedRpcProtoBinding binding{};
  if (!detail::ResolveGeneratedProtoRpc(service, method, binding) || binding.method == nullptr) {
    impl_->RecordError(
        "Unknown RPC service/method: " + std::string(service) + "/" + std::string(method),
        error_out);
    return false;
  }

  auto* factory = google::protobuf::MessageFactory::generated_factory();
  const auto* in_proto = factory->GetPrototype(binding.method->input_type());
  const auto* out_proto = factory->GetPrototype(binding.method->output_type());
  if (in_proto == nullptr || out_proto == nullptr) {
    impl_->RecordError("Failed to resolve compiled Protobuf prototype for " +
                           binding.method->full_name(),
                       error_out);
    return false;
  }

  std::unique_ptr<google::protobuf::Message> req_msg(in_proto->New());
  const std::string eff_req = request_json.empty() ? "{}" : std::string(request_json);
  google::protobuf::util::JsonParseOptions parse_opts;
  parse_opts.ignore_unknown_fields = true;
  const auto jst = google::protobuf::util::JsonStringToMessage(eff_req, req_msg.get(), parse_opts);
  if (!jst.ok()) {
    impl_->RecordError("Invalid JSON request for " + binding.method->input_type()->full_name() +
                           ": " + std::string(jst.message()),
                       error_out);
    return false;
  }

  std::string req_bytes;
  if (!req_msg->SerializeToString(&req_bytes)) {
    impl_->RecordError("Failed to serialize request Protobuf", error_out);
    return false;
  }

  const std::string& target_ep =
      (binding.group_key == "pipeline") ? impl_->pipe_rpc_ep : impl_->rpc_ep;
  muon::backbone::ControlClient cli(*impl_->bb_ctx, target_ep);
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(3000);
  ropts.caller = "muon_sdk";
  ropts.role = "engineer";
  auto raw = cli.call_raw(binding.wire_service, binding.method->name(), req_bytes, ropts);
  if (!raw.status.ok && raw.status.status == 404) {
    raw = cli.call_raw(binding.svc->full_name(), binding.method->name(), req_bytes, ropts);
  }
  cli.stop();

  if (!raw.status.ok) {
    impl_->RecordError(raw.status.error_code + ": " + raw.status.detail, error_out);
    return false;
  }

  std::unique_ptr<google::protobuf::Message> rep_msg(out_proto->New());
  if (!rep_msg->ParseFromArray(raw.payload.data(), static_cast<int>(raw.payload.size()))) {
    impl_->RecordError("Failed to parse binary RPC response for " +
                           binding.method->output_type()->full_name(),
                       error_out);
    return false;
  }

  google::protobuf::util::JsonPrintOptions print_opts;
  print_opts.always_print_primitive_fields = true;
  print_opts.preserve_proto_field_names = true;
  response_json_out.clear();
  const auto pst =
      google::protobuf::util::MessageToJsonString(*rep_msg, &response_json_out, print_opts);
  if (!pst.ok()) {
    impl_->RecordError("Failed to encode RPC response to JSON: " + std::string(pst.message()),
                       error_out);
    return false;
  }
  return true;
}

std::unique_ptr<IClientSession> InstrumentRuntime::CreateClientSession() {
  if (impl_->session_bridge) {
    std::lock_guard<std::mutex> blk(impl_->session_bridge->mu);
    if (is_running()) {
      impl_->session_bridge->runtime = this;
      impl_->session_bridge->bb_ctx = impl_->bb_ctx.get();
      impl_->session_bridge->rpc_ep = impl_->rpc_ep;
      impl_->session_bridge->pipe_rpc_ep = impl_->pipe_rpc_ep;
      impl_->session_bridge->state_ep = impl_->state_ep;
      impl_->session_bridge->pipe_state_ep = impl_->pipe_state_ep;
    }
  }
  return detail::MakeInprocClientSession(impl_->session_bridge);
}

muon::backbone::BackboneContext* InstrumentRuntime::backbone_context() noexcept {
  return impl_->bb_ctx.get();
}

const std::string& InstrumentRuntime::rpc_endpoint() const noexcept { return impl_->rpc_ep; }

const std::string& InstrumentRuntime::state_endpoint() const noexcept { return impl_->state_ep; }

const std::string& InstrumentRuntime::pipe_rpc_endpoint() const noexcept {
  return impl_->pipe_rpc_ep;
}

const std::string& InstrumentRuntime::pipe_state_endpoint() const noexcept {
  return impl_->pipe_state_ep;
}

const std::string& InstrumentRuntime::slab_endpoint() const noexcept { return impl_->slab_ep; }

}  // namespace muon::sdk

// ============================================================================
// Evolvable C99 / C11 ABI v1 Wrapper (`muon/sdk/instrument_sdk.h`, `SOVERSION 1`)
// ============================================================================

struct muon_sdk_runtime {
  muon::sdk::InstrumentRuntime cpp;
  mutable std::mutex c_session_mu;
  std::unique_ptr<muon::sdk::IClientSession> c_session;
  mutable std::mutex c_err_mu;
  mutable std::string c_last_err;

  explicit muon_sdk_runtime(muon::sdk::InstrumentRuntimeConfig cfg) : cpp(std::move(cfg)) {}

  void SetErr(std::string e) const {
    std::lock_guard<std::mutex> lk(c_err_mu);
    c_last_err = std::move(e);
  }

  muon::sdk::IClientSession* EnsureSession(std::string* err_out = nullptr) {
    std::lock_guard<std::mutex> lk(c_session_mu);
    if (!c_session) {
      c_session = cpp.CreateClientSession();
    }
    if (c_session && cpp.is_running()) {
      std::string serr;
      if (!c_session->Start(serr)) {
        if (err_out != nullptr) *err_out = serr;
        SetErr(std::move(serr));
        return nullptr;
      }
    }
    return c_session.get();
  }
};

namespace {

char* AllocCStringCopy(const std::string& s) {
  char* out = static_cast<char*>(std::malloc(s.size() + 1U));
  if (out == nullptr) {
    return nullptr;
  }
  std::memcpy(out, s.c_str(), s.size() + 1U);
  return out;
}

template <typename TField>
bool HasCAbiField(const muon_sdk_config_t* cfg, std::size_t field_offset) noexcept {
  if (cfg == nullptr) return false;
  if (cfg->struct_size == 0U) return true;  // Legacy zero-initialized caller compatibility
  return cfg->struct_size >= (field_offset + sizeof(TField));
}

}  // namespace

extern "C" {

void muon_sdk_config_init(muon_sdk_config_t* cfg) {
  if (cfg == nullptr) {
    return;
  }
  std::memset(cfg, 0, sizeof(*cfg));
  cfg->struct_size = static_cast<uint32_t>(sizeof(*cfg));
  cfg->abi_version = MUON_SDK_ABI_VERSION;
  cfg->station_id = "lab-desktop-bench";
  cfg->frame_source_mode = "synthetic_cosmic";
  cfg->synthetic_rate_hz = 30.0;
  cfg->bench_hv_limit_v = 1000.0;
  cfg->enable_hv_controller = 1;
  cfg->pipeline_workers = 1U;
}

muon_sdk_runtime_t* muon_sdk_create(const muon_sdk_config_t* cfg) {
  try {
    muon::sdk::InstrumentRuntimeConfig cpp_cfg{};
    if (cfg != nullptr) {
      if (cfg->abi_version != 0U && cfg->abi_version > MUON_SDK_ABI_VERSION) {
        return nullptr;
      }
      if (HasCAbiField<const char*>(cfg, offsetof(muon_sdk_config_t, station_id)) &&
          cfg->station_id != nullptr && cfg->station_id[0] != '\0') {
        cpp_cfg.station_id = cfg->station_id;
      }
      if (HasCAbiField<const char*>(cfg, offsetof(muon_sdk_config_t, config_dir)) &&
          cfg->config_dir != nullptr) {
        cpp_cfg.config_dir = cfg->config_dir;
      }
      if (HasCAbiField<const char*>(cfg, offsetof(muon_sdk_config_t, pipeline_config_path)) &&
          cfg->pipeline_config_path != nullptr) {
        cpp_cfg.pipeline_config_path = cfg->pipeline_config_path;
      }
      if (HasCAbiField<const char*>(cfg, offsetof(muon_sdk_config_t, topology_toml)) &&
          cfg->topology_toml != nullptr) {
        cpp_cfg.topology_toml = cfg->topology_toml;
      }
      if (HasCAbiField<const char*>(cfg, offsetof(muon_sdk_config_t, site_config_dir)) &&
          cfg->site_config_dir != nullptr) {
        cpp_cfg.site_config_dir = cfg->site_config_dir;
      }
      if (HasCAbiField<const char*>(cfg, offsetof(muon_sdk_config_t, frame_source_mode)) &&
          cfg->frame_source_mode != nullptr && cfg->frame_source_mode[0] != '\0') {
        cpp_cfg.frame_source_mode = cfg->frame_source_mode;
      }
      if (HasCAbiField<const char*>(cfg, offsetof(muon_sdk_config_t, replay_file_path)) &&
          cfg->replay_file_path != nullptr) {
        cpp_cfg.replay_file_path = cfg->replay_file_path;
      }
      if (HasCAbiField<const char*>(cfg, offsetof(muon_sdk_config_t, hv_bus_uri)) &&
          cfg->hv_bus_uri != nullptr) {
        cpp_cfg.hv_bus_uri = cfg->hv_bus_uri;
      }
      if (HasCAbiField<double>(cfg, offsetof(muon_sdk_config_t, synthetic_rate_hz)) &&
          cfg->synthetic_rate_hz > 0.0) {
        cpp_cfg.synthetic_rate_hz = cfg->synthetic_rate_hz;
      }
      if (HasCAbiField<double>(cfg, offsetof(muon_sdk_config_t, bench_hv_limit_v)) &&
          cfg->bench_hv_limit_v > 0.0) {
        cpp_cfg.bench_hv_limit_v = cfg->bench_hv_limit_v;
      }
      if (HasCAbiField<int>(cfg, offsetof(muon_sdk_config_t, enable_hv_controller))) {
        cpp_cfg.enable_hv_controller = (cfg->enable_hv_controller != 0);
      }
      if (HasCAbiField<uint32_t>(cfg, offsetof(muon_sdk_config_t, pipeline_workers)) &&
          cfg->pipeline_workers > 0U) {
        cpp_cfg.pipeline_workers = cfg->pipeline_workers;
      }
      if (HasCAbiField<const char*>(cfg, offsetof(muon_sdk_config_t, deployment_profile)) &&
          cfg->deployment_profile != nullptr && cfg->deployment_profile[0] != '\0') {
        cpp_cfg.deployment_profile = cfg->deployment_profile;
      }
      if (HasCAbiField<const char*>(cfg, offsetof(muon_sdk_config_t, daq_output_dir)) &&
          cfg->daq_output_dir != nullptr) {
        cpp_cfg.daq_output_dir = cfg->daq_output_dir;
      }
    }
    return new muon_sdk_runtime(std::move(cpp_cfg));
  } catch (...) {
    return nullptr;
  }
}

int muon_sdk_start(muon_sdk_runtime_t* rt) {
  if (rt == nullptr) return -1;
  std::string err;
  if (!rt->cpp.Start(err)) {
    rt->SetErr(std::move(err));
    return -1;
  }
  {
    std::lock_guard<std::mutex> lk(rt->c_session_mu);
    if (rt->c_session) {
      if (!rt->c_session->Start(err)) {
        rt->cpp.Stop();
        rt->SetErr(std::move(err));
        return -1;
      }
    }
  }
  return 0;
}

int muon_sdk_stop(muon_sdk_runtime_t* rt) {
  if (rt == nullptr) return -1;
  {
    std::lock_guard<std::mutex> lk(rt->c_session_mu);
    if (rt->c_session) {
      rt->c_session->Stop();
    }
  }
  rt->cpp.Stop();
  return 0;
}

int muon_sdk_start_run(muon_sdk_runtime_t* rt, const char* run_id, const char* mode) {
  if (rt == nullptr) return -1;
  std::string err;
  const std::string_view rid = (run_id != nullptr) ? std::string_view(run_id) : std::string_view{};
  const std::string_view md =
      (mode != nullptr) ? std::string_view(mode) : std::string_view{"cosmic"};
  if (!rt->cpp.StartRun(rid, md, &err)) {
    rt->SetErr(std::move(err));
    return -1;
  }
  return 0;
}

int muon_sdk_stop_run(muon_sdk_runtime_t* rt) {
  if (rt == nullptr) return -1;
  std::string err;
  if (!rt->cpp.StopRun(&err)) {
    rt->SetErr(std::move(err));
    return -1;
  }
  return 0;
}

int muon_sdk_run_pedestal(muon_sdk_runtime_t* rt, uint32_t duration_ms) {
  if (rt == nullptr) return -1;
  std::string err;
  if (!rt->cpp.RunPedestal(duration_ms, &err)) {
    rt->SetErr(std::move(err));
    return -1;
  }
  return 0;
}

int muon_sdk_set_hv(muon_sdk_runtime_t* rt,
                    const char* channel_id,
                    double setpoint_v,
                    int enable) {
  if (rt == nullptr) return -1;
  std::string err;
  const std::string_view cid =
      (channel_id != nullptr) ? std::string_view(channel_id) : std::string_view{"mesh_top"};
  if (!rt->cpp.SetHv(cid, setpoint_v, enable != 0, &err)) {
    rt->SetErr(std::move(err));
    return -1;
  }
  return 0;
}

int muon_sdk_push_wire_fx3(muon_sdk_runtime_t* rt,
                           const uint8_t* data,
                           size_t size_bytes,
                           uint64_t timestamp_ns) {
  if (rt == nullptr) return -1;
  std::string err;
  if (!rt->cpp.PushWireFx3(data, size_bytes, timestamp_ns, &err)) {
    rt->SetErr(std::move(err));
    return -1;
  }
  return 0;
}

int muon_sdk_can_close_safely(const muon_sdk_runtime_t* rt) {
  if (rt == nullptr) return 1;
  return rt->cpp.CanCloseSafely(nullptr) ? 1 : 0;
}

int muon_sdk_set_wakeup_hook(muon_sdk_runtime_t* rt,
                             muon_sdk_wakeup_fn wakeup_fn,
                             void* user_data) {
  if (rt == nullptr) return -1;
  try {
    muon::sdk::IClientSession* sess = rt->EnsureSession();
    if (sess == nullptr) return -1;
    if (wakeup_fn == nullptr) {
      sess->SetWakeupNotifier({});
    } else {
      sess->SetWakeupNotifier([wakeup_fn, user_data]() { wakeup_fn(user_data); });
    }
    return 0;
  } catch (const std::exception& ex) {
    rt->SetErr(ex.what());
    return -1;
  }
}

uint64_t muon_sdk_subscribe_push(muon_sdk_runtime_t* rt,
                                 const char* topic_prefix,
                                 muon_sdk_push_callback_fn callback_fn,
                                 void* user_data) {
  if (rt == nullptr || callback_fn == nullptr) return 0ULL;
  try {
    muon::sdk::IClientSession* sess = rt->EnsureSession();
    if (sess == nullptr) return 0ULL;
    const std::string_view prefix =
        (topic_prefix != nullptr) ? std::string_view(topic_prefix) : std::string_view{};
    return sess->Subscribe(
        prefix,
        [callback_fn, user_data](const muon::sdk::RawTopicSample& sample) {
          callback_fn(sample.topic.c_str(), sample.proto_type.c_str(),
                      sample.proto_bytes.empty() ? nullptr : sample.proto_bytes.data(),
                      sample.proto_bytes.size(), sample.received_utc_ms, user_data);
        },
        /*deliver_on_drain=*/true);
  } catch (const std::exception& ex) {
    rt->SetErr(ex.what());
    return 0ULL;
  }
}

int muon_sdk_unsubscribe_push(muon_sdk_runtime_t* rt, uint64_t sub_id) {
  if (rt == nullptr || sub_id == 0ULL) return -1;
  try {
    muon::sdk::IClientSession* sess = nullptr;
    {
      std::lock_guard<std::mutex> lk(rt->c_session_mu);
      sess = rt->c_session.get();
    }
    if (sess != nullptr) {
      sess->Unsubscribe(sub_id);
    }
    return 0;
  } catch (const std::exception& ex) {
    rt->SetErr(ex.what());
    return -1;
  }
}

size_t muon_sdk_drain_callbacks(muon_sdk_runtime_t* rt, size_t max_items) {
  if (rt == nullptr) return 0U;
  try {
    muon::sdk::IClientSession* sess = nullptr;
    {
      std::lock_guard<std::mutex> lk(rt->c_session_mu);
      sess = rt->c_session.get();
    }
    if (sess == nullptr) return 0U;
    return sess->DrainPendingCallbacks(max_items);
  } catch (...) {
    return 0U;
  }
}

int muon_sdk_call_rpc_proto(muon_sdk_runtime_t* rt,
                            const char* service,
                            const char* method,
                            const uint8_t* request_bytes,
                            size_t request_size,
                            uint8_t** response_bytes_out,
                            size_t* response_size_out) {
  if (rt == nullptr || service == nullptr || method == nullptr || response_bytes_out == nullptr ||
      response_size_out == nullptr) {
    return -1;
  }
  *response_bytes_out = nullptr;
  *response_size_out = 0U;
  try {
    muon::sdk::IClientSession* sess = rt->EnsureSession();
    if (sess == nullptr) return -1;
    std::vector<std::uint8_t> resp;
    std::string err;
    if (!sess->CallRpcProto(service, method, request_bytes, request_size, resp, &err)) {
      rt->SetErr(std::move(err));
      return -1;
    }
    if (!resp.empty()) {
      auto* buf = static_cast<uint8_t*>(std::malloc(resp.size()));
      if (buf == nullptr) {
        rt->SetErr("malloc failed");
        return -1;
      }
      std::memcpy(buf, resp.data(), resp.size());
      *response_bytes_out = buf;
      *response_size_out = resp.size();
    }
    return 0;
  } catch (const std::exception& ex) {
    rt->SetErr(ex.what());
    return -1;
  }
}

void muon_sdk_free_bytes(uint8_t* bytes) { std::free(bytes); }

char* muon_sdk_get_status_json(const muon_sdk_runtime_t* rt) {
  if (rt == nullptr) return nullptr;
  try {
    return AllocCStringCopy(rt->cpp.GetStatusJson());
  } catch (...) {
    return nullptr;
  }
}

int muon_sdk_call_rpc_json(muon_sdk_runtime_t* rt,
                           const char* service,
                           const char* method,
                           const char* request_json,
                           char** response_json_out) {
  if (rt == nullptr || service == nullptr || method == nullptr || response_json_out == nullptr) {
    return -1;
  }
  *response_json_out = nullptr;
  std::string resp;
  std::string err;
  const std::string_view req =
      (request_json != nullptr) ? std::string_view(request_json) : std::string_view{"{}"};
  if (!rt->cpp.CallRpcJson(service, method, req, resp, &err)) {
    rt->SetErr(std::move(err));
    return -1;
  }
  *response_json_out = AllocCStringCopy(resp);
  return (*response_json_out != nullptr) ? 0 : -1;
}

void muon_sdk_free_string(char* str) { std::free(str); }

const char* muon_sdk_last_error(const muon_sdk_runtime_t* rt) {
  if (rt == nullptr) return "null runtime handle";
  std::lock_guard<std::mutex> lk(rt->c_err_mu);
  return rt->c_last_err.c_str();
}

void muon_sdk_destroy(muon_sdk_runtime_t* rt) { delete rt; }

uint32_t muon_sdk_abi_version(void) { return MUON_SDK_ABI_VERSION; }

}  // extern "C"
