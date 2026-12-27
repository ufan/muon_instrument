#include "muon/sdk/instrument_runtime.hh"
#include "muon/sdk/instrument_sdk.h"

#include "sdk_internal.hh"

#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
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
#include "../../include/muon/instrument/overview_helpers.hh"
#include "muon/conditions/v3/builtin_types.hh"
#include "muon/conditions/v3/document.hh"
#include "muon/conditions/v3/inspector_editor.hh"
#include "muon/conditions/v3/provider.hh"
#include "muon/conditions/v3/registry.hh"
#include "muon/conditions/v3/store.hh"
#include "muon/conditions/v3/types.hh"
#include "muon/config_service/station_config_service.hh"
#include "muon/domains/domain_server.hh"
#include "muon/domains/gen1_modbus_adapters.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/io/mcap_io.hh"
#include "muon/online_pipe/frame_proto.hh"
#include "muon/online_pipe/online_pipe_app.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/instrument.pb.h"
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
  std::uint8_t chip_id{0};     // 0..7 (legacy 3 chips per idx -> 0..5)
  std::uint8_t channel_id{1};  // 1..128 (1-based ADAS1128 wire channel)
  std::uint32_t adc_raw{muon::wire::fx3::kPedestalCenter};
};

/// Encodes one CRC-32/MPEG-2 validated WireFx3 USB frame for a single ADM (`adm_idx` 0..2).
std::vector<std::byte> EncodeSyntheticAdmUsbFrame(std::uint8_t adm_idx,
                                                  std::uint8_t trigger_mode,
                                                  std::uint16_t frame_index,
                                                  std::uint32_t trigger_id,
                                                  std::uint32_t sync_id,
                                                  std::uint32_t ts_ticks,
                                                  const std::vector<HitSpec>& hits) {
  // Group hits by chip_id (0..7).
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
    adm_payload.push_back(static_cast<std::byte>(c));  // chip_id 0..3
    adm_payload.push_back(std::byte{0x00});            // acquisition_ram_id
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

  // Ensure ADM frame never has 0 chips.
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

/// Materializes a canonical v3 ConditionPackage and (if absent) initializes persistent
/// `conditions.db` with `t=0` nominal records for sensorless Case 2 desktop benches.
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
    return true;  // Preserve persistent conditions.db across Stop/Start restarts!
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

}  // namespace

struct InstrumentRuntime::Impl {
  InstrumentRuntimeConfig cfg;
  std::uint64_t instance_seq{NextInstanceSeq()};
  std::shared_ptr<detail::RuntimeSessionBridge> session_bridge{
      std::make_shared<detail::RuntimeSessionBridge>()};

  std::string rpc_ep;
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

  std::unique_ptr<muon::bb::BackboneContext> bb_ctx;
  std::unique_ptr<muon::bb::NodeHost> node_host;
  muon::bb::ServiceEndpoint* shared_rpc_ep{nullptr};
  std::unique_ptr<muon::bb::StatePublisher> state_pub;
  std::unique_ptr<muon::bb::SlabStore> slab_store;
  std::unique_ptr<muon::bb::SlabPublisher> slab_pub;

  std::unique_ptr<muon::domains::IDomainServer> hv_server;
  std::unique_ptr<muon::config_service::StationConfigService> config_service;
  std::unique_ptr<muon::online::OnlinePipeApp> pipe_app;

  // v3 PlanarChannelMap lookup table for synthetic 6-plane cosmic ray generation.
  muon::conditions::v3::PlanarChannelMap synth_cmap;
  bool has_synth_cmap{false};

  mutable std::mutex run_mu;
  std::atomic<bool> running{false};
  std::atomic<bool> stopping{false};
  std::atomic<bool> run_active{false};
  std::string current_run_id{};
  std::string current_run_mode{"cosmic"};
  std::atomic<std::uint64_t> frames_published{0ULL};
  std::atomic<std::uint64_t> bytes_published{0ULL};
  std::atomic<std::uint64_t> slab_seq{1ULL};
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

  muon::v1::HvStatus QueryHvStatusBestEffort() const {
    muon::v1::HvStatus out;
    if (!cfg.enable_hv_controller || !bb_ctx || !running.load(std::memory_order_acquire)) {
      return out;
    }
    muon::bb::RpcClient cli(*bb_ctx, rpc_ep);
    muon::bb::RpcCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(300);
    muon::v1::GetStatusRequest req;
    req.set_request_id("sdk-hv-status");
    const auto res = cli.call<muon::v1::GetStatusRequest, muon::v1::HvStatus>(
        "hv", "GetStatus", req, ropts);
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
    muon::v1::DaqStatus ds;
    ds.mutable_identity()->set_domain("daq");
    ds.mutable_identity()->set_instance_id(cfg.station_id + "-daq");
    ds.mutable_identity()->set_target_id(cfg.station_id);
    ds.set_health(muon::v1::HEALTH_OK);
    ds.mutable_observed_at()->set_utc_ns(NowUtcNs());
    ds.mutable_observed_at()->set_mono_ns(NowMonoNs());
    const bool act = run_active.load(std::memory_order_acquire);
    ds.set_state(act ? muon::v1::DAQ_STATE_RUNNING : muon::v1::DAQ_STATE_CONFIGURED);
    std::string rid;
    std::string rmode;
    {
      std::lock_guard<std::mutex> lk(run_mu);
      rid = current_run_id;
      rmode = current_run_mode;
    }
    ds.set_run_id(rid);
    ds.set_mode(rmode == "baseline" ? muon::v1::DAQ_MODE_BASELINE : muon::v1::DAQ_MODE_COSMIC);
    ds.set_valid_frames(frames_published.load(std::memory_order_relaxed));
    ds.set_total_bytes(bytes_published.load(std::memory_order_relaxed));
    ds.set_slab_total(64U);
    ds.set_slab_free(slab_store ? static_cast<std::uint32_t>(slab_store->free_slabs()) : 64U);
    return ds;
  }

  bool PublishRawSlabBytes(const void* data,
                           std::size_t size_bytes,
                           std::uint64_t ts_ns,
                           std::uint32_t flags,
                           std::uint32_t frame_count_delta,
                           std::string* err_out = nullptr) {
    if (!slab_store || !slab_pub || !running.load(std::memory_order_acquire)) {
      RecordError("InstrumentRuntime is not started", err_out);
      return false;
    }
    const auto* src = static_cast<const std::byte*>(data);
    std::size_t off = 0U;
    const std::size_t max_chunk = slab_store->slab_capacity_bytes();
    if (size_bytes == 0U) {
      auto slab = slab_store->acquire();
      if (!slab) {
        RecordError("SlabStore exhausted", err_out);
        return false;
      }
      slab.set_size(0U);
      const std::uint64_t seq = slab_seq.fetch_add(1ULL, std::memory_order_relaxed);
      const std::uint64_t eff_ts = ts_ns > 0ULL ? ts_ns : NowMonoNs();
      if (!slab_pub->publish(std::move(slab), 1U, seq, eff_ts, flags, 0x46583331U)) {
        RecordError("SlabPublisher::publish failed", err_out);
        return false;
      }
      return true;
    }

    while (off < size_bytes) {
      const std::size_t chunk = std::min(max_chunk, size_bytes - off);
      auto slab = slab_store->acquire();
      for (int retry = 0; !slab && retry < 50; ++retry) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        slab = slab_store->acquire();
      }
      if (!slab) {
        RecordError("SlabStore backpressure timeout: no free slabs", err_out);
        return false;
      }
      std::memcpy(slab.data(), src + off, chunk);
      slab.set_size(chunk);
      const std::uint64_t seq = slab_seq.fetch_add(1ULL, std::memory_order_relaxed);
      const std::uint64_t eff_ts = ts_ns > 0ULL ? ts_ns : NowMonoNs();
      if (!slab_pub->publish(std::move(slab), 1U, seq, eff_ts, flags, 0x46583331U)) {
        RecordError("SlabPublisher::publish failed", err_out);
        return false;
      }
      bytes_published.fetch_add(chunk, std::memory_order_relaxed);
      off += chunk;
    }
    if (frame_count_delta > 0U) {
      frames_published.fetch_add(frame_count_delta, std::memory_order_relaxed);
    }
    return true;
  }

  /// Generates one 3-layer (6-plane) cosmic muon event (or 0x0F pedestal event) as 3 authentic
  /// CRC-32-checked WireFx3 USB frames (`adm = 0, 1, 2`).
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

    auto last_domain_tick = std::chrono::steady_clock::now();
    while (!stopping.load(std::memory_order_acquire)) {
      const auto now = std::chrono::steady_clock::now();
      if (std::chrono::duration_cast<std::chrono::milliseconds>(now - last_domain_tick).count() >=
          80) {
        if (hv_server) {
          (void)hv_server->TickOnce(0.08);
        }
        if (state_pub && state_pub->is_running()) {
          (void)state_pub->publish_proto("daq/status", BuildDaqStatusProto());
        }
        last_domain_tick = now;
      }

      if (!run_active.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
        continue;
      }

      std::string mode_copy;
      {
        std::lock_guard<std::mutex> lk(run_mu);
        mode_copy = current_run_mode;
      }

      if (cfg.frame_source_mode == "external_push") {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        continue;
      }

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
            (void)PublishRawSlabBytes(file_cache.data() + file_offset, step, NowMonoNs(),
                                      muon::online::kSlabFlagNone, 8U);
            file_offset += step;
          }
          if (file_offset >= file_cache.size()) {
            if (cfg.replay_loop) {
              file_offset = 0U;
            } else {
              run_active.store(false, std::memory_order_release);
            }
          }
          const int sleep_ms = std::clamp(
              static_cast<int>(std::round(25.0 / std::max(0.1, cfg.replay_speedup))), 2, 100);
          std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
          continue;
        }
      }

      // Default: realistic 6-plane cosmic / pedestal generator
      const double rate_hz = std::clamp(cfg.synthetic_rate_hz, 1.0, 2000.0);
      const int events_per_tick = (rate_hz >= 50.0) ? 4 : 2;
      std::vector<std::byte> burst;
      for (int i = 0; i < events_per_tick; ++i) {
        auto ev = GenerateOneSyntheticSixPlaneEvent(rng, mode_copy == "baseline");
        burst.insert(burst.end(), ev.begin(), ev.end());
      }
      (void)PublishRawSlabBytes(burst.data(), burst.size(), NowMonoNs(),
                                muon::online::kSlabFlagNone,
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
    // 1. Prepare workspace / config / standalone site geometry directory.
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

    // Seed initial station_topology.toml (OD-05: no [site]) & station.extrinsics.cond.toml.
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

    // 2. Single zero-port `inproc://` BackboneContext (io_threads = 0!).
    impl_->bb_ctx = std::make_unique<muon::bb::BackboneContext>(0);
    impl_->node_host = std::make_unique<muon::bb::NodeHost>(*impl_->bb_ctx);
    impl_->shared_rpc_ep = &impl_->node_host->add_endpoint("sdk_station", impl_->rpc_ep);
    impl_->state_pub =
        std::make_unique<muon::bb::StatePublisher>(*impl_->bb_ctx, impl_->state_ep);
    impl_->slab_store = std::make_unique<muon::bb::SlabStore>(64U, 65536U);
    impl_->slab_pub = std::make_unique<muon::bb::SlabPublisher>(
        *impl_->bb_ctx, *impl_->slab_store, impl_->slab_ep);

    // 3. Optional HvController on shared `inproc://` endpoint.
    if (impl_->cfg.enable_hv_controller) {
      muon::domains::DomainServerConfig dcfg{};
      dcfg.domain_instance = "hv";
      dcfg.target_id = impl_->cfg.station_id;
      dcfg.shared_context = impl_->bb_ctx.get();
      dcfg.shared_rpc_endpoint = impl_->shared_rpc_ep;
      dcfg.shared_state_pub = impl_->state_pub.get();
      dcfg.rpc_endpoint = impl_->rpc_ep;
      dcfg.state_endpoint = impl_->state_ep;
      dcfg.enable_background_loop = false;
      // M4 migrates InstrumentRuntime onto InstrumentCore-held leases.
      dcfg.require_lease_for_commands = false;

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

    // 4. StationConfigService on shared `inproc://` endpoint with live run/HV safety lock!
    muon::config_service::StationConfigServiceOptions cs_opts{};
    cs_opts.config_dir = impl_->resolved_config_dir.string();
    cs_opts.conditions_dir = impl_->resolved_conditions_dir.string();
    cs_opts.default_station_id = impl_->cfg.station_id;
    cs_opts.safety_lock_callback = [this]() {
      muon::v1::ConfigSafetyLock lk;
      const bool daq_on = impl_->run_active.load(std::memory_order_acquire);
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
    impl_->config_service =
        std::make_unique<muon::config_service::StationConfigService>(std::move(cs_opts));
    muon::config_service::RegisterConfigServiceRpcHandlers(*impl_->shared_rpc_ep,
                                                           *impl_->config_service);

    // 5. Register in-process DaqService & InstrumentControlService handlers on shared_rpc_ep.
    for (const char* daq_svc : {"daq", "muon.v1.DaqService"}) {
      impl_->shared_rpc_ep->register_handler<muon::v1::GetStatusRequest, muon::v1::DaqStatus>(
          daq_svc, "GetStatus",
          [this](const muon::bb::RpcContext&, const muon::v1::GetStatusRequest&,
                 muon::v1::DaqStatus& rep) {
            rep = impl_->BuildDaqStatusProto();
            return muon::bb::RpcStatus::Ok();
          });
      impl_->shared_rpc_ep->register_handler<muon::v1::DaqStartRunRequest, muon::v1::CommandResponse>(
          daq_svc, "StartRun",
          [this](const muon::bb::RpcContext&, const muon::v1::DaqStartRunRequest& req,
                 muon::v1::CommandResponse& rep) {
            std::string err;
            const std::string mode =
                (req.mode() == muon::v1::DAQ_MODE_BASELINE) ? "baseline" : "cosmic";
            const bool ok = StartRun(req.run_id(), mode, &err);
            rep.set_accepted(ok);
            rep.set_state(ok ? "DAQ_STATE_RUNNING" : "DAQ_STATE_FAULT");
            rep.set_message(ok ? "Run started" : err);
            return muon::bb::RpcStatus::Ok();
          });
      impl_->shared_rpc_ep->register_handler<muon::v1::DaqStopRunRequest, muon::v1::CommandResponse>(
          daq_svc, "StopRun",
          [this](const muon::bb::RpcContext&, const muon::v1::DaqStopRunRequest&,
                 muon::v1::CommandResponse& rep) {
            std::string err;
            const bool ok = StopRun(&err);
            rep.set_accepted(ok);
            rep.set_state("DAQ_STATE_CONFIGURED");
            rep.set_message(ok ? "Run stopped" : err);
            return muon::bb::RpcStatus::Ok();
          });
      impl_->shared_rpc_ep
          ->register_handler<muon::v1::DaqStartBaselineRequest, muon::v1::CommandResponse>(
              daq_svc, "StartBaseline",
              [this](const muon::bb::RpcContext&, const muon::v1::DaqStartBaselineRequest& req,
                     muon::v1::CommandResponse& rep) {
                std::string err;
                const std::uint32_t dur_ms =
                    req.has_duration_s() && req.duration_s() > 0U ? req.duration_s() * 1000U : 300U;
                const bool ok = RunPedestal(std::min<std::uint32_t>(dur_ms, 2000U), &err);
                rep.set_accepted(ok);
                rep.set_state("DAQ_STATE_CONFIGURED");
                rep.set_message(ok ? "Baseline pedestal capture completed" : err);
                return muon::bb::RpcStatus::Ok();
              });
      impl_->shared_rpc_ep
          ->register_handler<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
              daq_svc, "SafetyCommand",
              [this](const muon::bb::RpcContext&, const muon::v1::SafetyCommandRequest&,
                     muon::v1::CommandResponse& rep) {
                (void)StopRun();
                rep.set_accepted(true);
                rep.set_state("DAQ_STATE_CONFIGURED");
                rep.set_message("DAQ stopped via safety command");
                return muon::bb::RpcStatus::Ok();
              });
    }

    auto fill_inst_status = [this](muon::v1::InstrumentStatus& is) {
      is.mutable_identity()->set_domain("instrument");
      is.mutable_identity()->set_instance_id(impl_->cfg.station_id);
      is.mutable_identity()->set_target_id(impl_->cfg.station_id);
      is.mutable_identity()->set_contract_version(2U);
      is.set_health(muon::v1::HEALTH_OK);
      is.set_safety(muon::v1::SAFETY_STATE_NORMAL);
      const bool active = impl_->run_active.load(std::memory_order_acquire);
      is.set_lifecycle(active ? muon::v1::LIFECYCLE_STATE_ACQUIRING
                              : muon::v1::LIFECYCLE_STATE_IDLE);
      is.mutable_authority()->set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
      is.mutable_authority()->set_principal("sdk");
      {
        std::lock_guard<std::mutex> lk(impl_->run_mu);
        is.set_current_run_id(impl_->current_run_id);
      }
      is.set_threshold_epoch_id(1ULL + impl_->pedestal_runs.load());
      is.set_geometry_epoch_id(1ULL);
      is.mutable_profile()->set_profile_id("lab");
      is.mutable_profile()->set_product(muon::v1::PRODUCT_PROFILE_LAB);
      const auto cat = muon::instrument::BuildActionCatalogFromDescriptor(&is);
      for (const auto& a : cat.current_allowed()) {
        *is.add_allowed_actions() = a;
      }
    };

    for (const char* inst_svc :
         {"instrument", "InstrumentControlService", "muon.v1.InstrumentControlService"}) {
      impl_->shared_rpc_ep
          ->register_handler<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
              inst_svc, "GetStatus",
              [fill_inst_status](const muon::bb::RpcContext&, const muon::v1::GetStatusRequest&,
                                 muon::v1::InstrumentStatus& rep) {
                fill_inst_status(rep);
                return muon::bb::RpcStatus::Ok();
              });
      impl_->shared_rpc_ep->register_handler<muon::v1::GetStatusRequest, muon::v1::StationOverview>(
          inst_svc, "GetOverview",
          [this, fill_inst_status](const muon::bb::RpcContext&, const muon::v1::GetStatusRequest&,
                                   muon::v1::StationOverview& ov) {
            fill_inst_status(*ov.mutable_instrument());
            muon::instrument::UpsertSnapshotDaq(ov, impl_->BuildDaqStatusProto());
            if (impl_->cfg.enable_hv_controller) {
              muon::instrument::UpsertSnapshotHv(ov, impl_->QueryHvStatusBestEffort());
            }
            return muon::bb::RpcStatus::Ok();
          });
      impl_->shared_rpc_ep
          ->register_handler<muon::v1::GetStatusRequest, muon::v1::CapabilityDescriptor>(
              inst_svc, "GetCapabilities",
              [this](const muon::bb::RpcContext&, const muon::v1::GetStatusRequest&,
                     muon::v1::CapabilityDescriptor& rep) {
                rep.set_station_id(impl_->cfg.station_id);
                rep.set_station_label(impl_->cfg.station_id);
                rep.set_product(muon::v1::PRODUCT_PROFILE_LAB);
                rep.add_equipped_services("muon.v1.InstrumentControlService");
                return muon::bb::RpcStatus::Ok();
              });
      impl_->shared_rpc_ep
          ->register_handler<muon::v1::ListActionsRequest, muon::v1::ListActionsResponse>(
              inst_svc, "ListActions",
              [fill_inst_status](const muon::bb::RpcContext&, const muon::v1::ListActionsRequest&,
                                 muon::v1::ListActionsResponse& rep) {
                muon::v1::InstrumentStatus is;
                fill_inst_status(is);
                rep = muon::instrument::BuildActionCatalogFromDescriptor(&is);
                return muon::bb::RpcStatus::Ok();
              });
      impl_->shared_rpc_ep->register_handler<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
          inst_svc, "SafetyPreempt",
          [this](const muon::bb::RpcContext&, const muon::v1::SafetyCommandRequest&,
                 muon::v1::CommandResponse& rep) {
            (void)StopRun();
            (void)RampAllHvOff();
            rep.set_accepted(true);
            rep.set_state("SAFE_STANDBY");
            rep.set_message("Stopped active run and ramped HV to 0 V");
            return muon::bb::RpcStatus::Ok();
          });
      impl_->shared_rpc_ep->register_handler<muon::v1::StartRecipeRequest, muon::v1::CommandResponse>(
          inst_svc, "StartRecipe",
          [this](const muon::bb::RpcContext&, const muon::v1::StartRecipeRequest& req,
                 muon::v1::CommandResponse& rep) {
            std::string err;
            if (req.recipe_id() == "pedestal_calibration" || req.recipe_id() == "pedestal") {
              const bool ok = RunPedestal(350U, &err);
              rep.set_accepted(ok);
              rep.set_state(ok ? "CALIBRATION_COMPLETE" : "FAULT");
              rep.set_message(ok ? "Pedestal calibration run complete" : err);
              return muon::bb::RpcStatus::Ok();
            }
            const bool ok = StartRun("", "cosmic", &err);
            rep.set_accepted(ok);
            rep.set_state(ok ? "ACQUIRING" : "FAULT");
            rep.set_message(ok ? "Started SDK run" : err);
            return ok ? muon::bb::RpcStatus::Ok()
                      : muon::bb::RpcStatus::FromErrorCode(muon::v1::ERROR_CODE_GUARD_REJECTED,
                                                           err);
          });
      impl_->shared_rpc_ep->register_handler<muon::v1::StopRecipeRequest, muon::v1::CommandResponse>(
          inst_svc, "StopRecipe",
          [this](const muon::bb::RpcContext&, const muon::v1::StopRecipeRequest&,
                 muon::v1::CommandResponse& rep) {
            std::string err;
            const bool ok = StopRun(&err);
            rep.set_accepted(ok);
            rep.set_state(ok ? "IDLE" : "FAULT");
            rep.set_message(ok ? "Stopped SDK run" : err);
            return muon::bb::RpcStatus::Ok();
          });
      for (const char* m3_meth : {"PauseRecipe", "ResumeRecipe", "ValidateRecipe", "FaultReset",
                                  "DomainCommand", "AckAlarm", "SignOffQc"}) {
        impl_->shared_rpc_ep->register_raw_handler(
            inst_svc, m3_meth,
            [m = std::string(m3_meth)](const muon::bb::RpcContext& rctx,
                                         const std::string&) -> muon::bb::RawRpcResponse {
              auto st = muon::bb::RpcStatus::FromErrorCode(
                  muon::v1::ERROR_CODE_NOT_IMPLEMENTED,
                  m + " lands in M6 InstrumentCore-backed InstrumentRuntime (task 3.1)");
              st.request_id = rctx.request_id;
              return {std::move(st), {}};
            });
      }
    }

    // 6. Bind all `inproc://` publishers & RPC servers BEFORE starting subscribers / OnlinePipeApp!
    impl_->state_pub->start();
    impl_->slab_pub->start();
    impl_->node_host->start_all();

    // 7. Start OnlinePipeApp (`MuonCore`) on the shared `inproc://` BackboneContext.
    muon::online::OnlinePipeConfig pcfg{};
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
    pcfg.workers = std::max<std::uint32_t>(1U, impl_->cfg.pipeline_workers);
    pcfg.telemetry_period_ms = std::max<std::uint32_t>(50U, impl_->cfg.telemetry_period_ms);
    pcfg.quiet = true;

    impl_->pipe_app = std::make_unique<muon::online::OnlinePipeApp>(std::move(pcfg));
    if (!impl_->pipe_app->Start(error_out)) {
      impl_->RecordError(error_out);
      Stop();
      return false;
    }

    impl_->running.store(true, std::memory_order_release);
    if (impl_->session_bridge) {
      std::lock_guard<std::mutex> blk(impl_->session_bridge->mu);
      impl_->session_bridge->runtime = this;
      impl_->session_bridge->bb_ctx = impl_->bb_ctx.get();
      impl_->session_bridge->rpc_ep = impl_->rpc_ep;
      impl_->session_bridge->pipe_rpc_ep = impl_->pipe_rpc_ep;
      impl_->session_bridge->state_ep = impl_->state_ep;
      impl_->session_bridge->pipe_state_ep = impl_->pipe_state_ep;
    }
    if (impl_->hv_server) {
      (void)impl_->hv_server->TickOnce(0.05);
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
  impl_->run_active.store(false, std::memory_order_release);
  impl_->stopping.store(true, std::memory_order_release);
  impl_->running.store(false, std::memory_order_release);

  // Detach and stop any attached InprocClientSessions BEFORE shutting down BackboneContext
  // so zmq_ctx_term() never blocks on an open subscriber/client socket.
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
  if (impl_->pipe_app) {
    impl_->pipe_app->Stop();
    impl_->pipe_app.reset();
  }
  if (impl_->node_host) {
    impl_->node_host->stop_all();
    impl_->node_host.reset();
  }
  impl_->shared_rpc_ep = nullptr;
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
  return impl_->run_active.load(std::memory_order_acquire);
}

const InstrumentRuntimeConfig& InstrumentRuntime::config() const noexcept { return impl_->cfg; }

std::string InstrumentRuntime::last_error() const {
  std::lock_guard<std::mutex> lk(impl_->err_mu);
  return impl_->last_err;
}

bool InstrumentRuntime::StartRun(std::string_view run_id,
                                 std::string_view mode,
                                 std::string* error_out) {
  if (!is_running()) {
    impl_->RecordError("Cannot StartRun: InstrumentRuntime is not started", error_out);
    return false;
  }
  const std::string eff_mode =
      (mode == "baseline" || mode == "pedestal") ? "baseline" : "cosmic";
  {
    std::lock_guard<std::mutex> lk(impl_->run_mu);
    if (!run_id.empty()) {
      impl_->current_run_id = std::string(run_id);
    } else {
      impl_->current_run_id = "sdk-" + eff_mode + "-" + std::to_string(NowUtcNs() / 1000000ULL);
    }
    impl_->current_run_mode = eff_mode;
  }
  (void)impl_->PublishRawSlabBytes(nullptr, 0U, NowMonoNs(), muon::online::kSlabFlagRunStart, 0U);
  impl_->run_active.store(true, std::memory_order_release);
  return true;
}

bool InstrumentRuntime::StopRun(std::string* error_out) {
  if (!is_running()) {
    impl_->RecordError("Cannot StopRun: InstrumentRuntime is not started", error_out);
    return false;
  }
  impl_->run_active.store(false, std::memory_order_release);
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
  std::mt19937 rng(0x50454430U ^ static_cast<std::uint32_t>(impl_->pedestal_runs.load() + 1U));
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(eff_ms);
  int emitted_events = 0;
  while (std::chrono::steady_clock::now() < deadline || emitted_events < 4) {
    auto ev = impl_->GenerateOneSyntheticSixPlaneEvent(rng, /*baseline_mode=*/true);
    if (!impl_->PublishRawSlabBytes(ev.data(), ev.size(), NowMonoNs(),
                                    muon::online::kSlabFlagNone, 3U, error_out)) {
      return false;
    }
    ++emitted_events;
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  impl_->pedestal_runs.fetch_add(1ULL, std::memory_order_relaxed);
  return true;
}

bool InstrumentRuntime::SetHv(std::string_view channel_id,
                              double setpoint_v,
                              bool enable,
                              std::string* error_out) {
  if (!is_running()) {
    impl_->RecordError("Cannot SetHv: InstrumentRuntime is not started", error_out);
    return false;
  }
  if (!impl_->cfg.enable_hv_controller || !impl_->hv_server) {
    impl_->RecordError("HV controller is not enabled on this InstrumentRuntime", error_out);
    return false;
  }
  const double abs_v = std::abs(setpoint_v);
  if (abs_v > impl_->cfg.bench_hv_limit_v) {
    impl_->RecordError("Requested |HV|=" + std::to_string(abs_v) +
                           " V exceeds bench_hv_limit_v=" +
                           std::to_string(impl_->cfg.bench_hv_limit_v) + " V",
                       error_out);
    return false;
  }

  muon::bb::RpcClient cli(*impl_->bb_ctx, impl_->rpc_ep);
  muon::bb::RpcCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(1000);
  muon::v1::HvSetChannelRequest req;
  req.set_channel_id(channel_id.empty() ? "mesh_top" : std::string(channel_id));
  req.set_setpoint_v(enable ? abs_v : 0.0);
  req.set_enable(enable);
  req.set_ramp_up_v_per_s(500.0);
  req.set_ramp_down_v_per_s(500.0);
  req.set_issued_by("muon_sdk");
  const auto res = cli.call<muon::v1::HvSetChannelRequest, muon::v1::CommandResponse>(
      "hv", "SetChannel", req, ropts);
  cli.stop();

  if (!res.status.ok || !res.reply.accepted()) {
    impl_->RecordError(!res.status.ok ? res.status.detail : res.reply.message(), error_out);
    return false;
  }
  // Step simulation so simulated readback reflects commanded ramp immediately.
  for (int i = 0; i < 6; ++i) {
    (void)impl_->hv_server->TickOnce(0.5);
  }
  return true;
}

bool InstrumentRuntime::RampAllHvOff(std::string* error_out) {
  if (!is_running() || !impl_->cfg.enable_hv_controller || !impl_->hv_server) {
    return true;
  }
  muon::bb::RpcClient cli(*impl_->bb_ctx, impl_->rpc_ep);
  muon::bb::RpcCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(1000);
  muon::v1::HvRampAllOffRequest req;
  req.set_issued_by("muon_sdk");
  req.set_reason("sdk_ramp_all_off");
  const auto res = cli.call<muon::v1::HvRampAllOffRequest, muon::v1::CommandResponse>(
      "hv", "RampAllOff", req, ropts);
  cli.stop();
  if (!res.status.ok || !res.reply.accepted()) {
    impl_->RecordError(!res.status.ok ? res.status.detail : res.reply.message(), error_out);
    return false;
  }
  for (int i = 0; i < 8; ++i) {
    (void)impl_->hv_server->TickOnce(0.5);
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
  return impl_->PublishRawSlabBytes(data, size_bytes, timestamp_ns, muon::online::kSlabFlagNone,
                                    1U, error_out);
}

bool InstrumentRuntime::CanCloseSafely(SafetyCloseCheck* detail_out) const {
  SafetyCloseCheck chk{};
  if (!is_running()) {
    chk.can_close_safely = true;
    chk.reason = "stopped";
    if (detail_out != nullptr) *detail_out = std::move(chk);
    return true;
  }
  chk.run_active = impl_->run_active.load(std::memory_order_acquire);
  if (impl_->cfg.enable_hv_controller) {
    const auto hs = impl_->QueryHvStatusBestEffort();
    chk.max_hv_abs_v = impl_->MaxHvAbsVolts(hs);
    chk.hv_energized = (chk.max_hv_abs_v > 50.0);
  }
  chk.can_close_safely = (!chk.run_active && !chk.hv_energized);
  if (!chk.can_close_safely) {
    if (chk.run_active && chk.hv_energized) {
      chk.reason = "Active acquisition run and energized HV (> 50 V); stop run and ramp HV off first";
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

  std::string rid;
  std::string rmode;
  {
    std::lock_guard<std::mutex> lk(impl_->run_mu);
    rid = impl_->current_run_id;
    rmode = impl_->current_run_mode;
  }

  Json out = {
      {"station_id", impl_->cfg.station_id},
      {"running", is_running()},
      {"run_active", close_chk.run_active},
      {"run_id", rid},
      {"run_mode", rmode},
      {"frame_source_mode", impl_->cfg.frame_source_mode},
      {"frames_published", impl_->frames_published.load(std::memory_order_relaxed)},
      {"bytes_published", impl_->bytes_published.load(std::memory_order_relaxed)},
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
  muon::bb::RpcClient cli(*impl_->bb_ctx, target_ep);
  muon::bb::RpcCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(3000);
  ropts.caller = "muon_sdk";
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

muon::bb::BackboneContext* InstrumentRuntime::backbone_context() noexcept {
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
// Stable C99 / C11 ABI Wrapper (`muon/sdk/instrument_sdk.h`)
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

}  // namespace

extern "C" {

void muon_sdk_config_init(muon_sdk_config_t* cfg) {
  if (cfg == nullptr) {
    return;
  }
  std::memset(cfg, 0, sizeof(*cfg));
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
      if (cfg->station_id != nullptr && cfg->station_id[0] != '\0') {
        cpp_cfg.station_id = cfg->station_id;
      }
      if (cfg->config_dir != nullptr) cpp_cfg.config_dir = cfg->config_dir;
      if (cfg->pipeline_config_path != nullptr) {
        cpp_cfg.pipeline_config_path = cfg->pipeline_config_path;
      }
      if (cfg->topology_toml != nullptr) cpp_cfg.topology_toml = cfg->topology_toml;
      if (cfg->site_config_dir != nullptr) cpp_cfg.site_config_dir = cfg->site_config_dir;
      if (cfg->frame_source_mode != nullptr && cfg->frame_source_mode[0] != '\0') {
        cpp_cfg.frame_source_mode = cfg->frame_source_mode;
      }
      if (cfg->replay_file_path != nullptr) cpp_cfg.replay_file_path = cfg->replay_file_path;
      if (cfg->hv_bus_uri != nullptr) cpp_cfg.hv_bus_uri = cfg->hv_bus_uri;
      if (cfg->synthetic_rate_hz > 0.0) cpp_cfg.synthetic_rate_hz = cfg->synthetic_rate_hz;
      if (cfg->bench_hv_limit_v > 0.0) cpp_cfg.bench_hv_limit_v = cfg->bench_hv_limit_v;
      cpp_cfg.enable_hv_controller = (cfg->enable_hv_controller != 0);
      if (cfg->pipeline_workers > 0U) cpp_cfg.pipeline_workers = cfg->pipeline_workers;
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
  const std::string_view md = (mode != nullptr) ? std::string_view(mode) : std::string_view{"cosmic"};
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

}  // extern "C"
