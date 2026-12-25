#include "muon/sdk/instrument_runtime.hh"

#if defined(ZMQ_VERSION) || defined(ASIO_VERSION) || defined(LIBUSB_API_VERSION) || \
    defined(HV_VERSION_H_) || defined(NLOHMANN_JSON_VERSION_MAJOR)
#error "Public instrument_runtime.hh leaked internal ZMQ/Asio/libusb/libhv/nlohmann_json headers!"
#endif

#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

#include "muon/conditions/v3/builtin_types.hh"
#include "muon/conditions/v3/document.hh"
#include "muon/conditions/v3/store.hh"
#include "muon/wire/fx3/codec.hh"
#include "muon/wire/fx3/protocol.hh"

#define EXPECT_TRUE(cond)                                                          \
  do {                                                                             \
    if (!(cond)) {                                                                 \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n"; \
      std::exit(1);                                                                \
    }                                                                              \
  } while (0)

namespace {

using Json = nlohmann::json;

std::vector<std::byte> BuildExternalPartnerUsbFrame(std::uint8_t adm_idx,
                                                    std::uint16_t frame_idx,
                                                    std::uint32_t trig_id) {
  auto be16 = [](std::vector<std::byte>& b, std::uint16_t v) {
    b.push_back(static_cast<std::byte>((v >> 8U) & 0xFFU));
    b.push_back(static_cast<std::byte>(v & 0xFFU));
  };
  auto be24 = [](std::vector<std::byte>& b, std::uint32_t v) {
    b.push_back(static_cast<std::byte>((v >> 16U) & 0xFFU));
    b.push_back(static_cast<std::byte>((v >> 8U) & 0xFFU));
    b.push_back(static_cast<std::byte>(v & 0xFFU));
  };
  auto be32 = [](std::vector<std::byte>& b, std::uint32_t v) {
    b.push_back(static_cast<std::byte>((v >> 24U) & 0xFFU));
    b.push_back(static_cast<std::byte>((v >> 16U) & 0xFFU));
    b.push_back(static_cast<std::byte>((v >> 8U) & 0xFFU));
    b.push_back(static_cast<std::byte>(v & 0xFFU));
  };

  std::vector<std::byte> chip;
  chip.push_back(std::byte{0xFA});
  chip.push_back(std::byte{0x00});
  chip.push_back(std::byte{0x00});
  chip.push_back(std::byte{5U});
  be16(chip, 0x000AU);
  be16(chip, 0x5E10U);
  chip.push_back(std::byte{32});
  be24(chip, 0x003900U);
  chip.push_back(std::byte{0x81});
  chip.push_back(std::byte{0x05});
  be16(chip, 0xC120U);
  chip.push_back(std::byte{0x82});
  be24(chip, muon::wire::fx3::kDefaultReg0);
  chip.push_back(std::byte{0x83});
  be24(chip, muon::wire::fx3::kDefaultReg1);

  const auto adm_bytes = static_cast<std::uint32_t>(chip.size());
  const auto adm_words = static_cast<std::uint16_t>(adm_bytes / 4U + 5U);
  std::vector<std::byte> frame;
  frame.push_back(std::byte{0xFF});
  frame.push_back(std::byte{0xAB});
  frame.push_back(std::byte{0x53});
  frame.push_back(static_cast<std::byte>(muon::wire::fx3::kUsbModeCosmic));
  be16(frame, frame_idx);
  frame.push_back(std::byte{0xD4});
  frame.push_back(static_cast<std::byte>(adm_idx));
  be32(frame, trig_id);

  be16(frame, muon::wire::fx3::kAdmHeaderPrefixBe);
  be16(frame, adm_words);
  be32(frame, trig_id);
  be32(frame, trig_id);
  be32(frame, adm_bytes);
  frame.insert(frame.end(), chip.begin(), chip.end());

  be32(frame, muon::wire::fx3::kAdmTrailerBe);
  be32(frame, trig_id * 1000U);
  be32(frame, muon::wire::fx3::kUsbTrailerBe);
  const std::uint32_t crc =
      muon::wire::fx3::ComputeCrc32Mpeg2(muon::wire::fx3::ByteSpan{frame.data(), frame.size()});
  be32(frame, crc);
  return frame;
}

}  // namespace

int main() {
  namespace fs = std::filesystem;
  const fs::path tmp_base =
      fs::path("/tmp") / ("muon_sdk_persist_" + std::to_string(static_cast<long>(::getpid())));
  std::error_code ec;
  fs::remove_all(tmp_base, ec);
  fs::create_directories(tmp_base / "cond", ec);

  muon::sdk::InstrumentRuntimeConfig cfg{};
  cfg.station_id = "desktop-case2-bench";
  cfg.conditions_dir = (tmp_base / "cond").string();
  cfg.synthetic_rate_hz = 120.0;
  cfg.enable_hv_controller = true;
  cfg.bench_hv_limit_v = 950.0;

  {
    muon::sdk::InstrumentRuntime rt(cfg);
    std::string err;
    EXPECT_TRUE(rt.Start(err));
    EXPECT_TRUE(rt.is_running());
    EXPECT_TRUE(rt.rpc_endpoint().rfind("inproc://", 0U) == 0U);
    EXPECT_TRUE(rt.slab_endpoint().rfind("inproc://", 0U) == 0U);

    // Idle + 0V HV -> safe to close
    muon::sdk::SafetyCloseCheck chk{};
    EXPECT_TRUE(rt.CanCloseSafely(&chk));
    EXPECT_TRUE(chk.can_close_safely && !chk.run_active && !chk.hv_energized);

    // On-demand pedestal calibration
    EXPECT_TRUE(rt.RunPedestal(80U, &err));

    // Start cosmic run -> CanCloseSafely MUST return false, and pipeline processes 6-plane frames!
  EXPECT_TRUE(rt.StartRun("lab-run-01", "cosmic", &err));
  EXPECT_TRUE(rt.is_run_active());
  EXPECT_TRUE(!rt.CanCloseSafely(&chk));
  EXPECT_TRUE(chk.run_active);

  auto json_u64 = [](const Json& v) -> std::uint64_t {
    if (v.is_number_unsigned() || v.is_number_integer()) {
      return v.get<std::uint64_t>();
    }
    if (v.is_string()) {
      const auto s = v.get<std::string>();
      return s.empty() ? 0ULL : std::stoull(s);
    }
    return 0ULL;
  };

  bool saw_pipeline_frames = false;
  for (int i = 0; i < 60; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    const auto st = Json::parse(rt.GetStatusJson());
    if (json_u64(st["pipeline"]["total_frames"]) > 0ULL &&
        st["pipeline_total_frames"].get<std::uint64_t>() > 0ULL) {
      saw_pipeline_frames = true;
      break;
    }
  }
  EXPECT_TRUE(saw_pipeline_frames);

  // Stop run -> safe again while HV is 0 V
  EXPECT_TRUE(rt.StopRun(&err));
  EXPECT_TRUE(!rt.is_run_active());
  EXPECT_TRUE(rt.CanCloseSafely(nullptr));

  // Energize HV above 50 V -> CanCloseSafely MUST return false; exceeding bench_hv_limit_v rejected!
  EXPECT_TRUE(!rt.SetHv("mesh_top", 1200.0, true, &err));
  EXPECT_TRUE(rt.SetHv("mesh_top", 820.0, true, &err));
  EXPECT_TRUE(!rt.CanCloseSafely(&chk));
  EXPECT_TRUE(chk.hv_energized && chk.max_hv_abs_v > 50.0);

  // Ramp HV off -> CanCloseSafely returns true again
  EXPECT_TRUE(rt.RampAllHvOff(&err));
  EXPECT_TRUE(rt.CanCloseSafely(nullptr));

  // Direct OEM WireFx3 injection + CallRpcJson verification across services
  for (std::uint16_t k = 0; k < 16; ++k) {
    const auto f = BuildExternalPartnerUsbFrame(static_cast<std::uint8_t>(k % 3U), k, 500U + k);
    EXPECT_TRUE(rt.PushWireFx3(f.data(), f.size(), 0ULL, &err));
  }

  std::string rpc_out;
  EXPECT_TRUE(rt.CallRpcJson("instrument", "GetOverview", "{}", rpc_out, &err));
  EXPECT_TRUE(Json::parse(rpc_out)["instrument"]["identity"]["instance_id"] ==
              "desktop-case2-bench");

  EXPECT_TRUE(rt.CallRpcJson("instrument", "GetStatus", "{}", rpc_out, &err));
  EXPECT_TRUE(Json::parse(rpc_out)["identity"]["instance_id"] == "desktop-case2-bench");

  EXPECT_TRUE(rt.CallRpcJson("instrument", "ListActions", "{}", rpc_out, &err));
  EXPECT_TRUE(Json::parse(rpc_out)["actions"].size() == 22U);

  EXPECT_TRUE(rt.CallRpcJson("pipeline", "GetTopology", "{}", rpc_out, &err));
  EXPECT_TRUE(Json::parse(rpc_out)["nodes"].size() >= 10U);

  EXPECT_TRUE(rt.CallRpcJson(
      "config", "GetStationConfig", "{\"include_raw_toml\":true,\"include_history\":true}",
      rpc_out, &err));
  EXPECT_TRUE(Json::parse(rpc_out)["station_id"] == "desktop-case2-bench");

    rt.Stop();
    EXPECT_TRUE(!rt.is_running());
  }

  // Verify persistent conditions.db in conditions_dir survives Stop() and preserves custom rows across Start()!
  {
    namespace v3 = muon::conditions::v3;
    const fs::path db_file = tmp_base / "cond" / "conditions.db";
    EXPECT_TRUE(fs::is_regular_file(db_file));
    std::unique_ptr<v3::SqliteConditionsStoreV3> wstore;
    std::string perr;
    EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenWriter(db_file.string(), wstore, perr));
    v3::ConditionMeta meta{};
    meta.author = "sdk_persist_test";
    meta.created_utc = "2026-12-22T00:00:00Z";
    meta.pedigree = "CALIBRATED";
    v3::ConditionDocument doc;
    EXPECT_TRUE(v3::ConditionDocument::FromJsonTreeString(
        v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1", meta, std::nullopt,
        R"({"trigger_chambers_min":3,"fired_strips_min":2,"window_ticks":24,"deadtime_ticks":0})",
        doc, perr));
    std::string marker_sha;
    EXPECT_TRUE(wstore->PutPayload(doc, v3::PayloadFormat::kJsonZst, 5000000000LL, marker_sha, perr));
    v3::WindowInsertSpec wi{};
    wi.condition_type = v3::PlanarTriggerLogic::kTypeId;
    wi.timeline = v3::kTimelineOnline;
    wi.valid_from_ns = 5000000000LL;
    wi.is_epoch_promotion = true;
    wi.epoch_id = 4U;
    wi.payload_sha256 = marker_sha;
    wi.committed_utc_ns = 5000000000LL;
    wi.author = "sdk_persist_test";
    std::uint64_t oseq = 0, lseq = 0;
    EXPECT_TRUE(wstore->InsertWindow(wi, oseq, lseq, perr));
    wstore.reset();

    muon::sdk::InstrumentRuntime rt2(cfg);
    std::string err2;
    EXPECT_TRUE(rt2.Start(err2));
    rt2.Stop();

    std::unique_ptr<v3::SqliteConditionsStoreV3> rstore;
    EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenReadOnly(db_file.string(), rstore, perr, true));
    std::optional<v3::EffectiveWindow> persisted;
    EXPECT_TRUE(rstore->Resolve(v3::PlanarTriggerLogic::kTypeId, v3::kTimelineOnline, false,
                                v3::kOpenEndedValidToNs - 1, persisted, perr));
    EXPECT_TRUE(persisted.has_value() && persisted->payload_sha256 == marker_sha);
  }
  fs::remove_all(tmp_base, ec);
  std::cout << "instrument.sdk_cpp_test PASS\n";
  return 0;
}
