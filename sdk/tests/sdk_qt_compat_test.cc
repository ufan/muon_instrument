#define signals public
#define slots
#define emit

#include "muon/sdk/instrument_runtime.hh"
#include "muon/sdk/client_session.hh"
#include "muon/sdk/instrument_sdk.h"

#if defined(ZMQ_VERSION) || defined(ASIO_VERSION) || defined(LIBUSB_API_VERSION) || \
    defined(HV_VERSION_H_) || defined(NLOHMANN_JSON_VERSION_MAJOR)
#error "Public Muon::InstrumentSdk headers leaked internal ZMQ/Asio/libusb/libhv/nlohmann_json headers!"
#endif

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#undef signals
#undef slots
#undef emit

#include "muon/backbone/backbone.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/telemetry.pb.h"

#define EXPECT_QT_SEAM(cond)                                                       \
  do {                                                                             \
    if (!(cond)) {                                                                 \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n"; \
      std::exit(1);                                                                \
    }                                                                              \
  } while (0)

namespace {

/// Minimal simulated `QApplication` main GUI event loop (`Qt::QueuedConnection` wakeup ->
/// `DrainPendingCallbacks()` strictly on the dedicated GUI thread).
class SimulatedQtEventLoop {
 public:
  void WakeupFromAnyThread() {
    wakeup_edges_.fetch_add(1U, std::memory_order_relaxed);
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (gui_tid_ != std::thread::id{} && std::this_thread::get_id() != gui_tid_) {
        bg_wakeup_count_.fetch_add(1U, std::memory_order_relaxed);
      }
      drain_signaled_ = true;
    }
    cv_.notify_one();
  }

  template <typename TPred, typename TDrainFn>
  bool RunGuiLoopUntil(std::chrono::milliseconds timeout, TDrainFn&& drain_fn, TPred&& done_pred) {
    const std::thread::id self_tid = std::this_thread::get_id();
    {
      std::lock_guard<std::mutex> lk(mu_);
      gui_tid_ = self_tid;
    }
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      if (done_pred()) {
        return true;
      }
      {
        std::unique_lock<std::mutex> lk(mu_);
        const auto now = std::chrono::steady_clock::now();
        if (now < deadline) {
          const auto step = std::min(
              std::chrono::duration_cast<std::chrono::system_clock::duration>(deadline - now),
              std::chrono::duration_cast<std::chrono::system_clock::duration>(
                  std::chrono::milliseconds(50)));
          // Use system_clock wait_until (pthread_cond_timedwait) rather than steady_clock
          // (pthread_cond_clockwait), which GCC 11 libtsan does not intercept cleanly.
          cv_.wait_until(lk, std::chrono::system_clock::now() + step,
                         [this]() { return drain_signaled_; });
        }
        drain_signaled_ = false;
      }
      drain_fn(self_tid);
      if (done_pred()) {
        return true;
      }
    }
    return done_pred();
  }

  std::uint64_t wakeup_edges() const noexcept {
    return wakeup_edges_.load(std::memory_order_relaxed);
  }
  std::uint64_t bg_wakeup_count() const noexcept {
    return bg_wakeup_count_.load(std::memory_order_relaxed);
  }

 private:
  std::mutex mu_;
  std::condition_variable cv_;
  bool drain_signaled_{false};
  std::thread::id gui_tid_{};
  std::atomic<std::uint64_t> wakeup_edges_{0U};
  std::atomic<std::uint64_t> bg_wakeup_count_{0U};
};

struct CAbiGuiProbe {
  SimulatedQtEventLoop loop;
  std::thread::id expected_gui_tid{};
  std::atomic<std::uint32_t> wrong_thread_hits{0U};
  std::atomic<std::uint64_t> max_frames_seen{0ULL};
  std::atomic<bool> saw_valid_metrics{false};
};

extern "C" void OnCAbiWakeup(void* user_data) {
  auto* probe = static_cast<CAbiGuiProbe*>(user_data);
  probe->loop.WakeupFromAnyThread();
}

extern "C" void OnCAbiPushSample(const char* topic,
                                 const char* proto_type,
                                 const uint8_t* proto_bytes,
                                 size_t proto_size,
                                 uint64_t received_utc_ms,
                                 void* user_data) {
  auto* probe = static_cast<CAbiGuiProbe*>(user_data);
  if (std::this_thread::get_id() != probe->expected_gui_tid) {
    probe->wrong_thread_hits.fetch_add(1U, std::memory_order_relaxed);
  }
  if (topic != nullptr && std::strcmp(topic, "state/pipeline/metrics") == 0 &&
      proto_type != nullptr &&
      std::strcmp(proto_type, "muon.v1.PipelineMetricsSnapshot") == 0 && proto_bytes != nullptr &&
      proto_size > 0U && received_utc_ms > 0ULL) {
    muon::v1::PipelineMetricsSnapshot snap;
    if (snap.ParseFromArray(proto_bytes, static_cast<int>(proto_size)) &&
        snap.pipeline_name() == "T1_standard_muon") {
      probe->max_frames_seen.store(snap.total_frames(), std::memory_order_release);
      if (snap.total_frames() > 0ULL) {
        probe->saw_valid_metrics.store(true, std::memory_order_release);
      }
    }
  }
}

void TestCase2InprocClientSessionOnGuiThread() {
  muon::sdk::InstrumentRuntimeConfig cfg{};
  cfg.station_id = "qt-seam-case2-inproc";
  cfg.synthetic_rate_hz = 120.0;
  cfg.telemetry_period_ms = 50U;
  cfg.enable_hv_controller = true;

  muon::sdk::InstrumentRuntime rt(cfg);
  std::string err;
  EXPECT_QT_SEAM(rt.Start(err));

  auto session = rt.CreateClientSession();
  EXPECT_QT_SEAM(session != nullptr);

  SimulatedQtEventLoop gui_loop;
  std::atomic<std::uint32_t> wrong_thread_callbacks{0U};
  std::atomic<std::uint64_t> decoded_metrics_callbacks{0ULL};
  std::atomic<std::uint64_t> latest_total_frames{0ULL};
  std::thread::id recorded_gui_tid{};

  session->SetWakeupNotifier([&gui_loop]() { gui_loop.WakeupFromAnyThread(); });

  const std::uint64_t sub_id = session->Subscribe(
      "state/pipeline/",
      [&](const muon::sdk::RawTopicSample& sample) {
        if (std::this_thread::get_id() != recorded_gui_tid) {
          wrong_thread_callbacks.fetch_add(1U, std::memory_order_relaxed);
        }
        EXPECT_QT_SEAM(sample.topic.rfind("state/pipeline/", 0U) == 0U);
        EXPECT_QT_SEAM(sample.received_utc_ms > 0ULL);
        if (sample.topic == "state/pipeline/metrics") {
          EXPECT_QT_SEAM(sample.proto_type == "muon.v1.PipelineMetricsSnapshot");
          muon::v1::PipelineMetricsSnapshot snap;
          EXPECT_QT_SEAM(snap.ParseFromArray(sample.proto_bytes.data(),
                                             static_cast<int>(sample.proto_bytes.size())));
          EXPECT_QT_SEAM(snap.pipeline_name() == "T1_standard_muon");
          latest_total_frames.store(snap.total_frames(), std::memory_order_release);
          decoded_metrics_callbacks.fetch_add(1ULL, std::memory_order_relaxed);
        }
      },
      /*deliver_on_drain=*/true);
  EXPECT_QT_SEAM(sub_id > 0ULL);
  EXPECT_QT_SEAM(session->Start(err));

  // Verify binary CallRpcProto (zero JSON!) for PipelineService/GetTopology.
  muon::v1::GetStatusRequest topo_req;
  topo_req.set_request_id("qt-proto-topo");
  std::string req_bytes;
  EXPECT_QT_SEAM(topo_req.SerializeToString(&req_bytes));
  std::vector<std::uint8_t> resp_bytes;
  EXPECT_QT_SEAM(session->CallRpcProto("pipeline", "GetTopology", req_bytes.data(),
                                       req_bytes.size(), resp_bytes, &err));
  muon::v1::PipelineTopologySnapshot topo_rep;
  EXPECT_QT_SEAM(
      topo_rep.ParseFromArray(resp_bytes.data(), static_cast<int>(resp_bytes.size())));
  EXPECT_QT_SEAM(topo_rep.pipeline_name() == "T1_standard_muon");
  EXPECT_QT_SEAM(topo_rep.nodes_size() >= 10);

  // Start run -> CanCloseSafely becomes false, and dedicated GUI thread drains binary push frames.
  EXPECT_QT_SEAM(rt.StartRun("qt-run-01", "cosmic", &err));
  muon::sdk::SafetyCloseCheck close_chk{};
  EXPECT_QT_SEAM(!session->CanCloseSafely(&close_chk));
  EXPECT_QT_SEAM(close_chk.run_active);

  bool ok_gui = false;
  std::thread gui_thread([&]() {
    recorded_gui_tid = std::this_thread::get_id();
    ok_gui = gui_loop.RunGuiLoopUntil(
        std::chrono::milliseconds(12000),
        [&](std::thread::id tid) {
          EXPECT_QT_SEAM(std::this_thread::get_id() == tid);
          (void)session->DrainPendingCallbacks(64U);
        },
        [&]() {
          return decoded_metrics_callbacks.load(std::memory_order_acquire) >= 1ULL &&
                 latest_total_frames.load(std::memory_order_acquire) > 0ULL;
        });
  });
  gui_thread.join();

  EXPECT_QT_SEAM(ok_gui);
  EXPECT_QT_SEAM(wrong_thread_callbacks.load() == 0U);
  EXPECT_QT_SEAM(gui_loop.wakeup_edges() >= 1ULL);
  EXPECT_QT_SEAM(gui_loop.bg_wakeup_count() >= 1ULL);

  // Unsubscribe MUST cancel any pending queued items and deliver zero further callbacks.
  session->Unsubscribe(sub_id);
  const std::uint64_t count_after_unsub = decoded_metrics_callbacks.load();
  std::this_thread::sleep_for(std::chrono::milliseconds(120));
  EXPECT_QT_SEAM(session->DrainPendingCallbacks(64U) == 0U);
  EXPECT_QT_SEAM(decoded_metrics_callbacks.load() == count_after_unsub);

  EXPECT_QT_SEAM(rt.StopRun(&err));
  EXPECT_QT_SEAM(session->CanCloseSafely(&close_chk));
  EXPECT_QT_SEAM(close_chk.can_close_safely);

  // Intentionally call rt.Stop() BEFORE session->Stop() to verify deadlock-free teardown order!
  rt.Stop();
  session->Stop();
}

void TestCase1RemoteBackboneClientSessionIpc() {
  const std::string sock_dir =
      "/tmp/muon_qt_seam_ipc_" + std::to_string(::getpid());
  std::filesystem::create_directories(sock_dir);
  const std::string rpc_ep = "ipc://" + sock_dir + "/station_rpc.ipc";
  const std::string state_ep = "ipc://" + sock_dir + "/pipe_state.ipc";

  muon::backbone::BackboneContext server_ctx(1);
  muon::backbone::ControlServer srv(server_ctx, rpc_ep);
  srv.register_handler<muon::v1::ListArchiveCatalogRequest, muon::v1::ListArchiveCatalogResponse>(
      "workbench_replay", "ListArchiveCatalog",
      [](const muon::backbone::ControlContext&, const muon::v1::ListArchiveCatalogRequest&,
         muon::v1::ListArchiveCatalogResponse& rep) {
        rep.set_archive_root("/data/muon/shentie");
        auto* e = rep.add_entries();
        e->set_entry_id("shentie-dev3-run42");
        e->set_device_id("device_3");
        return muon::backbone::ControlStatus::Ok();
      });
  srv.start();

  muon::backbone::StatePublisher pub(server_ctx, state_ep);
  muon::v1::PipelineMetricsSnapshot pre_lvc;
  pre_lvc.set_pipeline_name("T1_remote_ipc_station");
  pre_lvc.set_run_id("remote-run-99");
  pre_lvc.set_total_frames(512ULL);
  pre_lvc.set_total_tracks(128ULL);
  pub.publish_proto("state/pipeline/metrics", pre_lvc);
  pub.start();

  muon::sdk::RemoteSessionEndpoints eps{};
  eps.station_id = "remote-station-01";
  eps.replay_rpc_endpoint = rpc_ep;
  eps.pipe_state_endpoint = state_ep;

  auto remote_sess = muon::sdk::CreateBackboneClientSession(eps);
  EXPECT_QT_SEAM(remote_sess != nullptr);

  SimulatedQtEventLoop gui_loop;
  std::atomic<bool> got_remote_lvc{false};
  std::thread::id gui_tid{};

  remote_sess->SetWakeupNotifier([&gui_loop]() { gui_loop.WakeupFromAnyThread(); });
  const auto sub_id = remote_sess->Subscribe(
      "state/pipeline/", [&](const muon::sdk::RawTopicSample& sample) {
        EXPECT_QT_SEAM(std::this_thread::get_id() == gui_tid);
        if (sample.topic == "state/pipeline/metrics") {
          EXPECT_QT_SEAM(sample.proto_type == "muon.v1.PipelineMetricsSnapshot");
          muon::v1::PipelineMetricsSnapshot decoded;
          EXPECT_QT_SEAM(decoded.ParseFromArray(sample.proto_bytes.data(),
                                                static_cast<int>(sample.proto_bytes.size())));
          if (decoded.pipeline_name() == "T1_remote_ipc_station" &&
              decoded.total_frames() == 512ULL && decoded.total_tracks() == 128ULL) {
            got_remote_lvc.store(true, std::memory_order_release);
          }
        }
      });
  EXPECT_QT_SEAM(sub_id > 0ULL);

  std::string err;
  EXPECT_QT_SEAM(remote_sess->Start(err));

  // Verify binary CallRpcProto + CallRpcJson against WorkbenchReplayService over ipc://
  muon::v1::ListArchiveCatalogRequest cat_req;
  std::string cat_req_bytes;
  EXPECT_QT_SEAM(cat_req.SerializeToString(&cat_req_bytes));
  std::vector<std::uint8_t> cat_resp_bytes;
  EXPECT_QT_SEAM(remote_sess->CallRpcProto("workbench_replay", "ListArchiveCatalog",
                                           cat_req_bytes.data(), cat_req_bytes.size(),
                                           cat_resp_bytes, &err));
  muon::v1::ListArchiveCatalogResponse cat_resp;
  EXPECT_QT_SEAM(
      cat_resp.ParseFromArray(cat_resp_bytes.data(), static_cast<int>(cat_resp_bytes.size())));
  EXPECT_QT_SEAM(cat_resp.entries_size() == 1 &&
                 cat_resp.entries(0).entry_id() == "shentie-dev3-run42");

  std::string json_resp;
  EXPECT_QT_SEAM(remote_sess->CallRpcJson("workbench_replay", "ListArchiveCatalog", "{}",
                                          json_resp, &err));
  EXPECT_QT_SEAM(json_resp.find("shentie-dev3-run42") != std::string::npos);

  bool ok_remote_gui = false;
  std::thread gui_thread([&]() {
    gui_tid = std::this_thread::get_id();
    ok_remote_gui = gui_loop.RunGuiLoopUntil(
        std::chrono::milliseconds(10000),
        [&](std::thread::id) { (void)remote_sess->DrainPendingCallbacks(32U); },
        [&]() { return got_remote_lvc.load(std::memory_order_acquire); });
  });
  gui_thread.join();
  EXPECT_QT_SEAM(ok_remote_gui);

  muon::sdk::SafetyCloseCheck remote_chk{};
  EXPECT_QT_SEAM(remote_sess->CanCloseSafely(&remote_chk));
  EXPECT_QT_SEAM(remote_chk.reason == "remote_session_detach_safe");

  remote_sess->Stop();
  pub.stop();
  srv.stop();
  server_ctx.shutdown();
  std::error_code ec;
  std::filesystem::remove_all(sock_dir, ec);
}

void TestGatewayFactorySeamAndCAbiPushHooks() {
  // 1. Gateway factory seam remains HTTP-free by default and supports external adapter registration.
  std::string gw_err;
  muon::sdk::GatewaySessionConfig gw_cfg{};
  gw_cfg.base_url = "https://station-01.example/api/v1";
  EXPECT_QT_SEAM(muon::sdk::CreateGatewayClientSession(gw_cfg, &gw_err) == nullptr);
  EXPECT_QT_SEAM(gw_err.find("ADR-019") != std::string::npos);

  bool factory_invoked = false;
  muon::sdk::RegisterGatewayClientSessionFactory(
      [&](const muon::sdk::GatewaySessionConfig& c) -> std::unique_ptr<muon::sdk::IClientSession> {
        factory_invoked = (c.base_url == "https://station-01.example/api/v1");
        return nullptr;
      });
  (void)muon::sdk::CreateGatewayClientSession(gw_cfg, &gw_err);
  EXPECT_QT_SEAM(factory_invoked);
  muon::sdk::RegisterGatewayClientSessionFactory({});

  // 2. C ABI event-loop wakeup & binary push hooks (`muon_sdk_set_wakeup_hook`,
  //    `muon_sdk_subscribe_push`, `muon_sdk_drain_callbacks`, `muon_sdk_call_rpc_proto`).
  muon_sdk_config_t c_cfg;
  muon_sdk_config_init(&c_cfg);
  c_cfg.station_id = "qt-c-abi-push-bench";
  c_cfg.synthetic_rate_hz = 120.0;

  muon_sdk_runtime_t* c_rt = muon_sdk_create(&c_cfg);
  EXPECT_QT_SEAM(c_rt != nullptr);

  CAbiGuiProbe probe{};
  // Register wakeup & subscription BEFORE muon_sdk_start to verify pre-start hook binding too!
  EXPECT_QT_SEAM(muon_sdk_set_wakeup_hook(c_rt, &OnCAbiWakeup, &probe) == 0);
  const uint64_t c_sub =
      muon_sdk_subscribe_push(c_rt, "state/pipeline/", &OnCAbiPushSample, &probe);
  EXPECT_QT_SEAM(c_sub > 0ULL);

  EXPECT_QT_SEAM(muon_sdk_start(c_rt) == 0);
  EXPECT_QT_SEAM(muon_sdk_start_run(c_rt, "c-abi-gui-run", "cosmic") == 0);

  uint8_t* proto_resp = nullptr;
  size_t proto_resp_sz = 0U;
  EXPECT_QT_SEAM(muon_sdk_call_rpc_proto(c_rt, "daq", "GetStatus", nullptr, 0U, &proto_resp,
                                         &proto_resp_sz) == 0);
  EXPECT_QT_SEAM(proto_resp != nullptr && proto_resp_sz > 0U);
  muon::v1::DaqStatus c_daq;
  EXPECT_QT_SEAM(c_daq.ParseFromArray(proto_resp, static_cast<int>(proto_resp_sz)));
  EXPECT_QT_SEAM(c_daq.run_id() == "c-abi-gui-run");
  muon_sdk_free_bytes(proto_resp);

  bool ok_c_gui = false;
  std::thread c_gui_thread([&]() {
    probe.expected_gui_tid = std::this_thread::get_id();
    ok_c_gui = probe.loop.RunGuiLoopUntil(
        std::chrono::milliseconds(12000),
        [&](std::thread::id) { (void)muon_sdk_drain_callbacks(c_rt, 64U); },
        [&]() { return probe.saw_valid_metrics.load(std::memory_order_acquire); });
  });
  c_gui_thread.join();

  EXPECT_QT_SEAM(ok_c_gui);
  EXPECT_QT_SEAM(probe.wrong_thread_hits.load() == 0U);
  EXPECT_QT_SEAM(probe.loop.wakeup_edges() >= 1ULL);

  EXPECT_QT_SEAM(muon_sdk_unsubscribe_push(c_rt, c_sub) == 0);
  EXPECT_QT_SEAM(muon_sdk_stop_run(c_rt) == 0);
  EXPECT_QT_SEAM(muon_sdk_stop(c_rt) == 0);
  muon_sdk_destroy(c_rt);
}

}  // namespace

int main() {
  TestCase2InprocClientSessionOnGuiThread();
  TestCase1RemoteBackboneClientSessionIpc();
  TestGatewayFactorySeamAndCAbiPushHooks();
  std::cout << "instrument.sdk_qt_compat_test PASS\n";
  return 0;
}
