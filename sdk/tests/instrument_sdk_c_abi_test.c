#define _POSIX_C_SOURCE 200809L
#include "muon/sdk/instrument_sdk.h"

#if defined(ZMQ_VERSION) || defined(ASIO_VERSION) || defined(LIBUSB_API_VERSION) || \
    defined(HV_VERSION_H_) || defined(NLOHMANN_JSON_VERSION_MAJOR)
#error "Public instrument_sdk.h leaked internal third-party headers into C11 consumer!"
#endif

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define CHECK_C(cond)                                                     \
  do {                                                                    \
    if (!(cond)) {                                                        \
      fprintf(stderr, "C ABI FAIL [%s:%d]: %s\n", __FILE__, __LINE__, #cond); \
      return 1;                                                           \
    }                                                                     \
  } while (0)

typedef struct c_push_state {
  volatile int wakeups;
  volatile int daq_samples;
} c_push_state_t;

static void on_c_wakeup(void* user_data) {
  c_push_state_t* st = (c_push_state_t*)user_data;
  st->wakeups += 1;
}

static void on_c_push(const char* topic,
                      const char* proto_type,
                      const uint8_t* proto_bytes,
                      size_t proto_size,
                      uint64_t received_utc_ms,
                      void* user_data) {
  c_push_state_t* st = (c_push_state_t*)user_data;
  if (topic != NULL && strcmp(topic, "state/daq/status") == 0 && proto_type != NULL &&
      strcmp(proto_type, "muon.v1.DaqStatus") == 0 && proto_bytes != NULL && proto_size > 0U &&
      received_utc_ms > 0ULL) {
    st->daq_samples += 1;
  }
}

int main(void) {
  CHECK_C(muon_sdk_abi_version() == MUON_SDK_ABI_VERSION);

  /* Reject incompatible future major ABI version cleanly */
  muon_sdk_config_t bad_cfg;
  muon_sdk_config_init(&bad_cfg);
  bad_cfg.abi_version = 999U;
  CHECK_C(muon_sdk_create(&bad_cfg) == NULL);

  muon_sdk_config_t cfg;
  muon_sdk_config_init(&cfg);
  CHECK_C(cfg.struct_size == (uint32_t)sizeof(muon_sdk_config_t));
  CHECK_C(cfg.abi_version == MUON_SDK_ABI_VERSION);
  cfg.station_id = "oem-c11-partner-bench";
  cfg.deployment_profile = "lab";
  cfg.frame_source_mode = "external_push";
  cfg.bench_hv_limit_v = 900.0;

  muon_sdk_runtime_t* rt = muon_sdk_create(&cfg);
  CHECK_C(rt != NULL);
  c_push_state_t push_st = {0, 0};
  CHECK_C(muon_sdk_set_wakeup_hook(rt, on_c_wakeup, &push_st) == 0);
  uint64_t sub_id = muon_sdk_subscribe_push(rt, "state/daq/", on_c_push, &push_st);
  CHECK_C(sub_id > 0ULL);
  CHECK_C(muon_sdk_start(rt) == 0);
  CHECK_C(muon_sdk_can_close_safely(rt) == 1);

  for (int attempt = 0; attempt < 30 && push_st.daq_samples == 0; ++attempt) {
    struct timespec ts = {0, 15 * 1000 * 1000};
    nanosleep(&ts, NULL);
    (void)muon_sdk_drain_callbacks(rt, 32U);
  }
  CHECK_C(push_st.wakeups >= 1);
  CHECK_C(push_st.daq_samples >= 1);
  CHECK_C(muon_sdk_unsubscribe_push(rt, sub_id) == 0);

  CHECK_C(muon_sdk_run_pedestal(rt, 50U) == 0);
  CHECK_C(muon_sdk_start_run(rt, "oem-run-1", "cosmic") == 0);
  CHECK_C(muon_sdk_can_close_safely(rt) == 0);

  /* Push a minimal raw byte buffer into DataPublisher via C ABI */
  uint8_t dummy_fx3[64];
  memset(dummy_fx3, 0, sizeof(dummy_fx3));
  CHECK_C(muon_sdk_push_wire_fx3(rt, dummy_fx3, sizeof(dummy_fx3), 123456ULL) == 0);

  CHECK_C(muon_sdk_stop_run(rt) == 0);
  CHECK_C(muon_sdk_can_close_safely(rt) == 1);

  /* Energize HV via C ABI -> safety guard locks window close */
  CHECK_C(muon_sdk_set_hv(rt, "mesh_top", 750.0, 1) == 0);
  CHECK_C(muon_sdk_can_close_safely(rt) == 0);
  CHECK_C(muon_sdk_set_hv(rt, "mesh_top", 0.0, 0) == 0);

  char* status_json = muon_sdk_get_status_json(rt);
  CHECK_C(status_json != NULL);
  CHECK_C(strstr(status_json, "oem-c11-partner-bench") != NULL);
  muon_sdk_free_string(status_json);

  char* rpc_json = NULL;
  CHECK_C(muon_sdk_call_rpc_json(rt, "config", "GetStationConfig",
                                 "{\"include_raw_toml\":true}", &rpc_json) == 0);
  CHECK_C(rpc_json != NULL);
  CHECK_C(strstr(rpc_json, "oem-c11-partner-bench") != NULL);
  muon_sdk_free_string(rpc_json);

  /* Verify real InstrumentControlService/QueryJournal over C11 ABI (zero stubbed RPCs) */
  rpc_json = NULL;
  CHECK_C(muon_sdk_call_rpc_json(rt, "instrument", "QueryJournal", "{\"limit\":10}", &rpc_json) ==
          0);
  CHECK_C(rpc_json != NULL);
  CHECK_C(strstr(rpc_json, "entries") != NULL);
  muon_sdk_free_string(rpc_json);

  CHECK_C(muon_sdk_stop(rt) == 0);
  muon_sdk_destroy(rt);
  printf("instrument.sdk_c_abi_test PASS\n");
  return 0;
}
