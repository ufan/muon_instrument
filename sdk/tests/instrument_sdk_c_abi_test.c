#include "muon/sdk/instrument_sdk.h"

#if defined(ZMQ_VERSION) || defined(ASIO_VERSION) || defined(LIBUSB_API_VERSION) || \
    defined(HV_VERSION_H_) || defined(NLOHMANN_JSON_VERSION_MAJOR)
#error "Public instrument_sdk.h leaked internal third-party headers into C11 consumer!"
#endif

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK_C(cond)                                                     \
  do {                                                                    \
    if (!(cond)) {                                                        \
      fprintf(stderr, "C ABI FAIL [%s:%d]: %s\n", __FILE__, __LINE__, #cond); \
      return 1;                                                           \
    }                                                                     \
  } while (0)

int main(void) {
  muon_sdk_config_t cfg;
  muon_sdk_config_init(&cfg);
  cfg.station_id = "oem-c11-partner-bench";
  cfg.frame_source_mode = "external_push";
  cfg.bench_hv_limit_v = 900.0;

  muon_sdk_runtime_t* rt = muon_sdk_create(&cfg);
  CHECK_C(rt != NULL);
  CHECK_C(muon_sdk_start(rt) == 0);
  CHECK_C(muon_sdk_can_close_safely(rt) == 1);

  CHECK_C(muon_sdk_run_pedestal(rt, 50U) == 0);
  CHECK_C(muon_sdk_start_run(rt, "oem-run-1", "cosmic") == 0);
  CHECK_C(muon_sdk_can_close_safely(rt) == 0);

  /* Push a minimal raw byte buffer into SlabPublisher via C ABI */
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

  CHECK_C(muon_sdk_stop(rt) == 0);
  muon_sdk_destroy(rt);
  printf("instrument.sdk_c_abi_test PASS\n");
  return 0;
}
