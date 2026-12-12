#ifndef MUON_SDK_INSTRUMENT_SDK_H_
#define MUON_SDK_INSTRUMENT_SDK_H_

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Opaque handle to an in-process, daemon-free Muon Host Instrument Runtime (`inproc://`, zero TCP/IPC ports).
 * Suitable for `muon-desktop` Case 2 (direct-host loose testbench), OEM hardware-integration partners,
 * and internal bench tools (`ADR-022`).
 */
typedef struct muon_sdk_runtime muon_sdk_runtime_t;

/**
 * C99/C11 configuration structure for `muon_sdk_create`.
 * Zero-initialize or call `muon_sdk_config_init(&cfg)` before overriding fields.
 * Passing `NULL` to `muon_sdk_create(NULL)` starts a ready-to-run 6-plane cosmic bench runtime.
 */
typedef struct muon_sdk_config {
  const char* station_id;           /**< Optional station ID (default: "lab-desktop-bench") */
  const char* config_dir;           /**< Optional writable config dir for ConfigService */
  const char* pipeline_config_path; /**< Optional pipeline topology .toml file path */
  const char* topology_toml;        /**< Optional inline pipeline topology TOML string */
  const char* site_config_dir;      /**< Optional detector/site config directory */
  const char* frame_source_mode;    /**< "synthetic_cosmic" | "file_replay" | "external_push" */
  const char* replay_file_path;     /**< Optional .dat or .mcap path when replaying a file */
  const char* hv_bus_uri;           /**< Optional Modbus URI; NULL/empty uses in-memory SimModbus */
  double synthetic_rate_hz;         /**< Cosmic event generator rate in Hz (default: 25.0) */
  double bench_hv_limit_v;          /**< Bench HV ceiling magnitude in Volts (default: 1000.0) */
  int enable_hv_controller;         /**< 1 to host in-process HvService (default: 1), 0 to disable */
  uint32_t pipeline_workers;        /**< TBB worker threads for MuonCore (default: 1) */
} muon_sdk_config_t;

/** Populates `cfg` with safe default bench parameters. */
void muon_sdk_config_init(muon_sdk_config_t* cfg);

/** Creates a new runtime instance (not yet started). Pass `NULL` for defaults. */
muon_sdk_runtime_t* muon_sdk_create(const muon_sdk_config_t* cfg);

/** Starts the `inproc://` Backbone, OnlinePipeApp, ConfigService, and optional HvController. Returns 0 on success. */
int muon_sdk_start(muon_sdk_runtime_t* rt);

/** Stops active runs, tears down `inproc://` services, and joins worker threads. Returns 0 on success. */
int muon_sdk_stop(muon_sdk_runtime_t* rt);

/** Starts a cosmic or baseline acquisition run (`run_id` and `mode` may be NULL for defaults). Returns 0 on success. */
int muon_sdk_start_run(muon_sdk_runtime_t* rt, const char* run_id, const char* mode);

/** Stops the currently active acquisition run cleanly. Returns 0 on success. */
int muon_sdk_stop_run(muon_sdk_runtime_t* rt);

/** Executes an on-demand `0x0F` pedestal/baseline calibration capture for `duration_ms` (0 -> 400 ms default). Returns 0 on success. */
int muon_sdk_run_pedestal(muon_sdk_runtime_t* rt, uint32_t duration_ms);

/** Commands an HV channel setpoint (`|setpoint_v| <= bench_hv_limit_v`) and enable state (1=ON, 0=OFF). Returns 0 on success. */
int muon_sdk_set_hv(muon_sdk_runtime_t* rt,
                    const char* channel_id,
                    double setpoint_v,
                    int enable);

/**
 * Injects one or more raw `WireFx3` USB acquisition frame bytes directly into the zero-copy
 * `inproc://` SlabStore -> MuonCore pipeline (for OEM hardware-integration partners & custom USB3 feeders).
 * Returns 0 on success.
 */
int muon_sdk_push_wire_fx3(muon_sdk_runtime_t* rt,
                           const uint8_t* data,
                           size_t size_bytes,
                           uint64_t timestamp_ns);

/**
 * Window-close / teardown safety interlock check:
 * Returns 1 when safe to close (`!run_active && max_hv_abs_v <= 50.0`), or 0 when an active run
 * or energized HV (`|V| > 50 V`) requires safe standby / ramp-down first.
 */
int muon_sdk_can_close_safely(const muon_sdk_runtime_t* rt);

/**
 * Returns a newly allocated NUL-terminated JSON snapshot of runtime, DAQ, HV, safety-lock, and
 * MuonCore pipeline metrics. Caller MUST release with `muon_sdk_free_string()`.
 */
char* muon_sdk_get_status_json(const muon_sdk_runtime_t* rt);

/**
 * Invokes any hosted Backbone RPC service (`"station"`, `"daq"`, `"hv"`, `"pipeline"`, `"config"`,
 * or full `muon.v1.*Service` name) in-process via JSON transcoding.
 * On success (returns 0), `*response_json_out` holds a heap-allocated JSON string to be freed
 * via `muon_sdk_free_string()`.
 */
int muon_sdk_call_rpc_json(muon_sdk_runtime_t* rt,
                           const char* service,
                           const char* method,
                           const char* request_json,
                           char** response_json_out);

/** Releases a heap string returned by `muon_sdk_get_status_json` or `muon_sdk_call_rpc_json`. */
void muon_sdk_free_string(char* str);

/** Returns the last error message recorded on `rt` (valid until next mutating call on `rt` or destroy). */
const char* muon_sdk_last_error(const muon_sdk_runtime_t* rt);

/** Stops (if running) and destroys `rt`. Safe to call with `NULL`. */
void muon_sdk_destroy(muon_sdk_runtime_t* rt);

#ifdef __cplusplus
}  // extern "C"
#endif

#endif  // MUON_SDK_INSTRUMENT_SDK_H_
