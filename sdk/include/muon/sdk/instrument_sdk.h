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
 * native C/C++/Qt6 presenters, and internal bench tools (`ADR-022`).
 */
typedef struct muon_sdk_runtime muon_sdk_runtime_t;

/**
 * Edge-triggered event-loop wakeup callback fired from a background I/O thread whenever newly
 * queued binary Protobuf push samples become available for `muon_sdk_drain_callbacks()`.
 */
typedef void (*muon_sdk_wakeup_fn)(void* user_data);

/**
 * Binary Protobuf push-subscription callback invoked synchronously on the caller/GUI thread
 * during `muon_sdk_drain_callbacks()`.
 */
typedef void (*muon_sdk_push_callback_fn)(const char* topic,
                                          const char* proto_type,
                                          const uint8_t* proto_bytes,
                                          size_t proto_size,
                                          uint64_t received_utc_ms,
                                          void* user_data);

#define MUON_SDK_ABI_VERSION 1U

/**
 * C99/C11 evolvable v1 configuration structure for `muon_sdk_create` (`SOVERSION 1`, `ADR-023` §3).
 * Always call `muon_sdk_config_init(&cfg)` before overriding fields so `struct_size` and
 * `abi_version` are stamped for forward/backward ABI compatibility.
 * Passing `NULL` to `muon_sdk_create(NULL)` starts a ready-to-run 6-plane cosmic bench runtime.
 */
typedef struct muon_sdk_config {
  uint32_t struct_size;             /**< Size of this struct (`sizeof(muon_sdk_config_t)`) */
  uint32_t abi_version;             /**< C ABI version (`MUON_SDK_ABI_VERSION`) */
  const char* station_id;           /**< Optional station ID (default: "lab-desktop-bench") */
  const char* config_dir;           /**< Optional writable config dir for ConfigService */
  const char* pipeline_config_path; /**< Optional pipeline topology .toml file path */
  const char* topology_toml;        /**< Optional inline pipeline topology TOML string */
  const char* site_config_dir;      /**< Optional detector/site config directory */
  const char* frame_source_mode;    /**< "synthetic_cosmic" | "file_replay" | "external_push" | "fx3_usb" */
  const char* replay_file_path;     /**< Optional .dat or .mcap path when replaying a file */
  const char* hv_bus_uri;           /**< Optional Modbus URI; NULL/empty uses in-memory SimModbus */
  double synthetic_rate_hz;         /**< Cosmic event generator rate in Hz (default: 30.0) */
  double bench_hv_limit_v;          /**< Bench HV ceiling magnitude in Volts (default: 1000.0) */
  int enable_hv_controller;         /**< 1 to host in-process HvService (default: 1), 0 for daq_only */
  uint32_t pipeline_workers;        /**< TBB worker threads for MuonCore (default: 1) */
  const char* deployment_profile;   /**< Optional T2 profile ("lab" | "daq_only" | "qc_bench") */
  const char* daq_output_dir;       /**< Optional MCAP output directory (NULL/empty disables disk write) */
} muon_sdk_config_t;

/** Returns the compiled C ABI version (`MUON_SDK_ABI_VERSION`). */
uint32_t muon_sdk_abi_version(void);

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
 * Registers (or clears when `wakeup_fn == NULL`) an edge-triggered GUI/main-loop wakeup hook on `rt`.
 * Returns 0 on success, -1 on error.
 */
int muon_sdk_set_wakeup_hook(muon_sdk_runtime_t* rt,
                             muon_sdk_wakeup_fn wakeup_fn,
                             void* user_data);

/**
 * Subscribes to binary Protobuf push updates matching `topic_prefix` (NULL or "" subscribes to all topics).
 * Pending samples are delivered on the caller's thread during `muon_sdk_drain_callbacks()`.
 * Returns a non-zero subscription ID (`> 0`) on success, or `0` on failure.
 */
uint64_t muon_sdk_subscribe_push(muon_sdk_runtime_t* rt,
                                 const char* topic_prefix,
                                 muon_sdk_push_callback_fn callback_fn,
                                 void* user_data);

/**
 * Unsubscribes a push subscription created by `muon_sdk_subscribe_push()`.
 * Guarantees no further queued callbacks for `sub_id` will execute after returning.
 * Returns 0 on success, -1 on error.
 */
int muon_sdk_unsubscribe_push(muon_sdk_runtime_t* rt, uint64_t sub_id);

/**
 * Drains up to `max_items` (`0` uses default `256`) queued push callbacks on the calling thread.
 * Returns the number of callbacks invoked.
 */
size_t muon_sdk_drain_callbacks(muon_sdk_runtime_t* rt, size_t max_items);

/**
 * Invokes any hosted Backbone RPC service using binary Protobuf request/response payloads
 * (zero JSON transcoding). On success (returns 0), `*response_bytes_out` holds a heap-allocated
 * buffer of `*response_size_out` bytes to be freed via `muon_sdk_free_bytes()`.
 */
int muon_sdk_call_rpc_proto(muon_sdk_runtime_t* rt,
                            const char* service,
                            const char* method,
                            const uint8_t* request_bytes,
                            size_t request_size,
                            uint8_t** response_bytes_out,
                            size_t* response_size_out);

/** Releases a heap byte buffer returned by `muon_sdk_call_rpc_proto`. */
void muon_sdk_free_bytes(uint8_t* bytes);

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
