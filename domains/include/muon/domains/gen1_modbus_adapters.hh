#pragma once

#include "muon/domains/controllers.hh"
#include "muon/hal/device_map.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/hal/trace_replay.hh"

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

namespace muon::domains {

// IEEE-754 big-endian word-pair (ABCD) helpers used by Gen-1 COTS gateways/sensors.
void EncodeFloatAbcd(float value, std::uint16_t& hi_out, std::uint16_t& lo_out) noexcept;
[[nodiscard]] bool TryDecodeFloatAbcd(std::uint16_t hi, std::uint16_t lo, float& out) noexcept;
[[nodiscard]] float DecodeFloatAbcd(std::uint16_t hi, std::uint16_t lo) noexcept;

class Gen1LvModbusAdapter {
 public:
  Gen1LvModbusAdapter(std::shared_ptr<hal::IModbusClient> client, std::uint8_t unit_id);

  bool PollInputs(LvPlantInputs& out, std::string& err);
  bool ApplyOutputs(const LvPlantOutputs& outputs, std::string& err);

  static void SeedSimRegisters(hal::SimModbusBus& bus,
                               std::uint8_t unit_id,
                               const LvController& ref_lv);

 private:
  std::shared_ptr<hal::IModbusClient> client_;
  std::uint8_t unit_id_;
  bool have_prev_outputs_{false};
  LvPlantOutputs prev_outputs_{};
};

class Gen1HvModbusAdapter {
 public:
  Gen1HvModbusAdapter(std::shared_ptr<hal::IModbusClient> client, std::uint8_t unit_id);

  bool PollInputs(HvPlantInputs& out, std::string& err);
  bool PollInitialConfig(HvPlantOutputs& cfg_out, std::string& err);
  bool ApplyOutputs(const HvPlantOutputs& outputs, std::string& err);

  static void SeedSimInputRegisters(hal::SimModbusBus& bus,
                                    std::uint8_t unit_id,
                                    const std::array<double, 4>& voltage_v,
                                    const std::array<double, 4>& current_na,
                                    const std::array<bool, 4>& tripped = {false, false, false,
                                                                          false});

 private:
  std::shared_ptr<hal::IModbusClient> client_;
  std::uint8_t unit_id_;
  bool have_prev_outputs_{false};
  HvPlantOutputs prev_outputs_{};
};

class Gen1GasModbusAdapter {
 public:
  Gen1GasModbusAdapter(std::shared_ptr<hal::IModbusClient> mfc_client,
                       std::uint8_t mfc_unit_id,
                       std::shared_ptr<hal::IModbusClient> usrio_client,
                       std::uint8_t usrio_unit_id,
                       double flow_out_gas_factor = 1.0,
                       bool pressure_sensor_installed = true);

  bool PollInputs(GasPlantInputs& out, std::string& err);
  bool ApplyOutputs(const GasPlantOutputs& outputs, std::string& err);

  [[nodiscard]] double flow_out_gas_factor() const noexcept { return flow_out_gas_factor_; }
  [[nodiscard]] bool pressure_sensor_installed() const noexcept {
    return pressure_sensor_installed_;
  }

  static void SeedSimRegisters(hal::SimModbusBus& mfc_bus,
                               std::uint8_t mfc_unit_id,
                               hal::SimModbusBus& usrio_bus,
                               std::uint8_t usrio_unit_id,
                               double flow_in_sccm,
                               double flow_set_sccm,
                               double flow_out_sccm,
                               double flow_sum_sccm,
                               double box_pressure_kpa,
                               bool mfc_open,
                               bool outlet_valve_open);

 private:
  std::shared_ptr<hal::IModbusClient> mfc_client_;
  std::uint8_t mfc_unit_id_;
  std::shared_ptr<hal::IModbusClient> usrio_client_;
  std::uint8_t usrio_unit_id_;
  double flow_out_gas_factor_{1.0};
  bool pressure_sensor_installed_{true};
  bool have_prev_outputs_{false};
  GasPlantOutputs prev_outputs_{};
};

class Gen1EnvModbusAdapter {
 public:
  Gen1EnvModbusAdapter(std::shared_ptr<hal::IModbusClient> client,
                       std::uint8_t unit_id,
                       std::string driver_model = "gen1_env_th10sb");

  bool PollInputs(EnvPlantInputs& out, std::string& err);

  [[nodiscard]] const std::string& driver_model() const noexcept { return driver_model_; }

  static void SeedSimTh10sbRegisters(hal::SimModbusBus& bus,
                                     std::uint8_t unit_id,
                                     double temperature_c,
                                     double humidity_rh);

  static void SeedSimFloat100Registers(hal::SimModbusBus& bus,
                                       std::uint8_t unit_id,
                                       double temperature_c,
                                       double humidity_rh);

 private:
  std::shared_ptr<hal::IModbusClient> client_;
  std::uint8_t unit_id_;
  std::string driver_model_;
};

class Gen1VibrationModbusAdapter {
 public:
  Gen1VibrationModbusAdapter(std::shared_ptr<hal::IModbusClient> client,
                             std::uint8_t unit_id,
                             double velocity_scale = 0.01);

  bool PollInputs(VibrationPlantInputs& out, std::string& err);

  static void SeedSimRegisters(hal::SimModbusBus& bus,
                               std::uint8_t unit_id,
                               const hal::VibrationSnapshot& snap,
                               double velocity_scale = 0.01);

 private:
  std::shared_ptr<hal::IModbusClient> client_;
  std::uint8_t unit_id_;
  double velocity_scale_{0.01};
};

class Gen1PoseModbusAdapter {
 public:
  Gen1PoseModbusAdapter(std::shared_ptr<hal::IModbusClient> client,
                        std::uint8_t unit_id,
                        std::array<int, 3> axis_map = {0, 1, 2},
                        std::array<double, 3> axis_sign = {1.0, 1.0, 1.0},
                        std::array<double, 3> mount_rpy_deg = {0.0, 0.0, 0.0});

  bool PollInputs(PosePlantInputs& out, std::string& err);
  bool ApplyOutputs(const PosePlantOutputs& outputs, std::string& err);

  static void SeedSimRegisters(hal::SimModbusBus& bus,
                               std::uint8_t unit_id,
                               double roll_deg,
                               double pitch_deg,
                               double yaw_deg,
                               double temp_c = 25.0);

 private:
  std::shared_ptr<hal::IModbusClient> client_;
  std::uint8_t unit_id_;
  std::array<int, 3> axis_map_{0, 1, 2};
  std::array<double, 3> axis_sign_{1.0, 1.0, 1.0};
  std::array<double, 3> mount_rpy_deg_{0.0, 0.0, 0.0};
};

// Resolves a client from DeviceMap using BusConfig::EffectiveClientUri() (mux_listen_uri if shared).
[[nodiscard]] std::shared_ptr<hal::IModbusClient> MakeClientForDeviceBinding(
    const hal::DeviceMap& map,
    const hal::DeviceBinding& binding,
    std::shared_ptr<hal::SimModbusBus> sim_bus = nullptr);

}  // namespace muon::domains
