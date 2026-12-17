#include "muon/domains/gen1_modbus_adapters.hh"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <utility>
#include <vector>

namespace muon::domains {

namespace {

bool EnsureClientConnected(hal::IModbusClient* client, std::string& err) {
  if (client == nullptr) {
    err = "null IModbusClient";
    return false;
  }
  if (client->IsConnected()) {
    return true;
  }
  return client->Connect(err);
}

std::int32_t CombineInt32Be(std::uint16_t hi, std::uint16_t lo) noexcept {
  const std::uint32_t u =
      (static_cast<std::uint32_t>(hi) << 16U) | static_cast<std::uint32_t>(lo);
  return static_cast<std::int32_t>(u);
}

void SplitInt32Be(std::int32_t val, std::uint16_t& hi_out, std::uint16_t& lo_out) noexcept {
  const auto u = static_cast<std::uint32_t>(val);
  hi_out = static_cast<std::uint16_t>((u >> 16U) & 0xFFFFU);
  lo_out = static_cast<std::uint16_t>(u & 0xFFFFU);
}

std::uint16_t ClampU16(double v) noexcept {
  if (!std::isfinite(v) || v <= 0.0) return 0U;
  if (v >= 65535.0) return 65535U;
  return static_cast<std::uint16_t>(std::llround(v));
}

std::int16_t ClampI16(double v) noexcept {
  if (!std::isfinite(v)) return 0;
  if (v >= 32767.0) return 32767;
  if (v <= -32768.0) return -32768;
  return static_cast<std::int16_t>(std::llround(v));
}

}  // namespace

void EncodeFloatAbcd(float value, std::uint16_t& hi_out, std::uint16_t& lo_out) noexcept {
  std::uint32_t bits = 0U;
  static_assert(sizeof(bits) == sizeof(value), "IEEE-754 32-bit float expected");
  std::memcpy(&bits, &value, sizeof(bits));
  hi_out = static_cast<std::uint16_t>((bits >> 16U) & 0xFFFFU);
  lo_out = static_cast<std::uint16_t>(bits & 0xFFFFU);
}

bool TryDecodeFloatAbcd(std::uint16_t hi, std::uint16_t lo, float& out) noexcept {
  const std::uint32_t bits =
      (static_cast<std::uint32_t>(hi) << 16U) | static_cast<std::uint32_t>(lo);
  float val = 0.0F;
  std::memcpy(&val, &bits, sizeof(val));
  if (!std::isfinite(val)) {
    return false;
  }
  out = val;
  return true;
}

float DecodeFloatAbcd(std::uint16_t hi, std::uint16_t lo) noexcept {
  float val = 0.0F;
  return TryDecodeFloatAbcd(hi, lo, val) ? val : 0.0F;
}

std::shared_ptr<hal::IModbusClient> MakeClientForDeviceBinding(
    const hal::DeviceMap& map,
    const hal::DeviceBinding& binding,
    std::shared_ptr<hal::SimModbusBus> sim_bus) {
  const auto* bus = map.FindBus(binding.bus_id);
  if (bus == nullptr) {
    return nullptr;
  }
  const std::string uri = sim_bus ? ("sim://" + binding.bus_id) : bus->EffectiveClientUri();
  auto up = hal::MakeModbusClient(uri, bus->timeout_ms, std::move(sim_bus));
  return std::shared_ptr<hal::IModbusClient>(std::move(up));
}

// ============================================================================
// 1. Gen1LvModbusAdapter (uid=1, FC01 coils 0..9 + FC03 regs 0..19 mV/mA)
// ============================================================================

Gen1LvModbusAdapter::Gen1LvModbusAdapter(std::shared_ptr<hal::IModbusClient> client,
                                         std::uint8_t unit_id)
    : client_(std::move(client)), unit_id_(unit_id) {}

bool Gen1LvModbusAdapter::PollInputs(LvPlantInputs& out, std::string& err) {
  if (!EnsureClientConnected(client_.get(), err)) return false;

  std::vector<std::uint8_t> coils;
  if (!client_->ReadCoils(unit_id_, 0U, 10U, coils, err)) {
    return false;
  }
  std::vector<std::uint16_t> regs;
  if (!client_->ReadHoldingRegisters(unit_id_, 0U, 20U, regs, err)) {
    return false;
  }

  out = LvPlantInputs{};
  out.has_measurements = true;
  for (std::size_t i = 0; i < LvController::kRailCount; ++i) {
    out.enabled[i] = (i < coils.size() && coils[i] != 0U);
    out.voltage_v[i] = static_cast<double>(regs[i]) / 1000.0;
    out.current_a[i] = static_cast<double>(regs[i + 10U]) / 1000.0;
  }
  out.enabled[0] = true;  // ipc protected_on
  out.enabled[1] = true;  // comms protected_on
  if (!have_prev_outputs_) {
    prev_outputs_.coil_enable = out.enabled;
    have_prev_outputs_ = true;
  }
  return true;
}

bool Gen1LvModbusAdapter::ApplyOutputs(const LvPlantOutputs& outputs, std::string& err) {
  if (!EnsureClientConnected(client_.get(), err)) return false;

  for (std::size_t i = 0; i < LvController::kRailCount; ++i) {
    // Hardware adapter double-guard: never turn off protected rails 0 (ipc) or 1 (comms).
    const bool desired = (i <= 1U) ? true : outputs.coil_enable[i];
    if (!have_prev_outputs_ || prev_outputs_.coil_enable[i] != desired) {
      if (!client_->WriteSingleCoil(unit_id_, static_cast<std::uint16_t>(i), desired, err)) {
        return false;
      }
      prev_outputs_.coil_enable[i] = desired;
    }
  }
  have_prev_outputs_ = true;
  return true;
}

void Gen1LvModbusAdapter::SeedSimRegisters(hal::SimModbusBus& bus,
                                           std::uint8_t unit_id,
                                           const LvController& ref_lv) {
  const auto& rails = ref_lv.rails();
  for (std::size_t i = 0; i < rails.size() && i < LvController::kRailCount; ++i) {
    bus.SetCoil(unit_id, static_cast<std::uint16_t>(i), rails[i].enabled);
    const double v = rails[i].enabled ? rails[i].nominal_voltage_v : 0.0;
    const double a = rails[i].enabled ? rails[i].nominal_current_a : 0.0;
    bus.SetHoldingRegister(unit_id, static_cast<std::uint16_t>(i), ClampU16(v * 1000.0));
    bus.SetHoldingRegister(unit_id, static_cast<std::uint16_t>(10U + i), ClampU16(a * 1000.0));
  }
}

// ============================================================================
// 2. Gen1HvModbusAdapter (uid=8 on device-3, FC04 200..227, FC10 40/80/120/160)
// ============================================================================

Gen1HvModbusAdapter::Gen1HvModbusAdapter(std::shared_ptr<hal::IModbusClient> client,
                                         std::uint8_t unit_id)
    : client_(std::move(client)), unit_id_(unit_id) {}

bool Gen1HvModbusAdapter::PollInputs(HvPlantInputs& out, std::string& err) {
  if (!EnsureClientConnected(client_.get(), err)) return false;

  std::vector<std::uint16_t> regs;
  if (!client_->ReadInputRegisters(unit_id_, 200U, 28U, regs, err)) {
    return false;
  }

  out = HvPlantInputs{};
  out.use_measured_voltage = true;
  out.use_measured_current = true;
  for (std::size_t ch = 0; ch < HvController::kChannelCount; ++ch) {
    const std::size_t base = ch * 7U;
    out.voltage_v[ch] = static_cast<double>(CombineInt32Be(regs[base], regs[base + 1U])) / 10.0;
    out.current_na[ch] =
        static_cast<double>(CombineInt32Be(regs[base + 2U], regs[base + 3U])) / 10.0;
    out.hw_tripped[ch] = (regs[base + 5U] != 0U);
  }
  return true;
}

bool Gen1HvModbusAdapter::PollInitialConfig(HvPlantOutputs& cfg_out, std::string& err) {
  if (!EnsureClientConnected(client_.get(), err)) return false;

  cfg_out = HvPlantOutputs{};
  for (std::size_t ch = 0; ch < HvController::kChannelCount; ++ch) {
    const auto base_addr = static_cast<std::uint16_t>(40U * (ch + 1U));
    std::vector<std::uint16_t> hr;
    if (!client_->ReadHoldingRegisters(unit_id_, base_addr, 14U, hr, err) || hr.size() < 13U) {
      return false;
    }
    const bool hw_on = ((hr[0] & 1U) != 0U);
    const bool sw_on = (hr[1] != 0U);
    cfg_out.power_enable[ch] = (hw_on && sw_on);
    cfg_out.setpoint_v[ch] = static_cast<double>(hr[2]) / 10.0;
    const double up_t_s = (hr[4] >= 1U && hr[4] <= 600U) ? (static_cast<double>(hr[4]) / 10.0) : 1.0;
    const double dn_t_s = (hr[6] >= 1U && hr[6] <= 600U) ? (static_cast<double>(hr[6]) / 10.0) : 1.0;
    const double up_rate = (static_cast<double>(hr[3]) / 10.0) / up_t_s;
    const double dn_rate = (static_cast<double>(hr[5]) / 10.0) / dn_t_s;
    cfg_out.ramp_up_v_per_s[ch] = (up_rate >= 0.1) ? std::clamp(up_rate, 0.1, 500.0) : 20.0;
    cfg_out.ramp_down_v_per_s[ch] = (dn_rate >= 0.1) ? std::clamp(dn_rate, 0.1, 1000.0) : 50.0;
    cfg_out.current_limit_enabled[ch] = (hr[10] != 0U);
    const double clim_na = static_cast<double>(CombineInt32Be(hr[11], hr[12])) / 10.0;
    cfg_out.current_limit_na[ch] = (clim_na > 0.0) ? clim_na : 1000.0;
  }
  prev_outputs_ = cfg_out;
  have_prev_outputs_ = true;
  return true;
}

bool Gen1HvModbusAdapter::ApplyOutputs(const HvPlantOutputs& outputs, std::string& err) {
  if (!EnsureClientConnected(client_.get(), err)) return false;

  for (std::size_t ch = 0; ch < HvController::kChannelCount; ++ch) {
    const bool changed =
        !have_prev_outputs_ || prev_outputs_.power_enable[ch] != outputs.power_enable[ch] ||
        std::abs(prev_outputs_.setpoint_v[ch] - outputs.setpoint_v[ch]) > 1e-3 ||
        std::abs(prev_outputs_.ramp_up_v_per_s[ch] - outputs.ramp_up_v_per_s[ch]) > 1e-3 ||
        std::abs(prev_outputs_.ramp_down_v_per_s[ch] - outputs.ramp_down_v_per_s[ch]) > 1e-3 ||
        std::abs(prev_outputs_.current_limit_na[ch] - outputs.current_limit_na[ch]) > 1e-3 ||
        prev_outputs_.current_limit_enabled[ch] != outputs.current_limit_enabled[ch] ||
        prev_outputs_.emergency_zero_cut != outputs.emergency_zero_cut;

    if (!changed) continue;

    const auto base_addr = static_cast<std::uint16_t>(40U * (ch + 1U));
    // Read-modify-write so vendor polarity high-byte, ramp wait timers, and voltage limit regs
    // are never clobbered (verified against live shentie-device-3 HV holding registers & Node-RED).
    std::vector<std::uint16_t> block;
    std::string rmw_err;
    if (!client_->ReadHoldingRegisters(unit_id_, base_addr, 14U, block, rmw_err) ||
        block.size() != 14U) {
      block.assign(14U, 0U);
    }
    const auto polarity_hi = static_cast<std::uint16_t>(block[0] & 0xFF00U);
    if (outputs.emergency_zero_cut) {
      // Hardware emergency cut (Node-RED killVol: [0, 0], preserving negative polarity bit 8).
      block[0] = polarity_hi;
      block[1] = 0U;
    } else {
      block[0] = static_cast<std::uint16_t>(polarity_hi | 1U);
      block[1] = outputs.power_enable[ch] ? 1U : 0U;
    }
    block[2] = ClampU16(outputs.setpoint_v[ch] * 10.0);
    const double up_t_s =
        (block[4] >= 1U && block[4] <= 600U) ? (static_cast<double>(block[4]) / 10.0) : 1.0;
    const double dn_t_s =
        (block[6] >= 1U && block[6] <= 600U) ? (static_cast<double>(block[6]) / 10.0) : 1.0;
    block[3] = ClampU16(outputs.ramp_up_v_per_s[ch] * up_t_s * 10.0);
    block[5] = ClampU16((outputs.emergency_zero_cut ? 5000.0 : outputs.ramp_down_v_per_s[ch]) *
                        dn_t_s * 10.0);
    // Node-RED & live hardware use mode 4 (hardware direct cut to 0 on overcurrent trip).
    block[10] = outputs.current_limit_enabled[ch] ? 4U : 0U;
    SplitInt32Be(static_cast<std::int32_t>(
                     std::llround(std::clamp(outputs.current_limit_na[ch], 0.0, 200000000.0) * 10.0)),
                 block[11], block[12]);

    if (!client_->WriteMultipleRegisters(unit_id_, base_addr, block, err)) {
      return false;
    }
  }
  prev_outputs_ = outputs;
  have_prev_outputs_ = true;
  return true;
}

void Gen1HvModbusAdapter::SeedSimInputRegisters(hal::SimModbusBus& bus,
                                                std::uint8_t unit_id,
                                                const std::array<double, 4>& voltage_v,
                                                const std::array<double, 4>& current_na,
                                                const std::array<bool, 4>& tripped) {
  std::vector<std::uint16_t> regs(28U, 0U);
  for (std::size_t ch = 0; ch < 4U; ++ch) {
    const std::size_t base = ch * 7U;
    SplitInt32Be(static_cast<std::int32_t>(std::llround(voltage_v[ch] * 10.0)), regs[base],
                 regs[base + 1U]);
    SplitInt32Be(static_cast<std::int32_t>(std::llround(current_na[ch] * 10.0)), regs[base + 2U],
                 regs[base + 3U]);
    regs[base + 4U] = 0U;
    regs[base + 5U] = tripped[ch] ? 1U : 0U;
    regs[base + 6U] = (voltage_v[ch] > 0.1) ? 1U : 0U;
  }
  bus.SetInputRegisters(unit_id, 200U, regs);
}

// ============================================================================
// 3. Gen1GasModbusAdapter (MFC uid=4 + USR-IO uid=10)
// ============================================================================

Gen1GasModbusAdapter::Gen1GasModbusAdapter(std::shared_ptr<hal::IModbusClient> mfc_client,
                                           std::uint8_t mfc_unit_id,
                                           std::shared_ptr<hal::IModbusClient> usrio_client,
                                           std::uint8_t usrio_unit_id,
                                           double flow_out_gas_factor,
                                           bool pressure_sensor_installed)
    : mfc_client_(std::move(mfc_client)),
      mfc_unit_id_(mfc_unit_id),
      usrio_client_(std::move(usrio_client)),
      usrio_unit_id_(usrio_unit_id),
      flow_out_gas_factor_((std::isfinite(flow_out_gas_factor) && flow_out_gas_factor > 0.0)
                               ? flow_out_gas_factor
                               : 1.0),
      pressure_sensor_installed_(pressure_sensor_installed) {}

bool Gen1GasModbusAdapter::PollInputs(GasPlantInputs& out, std::string& err) {
  if (!EnsureClientConnected(mfc_client_.get(), err)) return false;
  if (!EnsureClientConnected(usrio_client_.get(), err)) return false;

  std::vector<std::uint16_t> mfc_flow;
  if (!mfc_client_->ReadHoldingRegisters(mfc_unit_id_, 1U, 2U, mfc_flow, err)) {
    return false;
  }
  std::vector<std::uint16_t> mfc_ctrl;
  if (!mfc_client_->ReadHoldingRegisters(mfc_unit_id_, 49U, 5U, mfc_ctrl, err)) {
    return false;
  }
  std::vector<std::uint8_t> io_do;
  if (!usrio_client_->ReadCoils(usrio_unit_id_, 0U, 4U, io_do, err)) {
    return false;
  }
  std::vector<std::uint16_t> io_ai;
  if (!usrio_client_->ReadInputRegisters(usrio_unit_id_, 0U, 4U, io_ai, err)) {
    return false;
  }

  out = GasPlantInputs{};
  out.has_measurements = true;
  out.flow_in_sccm = static_cast<double>(mfc_flow[0]) / 50.0;
  out.flow_sum_sccm =
      static_cast<double>(CombineInt32Be(mfc_ctrl[3], mfc_ctrl[2])) / 50.0;
  out.has_actuator_feedback = true;
  out.hw_flow_set_sccm = static_cast<double>(mfc_ctrl[0]) / 50.0;
  // Gen-1 MFC register 0x35 (53 = mfc_ctrl[4]): 0 = OPEN, 1 = CLOSED!
  out.hw_mfc_open = (mfc_ctrl[4] == 0U);
  out.hw_outlet_valve_open = (io_do.size() > 1U && io_do[1] != 0U);

  float ai1_ua = 0.0F;
  float ai2_ua = 0.0F;
  if (!TryDecodeFloatAbcd(io_ai[0], io_ai[1], ai1_ua) ||
      !TryDecodeFloatAbcd(io_ai[2], io_ai[3], ai2_ua)) {
    err = "non-finite IEEE-754 float in USR-IO analog input registers";
    return false;
  }
  // Flag 4-20 mA pressure loop fault (< 3.5 mA) only when a pressure transmitter is installed.
  out.pressure_sensor_fault = pressure_sensor_installed_ && (ai2_ua < 3500.0F);
  const double raw_flow_out =
      (ai1_ua >= 3130.0F) ? ((static_cast<double>(ai1_ua) / 1000.0 - 3.125) * 8.0) : 0.0;
  out.flow_out_sccm = raw_flow_out / flow_out_gas_factor_;
  out.box_pressure_kpa =
      (pressure_sensor_installed_ && ai2_ua >= 4000.0F)
          ? ((static_cast<double>(ai2_ua) / 1000.0 - 4.0) * 0.625)
          : 0.0;

  if (!have_prev_outputs_) {
    prev_outputs_.flow_set_sccm = out.hw_flow_set_sccm;
    prev_outputs_.mfc_open = out.hw_mfc_open;
    prev_outputs_.outlet_valve_open = out.hw_outlet_valve_open;
    have_prev_outputs_ = true;
  }
  return true;
}

bool Gen1GasModbusAdapter::ApplyOutputs(const GasPlantOutputs& outputs, std::string& err) {
  if (!EnsureClientConnected(mfc_client_.get(), err)) return false;
  if (!EnsureClientConnected(usrio_client_.get(), err)) return false;

  if (!have_prev_outputs_ ||
      std::abs(prev_outputs_.flow_set_sccm - outputs.flow_set_sccm) > 1e-3) {
    const std::uint16_t raw_set = ClampU16(outputs.flow_set_sccm * 50.0);
    if (!mfc_client_->WriteSingleRegister(mfc_unit_id_, 49U, raw_set, err)) {
      return false;
    }
  }
  if (!have_prev_outputs_ || prev_outputs_.outlet_valve_open != outputs.outlet_valve_open) {
    if (!usrio_client_->WriteSingleCoil(usrio_unit_id_, 1U, outputs.outlet_valve_open, err)) {
      return false;
    }
  }
  if (!have_prev_outputs_ || prev_outputs_.mfc_open != outputs.mfc_open) {
    // Gen-1 MFC register 0x35 (53): 0 = OPEN, 1 = CLOSED!
    const std::uint16_t switch_reg = outputs.mfc_open ? 0U : 1U;
    if (!mfc_client_->WriteSingleRegister(mfc_unit_id_, 0x35U, switch_reg, err)) {
      return false;
    }
  }
  prev_outputs_ = outputs;
  have_prev_outputs_ = true;
  return true;
}

void Gen1GasModbusAdapter::SeedSimRegisters(hal::SimModbusBus& mfc_bus,
                                            std::uint8_t mfc_unit_id,
                                            hal::SimModbusBus& usrio_bus,
                                            std::uint8_t usrio_unit_id,
                                            double flow_in_sccm,
                                            double flow_set_sccm,
                                            double flow_out_sccm,
                                            double flow_sum_sccm,
                                            double box_pressure_kpa,
                                            bool mfc_open,
                                            bool outlet_valve_open) {
  mfc_bus.SetHoldingRegister(mfc_unit_id, 1U, ClampU16(flow_in_sccm * 50.0));
  mfc_bus.SetHoldingRegister(mfc_unit_id, 2U, ClampU16(flow_set_sccm * 50.0));

  std::uint16_t sum_hi = 0U;
  std::uint16_t sum_lo = 0U;
  SplitInt32Be(static_cast<std::int32_t>(std::llround(flow_sum_sccm * 50.0)), sum_hi, sum_lo);
  mfc_bus.SetHoldingRegisters(mfc_unit_id, 49U,
                              {ClampU16(flow_set_sccm * 50.0), 0U, sum_lo, sum_hi,
                               static_cast<std::uint16_t>(mfc_open ? 0U : 1U)});

  usrio_bus.SetCoil(usrio_unit_id, 1U, outlet_valve_open);
  const auto ai1_ua = static_cast<float>((std::max(0.0, flow_out_sccm) / 8.0 + 3.125) * 1000.0);
  const auto ai2_ua =
      static_cast<float>((std::max(0.0, box_pressure_kpa) / 0.625 + 4.0) * 1000.0);
  std::uint16_t r0 = 0U;
  std::uint16_t r1 = 0U;
  std::uint16_t r2 = 0U;
  std::uint16_t r3 = 0U;
  EncodeFloatAbcd(ai1_ua, r0, r1);
  EncodeFloatAbcd(ai2_ua, r2, r3);
  usrio_bus.SetInputRegisters(usrio_unit_id, 0U, {r0, r1, r2, r3});
}

// ============================================================================
// 4. Gen1EnvModbusAdapter (TH10S-B uid=5/6 0.1 C / 0.1 %RH or float100)
// ============================================================================

Gen1EnvModbusAdapter::Gen1EnvModbusAdapter(std::shared_ptr<hal::IModbusClient> client,
                                           std::uint8_t unit_id,
                                           std::string driver_model)
    : client_(std::move(client)), unit_id_(unit_id), driver_model_(std::move(driver_model)) {}

bool Gen1EnvModbusAdapter::PollInputs(EnvPlantInputs& out, std::string& err) {
  if (!EnsureClientConnected(client_.get(), err)) return false;

  out = EnvPlantInputs{};
  if (driver_model_ == "gen1_env_float100") {
    std::vector<std::uint16_t> regs;
    if (!client_->ReadHoldingRegisters(unit_id_, 100U, 4U, regs, err)) {
      return false;
    }
    float t_f = 0.0F;
    float rh_f = 0.0F;
    if (!TryDecodeFloatAbcd(regs[0], regs[1], t_f) ||
        !TryDecodeFloatAbcd(regs[2], regs[3], rh_f)) {
      err = "non-finite IEEE-754 float in gen1_env_float100 registers";
      return false;
    }
    out.temperature_c = static_cast<double>(t_f);
    out.humidity_rh = static_cast<double>(rh_f);
    return true;
  }

  // Default TH10S-B: FC03 addr=0 count=2 (0.1 degC signed, 0.1 %RH unsigned).
  std::vector<std::uint16_t> regs;
  if (!client_->ReadHoldingRegisters(unit_id_, 0U, 2U, regs, err)) {
    return false;
  }
  out.temperature_c = static_cast<double>(static_cast<std::int16_t>(regs[0])) / 10.0;
  out.humidity_rh = static_cast<double>(regs[1]) / 10.0;
  return true;
}

void Gen1EnvModbusAdapter::SeedSimTh10sbRegisters(hal::SimModbusBus& bus,
                                                  std::uint8_t unit_id,
                                                  double temperature_c,
                                                  double humidity_rh) {
  const auto raw_t = static_cast<std::uint16_t>(ClampI16(temperature_c * 10.0));
  const std::uint16_t raw_rh = ClampU16(humidity_rh * 10.0);
  bus.SetHoldingRegisters(unit_id, 0U, {raw_t, raw_rh});
}

void Gen1EnvModbusAdapter::SeedSimFloat100Registers(hal::SimModbusBus& bus,
                                                    std::uint8_t unit_id,
                                                    double temperature_c,
                                                    double humidity_rh) {
  std::uint16_t t_hi = 0U;
  std::uint16_t t_lo = 0U;
  std::uint16_t rh_hi = 0U;
  std::uint16_t rh_lo = 0U;
  EncodeFloatAbcd(static_cast<float>(temperature_c), t_hi, t_lo);
  EncodeFloatAbcd(static_cast<float>(humidity_rh), rh_hi, rh_lo);
  bus.SetHoldingRegisters(unit_id, 100U, {t_hi, t_lo, rh_hi, rh_lo});
}

// ============================================================================
// 5. Gen1VibrationModbusAdapter (uid=8/9, FC03 addr=0x34 count=19)
// ============================================================================

Gen1VibrationModbusAdapter::Gen1VibrationModbusAdapter(std::shared_ptr<hal::IModbusClient> client,
                                                       std::uint8_t unit_id,
                                                       double velocity_scale)
    : client_(std::move(client)),
      unit_id_(unit_id),
      velocity_scale_((std::isfinite(velocity_scale) && velocity_scale > 0.0) ? velocity_scale
                                                                              : 0.01) {}

bool Gen1VibrationModbusAdapter::PollInputs(VibrationPlantInputs& out, std::string& err) {
  if (!EnsureClientConnected(client_.get(), err)) return false;

  std::vector<std::uint16_t> regs;
  if (!client_->ReadHoldingRegisters(unit_id_, 0x34U, 19U, regs, err)) {
    return false;
  }

  out = VibrationPlantInputs{};
  out.accel_g.x = static_cast<double>(static_cast<std::int16_t>(regs[0])) / 32768.0 * 16.0;
  out.accel_g.y = static_cast<double>(static_cast<std::int16_t>(regs[1])) / 32768.0 * 16.0;
  out.accel_g.z = static_cast<double>(static_cast<std::int16_t>(regs[2])) / 32768.0 * 16.0;

  out.vel_mm_s.x = static_cast<double>(static_cast<std::int16_t>(regs[6])) * velocity_scale_;
  out.vel_mm_s.y = static_cast<double>(static_cast<std::int16_t>(regs[7])) * velocity_scale_;
  out.vel_mm_s.z = static_cast<double>(static_cast<std::int16_t>(regs[8])) * velocity_scale_;

  out.sensor_temp_c = static_cast<double>(static_cast<std::int16_t>(regs[12])) / 100.0;

  out.disp_um.x = static_cast<double>(static_cast<std::int16_t>(regs[13]));
  out.disp_um.y = static_cast<double>(static_cast<std::int16_t>(regs[14]));
  out.disp_um.z = static_cast<double>(static_cast<std::int16_t>(regs[15]));

  out.dom_freq_hz.x = static_cast<double>(regs[16]) / 10.0;
  out.dom_freq_hz.y = static_cast<double>(regs[17]) / 10.0;
  out.dom_freq_hz.z = static_cast<double>(regs[18]) / 10.0;
  return true;
}

void Gen1VibrationModbusAdapter::SeedSimRegisters(hal::SimModbusBus& bus,
                                                  std::uint8_t unit_id,
                                                  const hal::VibrationSnapshot& snap,
                                                  double velocity_scale) {
  const double vscale =
      (std::isfinite(velocity_scale) && velocity_scale > 0.0) ? velocity_scale : 0.01;
  std::vector<std::uint16_t> regs(19U, 0U);
  regs[0] = static_cast<std::uint16_t>(ClampI16(snap.accel_g.x / 16.0 * 32768.0));
  regs[1] = static_cast<std::uint16_t>(ClampI16(snap.accel_g.y / 16.0 * 32768.0));
  regs[2] = static_cast<std::uint16_t>(ClampI16(snap.accel_g.z / 16.0 * 32768.0));
  regs[6] = static_cast<std::uint16_t>(ClampI16(snap.vel_mm_s.x / vscale));
  regs[7] = static_cast<std::uint16_t>(ClampI16(snap.vel_mm_s.y / vscale));
  regs[8] = static_cast<std::uint16_t>(ClampI16(snap.vel_mm_s.z / vscale));
  regs[12] = static_cast<std::uint16_t>(ClampI16(snap.temp_c * 100.0));
  regs[13] = static_cast<std::uint16_t>(ClampI16(snap.disp_um.x));
  regs[14] = static_cast<std::uint16_t>(ClampI16(snap.disp_um.y));
  regs[15] = static_cast<std::uint16_t>(ClampI16(snap.disp_um.z));
  regs[16] = ClampU16(snap.dom_freq_hz.x * 10.0);
  regs[17] = ClampU16(snap.dom_freq_hz.y * 10.0);
  regs[18] = ClampU16(snap.dom_freq_hz.z * 10.0);
  bus.SetHoldingRegisters(unit_id, 0x34U, regs);
}

// ============================================================================
// 6. Gen1PoseModbusAdapter (uid=7, FC03 addr=61 count=4 + tare unlock/reset/save)
// ============================================================================

Gen1PoseModbusAdapter::Gen1PoseModbusAdapter(std::shared_ptr<hal::IModbusClient> client,
                                             std::uint8_t unit_id,
                                             std::array<int, 3> axis_map,
                                             std::array<double, 3> axis_sign,
                                             std::array<double, 3> mount_rpy_deg)
    : client_(std::move(client)),
      unit_id_(unit_id),
      axis_map_(axis_map),
      axis_sign_(axis_sign),
      mount_rpy_deg_(mount_rpy_deg) {}

bool Gen1PoseModbusAdapter::PollInputs(PosePlantInputs& out, std::string& err) {
  if (!EnsureClientConnected(client_.get(), err)) return false;

  std::vector<std::uint16_t> regs;
  if (!client_->ReadHoldingRegisters(unit_id_, 61U, 4U, regs, err)) {
    return false;
  }

  const double raw[3] = {
      static_cast<double>(static_cast<std::int16_t>(regs[0])) / 32768.0 * 180.0,
      static_cast<double>(static_cast<std::int16_t>(regs[1])) / 32768.0 * 180.0,
      static_cast<double>(static_cast<std::int16_t>(regs[2])) / 32768.0 * 180.0,
  };
  auto map_axis = [&](std::size_t dst) -> double {
    const int src = axis_map_[dst];
    const int clamped = (src >= 0 && src <= 2) ? src : static_cast<int>(dst);
    return raw[clamped] * axis_sign_[dst];
  };

  double r_deg = map_axis(0U);
  double p_deg = map_axis(1U);
  double y_deg = map_axis(2U);

  // Gimbal-lock-free SO(3) mounting transform R_world_det = R_world_sensor * R_mount.
  if (std::abs(mount_rpy_deg_[0]) > 1e-6 || std::abs(mount_rpy_deg_[1]) > 1e-6 ||
      std::abs(mount_rpy_deg_[2]) > 1e-6) {
    constexpr double kDegToRad = 3.14159265358979323846 / 180.0;
    auto rot_zyx = [](double r, double p, double y) -> std::array<std::array<double, 3>, 3> {
      const double cr = std::cos(r * kDegToRad), sr = std::sin(r * kDegToRad);
      const double cp = std::cos(p * kDegToRad), sp = std::sin(p * kDegToRad);
      const double cy = std::cos(y * kDegToRad), sy = std::sin(y * kDegToRad);
      return {{
          {{cy * cp, cy * sp * sr - sy * cr, cy * sp * cr + sy * sr}},
          {{sy * cp, sy * sp * sr + cy * cr, sy * sp * cr - cy * sr}},
          {{-sp, cp * sr, cp * cr}},
      }};
    };
    const auto rs = rot_zyx(r_deg, p_deg, y_deg);
    const auto rm = rot_zyx(mount_rpy_deg_[0], mount_rpy_deg_[1], mount_rpy_deg_[2]);
    std::array<std::array<double, 3>, 3> rd{};
    for (std::size_t i = 0; i < 3U; ++i) {
      for (std::size_t j = 0; j < 3U; ++j) {
        rd[i][j] = rs[i][0] * rm[0][j] + rs[i][1] * rm[1][j] + rs[i][2] * rm[2][j];
      }
    }
    p_deg = std::asin(std::clamp(-rd[2][0], -1.0, 1.0)) / kDegToRad;
    r_deg = std::atan2(rd[2][1], rd[2][2]) / kDegToRad;
    y_deg = std::atan2(rd[1][0], rd[0][0]) / kDegToRad;
  }

  out = PosePlantInputs{};
  out.raw_roll_deg = r_deg;
  out.raw_pitch_deg = p_deg;
  out.raw_yaw_deg = y_deg;
  out.sensor_temp_c = static_cast<double>(static_cast<std::int16_t>(regs[3])) / 100.0;
  return true;
}

bool Gen1PoseModbusAdapter::ApplyOutputs(const PosePlantOutputs& outputs, std::string& err) {
  if (!outputs.trigger_hw_tare) {
    return true;
  }
  if (!EnsureClientConnected(client_.get(), err)) return false;

  // Gen-1 inclinometer hardware zero sequence: unlock (0x69=0xB588) -> zero (0x01=8) -> save (0x00=0)
  if (!client_->WriteSingleRegister(unit_id_, 0x69U, 0xB588U, err)) return false;
  if (!client_->WriteSingleRegister(unit_id_, 0x01U, 0x0008U, err)) return false;
  if (!client_->WriteSingleRegister(unit_id_, 0x00U, 0x0000U, err)) return false;
  return true;
}

void Gen1PoseModbusAdapter::SeedSimRegisters(hal::SimModbusBus& bus,
                                             std::uint8_t unit_id,
                                             double roll_deg,
                                             double pitch_deg,
                                             double yaw_deg,
                                             double temp_c) {
  const auto r0 = static_cast<std::uint16_t>(ClampI16(roll_deg / 180.0 * 32768.0));
  const auto r1 = static_cast<std::uint16_t>(ClampI16(pitch_deg / 180.0 * 32768.0));
  const auto r2 = static_cast<std::uint16_t>(ClampI16(yaw_deg / 180.0 * 32768.0));
  const auto r3 = static_cast<std::uint16_t>(ClampI16(temp_c * 100.0));
  bus.SetHoldingRegisters(unit_id, 61U, {r0, r1, r2, r3});
}

}  // namespace muon::domains
