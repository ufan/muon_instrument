#include "muon/hal/modbus_client.hh"

#include <arpa/inet.h>
#include <fcntl.h>
#include <modbus.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <sstream>
#include <thread>
#include <utility>

namespace muon::hal {

std::uint16_t ComputeModbusCrc16(const std::uint8_t* data, std::size_t len) noexcept {
  std::uint16_t crc = 0xFFFFU;
  for (std::size_t i = 0; i < len; ++i) {
    crc ^= static_cast<std::uint16_t>(data[i]);
    for (int bit = 0; bit < 8; ++bit) {
      if ((crc & 0x0001U) != 0U) {
        crc = static_cast<std::uint16_t>((crc >> 1U) ^ 0xA001U);
      } else {
        crc = static_cast<std::uint16_t>(crc >> 1U);
      }
    }
  }
  return crc;
}

bool IModbusClient::ReadDiscreteInputs(std::uint8_t /*unit_id*/,
                                       std::uint16_t /*addr*/,
                                       std::uint16_t /*count*/,
                                       std::vector<std::uint8_t>& /*out*/,
                                       std::string& err) {
  err = "ReadDiscreteInputs not supported by client";
  return false;
}

bool IModbusClient::WriteMultipleCoils(std::uint8_t /*unit_id*/,
                                       std::uint16_t /*addr*/,
                                       const std::vector<std::uint8_t>& /*values*/,
                                       std::string& err) {
  err = "WriteMultipleCoils not supported by client";
  return false;
}

// ============================================================================
// SimModbusBus & SimModbusClient
// ============================================================================

SimModbusBus::SimModbusBus(int transaction_delay_ms)
    : transaction_delay_ms_(std::max(0, transaction_delay_ms)) {}

void SimModbusBus::SetTransactionDelayMs(int delay_ms) noexcept {
  transaction_delay_ms_.store(std::max(0, delay_ms));
}

int SimModbusBus::transaction_delay_ms() const noexcept {
  return transaction_delay_ms_.load();
}

SimModbusBus::SlaveBank& SimModbusBus::EnsureSlaveLocked(std::uint8_t unit_id) {
  auto& bank = slaves_[unit_id];
  if (bank.holding.empty()) {
    bank.holding.resize(512, 0U);
    bank.input.resize(512, 0U);
    bank.coils.resize(256, 0U);
    bank.discrete_inputs.resize(256, 0U);
  }
  return bank;
}

void SimModbusBus::SetUnitFault(std::uint8_t unit_id, bool fault) {
  std::lock_guard<std::mutex> lk(state_mu_);
  EnsureSlaveLocked(unit_id).faulted = fault;
}

bool SimModbusBus::IsUnitFaulted(std::uint8_t unit_id) const {
  std::lock_guard<std::mutex> lk(state_mu_);
  const auto it = slaves_.find(unit_id);
  return it != slaves_.end() && it->second.faulted;
}

void SimModbusBus::SetHoldingRegister(std::uint8_t unit_id,
                                      std::uint16_t addr,
                                      std::uint16_t value) {
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  if (b.holding.size() <= addr) {
    b.holding.resize(static_cast<std::size_t>(addr) + 1U, 0U);
  }
  b.holding[addr] = value;
}

void SimModbusBus::SetHoldingRegisters(std::uint8_t unit_id,
                                       std::uint16_t addr,
                                       const std::vector<std::uint16_t>& values) {
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  const std::size_t need = static_cast<std::size_t>(addr) + values.size();
  if (b.holding.size() < need) {
    b.holding.resize(need, 0U);
  }
  for (std::size_t i = 0; i < values.size(); ++i) {
    b.holding[static_cast<std::size_t>(addr) + i] = values[i];
  }
}

std::uint16_t SimModbusBus::GetHoldingRegister(std::uint8_t unit_id, std::uint16_t addr) const {
  std::lock_guard<std::mutex> lk(state_mu_);
  const auto it = slaves_.find(unit_id);
  if (it == slaves_.end() || addr >= it->second.holding.size()) {
    return 0U;
  }
  return it->second.holding[addr];
}

void SimModbusBus::SetInputRegister(std::uint8_t unit_id,
                                    std::uint16_t addr,
                                    std::uint16_t value) {
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  if (b.input.size() <= addr) {
    b.input.resize(static_cast<std::size_t>(addr) + 1U, 0U);
  }
  b.input[addr] = value;
}

void SimModbusBus::SetInputRegisters(std::uint8_t unit_id,
                                     std::uint16_t addr,
                                     const std::vector<std::uint16_t>& values) {
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  const std::size_t need = static_cast<std::size_t>(addr) + values.size();
  if (b.input.size() < need) {
    b.input.resize(need, 0U);
  }
  for (std::size_t i = 0; i < values.size(); ++i) {
    b.input[static_cast<std::size_t>(addr) + i] = values[i];
  }
}

std::uint16_t SimModbusBus::GetInputRegister(std::uint8_t unit_id, std::uint16_t addr) const {
  std::lock_guard<std::mutex> lk(state_mu_);
  const auto it = slaves_.find(unit_id);
  if (it == slaves_.end() || addr >= it->second.input.size()) {
    return 0U;
  }
  return it->second.input[addr];
}

void SimModbusBus::SetCoil(std::uint8_t unit_id, std::uint16_t addr, bool on) {
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  if (b.coils.size() <= addr) {
    b.coils.resize(static_cast<std::size_t>(addr) + 1U, 0U);
  }
  b.coils[addr] = on ? 1U : 0U;
}

bool SimModbusBus::GetCoil(std::uint8_t unit_id, std::uint16_t addr) const {
  std::lock_guard<std::mutex> lk(state_mu_);
  const auto it = slaves_.find(unit_id);
  if (it == slaves_.end() || addr >= it->second.coils.size()) {
    return false;
  }
  return it->second.coils[addr] != 0U;
}

void SimModbusBus::SetDiscreteInput(std::uint8_t unit_id, std::uint16_t addr, bool on) {
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  if (b.discrete_inputs.size() <= addr) {
    b.discrete_inputs.resize(static_cast<std::size_t>(addr) + 1U, 0U);
  }
  b.discrete_inputs[addr] = on ? 1U : 0U;
}

bool SimModbusBus::GetDiscreteInput(std::uint8_t unit_id, std::uint16_t addr) const {
  std::lock_guard<std::mutex> lk(state_mu_);
  const auto it = slaves_.find(unit_id);
  if (it == slaves_.end() || addr >= it->second.discrete_inputs.size()) {
    return false;
  }
  return it->second.discrete_inputs[addr] != 0U;
}

bool SimModbusBus::BeginWireTransaction(std::uint8_t unit_id, bool is_write, std::string& err) {
  if (unit_id < 1U || unit_id > 247U) {
    err = "invalid Modbus unit_id " + std::to_string(unit_id);
    return false;
  }
  const int delay_ms = transaction_delay_ms_.load();
  if (delay_ms > 0) {
    std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
  }
  if (is_write) {
    write_calls_.fetch_add(1U);
  } else {
    read_calls_.fetch_add(1U);
  }
  std::lock_guard<std::mutex> lk(state_mu_);
  if (EnsureSlaveLocked(unit_id).faulted) {
    err = "simulated slave fault/timeout on unit " + std::to_string(unit_id);
    return false;
  }
  return true;
}

bool SimModbusBus::TransactReadHolding(std::uint8_t unit_id,
                                       std::uint16_t addr,
                                       std::uint16_t count,
                                       std::vector<std::uint16_t>& out,
                                       std::string& err) {
  if (count == 0U || count > 125U) {
    err = "invalid holding register count";
    return false;
  }
  std::lock_guard<std::mutex> wire_lk(wire_mu_);
  if (!BeginWireTransaction(unit_id, false, err)) {
    return false;
  }
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  const std::size_t need = static_cast<std::size_t>(addr) + count;
  if (b.holding.size() < need) {
    b.holding.resize(need, 0U);
  }
  out.assign(b.holding.begin() + addr, b.holding.begin() + static_cast<std::ptrdiff_t>(need));
  return true;
}

bool SimModbusBus::TransactReadInput(std::uint8_t unit_id,
                                     std::uint16_t addr,
                                     std::uint16_t count,
                                     std::vector<std::uint16_t>& out,
                                     std::string& err) {
  if (count == 0U || count > 125U) {
    err = "invalid input register count";
    return false;
  }
  std::lock_guard<std::mutex> wire_lk(wire_mu_);
  if (!BeginWireTransaction(unit_id, false, err)) {
    return false;
  }
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  const std::size_t need = static_cast<std::size_t>(addr) + count;
  if (b.input.size() < need) {
    b.input.resize(need, 0U);
  }
  out.assign(b.input.begin() + addr, b.input.begin() + static_cast<std::ptrdiff_t>(need));
  return true;
}

bool SimModbusBus::TransactWriteSingleReg(std::uint8_t unit_id,
                                          std::uint16_t addr,
                                          std::uint16_t value,
                                          std::string& err) {
  std::lock_guard<std::mutex> wire_lk(wire_mu_);
  if (!BeginWireTransaction(unit_id, true, err)) {
    return false;
  }
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  if (b.holding.size() <= addr) {
    b.holding.resize(static_cast<std::size_t>(addr) + 1U, 0U);
  }
  b.holding[addr] = value;
  return true;
}

bool SimModbusBus::TransactWriteMultipleRegs(std::uint8_t unit_id,
                                             std::uint16_t addr,
                                             const std::vector<std::uint16_t>& values,
                                             std::string& err) {
  if (values.empty() || values.size() > 123U) {
    err = "invalid write multiple registers count";
    return false;
  }
  std::lock_guard<std::mutex> wire_lk(wire_mu_);
  if (!BeginWireTransaction(unit_id, true, err)) {
    return false;
  }
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  const std::size_t need = static_cast<std::size_t>(addr) + values.size();
  if (b.holding.size() < need) {
    b.holding.resize(need, 0U);
  }
  for (std::size_t i = 0; i < values.size(); ++i) {
    b.holding[static_cast<std::size_t>(addr) + i] = values[i];
  }
  return true;
}

bool SimModbusBus::TransactReadCoils(std::uint8_t unit_id,
                                     std::uint16_t addr,
                                     std::uint16_t count,
                                     std::vector<std::uint8_t>& out,
                                     std::string& err) {
  if (count == 0U || count > 2000U) {
    err = "invalid coil count";
    return false;
  }
  std::lock_guard<std::mutex> wire_lk(wire_mu_);
  if (!BeginWireTransaction(unit_id, false, err)) {
    return false;
  }
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  const std::size_t need = static_cast<std::size_t>(addr) + count;
  if (b.coils.size() < need) {
    b.coils.resize(need, 0U);
  }
  out.assign(b.coils.begin() + addr, b.coils.begin() + static_cast<std::ptrdiff_t>(need));
  return true;
}

bool SimModbusBus::TransactReadDiscreteInputs(std::uint8_t unit_id,
                                              std::uint16_t addr,
                                              std::uint16_t count,
                                              std::vector<std::uint8_t>& out,
                                              std::string& err) {
  if (count == 0U || count > 2000U) {
    err = "invalid discrete input count";
    return false;
  }
  std::lock_guard<std::mutex> wire_lk(wire_mu_);
  if (!BeginWireTransaction(unit_id, false, err)) {
    return false;
  }
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  const std::size_t need = static_cast<std::size_t>(addr) + count;
  if (b.discrete_inputs.size() < need) {
    b.discrete_inputs.resize(need, 0U);
  }
  out.assign(b.discrete_inputs.begin() + addr,
             b.discrete_inputs.begin() + static_cast<std::ptrdiff_t>(need));
  return true;
}

bool SimModbusBus::TransactWriteSingleCoil(std::uint8_t unit_id,
                                           std::uint16_t addr,
                                           bool on,
                                           std::string& err) {
  std::lock_guard<std::mutex> wire_lk(wire_mu_);
  if (!BeginWireTransaction(unit_id, true, err)) {
    return false;
  }
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  if (b.coils.size() <= addr) {
    b.coils.resize(static_cast<std::size_t>(addr) + 1U, 0U);
  }
  b.coils[addr] = on ? 1U : 0U;
  return true;
}

bool SimModbusBus::TransactWriteMultipleCoils(std::uint8_t unit_id,
                                              std::uint16_t addr,
                                              const std::vector<std::uint8_t>& values,
                                              std::string& err) {
  if (values.empty() || values.size() > 1968U) {
    err = "invalid write multiple coils count";
    return false;
  }
  std::lock_guard<std::mutex> wire_lk(wire_mu_);
  if (!BeginWireTransaction(unit_id, true, err)) {
    return false;
  }
  std::lock_guard<std::mutex> lk(state_mu_);
  auto& b = EnsureSlaveLocked(unit_id);
  const std::size_t need = static_cast<std::size_t>(addr) + values.size();
  if (b.coils.size() < need) {
    b.coils.resize(need, 0U);
  }
  for (std::size_t i = 0; i < values.size(); ++i) {
    b.coils[static_cast<std::size_t>(addr) + i] = (values[i] != 0U) ? 1U : 0U;
  }
  return true;
}

std::shared_ptr<SimModbusBus> SimModbusBus::GetOrCreateNamedBus(const std::string& name) {
  static std::mutex reg_mu;
  static std::unordered_map<std::string, std::shared_ptr<SimModbusBus>> registry;
  std::lock_guard<std::mutex> lk(reg_mu);
  auto& slot = registry[name];
  if (!slot) {
    slot = std::make_shared<SimModbusBus>(0);
  }
  return slot;
}

SimModbusClient::SimModbusClient(std::shared_ptr<SimModbusBus> bus) : bus_(std::move(bus)) {}

bool SimModbusClient::Connect(std::string& err) {
  if (!bus_) {
    err = "SimModbusClient has null SimModbusBus";
    return false;
  }
  connected_.store(true);
  return true;
}

void SimModbusClient::Close() {
  connected_.store(false);
}

bool SimModbusClient::IsConnected() const {
  return connected_.load();
}

bool SimModbusClient::ReadHoldingRegisters(std::uint8_t unit_id,
                                           std::uint16_t addr,
                                           std::uint16_t count,
                                           std::vector<std::uint16_t>& out,
                                           std::string& err) {
  if (!IsConnected()) {
    err = "SimModbusClient not connected";
    return false;
  }
  return bus_->TransactReadHolding(unit_id, addr, count, out, err);
}

bool SimModbusClient::ReadInputRegisters(std::uint8_t unit_id,
                                         std::uint16_t addr,
                                         std::uint16_t count,
                                         std::vector<std::uint16_t>& out,
                                         std::string& err) {
  if (!IsConnected()) {
    err = "SimModbusClient not connected";
    return false;
  }
  return bus_->TransactReadInput(unit_id, addr, count, out, err);
}

bool SimModbusClient::WriteSingleRegister(std::uint8_t unit_id,
                                          std::uint16_t addr,
                                          std::uint16_t value,
                                          std::string& err) {
  if (!IsConnected()) {
    err = "SimModbusClient not connected";
    return false;
  }
  return bus_->TransactWriteSingleReg(unit_id, addr, value, err);
}

bool SimModbusClient::WriteMultipleRegisters(std::uint8_t unit_id,
                                             std::uint16_t addr,
                                             const std::vector<std::uint16_t>& values,
                                             std::string& err) {
  if (!IsConnected()) {
    err = "SimModbusClient not connected";
    return false;
  }
  return bus_->TransactWriteMultipleRegs(unit_id, addr, values, err);
}

bool SimModbusClient::ReadCoils(std::uint8_t unit_id,
                                std::uint16_t addr,
                                std::uint16_t count,
                                std::vector<std::uint8_t>& out,
                                std::string& err) {
  if (!IsConnected()) {
    err = "SimModbusClient not connected";
    return false;
  }
  return bus_->TransactReadCoils(unit_id, addr, count, out, err);
}

bool SimModbusClient::WriteSingleCoil(std::uint8_t unit_id,
                                      std::uint16_t addr,
                                      bool on,
                                      std::string& err) {
  if (!IsConnected()) {
    err = "SimModbusClient not connected";
    return false;
  }
  return bus_->TransactWriteSingleCoil(unit_id, addr, on, err);
}

bool SimModbusClient::ReadDiscreteInputs(std::uint8_t unit_id,
                                         std::uint16_t addr,
                                         std::uint16_t count,
                                         std::vector<std::uint8_t>& out,
                                         std::string& err) {
  if (!IsConnected()) {
    err = "SimModbusClient not connected";
    return false;
  }
  return bus_->TransactReadDiscreteInputs(unit_id, addr, count, out, err);
}

bool SimModbusClient::WriteMultipleCoils(std::uint8_t unit_id,
                                         std::uint16_t addr,
                                         const std::vector<std::uint8_t>& values,
                                         std::string& err) {
  if (!IsConnected()) {
    err = "SimModbusClient not connected";
    return false;
  }
  return bus_->TransactWriteMultipleCoils(unit_id, addr, values, err);
}

namespace {

bool ParseHostPort(const std::string& hostport,
                   std::string& host_out,
                   std::uint16_t& port_out,
                   std::string& err) {
  const std::size_t colon = hostport.rfind(':');
  if (colon == std::string::npos) {
    err = "missing ':port' in URI authority: " + hostport;
    return false;
  }
  host_out = hostport.substr(0, colon);
  if (host_out.empty()) {
    err = "empty host in URI authority: " + hostport;
    return false;
  }
  try {
    const int p = std::stoi(hostport.substr(colon + 1U));
    if (p <= 0 || p > 65535) {
      err = "port out of range in URI authority: " + hostport;
      return false;
    }
    port_out = static_cast<std::uint16_t>(p);
  } catch (...) {
    err = "invalid port in URI authority: " + hostport;
    return false;
  }
  return true;
}

struct RtuSerialParams {
  std::string device;
  int baud{9600};
  char parity{'N'};
  int data_bits{8};
  int stop_bits{1};
};

bool ParseRtuUri(const std::string& uri, RtuSerialParams& out, std::string& err) {
  constexpr std::string_view kPrefix = "rtu://";
  if (uri.rfind(kPrefix, 0) != 0) {
    err = "invalid rtu:// URI: " + uri;
    return false;
  }
  const std::string rest = uri.substr(kPrefix.size());
  const std::size_t qpos = rest.find('?');
  out.device = (qpos == std::string::npos) ? rest : rest.substr(0, qpos);
  if (out.device.empty()) {
    err = "empty serial device path in URI: " + uri;
    return false;
  }
  if (qpos != std::string::npos) {
    std::istringstream qss(rest.substr(qpos + 1U));
    std::string kv;
    while (std::getline(qss, kv, '&')) {
      if (kv.empty()) continue;
      const std::size_t eq = kv.find('=');
      if (eq == std::string::npos) continue;
      const std::string k = kv.substr(0, eq);
      const std::string v = kv.substr(eq + 1U);
      try {
        if (k == "baud") {
          out.baud = std::stoi(v);
        } else if (k == "parity" && !v.empty()) {
          out.parity = v[0];
        } else if (k == "data") {
          out.data_bits = std::stoi(v);
        } else if (k == "stop") {
          out.stop_bits = std::stoi(v);
        }
      } catch (...) {
        err = "invalid query parameter '" + kv + "' in URI: " + uri;
        return false;
      }
    }
  }
  return true;
}

// ============================================================================
// LibmodbusClient (rtu:// and tcp://)
// ============================================================================

class LibmodbusClient final : public IModbusClient {
 public:
  using IModbusClient::Connect;

  LibmodbusClient(std::string uri, int timeout_ms)
      : uri_(std::move(uri)), timeout_ms_(std::max(20, timeout_ms)) {}

  ~LibmodbusClient() override { Close(); }

  bool Connect(std::string& err) override {
    std::lock_guard<std::mutex> lk(mu_);
    if (connected_ && ctx_ != nullptr) {
      return true;
    }
    if (ctx_ != nullptr) {
      modbus_close(ctx_);
      modbus_free(ctx_);
      ctx_ = nullptr;
    }

    if (uri_.rfind("rtu://", 0) == 0) {
      RtuSerialParams sp{};
      if (!ParseRtuUri(uri_, sp, err)) {
        return false;
      }
      ctx_ = modbus_new_rtu(sp.device.c_str(), sp.baud, sp.parity, sp.data_bits, sp.stop_bits);
    } else if (uri_.rfind("tcp://", 0) == 0) {
      std::string host;
      std::uint16_t port = 502;
      if (!ParseHostPort(uri_.substr(6U), host, port, err)) {
        return false;
      }
      ctx_ = modbus_new_tcp(host.c_str(), static_cast<int>(port));
    } else {
      err = "LibmodbusClient unsupported URI: " + uri_;
      return false;
    }

    if (ctx_ == nullptr) {
      err = std::string("modbus_new failed: ") + modbus_strerror(errno);
      return false;
    }

    const std::uint32_t to_sec = static_cast<std::uint32_t>(timeout_ms_ / 1000);
    const std::uint32_t to_usec = static_cast<std::uint32_t>((timeout_ms_ % 1000) * 1000);
    modbus_set_response_timeout(ctx_, to_sec, to_usec);

    if (modbus_connect(ctx_) != 0) {
      err = std::string("modbus_connect(") + uri_ + ") failed: " + modbus_strerror(errno);
      modbus_free(ctx_);
      ctx_ = nullptr;
      connected_ = false;
      return false;
    }

    connected_ = true;
    return true;
  }

  void Close() override {
    std::lock_guard<std::mutex> lk(mu_);
    connected_ = false;
    if (ctx_ != nullptr) {
      modbus_close(ctx_);
      modbus_free(ctx_);
      ctx_ = nullptr;
    }
  }

  [[nodiscard]] bool IsConnected() const override {
    std::lock_guard<std::mutex> lk(mu_);
    return connected_ && ctx_ != nullptr;
  }

  bool ReadHoldingRegisters(std::uint8_t unit_id,
                            std::uint16_t addr,
                            std::uint16_t count,
                            std::vector<std::uint16_t>& out,
                            std::string& err) override {
    std::lock_guard<std::mutex> lk(mu_);
    if (!PrepareSlaveLocked(unit_id, err)) return false;
    out.resize(count);
    const int rc = modbus_read_registers(ctx_, static_cast<int>(addr), static_cast<int>(count),
                                         out.data());
    if (rc != static_cast<int>(count)) {
      err = std::string("modbus_read_registers failed: ") + modbus_strerror(errno);
      HandleIoErrorLocked();
      return false;
    }
    return true;
  }

  bool ReadInputRegisters(std::uint8_t unit_id,
                          std::uint16_t addr,
                          std::uint16_t count,
                          std::vector<std::uint16_t>& out,
                          std::string& err) override {
    std::lock_guard<std::mutex> lk(mu_);
    if (!PrepareSlaveLocked(unit_id, err)) return false;
    out.resize(count);
    const int rc = modbus_read_input_registers(ctx_, static_cast<int>(addr),
                                               static_cast<int>(count), out.data());
    if (rc != static_cast<int>(count)) {
      err = std::string("modbus_read_input_registers failed: ") + modbus_strerror(errno);
      HandleIoErrorLocked();
      return false;
    }
    return true;
  }

  bool WriteSingleRegister(std::uint8_t unit_id,
                           std::uint16_t addr,
                           std::uint16_t value,
                           std::string& err) override {
    std::lock_guard<std::mutex> lk(mu_);
    if (!PrepareSlaveLocked(unit_id, err)) return false;
    const int rc = modbus_write_register(ctx_, static_cast<int>(addr), value);
    if (rc != 1) {
      err = std::string("modbus_write_register failed: ") + modbus_strerror(errno);
      HandleIoErrorLocked();
      return false;
    }
    return true;
  }

  bool WriteMultipleRegisters(std::uint8_t unit_id,
                              std::uint16_t addr,
                              const std::vector<std::uint16_t>& values,
                              std::string& err) override {
    std::lock_guard<std::mutex> lk(mu_);
    if (!PrepareSlaveLocked(unit_id, err)) return false;
    const int rc = modbus_write_registers(ctx_, static_cast<int>(addr),
                                          static_cast<int>(values.size()), values.data());
    if (rc != static_cast<int>(values.size())) {
      err = std::string("modbus_write_registers failed: ") + modbus_strerror(errno);
      HandleIoErrorLocked();
      return false;
    }
    return true;
  }

  bool ReadCoils(std::uint8_t unit_id,
                 std::uint16_t addr,
                 std::uint16_t count,
                 std::vector<std::uint8_t>& out,
                 std::string& err) override {
    std::lock_guard<std::mutex> lk(mu_);
    if (!PrepareSlaveLocked(unit_id, err)) return false;
    out.resize(count);
    const int rc = modbus_read_bits(ctx_, static_cast<int>(addr), static_cast<int>(count),
                                    out.data());
    if (rc != static_cast<int>(count)) {
      err = std::string("modbus_read_bits failed: ") + modbus_strerror(errno);
      HandleIoErrorLocked();
      return false;
    }
    return true;
  }

  bool WriteSingleCoil(std::uint8_t unit_id,
                       std::uint16_t addr,
                       bool on,
                       std::string& err) override {
    std::lock_guard<std::mutex> lk(mu_);
    if (!PrepareSlaveLocked(unit_id, err)) return false;
    const int rc = modbus_write_bit(ctx_, static_cast<int>(addr), on ? TRUE : FALSE);
    if (rc != 1) {
      err = std::string("modbus_write_bit failed: ") + modbus_strerror(errno);
      HandleIoErrorLocked();
      return false;
    }
    return true;
  }

  bool ReadDiscreteInputs(std::uint8_t unit_id,
                          std::uint16_t addr,
                          std::uint16_t count,
                          std::vector<std::uint8_t>& out,
                          std::string& err) override {
    std::lock_guard<std::mutex> lk(mu_);
    if (!PrepareSlaveLocked(unit_id, err)) return false;
    out.resize(count);
    const int rc = modbus_read_input_bits(ctx_, static_cast<int>(addr), static_cast<int>(count),
                                          out.data());
    if (rc != static_cast<int>(count)) {
      err = std::string("modbus_read_input_bits failed: ") + modbus_strerror(errno);
      HandleIoErrorLocked();
      return false;
    }
    return true;
  }

  bool WriteMultipleCoils(std::uint8_t unit_id,
                          std::uint16_t addr,
                          const std::vector<std::uint8_t>& values,
                          std::string& err) override {
    std::lock_guard<std::mutex> lk(mu_);
    if (!PrepareSlaveLocked(unit_id, err)) return false;
    const int rc = modbus_write_bits(ctx_, static_cast<int>(addr), static_cast<int>(values.size()),
                                     values.data());
    if (rc != static_cast<int>(values.size())) {
      err = std::string("modbus_write_bits failed: ") + modbus_strerror(errno);
      HandleIoErrorLocked();
      return false;
    }
    return true;
  }

 private:
  bool PrepareSlaveLocked(std::uint8_t unit_id, std::string& err) {
    if (!connected_ || ctx_ == nullptr) {
      err = "LibmodbusClient not connected";
      return false;
    }
    if (modbus_set_slave(ctx_, static_cast<int>(unit_id)) != 0) {
      err = std::string("modbus_set_slave failed: ") + modbus_strerror(errno);
      return false;
    }
    return true;
  }

  void HandleIoErrorLocked() {
    if (errno == EPIPE || errno == ECONNRESET || errno == EBADF || errno == ENOTCONN) {
      connected_ = false;
      if (ctx_ != nullptr) {
        modbus_close(ctx_);
        modbus_free(ctx_);
        ctx_ = nullptr;
      }
    }
  }

  std::string uri_;
  int timeout_ms_;
  mutable std::mutex mu_;
  modbus_t* ctx_{nullptr};
  bool connected_{false};
};

// ============================================================================
// RtuOverTcpClient (rtu-tcp://host:port for transparent gateways like USR-TCP232)
// ============================================================================

class RtuOverTcpClient final : public IModbusClient {
 public:
  using IModbusClient::Connect;

  RtuOverTcpClient(std::string uri, int timeout_ms)
      : uri_(std::move(uri)), timeout_ms_(std::max(20, timeout_ms)) {}

  ~RtuOverTcpClient() override { Close(); }

  bool Connect(std::string& err) override {
    std::lock_guard<std::mutex> lk(mu_);
    if (fd_ >= 0) return true;

    constexpr std::string_view kPrefix = "rtu-tcp://";
    if (uri_.rfind(kPrefix, 0) != 0) {
      err = "invalid rtu-tcp:// URI: " + uri_;
      return false;
    }
    std::string host;
    std::uint16_t port = 0;
    if (!ParseHostPort(uri_.substr(kPrefix.size()), host, port, err)) {
      return false;
    }

    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* res = nullptr;
    const std::string port_str = std::to_string(port);
    const int gai = ::getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res);
    if (gai != 0 || res == nullptr) {
      err = std::string("getaddrinfo failed: ") + ::gai_strerror(gai);
      return false;
    }

    int sock = -1;
    for (addrinfo* rp = res; rp != nullptr; rp = rp->ai_next) {
      sock = ::socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
      if (sock < 0) continue;
      const int flags = ::fcntl(sock, F_GETFL, 0);
      ::fcntl(sock, F_SETFL, flags | O_NONBLOCK);
      const int rc = ::connect(sock, rp->ai_addr, rp->ai_addrlen);
      if (rc == 0) {
        break;
      }
      if (errno == EINPROGRESS) {
        pollfd pfd{};
        pfd.fd = sock;
        pfd.events = POLLOUT;
        int so_err = 0;
        socklen_t slen = sizeof(so_err);
        if (::poll(&pfd, 1, timeout_ms_) > 0 &&
            ::getsockopt(sock, SOL_SOCKET, SO_ERROR, &so_err, &slen) == 0 && so_err == 0) {
          break;
        }
      }
      ::close(sock);
      sock = -1;
    }
    ::freeaddrinfo(res);

    if (sock < 0) {
      err = "failed to connect to " + uri_;
      return false;
    }
    fd_ = sock;
    return true;
  }

  void Close() override {
    std::lock_guard<std::mutex> lk(mu_);
    CloseLocked();
  }

  [[nodiscard]] bool IsConnected() const override {
    std::lock_guard<std::mutex> lk(mu_);
    return fd_ >= 0;
  }

  bool ReadHoldingRegisters(std::uint8_t unit_id,
                            std::uint16_t addr,
                            std::uint16_t count,
                            std::vector<std::uint16_t>& out,
                            std::string& err) override {
    return ReadWordBank(unit_id, 0x03U, addr, count, out, err);
  }

  bool ReadInputRegisters(std::uint8_t unit_id,
                          std::uint16_t addr,
                          std::uint16_t count,
                          std::vector<std::uint16_t>& out,
                          std::string& err) override {
    return ReadWordBank(unit_id, 0x04U, addr, count, out, err);
  }

  bool WriteSingleRegister(std::uint8_t unit_id,
                           std::uint16_t addr,
                           std::uint16_t value,
                           std::string& err) override {
    const std::uint8_t pdu[5] = {
        0x06U,
        static_cast<std::uint8_t>((addr >> 8U) & 0xFFU),
        static_cast<std::uint8_t>(addr & 0xFFU),
        static_cast<std::uint8_t>((value >> 8U) & 0xFFU),
        static_cast<std::uint8_t>(value & 0xFFU),
    };
    std::vector<std::uint8_t> rx;
    return ExchangeRtuFrame(unit_id, pdu, sizeof(pdu), 8U, rx, err);
  }

  bool WriteMultipleRegisters(std::uint8_t unit_id,
                              std::uint16_t addr,
                              const std::vector<std::uint16_t>& values,
                              std::string& err) override {
    if (values.empty() || values.size() > 123U) {
      err = "invalid register count in WriteMultipleRegisters";
      return false;
    }
    const auto cnt = static_cast<std::uint16_t>(values.size());
    std::vector<std::uint8_t> pdu;
    pdu.reserve(6U + values.size() * 2U);
    pdu.push_back(0x10U);
    pdu.push_back(static_cast<std::uint8_t>((addr >> 8U) & 0xFFU));
    pdu.push_back(static_cast<std::uint8_t>(addr & 0xFFU));
    pdu.push_back(static_cast<std::uint8_t>((cnt >> 8U) & 0xFFU));
    pdu.push_back(static_cast<std::uint8_t>(cnt & 0xFFU));
    pdu.push_back(static_cast<std::uint8_t>(values.size() * 2U));
    for (const std::uint16_t w : values) {
      pdu.push_back(static_cast<std::uint8_t>((w >> 8U) & 0xFFU));
      pdu.push_back(static_cast<std::uint8_t>(w & 0xFFU));
    }
    std::vector<std::uint8_t> rx;
    return ExchangeRtuFrame(unit_id, pdu.data(), pdu.size(), 8U, rx, err);
  }

  bool ReadCoils(std::uint8_t unit_id,
                 std::uint16_t addr,
                 std::uint16_t count,
                 std::vector<std::uint8_t>& out,
                 std::string& err) override {
    return ReadBitBank(unit_id, 0x01U, addr, count, out, err);
  }

  bool ReadDiscreteInputs(std::uint8_t unit_id,
                          std::uint16_t addr,
                          std::uint16_t count,
                          std::vector<std::uint8_t>& out,
                          std::string& err) override {
    return ReadBitBank(unit_id, 0x02U, addr, count, out, err);
  }

  bool WriteSingleCoil(std::uint8_t unit_id,
                       std::uint16_t addr,
                       bool on,
                       std::string& err) override {
    const std::uint8_t pdu[5] = {
        0x05U,
        static_cast<std::uint8_t>((addr >> 8U) & 0xFFU),
        static_cast<std::uint8_t>(addr & 0xFFU),
        static_cast<std::uint8_t>(on ? 0xFFU : 0x00U),
        0x00U,
    };
    std::vector<std::uint8_t> rx;
    return ExchangeRtuFrame(unit_id, pdu, sizeof(pdu), 8U, rx, err);
  }

  bool WriteMultipleCoils(std::uint8_t unit_id,
                          std::uint16_t addr,
                          const std::vector<std::uint8_t>& values,
                          std::string& err) override {
    if (values.empty() || values.size() > 1968U) {
      err = "invalid coil count in WriteMultipleCoils";
      return false;
    }
    const auto cnt = static_cast<std::uint16_t>(values.size());
    const std::size_t byte_cnt = (values.size() + 7U) / 8U;
    std::vector<std::uint8_t> pdu(6U + byte_cnt, 0U);
    pdu[0] = 0x0FU;
    pdu[1] = static_cast<std::uint8_t>((addr >> 8U) & 0xFFU);
    pdu[2] = static_cast<std::uint8_t>(addr & 0xFFU);
    pdu[3] = static_cast<std::uint8_t>((cnt >> 8U) & 0xFFU);
    pdu[4] = static_cast<std::uint8_t>(cnt & 0xFFU);
    pdu[5] = static_cast<std::uint8_t>(byte_cnt);
    for (std::size_t i = 0; i < values.size(); ++i) {
      if (values[i] != 0U) {
        pdu[6U + (i / 8U)] |= static_cast<std::uint8_t>(1U << (i % 8U));
      }
    }
    std::vector<std::uint8_t> rx;
    return ExchangeRtuFrame(unit_id, pdu.data(), pdu.size(), 8U, rx, err);
  }

 private:
  void CloseLocked() {
    if (fd_ >= 0) {
      ::close(fd_);
      fd_ = -1;
    }
  }

  bool ReadWordBank(std::uint8_t unit_id,
                    std::uint8_t fc,
                    std::uint16_t addr,
                    std::uint16_t count,
                    std::vector<std::uint16_t>& out,
                    std::string& err) {
    if (count == 0U || count > 125U) {
      err = "invalid register count";
      return false;
    }
    const std::uint8_t pdu[5] = {
        fc,
        static_cast<std::uint8_t>((addr >> 8U) & 0xFFU),
        static_cast<std::uint8_t>(addr & 0xFFU),
        static_cast<std::uint8_t>((count >> 8U) & 0xFFU),
        static_cast<std::uint8_t>(count & 0xFFU),
    };
    const std::size_t expected_len = 5U + static_cast<std::size_t>(count) * 2U;
    std::vector<std::uint8_t> rx;
    if (!ExchangeRtuFrame(unit_id, pdu, sizeof(pdu), expected_len, rx, err)) {
      return false;
    }
    if (rx[2] != static_cast<std::uint8_t>(count * 2U)) {
      err = "unexpected RTU byte count in register response";
      return false;
    }
    out.resize(count);
    for (std::uint16_t i = 0; i < count; ++i) {
      const std::size_t base = 3U + static_cast<std::size_t>(i) * 2U;
      out[i] = static_cast<std::uint16_t>((static_cast<std::uint16_t>(rx[base]) << 8U) |
                                          static_cast<std::uint16_t>(rx[base + 1U]));
    }
    return true;
  }

  bool ReadBitBank(std::uint8_t unit_id,
                   std::uint8_t fc,
                   std::uint16_t addr,
                   std::uint16_t count,
                   std::vector<std::uint8_t>& out,
                   std::string& err) {
    if (count == 0U || count > 2000U) {
      err = "invalid bit count";
      return false;
    }
    const std::uint8_t pdu[5] = {
        fc,
        static_cast<std::uint8_t>((addr >> 8U) & 0xFFU),
        static_cast<std::uint8_t>(addr & 0xFFU),
        static_cast<std::uint8_t>((count >> 8U) & 0xFFU),
        static_cast<std::uint8_t>(count & 0xFFU),
    };
    const std::size_t byte_cnt = (static_cast<std::size_t>(count) + 7U) / 8U;
    const std::size_t expected_len = 5U + byte_cnt;
    std::vector<std::uint8_t> rx;
    if (!ExchangeRtuFrame(unit_id, pdu, sizeof(pdu), expected_len, rx, err)) {
      return false;
    }
    if (rx[2] != static_cast<std::uint8_t>(byte_cnt)) {
      err = "unexpected RTU byte count in coil response";
      return false;
    }
    out.resize(count);
    for (std::uint16_t i = 0; i < count; ++i) {
      const std::uint8_t b = rx[3U + (i / 8U)];
      out[i] = ((b >> (i % 8U)) & 0x01U) != 0U ? 1U : 0U;
    }
    return true;
  }

  bool ExchangeRtuFrame(std::uint8_t unit_id,
                        const std::uint8_t* pdu,
                        std::size_t pdu_len,
                        std::size_t expected_normal_len,
                        std::vector<std::uint8_t>& rx_out,
                        std::string& err) {
    std::lock_guard<std::mutex> lk(mu_);
    if (fd_ < 0) {
      err = "RtuOverTcpClient not connected";
      return false;
    }

    // Drain any stale unread bytes on non-blocking socket before sending new request.
    std::uint8_t drain[256];
    while (::recv(fd_, drain, sizeof(drain), MSG_DONTWAIT) > 0) {}

    std::vector<std::uint8_t> tx;
    tx.reserve(1U + pdu_len + 2U);
    tx.push_back(unit_id);
    tx.insert(tx.end(), pdu, pdu + pdu_len);
    const std::uint16_t crc = ComputeModbusCrc16(tx.data(), tx.size());
    tx.push_back(static_cast<std::uint8_t>(crc & 0xFFU));
    tx.push_back(static_cast<std::uint8_t>((crc >> 8U) & 0xFFU));

    std::size_t sent = 0;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms_);
    while (sent < tx.size()) {
      const auto now = std::chrono::steady_clock::now();
      if (now >= deadline) {
        err = "rtu-tcp write timeout";
        CloseLocked();
        return false;
      }
      const int rem = static_cast<int>(
          std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count());
      pollfd pfd{};
      pfd.fd = fd_;
      pfd.events = POLLOUT;
      if (::poll(&pfd, 1, std::max(1, rem)) <= 0) {
        err = "rtu-tcp write poll timeout";
        CloseLocked();
        return false;
      }
      const ssize_t n = ::send(fd_, tx.data() + sent, tx.size() - sent, MSG_NOSIGNAL);
      if (n <= 0) {
        if (n < 0 && errno == EINTR) continue;
        err = "rtu-tcp send failed";
        CloseLocked();
        return false;
      }
      sent += static_cast<std::size_t>(n);
    }

    rx_out.clear();
    rx_out.reserve(expected_normal_len);
    std::size_t target_len = expected_normal_len;
    while (rx_out.size() < target_len) {
      const auto now = std::chrono::steady_clock::now();
      if (now >= deadline) {
        err = "rtu-tcp response timeout";
        return false;
      }
      const int rem = static_cast<int>(
          std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count());
      pollfd pfd{};
      pfd.fd = fd_;
      pfd.events = POLLIN;
      if (::poll(&pfd, 1, std::max(1, rem)) <= 0) {
        err = "rtu-tcp response poll timeout";
        return false;
      }
      std::uint8_t chunk[260];
      const std::size_t want = std::min(sizeof(chunk), target_len - rx_out.size());
      const ssize_t n = ::recv(fd_, chunk, want, 0);
      if (n < 0) {
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) continue;
        err = "rtu-tcp recv failed";
        CloseLocked();
        return false;
      }
      if (n == 0) {
        err = "rtu-tcp peer closed connection";
        CloseLocked();
        return false;
      }
      rx_out.insert(rx_out.end(), chunk, chunk + n);
      if (rx_out.size() >= 2U && rx_out[1] == static_cast<std::uint8_t>(pdu[0] | 0x80U)) {
        target_len = 5U;
      }
    }

    if (rx_out.size() < 5U) {
      err = "rtu-tcp short frame";
      return false;
    }
    const std::uint16_t got_crc = static_cast<std::uint16_t>(
        static_cast<std::uint16_t>(rx_out[rx_out.size() - 2U]) |
        (static_cast<std::uint16_t>(rx_out[rx_out.size() - 1U]) << 8U));
    const std::uint16_t calc_crc = ComputeModbusCrc16(rx_out.data(), rx_out.size() - 2U);
    if (got_crc != calc_crc) {
      err = "rtu-tcp CRC-16 mismatch";
      return false;
    }
    if (rx_out[0] != unit_id) {
      err = "rtu-tcp slave ID mismatch";
      return false;
    }
    if (rx_out[1] == static_cast<std::uint8_t>(pdu[0] | 0x80U)) {
      err = "Modbus RTU exception code " + std::to_string(rx_out[2]);
      return false;
    }
    if (rx_out[1] != pdu[0]) {
      err = "rtu-tcp function code mismatch";
      return false;
    }
    return true;
  }

  std::string uri_;
  int timeout_ms_;
  mutable std::mutex mu_;
  int fd_{-1};
};

}  // namespace

std::unique_ptr<IModbusClient> MakeModbusClient(const std::string& uri,
                                                int timeout_ms,
                                                std::shared_ptr<SimModbusBus> sim_bus) {
  if (uri.rfind("sim://", 0) == 0) {
    if (!sim_bus) {
      sim_bus = SimModbusBus::GetOrCreateNamedBus(uri.substr(6U));
    }
    return std::make_unique<SimModbusClient>(std::move(sim_bus));
  }
  if (uri.rfind("rtu-tcp://", 0) == 0) {
    return std::make_unique<RtuOverTcpClient>(uri, timeout_ms);
  }
  return std::make_unique<LibmodbusClient>(uri, timeout_ms);
}

}  // namespace muon::hal
