#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace muon::hal {

[[nodiscard]] std::uint16_t ComputeModbusCrc16(const std::uint8_t* data, std::size_t len) noexcept;

class IModbusClient {
 public:
  virtual ~IModbusClient() = default;

  virtual bool Connect(std::string& err) = 0;
  bool Connect() {
    std::string ignored;
    return Connect(ignored);
  }
  virtual void Close() = 0;
  [[nodiscard]] virtual bool IsConnected() const = 0;

  virtual bool ReadHoldingRegisters(std::uint8_t unit_id,
                                    std::uint16_t addr,
                                    std::uint16_t count,
                                    std::vector<std::uint16_t>& out,
                                    std::string& err) = 0;

  virtual bool ReadInputRegisters(std::uint8_t unit_id,
                                  std::uint16_t addr,
                                  std::uint16_t count,
                                  std::vector<std::uint16_t>& out,
                                  std::string& err) = 0;

  virtual bool WriteSingleRegister(std::uint8_t unit_id,
                                   std::uint16_t addr,
                                   std::uint16_t value,
                                   std::string& err) = 0;

  virtual bool WriteMultipleRegisters(std::uint8_t unit_id,
                                      std::uint16_t addr,
                                      const std::vector<std::uint16_t>& values,
                                      std::string& err) = 0;

  virtual bool ReadCoils(std::uint8_t unit_id,
                         std::uint16_t addr,
                         std::uint16_t count,
                         std::vector<std::uint8_t>& out,
                         std::string& err) = 0;

  virtual bool WriteSingleCoil(std::uint8_t unit_id,
                               std::uint16_t addr,
                               bool on,
                               std::string& err) = 0;

  virtual bool ReadDiscreteInputs(std::uint8_t unit_id,
                                  std::uint16_t addr,
                                  std::uint16_t count,
                                  std::vector<std::uint8_t>& out,
                                  std::string& err);

  virtual bool WriteMultipleCoils(std::uint8_t unit_id,
                                  std::uint16_t addr,
                                  const std::vector<std::uint8_t>& values,
                                  std::string& err);
};

class SimModbusBus {
 public:
  explicit SimModbusBus(int transaction_delay_ms = 0);

  void SetTransactionDelayMs(int delay_ms) noexcept;
  [[nodiscard]] int transaction_delay_ms() const noexcept;

  void SetUnitFault(std::uint8_t unit_id, bool fault);
  [[nodiscard]] bool IsUnitFaulted(std::uint8_t unit_id) const;

  // Direct backdoor inspection/seeding for deterministic tests (no artificial wire delay).
  void SetHoldingRegister(std::uint8_t unit_id, std::uint16_t addr, std::uint16_t value);
  void SetHoldingRegisters(std::uint8_t unit_id,
                           std::uint16_t addr,
                           const std::vector<std::uint16_t>& values);
  [[nodiscard]] std::uint16_t GetHoldingRegister(std::uint8_t unit_id, std::uint16_t addr) const;

  void SetInputRegister(std::uint8_t unit_id, std::uint16_t addr, std::uint16_t value);
  void SetInputRegisters(std::uint8_t unit_id,
                         std::uint16_t addr,
                         const std::vector<std::uint16_t>& values);
  [[nodiscard]] std::uint16_t GetInputRegister(std::uint8_t unit_id, std::uint16_t addr) const;

  void SetCoil(std::uint8_t unit_id, std::uint16_t addr, bool on);
  [[nodiscard]] bool GetCoil(std::uint8_t unit_id, std::uint16_t addr) const;

  void SetDiscreteInput(std::uint8_t unit_id, std::uint16_t addr, bool on);
  [[nodiscard]] bool GetDiscreteInput(std::uint8_t unit_id, std::uint16_t addr) const;

  // Simulated half-duplex bus transactions (apply wire mutex + optional transaction_delay_ms).
  bool TransactReadHolding(std::uint8_t unit_id,
                           std::uint16_t addr,
                           std::uint16_t count,
                           std::vector<std::uint16_t>& out,
                           std::string& err);
  bool TransactReadInput(std::uint8_t unit_id,
                         std::uint16_t addr,
                         std::uint16_t count,
                         std::vector<std::uint16_t>& out,
                         std::string& err);
  bool TransactWriteSingleReg(std::uint8_t unit_id,
                              std::uint16_t addr,
                              std::uint16_t value,
                              std::string& err);
  bool TransactWriteMultipleRegs(std::uint8_t unit_id,
                                 std::uint16_t addr,
                                 const std::vector<std::uint16_t>& values,
                                 std::string& err);
  bool TransactReadCoils(std::uint8_t unit_id,
                         std::uint16_t addr,
                         std::uint16_t count,
                         std::vector<std::uint8_t>& out,
                         std::string& err);
  bool TransactReadDiscreteInputs(std::uint8_t unit_id,
                                  std::uint16_t addr,
                                  std::uint16_t count,
                                  std::vector<std::uint8_t>& out,
                                  std::string& err);
  bool TransactWriteSingleCoil(std::uint8_t unit_id,
                               std::uint16_t addr,
                               bool on,
                               std::string& err);
  bool TransactWriteMultipleCoils(std::uint8_t unit_id,
                                  std::uint16_t addr,
                                  const std::vector<std::uint8_t>& values,
                                  std::string& err);

  [[nodiscard]] std::uint64_t read_calls() const noexcept { return read_calls_.load(); }
  [[nodiscard]] std::uint64_t write_calls() const noexcept { return write_calls_.load(); }
  void ResetCounters() noexcept {
    read_calls_.store(0);
    write_calls_.store(0);
  }

  static std::shared_ptr<SimModbusBus> GetOrCreateNamedBus(const std::string& name);

 private:
  struct SlaveBank {
    std::vector<std::uint16_t> holding;
    std::vector<std::uint16_t> input;
    std::vector<std::uint8_t> coils;
    std::vector<std::uint8_t> discrete_inputs;
    bool faulted{false};
  };

  SlaveBank& EnsureSlaveLocked(std::uint8_t unit_id);
  bool BeginWireTransaction(std::uint8_t unit_id, bool is_write, std::string& err);

  mutable std::mutex wire_mu_;
  mutable std::mutex state_mu_;
  std::atomic<int> transaction_delay_ms_{0};
  std::unordered_map<std::uint8_t, SlaveBank> slaves_;
  std::atomic<std::uint64_t> read_calls_{0};
  std::atomic<std::uint64_t> write_calls_{0};
};

class SimModbusClient final : public IModbusClient {
 public:
  using IModbusClient::Connect;

  explicit SimModbusClient(std::shared_ptr<SimModbusBus> bus);

  bool Connect(std::string& err) override;
  void Close() override;
  [[nodiscard]] bool IsConnected() const override;

  bool ReadHoldingRegisters(std::uint8_t unit_id,
                            std::uint16_t addr,
                            std::uint16_t count,
                            std::vector<std::uint16_t>& out,
                            std::string& err) override;
  bool ReadInputRegisters(std::uint8_t unit_id,
                          std::uint16_t addr,
                          std::uint16_t count,
                          std::vector<std::uint16_t>& out,
                          std::string& err) override;
  bool WriteSingleRegister(std::uint8_t unit_id,
                           std::uint16_t addr,
                           std::uint16_t value,
                           std::string& err) override;
  bool WriteMultipleRegisters(std::uint8_t unit_id,
                              std::uint16_t addr,
                              const std::vector<std::uint16_t>& values,
                              std::string& err) override;
  bool ReadCoils(std::uint8_t unit_id,
                 std::uint16_t addr,
                 std::uint16_t count,
                 std::vector<std::uint8_t>& out,
                 std::string& err) override;
  bool WriteSingleCoil(std::uint8_t unit_id,
                       std::uint16_t addr,
                       bool on,
                       std::string& err) override;
  bool ReadDiscreteInputs(std::uint8_t unit_id,
                          std::uint16_t addr,
                          std::uint16_t count,
                          std::vector<std::uint8_t>& out,
                          std::string& err) override;
  bool WriteMultipleCoils(std::uint8_t unit_id,
                          std::uint16_t addr,
                          const std::vector<std::uint8_t>& values,
                          std::string& err) override;

  [[nodiscard]] std::shared_ptr<SimModbusBus> bus() const noexcept { return bus_; }

 private:
  std::shared_ptr<SimModbusBus> bus_;
  std::atomic<bool> connected_{false};
};

[[nodiscard]] std::unique_ptr<IModbusClient> MakeModbusClient(
    const std::string& uri,
    int timeout_ms = 250,
    std::shared_ptr<SimModbusBus> sim_bus = nullptr);

}  // namespace muon::hal
