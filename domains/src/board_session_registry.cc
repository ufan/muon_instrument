#include "muon/domains/board_session_registry.hh"
#include "psb_session_internal.hh"

#include <algorithm>
#include <array>
#include <condition_variable>
#include <cstring>
#include <utility>

namespace muon::domains {

namespace {

// Priority mutex allowing Emergency (P0) > Command (P1) > Poll (P2) arbitration on half-duplex buses.
class PriorityBusMutex {
 public:
  void Lock(BusPriority prio) {
    std::unique_lock<std::mutex> lk(mu_);
    const auto idx = static_cast<std::size_t>(prio);
    ++waiting_[idx];
    cv_.wait(lk, [&]() {
      if (locked_) return false;
      for (std::size_t p = 0; p < idx; ++p) {
        if (waiting_[p] > 0U) return false;
      }
      return true;
    });
    --waiting_[idx];
    locked_ = true;
  }

  void Unlock() {
    {
      std::lock_guard<std::mutex> lk(mu_);
      locked_ = false;
    }
    cv_.notify_all();
  }

 private:
  std::mutex mu_;
  std::condition_variable cv_;
  bool locked_{false};
  std::array<std::size_t, 3> waiting_{0U, 0U, 0U};
};

class ScopedPriorityBusLock {
 public:
  ScopedPriorityBusLock(PriorityBusMutex& m, BusPriority p) : m_(m) { m_.Lock(p); }
  ~ScopedPriorityBusLock() { m_.Unlock(); }
  ScopedPriorityBusLock(const ScopedPriorityBusLock&) = delete;
  ScopedPriorityBusLock& operator=(const ScopedPriorityBusLock&) = delete;

 private:
  PriorityBusMutex& m_;
};

// Bridges muon::hal::IModbusClient onto psb::IModbusTransport.
// Callers synchronize via BusSlot::prio_mu before invoking wire operations.
class MuonHalPsbModbusTransport final : public psb::IModbusTransport {
 public:
  MuonHalPsbModbusTransport(std::shared_ptr<hal::IModbusClient> client, std::string endpoint)
      : client_(std::move(client)), endpoint_(std::move(endpoint)) {}

  bool isConnected() const override { return client_ != nullptr; }

  std::string lastError() const override { return last_error_; }

  std::string endpointDescription() const override { return endpoint_; }

  bool readInputRegs(int slaveId,
                     std::uint16_t addr,
                     std::uint16_t count,
                     std::uint16_t* out,
                     int /*timeoutOverrideMs*/ = -1) override {
    if (!EnsureConnected()) return false;
    if (count == 0U) return true;
    if (out == nullptr) {
      last_error_ = "null output buffer";
      return false;
    }
    std::vector<std::uint16_t> buf;
    std::string err;
    if (!client_->ReadInputRegisters(static_cast<std::uint8_t>(slaveId), addr, count, buf, err)) {
      client_->Close();
      if (!EnsureConnected() ||
          !client_->ReadInputRegisters(static_cast<std::uint8_t>(slaveId), addr, count, buf, err)) {
        last_error_ = err.empty() ? "ReadInputRegisters failed" : err;
        return false;
      }
    }
    if (buf.size() < count) {
      last_error_ = "short ReadInputRegisters reply";
      return false;
    }
    std::memcpy(out, buf.data(), static_cast<std::size_t>(count) * sizeof(std::uint16_t));
    last_error_.clear();
    return true;
  }

  bool readHoldingRegs(int slaveId,
                       std::uint16_t addr,
                       std::uint16_t count,
                       std::uint16_t* out,
                       int /*timeoutOverrideMs*/ = -1) override {
    if (!EnsureConnected()) return false;
    if (count == 0U) return true;
    if (out == nullptr) {
      last_error_ = "null output buffer";
      return false;
    }
    std::vector<std::uint16_t> buf;
    std::string err;
    if (!client_->ReadHoldingRegisters(static_cast<std::uint8_t>(slaveId), addr, count, buf, err)) {
      client_->Close();
      if (!EnsureConnected() || !client_->ReadHoldingRegisters(
                                    static_cast<std::uint8_t>(slaveId), addr, count, buf, err)) {
        last_error_ = err.empty() ? "ReadHoldingRegisters failed" : err;
        return false;
      }
    }
    if (buf.size() < count) {
      last_error_ = "short ReadHoldingRegisters reply";
      return false;
    }
    std::memcpy(out, buf.data(), static_cast<std::size_t>(count) * sizeof(std::uint16_t));
    last_error_.clear();
    return true;
  }

  bool writeRegs(int slaveId,
                 std::uint16_t addr,
                 std::uint16_t count,
                 const std::uint16_t* values,
                 int /*timeoutOverrideMs*/ = -1) override {
    if (!EnsureConnected()) return false;
    if (count == 0U) return true;
    if (values == nullptr) {
      last_error_ = "null write buffer";
      return false;
    }
    std::string err;
    bool ok = false;
    if (count == 1U) {
      ok = client_->WriteSingleRegister(static_cast<std::uint8_t>(slaveId), addr, values[0], err);
      if (!ok) {
        client_->Close();
        if (EnsureConnected()) {
          ok = client_->WriteSingleRegister(static_cast<std::uint8_t>(slaveId), addr, values[0],
                                            err);
        }
      }
    } else {
      const std::vector<std::uint16_t> vec(values, values + count);
      ok = client_->WriteMultipleRegisters(static_cast<std::uint8_t>(slaveId), addr, vec, err);
      if (!ok) {
        client_->Close();
        if (EnsureConnected()) {
          ok = client_->WriteMultipleRegisters(static_cast<std::uint8_t>(slaveId), addr, vec, err);
        }
      }
    }
    if (!ok) {
      last_error_ = err.empty() ? "WriteRegisters failed" : err;
      return false;
    }
    last_error_.clear();
    return true;
  }

 private:
  bool EnsureConnected() {
    if (!client_) {
      last_error_ = "null modbus client";
      return false;
    }
    if (client_->IsConnected()) {
      return true;
    }
    std::string err;
    if (!client_->Connect(err)) {
      last_error_ = err.empty() ? "modbus connect failed" : err;
      return false;
    }
    return true;
  }

  std::shared_ptr<hal::IModbusClient> client_;
  std::string endpoint_;
  std::string last_error_;
};

}  // namespace

struct BoardSessionRegistry::Impl {
  struct BusSlot {
    std::string bus_id;
    PriorityBusMutex prio_mu;
    std::shared_ptr<psb::IModbusTransport> psb_transport;
  };

  struct PsbBoardEntry {
    std::string board_id;
    std::string bus_id;
    int slave_id{1};
    std::shared_ptr<BusSlot> bus;
    std::unique_ptr<psb::PsbBoard> board;
    bool configs_loaded{false};
    std::vector<psb::ChannelConfigSi> channel_configs;
    mutable std::mutex snap_mu;
    std::shared_ptr<const PsbPollSnapshot> last_valid_snapshot;
    bool freshness_valid{false};
    std::uint64_t wire_poll_count{0};
  };

  hal::DeviceMap map_copy{};
  bool has_map{false};
  std::shared_ptr<hal::SimModbusBus> default_sim_bus;
  std::map<std::string, std::shared_ptr<hal::SimModbusBus>> sim_buses_by_id;

  mutable std::mutex reg_mu;
  std::map<std::string, std::shared_ptr<BusSlot>> buses;
  std::map<std::string, std::shared_ptr<PsbBoardEntry>> psb_boards;

  std::shared_ptr<BusSlot> GetOrCreateBusLocked(const std::string& bus_id,
                                                std::string& error_out) {
    const auto it = buses.find(bus_id);
    if (it != buses.end()) {
      return it->second;
    }
    if (!has_map) {
      error_out = "BoardSessionRegistry has no DeviceMap for bus '" + bus_id + "'";
      return nullptr;
    }
    const auto* bc = map_copy.FindBus(bus_id);
    if (bc == nullptr) {
      error_out = "unknown bus_id '" + bus_id + "' in DeviceMap";
      return nullptr;
    }
    std::shared_ptr<hal::SimModbusBus> sb = default_sim_bus;
    const auto sit = sim_buses_by_id.find(bus_id);
    if (sit != sim_buses_by_id.end() && sit->second != nullptr) {
      sb = sit->second;
    }
    const std::string uri = bc->EffectiveClientUri();
    std::shared_ptr<hal::IModbusClient> cli(hal::MakeModbusClient(uri, bc->timeout_ms, sb));
    if (!cli) {
      error_out = "failed to create Modbus client for bus '" + bus_id + "' (" + uri + ")";
      return nullptr;
    }
    auto slot = std::make_shared<BusSlot>();
    slot->bus_id = bus_id;
    slot->psb_transport = std::make_shared<MuonHalPsbModbusTransport>(std::move(cli), uri);
    buses.emplace(bus_id, slot);
    return slot;
  }

  std::shared_ptr<PsbBoardEntry> GetOrCreatePsbBoard(const std::string& board_id,
                                                     std::string& error_out) {
    std::lock_guard<std::mutex> lk(reg_mu);
    const auto it = psb_boards.find(board_id);
    if (it != psb_boards.end()) {
      return it->second;
    }
    if (!has_map) {
      error_out = "BoardSessionRegistry has no DeviceMap for board '" + board_id + "'";
      return nullptr;
    }
    const auto* bs = map_copy.FindBoard(board_id);
    if (bs == nullptr) {
      error_out = "unknown board '" + board_id + "' in DeviceMap";
      return nullptr;
    }
    if (!bs->slave_id.has_value()) {
      error_out = "board '" + board_id + "' missing Modbus slave_id";
      return nullptr;
    }
    auto bus_slot = GetOrCreateBusLocked(bs->bus_id, error_out);
    if (!bus_slot || !bus_slot->psb_transport) {
      return nullptr;
    }
    auto entry = std::make_shared<PsbBoardEntry>();
    entry->board_id = board_id;
    entry->bus_id = bs->bus_id;
    entry->slave_id = static_cast<int>(*bs->slave_id);
    entry->bus = bus_slot;
    entry->board = psb::PsbBoard::fromModbus(bus_slot->psb_transport, entry->slave_id);
    psb_boards.emplace(board_id, entry);
    return entry;
  }

  static bool EnsureBoardVerifiedAndConfigsLoaded(PsbBoardEntry& entry, std::string& error_out) {
    if (!entry.board->isConnected()) {
      entry.configs_loaded = false;
      const auto vr = entry.board->connectAndVerify();
      if (!vr.ok()) {
        error_out = "board '" + entry.board_id + "' connectAndVerify failed: " + vr.message;
        return false;
      }
    }
    if (!entry.configs_loaded) {
      psb::BoardInfoSi binfo{};
      const auto ir = entry.board->readBoardInfo(binfo);
      if (!ir.ok()) {
        entry.board->disconnect();
        error_out = "board '" + entry.board_id + "' readBoardInfo failed: " + ir.message;
        return false;
      }
      const int n_ch = std::max(0, binfo.supportedChannels);
      std::vector<psb::ChannelConfigSi> cfgs(static_cast<std::size_t>(n_ch));
      for (int ch = 0; ch < n_ch; ++ch) {
        const auto cr = entry.board->readChannelConfig(ch, cfgs[static_cast<std::size_t>(ch)]);
        if (!cr.ok()) {
          entry.board->disconnect();
          error_out = "board '" + entry.board_id + "' readChannelConfig(" + std::to_string(ch) +
                      ") failed: " + cr.message;
          return false;
        }
      }
      entry.channel_configs = std::move(cfgs);
      entry.configs_loaded = true;
    }
    return true;
  }
};

BoardSessionRegistry::BoardSessionRegistry(
    const hal::DeviceMap* device_map,
    std::shared_ptr<hal::SimModbusBus> default_sim_bus,
    const std::map<std::string, std::shared_ptr<hal::SimModbusBus>>* sim_buses_by_id)
    : impl_(std::make_unique<Impl>()) {
  if (device_map != nullptr) {
    impl_->map_copy = *device_map;
    impl_->has_map = true;
  }
  impl_->default_sim_bus = std::move(default_sim_bus);
  if (sim_buses_by_id != nullptr) {
    impl_->sim_buses_by_id = *sim_buses_by_id;
  }
}

BoardSessionRegistry::~BoardSessionRegistry() = default;

void BoardSessionRegistry::InjectPsbTransport(
    const std::string& bus_id, std::shared_ptr<psb::IModbusTransport> transport) {
  std::lock_guard<std::mutex> lk(impl_->reg_mu);
  auto& slot = impl_->buses[bus_id];
  if (!slot) {
    slot = std::make_shared<Impl::BusSlot>();
    slot->bus_id = bus_id;
  }
  slot->psb_transport = std::move(transport);
}

bool BoardSessionRegistry::PollPsbBoard(const std::string& board_id,
                                        int max_age_ms,
                                        std::shared_ptr<const PsbPollSnapshot>& snapshot_out,
                                        std::string& error_out) {
  auto entry = impl_->GetOrCreatePsbBoard(board_id, error_out);
  if (!entry) {
    return false;
  }

  const auto now_mono = std::chrono::steady_clock::now();
  if (max_age_ms > 0) {
    std::lock_guard<std::mutex> slk(entry->snap_mu);
    if (entry->freshness_valid && entry->last_valid_snapshot != nullptr) {
      const auto age_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                              now_mono - entry->last_valid_snapshot->mono_polled_at)
                              .count();
      if (age_ms >= 0 && age_ms <= max_age_ms) {
        snapshot_out = entry->last_valid_snapshot;
        return true;
      }
    }
  }

  ScopedPriorityBusLock bus_lk(entry->bus->prio_mu, BusPriority::kPoll);

  // Double-check freshness after waiting on bus lock in case a sibling domain just polled it!
  const auto post_lock_mono = std::chrono::steady_clock::now();
  if (max_age_ms > 0) {
    std::lock_guard<std::mutex> slk(entry->snap_mu);
    if (entry->freshness_valid && entry->last_valid_snapshot != nullptr) {
      const auto age_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                              post_lock_mono - entry->last_valid_snapshot->mono_polled_at)
                              .count();
      if (age_ms >= 0 && age_ms <= max_age_ms) {
        snapshot_out = entry->last_valid_snapshot;
        return true;
      }
    }
  }

  if (!Impl::EnsureBoardVerifiedAndConfigsLoaded(*entry, error_out)) {
    std::lock_guard<std::mutex> slk(entry->snap_mu);
    entry->freshness_valid = false;
    return false;
  }

  psb::BoardPollSi poll_si{};
  const auto pr = entry->board->poll(poll_si);
  if (!pr.ok()) {
    entry->board->disconnect();
    entry->configs_loaded = false;
    std::lock_guard<std::mutex> slk(entry->snap_mu);
    entry->freshness_valid = false;
    error_out = "board '" + board_id + "' poll failed: " + pr.message;
    return false;
  }

  auto snap = std::make_shared<PsbPollSnapshot>();
  snap->poll = std::move(poll_si);
  snap->channel_configs = entry->channel_configs;
  snap->observed_at = MakeCurrentHostTimestamp();
  snap->mono_polled_at = std::chrono::steady_clock::now();

  {
    std::lock_guard<std::mutex> slk(entry->snap_mu);
    ++entry->wire_poll_count;
    snap->poll_sequence = entry->wire_poll_count;
    entry->last_valid_snapshot = snap;
    entry->freshness_valid = true;
  }
  snapshot_out = std::move(snap);
  return true;
}

std::shared_ptr<const PsbPollSnapshot> BoardSessionRegistry::LastValidPsbSnapshot(
    const std::string& board_id) const {
  std::shared_ptr<Impl::PsbBoardEntry> entry;
  {
    std::lock_guard<std::mutex> lk(impl_->reg_mu);
    const auto it = impl_->psb_boards.find(board_id);
    if (it == impl_->psb_boards.end()) {
      return nullptr;
    }
    entry = it->second;
  }
  std::lock_guard<std::mutex> slk(entry->snap_mu);
  return entry->last_valid_snapshot;
}

bool BoardSessionRegistry::ExecutePsbAction(
    const std::string& board_id,
    BusPriority priority,
    const std::function<psb::SdkResult(psb::PsbBoard&, std::vector<psb::ChannelConfigSi>&)>& fn,
    std::string& error_out) {
  auto entry = impl_->GetOrCreatePsbBoard(board_id, error_out);
  if (!entry) {
    return false;
  }

  ScopedPriorityBusLock bus_lk(entry->bus->prio_mu, priority);
  if (!Impl::EnsureBoardVerifiedAndConfigsLoaded(*entry, error_out)) {
    std::lock_guard<std::mutex> slk(entry->snap_mu);
    entry->freshness_valid = false;
    return false;
  }

  const psb::SdkResult res = fn(*entry->board, entry->channel_configs);
  {
    std::lock_guard<std::mutex> slk(entry->snap_mu);
    entry->freshness_valid = false;
  }
  if (!res.ok()) {
    if (res.code == psb::SdkErrorCode::TransportIoError ||
        res.code == psb::SdkErrorCode::NotConnected) {
      entry->board->disconnect();
      entry->configs_loaded = false;
    }
    error_out = res.message;
    return false;
  }
  return true;
}

std::uint64_t BoardSessionRegistry::BoardWirePollCount(const std::string& board_id) const {
  std::shared_ptr<Impl::PsbBoardEntry> entry;
  {
    std::lock_guard<std::mutex> lk(impl_->reg_mu);
    const auto it = impl_->psb_boards.find(board_id);
    if (it == impl_->psb_boards.end()) {
      return 0;
    }
    entry = it->second;
  }
  std::lock_guard<std::mutex> slk(entry->snap_mu);
  return entry->wire_poll_count;
}

}  // namespace muon::domains
