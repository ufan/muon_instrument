#pragma once

#include "muon/domains/domain_common.hh"
#include "muon/hal/device_map.hh"
#include "muon/hal/modbus_client.hh"

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace psb {
class IModbusTransport;
class PsbBoard;
struct ChannelConfigSi;
struct SdkResult;
}  // namespace psb

namespace muon::domains {

// Priority levels for shared physical bus / board arbitration (ADR-030 §3).
// Emergency safety preemptions jump ahead of interactive commands and background polls.
enum class BusPriority : std::uint8_t {
  kEmergency = 0,
  kCommand = 1,
  kPoll = 2,
};

struct PsbPollSnapshot;

// Shared physical-board session cache and priority-arbitrated transport manager.
// Enables N-boards-to-1-domain channel aggregation (e.g. multiple 2-ch jw_hvb -> 1 hv domain)
// and 1-board-to-M-domains single-poll sharing (e.g. jw_hvb serving both hv and env/internal).
// Keeps vendored Psb::Sdk headers strictly private to muon_domains (WS-004 zero leaked headers).
class BoardSessionRegistry {
 public:
  BoardSessionRegistry(
      const hal::DeviceMap* device_map = nullptr,
      std::shared_ptr<hal::SimModbusBus> default_sim_bus = nullptr,
      const std::map<std::string, std::shared_ptr<hal::SimModbusBus>>* sim_buses_by_id = nullptr);
  ~BoardSessionRegistry();

  BoardSessionRegistry(const BoardSessionRegistry&) = delete;
  BoardSessionRegistry& operator=(const BoardSessionRegistry&) = delete;

  // Optional direct injection of a custom psb::IModbusTransport for a bus_id (used by unit tests
  // with psb::MemoryModbusTransport or custom transport mocks).
  void InjectPsbTransport(const std::string& bus_id,
                          std::shared_ptr<psb::IModbusTransport> transport);

  // Polls a PSB Protocol v4.x board or returns a recent copy-on-write snapshot if polled within
  // max_age_ms (avoiding duplicate RS-485 transactions across domains sharing one PCB).
  [[nodiscard]] bool PollPsbBoard(const std::string& board_id,
                                  int max_age_ms,
                                  std::shared_ptr<const PsbPollSnapshot>& snapshot_out,
                                  std::string& error_out);

  // Returns the last valid poll snapshot for board_id if one exists (may be nullptr if never polled).
  [[nodiscard]] std::shared_ptr<const PsbPollSnapshot> LastValidPsbSnapshot(
      const std::string& board_id) const;

  // Executes an interactive command or emergency safety write against a PSB board under priority
  // bus arbitration, then invalidates cached poll freshness so the next tick reads live state.
  [[nodiscard]] bool ExecutePsbAction(
      const std::string& board_id,
      BusPriority priority,
      const std::function<psb::SdkResult(psb::PsbBoard&, std::vector<psb::ChannelConfigSi>&)>& fn,
      std::string& error_out);

  [[nodiscard]] std::uint64_t BoardWirePollCount(const std::string& board_id) const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::domains
