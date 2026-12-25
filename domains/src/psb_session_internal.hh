#pragma once

#include "muon/domains/board_session_registry.hh"

#include <psb/psb_board.h>
#include <psb/transport/modbus_transport.h>
#include <psb/types_si.h>

#include <chrono>
#include <cstdint>
#include <vector>

namespace muon::domains {

struct PsbPollSnapshot {
  psb::BoardPollSi poll{};
  std::vector<psb::ChannelConfigSi> channel_configs{};
  HostTimestamp observed_at{};
  std::chrono::steady_clock::time_point mono_polled_at{};
  std::uint64_t poll_sequence{0};
};

}  // namespace muon::domains
