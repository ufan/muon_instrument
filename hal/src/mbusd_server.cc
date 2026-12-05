#include "muon/hal/mbusd_server.hh"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#endif
#include <asio.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::hal {

namespace {

constexpr std::uint8_t kExcIllegalFunction = 0x01U;
constexpr std::uint8_t kExcIllegalDataValue = 0x03U;
constexpr std::uint8_t kExcGatewayTargetFailed = 0x0BU;

bool IsWriteFunctionCode(std::uint8_t fc) noexcept {
  return fc == 0x05U || fc == 0x06U || fc == 0x0FU || fc == 0x10U;
}

bool IsReadFunctionCode(std::uint8_t fc) noexcept {
  return fc == 0x01U || fc == 0x02U || fc == 0x03U || fc == 0x04U;
}

std::vector<std::uint8_t> BuildMbapResponse(std::uint16_t tid,
                                            std::uint8_t unit_id,
                                            const std::vector<std::uint8_t>& pdu) {
  const auto mbap_len = static_cast<std::uint16_t>(1U + pdu.size());
  std::vector<std::uint8_t> frame;
  frame.reserve(7U + pdu.size());
  frame.push_back(static_cast<std::uint8_t>((tid >> 8U) & 0xFFU));
  frame.push_back(static_cast<std::uint8_t>(tid & 0xFFU));
  frame.push_back(0x00U);
  frame.push_back(0x00U);
  frame.push_back(static_cast<std::uint8_t>((mbap_len >> 8U) & 0xFFU));
  frame.push_back(static_cast<std::uint8_t>(mbap_len & 0xFFU));
  frame.push_back(unit_id);
  frame.insert(frame.end(), pdu.begin(), pdu.end());
  return frame;
}

std::vector<std::uint8_t> BuildMbapException(std::uint16_t tid,
                                             std::uint8_t unit_id,
                                             std::uint8_t fc,
                                             std::uint8_t exc_code) {
  const std::vector<std::uint8_t> pdu = {
      static_cast<std::uint8_t>(fc | 0x80U),
      exc_code,
  };
  return BuildMbapResponse(tid, unit_id, pdu);
}

}  // namespace

struct MbusdServer::Impl {
  using Strand = asio::strand<asio::io_context::executor_type>;

  struct ClientSession : public std::enable_shared_from_this<ClientSession> {
    ClientSession(asio::ip::tcp::socket sock, Impl& owner_ref)
        : socket(std::move(sock)), owner(owner_ref) {}

    asio::ip::tcp::socket socket;
    Impl& owner;
    std::array<std::uint8_t, 7> mbap_hdr{};
    std::vector<std::uint8_t> pdu_buf;
    std::deque<std::vector<std::uint8_t>> tx_queue;
    bool write_in_flight{false};
    std::atomic<bool> closed{false};
  };

  struct QueuedRequest {
    std::shared_ptr<ClientSession> session;
    std::uint16_t tid{0};
    std::uint8_t unit_id{1};
    std::uint8_t fc{0};
    bool is_write{false};
    std::vector<std::uint8_t> pdu;
  };

  MbusdConfig cfg;
  std::unique_ptr<IModbusClient> upstream;

  asio::io_context io_ctx;
  Strand strand;
  asio::ip::tcp::acceptor acceptor;
  asio::steady_timer turnaround_timer;
  std::unique_ptr<asio::executor_work_guard<asio::io_context::executor_type>> work_guard;
  std::thread io_thread;

  // Single serialized upstream execution thread so blocking RS-485/TCP transactions
  // never block Asio socket reads, disconnect detection, or write-lane queueing.
  std::mutex worker_mu;
  std::condition_variable worker_cv;
  std::shared_ptr<QueuedRequest> worker_job;
  bool worker_stop{false};
  std::thread worker_thread;

  std::unordered_set<std::shared_ptr<ClientSession>> active_sessions;
  std::deque<std::shared_ptr<QueuedRequest>> high_priority_writes;
  std::deque<std::shared_ptr<QueuedRequest>> normal_reads;
  bool bus_busy{false};
  int consecutive_writes{0};

  std::atomic<bool> running{false};
  std::atomic<std::uint16_t> bound_port{0};

  std::atomic<std::uint64_t> reads_completed{0};
  std::atomic<std::uint64_t> writes_completed{0};
  std::atomic<std::uint64_t> writes_preempted_reads{0};
  std::atomic<std::uint64_t> upstream_errors{0};
  std::atomic<std::uint64_t> client_disconnects{0};

  Impl(MbusdConfig config,
       std::unique_ptr<IModbusClient> up,
       std::shared_ptr<SimModbusBus> sim_bus)
      : cfg(std::move(config)),
        upstream(up ? std::move(up)
                    : MakeModbusClient(cfg.upstream_uri, cfg.timeout_ms, std::move(sim_bus))),
        io_ctx(1),
        strand(asio::make_strand(io_ctx)),
        acceptor(io_ctx),
        turnaround_timer(io_ctx) {
    if (cfg.max_consecutive_writes < 1) {
      cfg.max_consecutive_writes = 1;
    }
    if (cfg.command_delay_ms < 0) {
      cfg.command_delay_ms = 0;
    }
  }

  bool Start(std::string& error_out) {
    if (running.load()) return true;
    if (!upstream) {
      error_out = "MbusdServer has null upstream IModbusClient";
      return false;
    }

    // Best-effort initial connect; if transient serial/TCP target is offline at boot,
    // worker retries per request and emits clean Modbus exception 0x0B.
    std::string ignored_connect_err;
    (void)upstream->Connect(ignored_connect_err);

    asio::error_code ec;
    const auto addr = asio::ip::make_address(cfg.listen_host, ec);
    if (ec) {
      error_out = "invalid listen_host '" + cfg.listen_host + "': " + ec.message();
      return false;
    }
    const asio::ip::tcp::endpoint ep(addr, cfg.listen_port);
    acceptor.open(ep.protocol(), ec);
    if (ec) {
      error_out = "acceptor.open failed: " + ec.message();
      return false;
    }
    acceptor.set_option(asio::ip::tcp::acceptor::reuse_address(true), ec);
    acceptor.bind(ep, ec);
    if (ec) {
      error_out = "acceptor.bind failed on " + cfg.listen_host + ":" +
                  std::to_string(cfg.listen_port) + ": " + ec.message();
      acceptor.close(ec);
      return false;
    }
    acceptor.listen(asio::socket_base::max_listen_connections, ec);
    if (ec) {
      error_out = "acceptor.listen failed: " + ec.message();
      acceptor.close(ec);
      return false;
    }

    const auto local_ep = acceptor.local_endpoint(ec);
    bound_port.store(ec ? cfg.listen_port : local_ep.port());

    io_ctx.restart();
    work_guard = std::make_unique<asio::executor_work_guard<asio::io_context::executor_type>>(
        io_ctx.get_executor());
    {
      std::lock_guard<std::mutex> lk(worker_mu);
      worker_stop = false;
      worker_job.reset();
    }
    running.store(true);

    worker_thread = std::thread([this]() { WorkerLoop(); });
    StartAccept();
    io_thread = std::thread([this]() { io_ctx.run(); });
    return true;
  }

  void Stop() {
    if (!running.exchange(false)) return;

    asio::post(strand, [this]() {
      asio::error_code ec;
      acceptor.close(ec);
      turnaround_timer.cancel();
      for (const auto& s : active_sessions) {
        s->closed.store(true);
        s->socket.close(ec);
      }
      active_sessions.clear();
      high_priority_writes.clear();
      normal_reads.clear();
      if (work_guard) {
        work_guard->reset();
      }
    });

    {
      std::lock_guard<std::mutex> lk(worker_mu);
      worker_stop = true;
    }
    worker_cv.notify_all();
    if (worker_thread.joinable()) {
      worker_thread.join();
    }

    io_ctx.stop();
    if (io_thread.joinable()) {
      io_thread.join();
    }
    if (upstream) {
      upstream->Close();
    }
  }

  void StartAccept() {
    acceptor.async_accept(
        asio::bind_executor(strand, [this](const asio::error_code& ec, asio::ip::tcp::socket sock) {
          if (!running.load()) return;
          if (!ec) {
            asio::error_code nodelay_ec;
            sock.set_option(asio::ip::tcp::no_delay(true), nodelay_ec);
            auto session = std::make_shared<ClientSession>(std::move(sock), *this);
            active_sessions.insert(session);
            StartReadHeader(session);
          }
          if (acceptor.is_open()) {
            StartAccept();
          }
        }));
  }

  void HandleDisconnectOnStrand(const std::shared_ptr<ClientSession>& session) {
    if (!session->closed.exchange(true)) {
      if (running.load()) {
        client_disconnects.fetch_add(1U);
      }
    }
    asio::error_code ec;
    session->socket.close(ec);
    active_sessions.erase(session);
  }

  void StartReadHeader(const std::shared_ptr<ClientSession>& session) {
    asio::async_read(
        session->socket, asio::buffer(session->mbap_hdr),
        asio::bind_executor(
            strand, [this, session](const asio::error_code& ec, std::size_t /*bytes*/) {
              if (ec) {
                HandleDisconnectOnStrand(session);
                return;
              }
              const std::uint16_t proto = static_cast<std::uint16_t>(
                  (static_cast<std::uint16_t>(session->mbap_hdr[2]) << 8U) |
                  static_cast<std::uint16_t>(session->mbap_hdr[3]));
              const std::uint16_t mbap_len = static_cast<std::uint16_t>(
                  (static_cast<std::uint16_t>(session->mbap_hdr[4]) << 8U) |
                  static_cast<std::uint16_t>(session->mbap_hdr[5]));
              if (proto != 0U || mbap_len < 2U || mbap_len > 254U) {
                HandleDisconnectOnStrand(session);
                return;
              }
              session->pdu_buf.resize(static_cast<std::size_t>(mbap_len) - 1U);
              StartReadPdu(session);
            }));
  }

  void StartReadPdu(const std::shared_ptr<ClientSession>& session) {
    asio::async_read(
        session->socket, asio::buffer(session->pdu_buf),
        asio::bind_executor(
            strand, [this, session](const asio::error_code& ec, std::size_t /*bytes*/) {
              if (ec) {
                HandleDisconnectOnStrand(session);
                return;
              }

              const std::uint16_t tid = static_cast<std::uint16_t>(
                  (static_cast<std::uint16_t>(session->mbap_hdr[0]) << 8U) |
                  static_cast<std::uint16_t>(session->mbap_hdr[1]));
              const std::uint8_t unit_id = session->mbap_hdr[6];
              const std::uint8_t fc = session->pdu_buf[0];

              if (!IsWriteFunctionCode(fc) && !IsReadFunctionCode(fc)) {
                EnqueueSessionReplyOnStrand(
                    session, BuildMbapException(tid, unit_id, fc, kExcIllegalFunction));
                StartReadHeader(session);
                return;
              }

              auto req = std::make_shared<QueuedRequest>();
              req->session = session;
              req->tid = tid;
              req->unit_id = unit_id;
              req->fc = fc;
              req->is_write = IsWriteFunctionCode(fc);
              req->pdu = session->pdu_buf;

              if (req->is_write) {
                high_priority_writes.push_back(std::move(req));
              } else {
                normal_reads.push_back(std::move(req));
              }

              // Immediately arm next read so client EOF/SIGKILL is detected while queued!
              StartReadHeader(session);
              PumpSchedulerOnStrand();
            }));
  }

  void EnqueueSessionReplyOnStrand(const std::shared_ptr<ClientSession>& session,
                                   std::vector<std::uint8_t> frame) {
    if (!session || session->closed.load()) return;
    session->tx_queue.push_back(std::move(frame));
    if (!session->write_in_flight) {
      StartSessionWriteOnStrand(session);
    }
  }

  void StartSessionWriteOnStrand(const std::shared_ptr<ClientSession>& session) {
    if (session->closed.load() || session->tx_queue.empty()) {
      session->write_in_flight = false;
      return;
    }
    session->write_in_flight = true;
    asio::async_write(
        session->socket, asio::buffer(session->tx_queue.front()),
        asio::bind_executor(
            strand, [this, session](const asio::error_code& ec, std::size_t /*bytes*/) {
              if (ec) {
                session->write_in_flight = false;
                session->tx_queue.clear();
                HandleDisconnectOnStrand(session);
                return;
              }
              if (!session->tx_queue.empty()) {
                session->tx_queue.pop_front();
              }
              StartSessionWriteOnStrand(session);
            }));
  }

  void PurgeDisconnectedFromDeque(std::deque<std::shared_ptr<QueuedRequest>>& q) {
    while (!q.empty() && (!q.front()->session || q.front()->session->closed.load())) {
      q.pop_front();
    }
  }

  void PumpSchedulerOnStrand() {
    if (!running.load() || bus_busy) return;

    PurgeDisconnectedFromDeque(high_priority_writes);
    PurgeDisconnectedFromDeque(normal_reads);

    if (high_priority_writes.empty() && normal_reads.empty()) {
      return;
    }

    std::shared_ptr<QueuedRequest> chosen;
    const bool has_write = !high_priority_writes.empty();
    const bool has_read = !normal_reads.empty();

    if (has_write && (!has_read || consecutive_writes < cfg.max_consecutive_writes)) {
      chosen = std::move(high_priority_writes.front());
      high_priority_writes.pop_front();
      ++consecutive_writes;
      if (has_read) {
        writes_preempted_reads.fetch_add(1U);
      }
    } else if (has_read) {
      chosen = std::move(normal_reads.front());
      normal_reads.pop_front();
      consecutive_writes = 0;
    }

    if (!chosen) return;

    bus_busy = true;
    {
      std::lock_guard<std::mutex> lk(worker_mu);
      worker_job = std::move(chosen);
    }
    worker_cv.notify_one();
  }

  void WorkerLoop() {
    while (true) {
      std::shared_ptr<QueuedRequest> job;
      {
        std::unique_lock<std::mutex> lk(worker_mu);
        worker_cv.wait(lk, [this]() { return worker_stop || worker_job != nullptr; });
        if (worker_stop) break;
        job = std::move(worker_job);
      }

      if (!job) continue;

      // Skip upstream wire I/O entirely if client already disconnected before execution started.
      if (!job->session || job->session->closed.load()) {
        asio::post(strand, [this]() {
          bus_busy = false;
          PumpSchedulerOnStrand();
        });
        continue;
      }

      std::vector<std::uint8_t> resp_frame = ExecuteUpstreamTransaction(*job);

      asio::post(strand, [this, job, frame = std::move(resp_frame)]() mutable {
        if (job->session && !job->session->closed.load()) {
          EnqueueSessionReplyOnStrand(job->session, std::move(frame));
        }
        if (!running.load()) {
          bus_busy = false;
          return;
        }
        if (cfg.command_delay_ms <= 0) {
          bus_busy = false;
          PumpSchedulerOnStrand();
        } else {
          turnaround_timer.expires_after(std::chrono::milliseconds(cfg.command_delay_ms));
          turnaround_timer.async_wait(
              asio::bind_executor(strand, [this](const asio::error_code& ec) {
                bus_busy = false;
                if (!ec && running.load()) {
                  PumpSchedulerOnStrand();
                }
              }));
        }
      });
    }
  }

  std::vector<std::uint8_t> ExecuteUpstreamTransaction(const QueuedRequest& req) {
    std::string err;
    if (!upstream->IsConnected() && !upstream->Connect(err)) {
      upstream_errors.fetch_add(1U);
      return BuildMbapException(req.tid, req.unit_id, req.fc, kExcGatewayTargetFailed);
    }

    const auto& pdu = req.pdu;
    switch (req.fc) {
      case 0x01U:
      case 0x02U: {
        if (pdu.size() != 5U) {
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcIllegalDataValue);
        }
        const std::uint16_t addr = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(pdu[1]) << 8U) | static_cast<std::uint16_t>(pdu[2]));
        const std::uint16_t cnt = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(pdu[3]) << 8U) | static_cast<std::uint16_t>(pdu[4]));
        if (cnt == 0U || cnt > 2000U) {
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcIllegalDataValue);
        }
        std::vector<std::uint8_t> bits;
        const bool ok = (req.fc == 0x01U)
                            ? upstream->ReadCoils(req.unit_id, addr, cnt, bits, err)
                            : upstream->ReadDiscreteInputs(req.unit_id, addr, cnt, bits, err);
        if (!ok) {
          upstream_errors.fetch_add(1U);
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcGatewayTargetFailed);
        }
        reads_completed.fetch_add(1U);
        const std::size_t byte_cnt = (static_cast<std::size_t>(cnt) + 7U) / 8U;
        std::vector<std::uint8_t> out_pdu(2U + byte_cnt, 0U);
        out_pdu[0] = req.fc;
        out_pdu[1] = static_cast<std::uint8_t>(byte_cnt);
        for (std::size_t i = 0; i < bits.size() && i < cnt; ++i) {
          if (bits[i] != 0U) {
            out_pdu[2U + (i / 8U)] |= static_cast<std::uint8_t>(1U << (i % 8U));
          }
        }
        return BuildMbapResponse(req.tid, req.unit_id, out_pdu);
      }

      case 0x03U:
      case 0x04U: {
        if (pdu.size() != 5U) {
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcIllegalDataValue);
        }
        const std::uint16_t addr = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(pdu[1]) << 8U) | static_cast<std::uint16_t>(pdu[2]));
        const std::uint16_t cnt = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(pdu[3]) << 8U) | static_cast<std::uint16_t>(pdu[4]));
        if (cnt == 0U || cnt > 125U) {
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcIllegalDataValue);
        }
        std::vector<std::uint16_t> regs;
        const bool ok = (req.fc == 0x03U)
                            ? upstream->ReadHoldingRegisters(req.unit_id, addr, cnt, regs, err)
                            : upstream->ReadInputRegisters(req.unit_id, addr, cnt, regs, err);
        if (!ok) {
          upstream_errors.fetch_add(1U);
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcGatewayTargetFailed);
        }
        reads_completed.fetch_add(1U);
        std::vector<std::uint8_t> out_pdu;
        out_pdu.reserve(2U + regs.size() * 2U);
        out_pdu.push_back(req.fc);
        out_pdu.push_back(static_cast<std::uint8_t>(regs.size() * 2U));
        for (const std::uint16_t w : regs) {
          out_pdu.push_back(static_cast<std::uint8_t>((w >> 8U) & 0xFFU));
          out_pdu.push_back(static_cast<std::uint8_t>(w & 0xFFU));
        }
        return BuildMbapResponse(req.tid, req.unit_id, out_pdu);
      }

      case 0x05U: {
        if (pdu.size() != 5U) {
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcIllegalDataValue);
        }
        const std::uint16_t addr = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(pdu[1]) << 8U) | static_cast<std::uint16_t>(pdu[2]));
        const std::uint16_t raw_val = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(pdu[3]) << 8U) | static_cast<std::uint16_t>(pdu[4]));
        const bool on = (raw_val != 0U);
        if (!upstream->WriteSingleCoil(req.unit_id, addr, on, err)) {
          upstream_errors.fetch_add(1U);
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcGatewayTargetFailed);
        }
        writes_completed.fetch_add(1U);
        return BuildMbapResponse(req.tid, req.unit_id, pdu);
      }

      case 0x06U: {
        if (pdu.size() != 5U) {
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcIllegalDataValue);
        }
        const std::uint16_t addr = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(pdu[1]) << 8U) | static_cast<std::uint16_t>(pdu[2]));
        const std::uint16_t val = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(pdu[3]) << 8U) | static_cast<std::uint16_t>(pdu[4]));
        if (!upstream->WriteSingleRegister(req.unit_id, addr, val, err)) {
          upstream_errors.fetch_add(1U);
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcGatewayTargetFailed);
        }
        writes_completed.fetch_add(1U);
        return BuildMbapResponse(req.tid, req.unit_id, pdu);
      }

      case 0x0FU: {
        if (pdu.size() < 7U) {
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcIllegalDataValue);
        }
        const std::uint16_t addr = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(pdu[1]) << 8U) | static_cast<std::uint16_t>(pdu[2]));
        const std::uint16_t cnt = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(pdu[3]) << 8U) | static_cast<std::uint16_t>(pdu[4]));
        const std::uint8_t byte_cnt = pdu[5];
        if (cnt == 0U || cnt > 1968U || byte_cnt != (cnt + 7U) / 8U ||
            pdu.size() != 6U + static_cast<std::size_t>(byte_cnt)) {
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcIllegalDataValue);
        }
        std::vector<std::uint8_t> bits(cnt, 0U);
        for (std::uint16_t i = 0; i < cnt; ++i) {
          bits[i] = ((pdu[6U + (i / 8U)] >> (i % 8U)) & 0x01U) != 0U ? 1U : 0U;
        }
        if (!upstream->WriteMultipleCoils(req.unit_id, addr, bits, err)) {
          upstream_errors.fetch_add(1U);
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcGatewayTargetFailed);
        }
        writes_completed.fetch_add(1U);
        const std::vector<std::uint8_t> out_pdu(pdu.begin(), pdu.begin() + 5);
        return BuildMbapResponse(req.tid, req.unit_id, out_pdu);
      }

      case 0x10U: {
        if (pdu.size() < 8U) {
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcIllegalDataValue);
        }
        const std::uint16_t addr = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(pdu[1]) << 8U) | static_cast<std::uint16_t>(pdu[2]));
        const std::uint16_t cnt = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(pdu[3]) << 8U) | static_cast<std::uint16_t>(pdu[4]));
        const std::uint8_t byte_cnt = pdu[5];
        if (cnt == 0U || cnt > 123U || byte_cnt != cnt * 2U ||
            pdu.size() != 6U + static_cast<std::size_t>(byte_cnt)) {
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcIllegalDataValue);
        }
        std::vector<std::uint16_t> vals(cnt, 0U);
        for (std::uint16_t i = 0; i < cnt; ++i) {
          const std::size_t base = 6U + static_cast<std::size_t>(i) * 2U;
          vals[i] = static_cast<std::uint16_t>((static_cast<std::uint16_t>(pdu[base]) << 8U) |
                                               static_cast<std::uint16_t>(pdu[base + 1U]));
        }
        if (!upstream->WriteMultipleRegisters(req.unit_id, addr, vals, err)) {
          upstream_errors.fetch_add(1U);
          return BuildMbapException(req.tid, req.unit_id, req.fc, kExcGatewayTargetFailed);
        }
        writes_completed.fetch_add(1U);
        const std::vector<std::uint8_t> out_pdu(pdu.begin(), pdu.begin() + 5);
        return BuildMbapResponse(req.tid, req.unit_id, out_pdu);
      }

      default:
        return BuildMbapException(req.tid, req.unit_id, req.fc, kExcIllegalFunction);
    }
  }
};

MbusdServer::MbusdServer(MbusdConfig config,
                         std::unique_ptr<IModbusClient> upstream,
                         std::shared_ptr<SimModbusBus> sim_bus)
    : impl_(std::make_unique<Impl>(std::move(config), std::move(upstream), std::move(sim_bus))) {}

MbusdServer::~MbusdServer() {
  Stop();
}

bool MbusdServer::Start(std::string& error_out) {
  return impl_->Start(error_out);
}

void MbusdServer::Stop() {
  if (impl_) {
    impl_->Stop();
  }
}

bool MbusdServer::IsRunning() const noexcept {
  return impl_ && impl_->running.load();
}

std::uint16_t MbusdServer::bound_port() const noexcept {
  return impl_ ? impl_->bound_port.load() : 0U;
}

MbusdStats MbusdServer::GetStats() const noexcept {
  MbusdStats st{};
  if (impl_) {
    st.reads_completed = impl_->reads_completed.load();
    st.writes_completed = impl_->writes_completed.load();
    st.writes_preempted_reads = impl_->writes_preempted_reads.load();
    st.upstream_errors = impl_->upstream_errors.load();
    st.client_disconnects = impl_->client_disconnects.load();
  }
  return st;
}

}  // namespace muon::hal
