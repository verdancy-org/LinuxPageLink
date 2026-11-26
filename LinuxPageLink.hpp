#pragma once

// clang-format off
/* === MODULE MANIFEST V2 ===
module_description: Linux 侧双向共享页链路：一次映射共享页与 cmdqu，同时承载遥测发布与指令发送
depends: []
=== END MANIFEST === */
// clang-format on

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>

#include "latest_snapshot.hpp"
#include "libxr.hpp"
#include "linux_cmdqu.hpp"
#include "linux_mapping.hpp"
#include "shared_page_impl.hpp"

/// @brief One telemetry slot, moved out of the page.
struct PageTelemetryFrame
{
  std::uint32_t head;        ///< Publication index of this slot (1-based, monotonic).
  std::uint32_t gap;         ///< Slots overwritten before it (only first frame of a range).
  std::uint16_t slot_bytes;  ///< Valid bytes in `slot`.
  std::uint16_t reserved{};
  std::uint8_t slot[64];     ///< Opaque slot bytes.
};

/// @brief Bidirectional shared-page link on Linux, symmetric to `PageLink` on the little core.
///
/// Opens the UIO shared page and `/dev/cvi-rtos-cmdqu` once, then runs:
/// - RX (`rx_enabled`): waits for `WAIT_EVENT` and moves new telemetry ring slots to a topic.
/// - TX (`tx_enabled`): subscribes to a command topic, keeps the latest snapshot lock-free,
///   writes the command region via `ReferenceCore`, and rings `RTOS_CMDQU_SEND`.
class LinuxPageLink final
{
 public:
  struct Config
  {
    const char* uio_name{"rtos-pages"};
    const char* map_name{"shared"};
    /// Expected page tag; zero disables the check.
    std::uint32_t expect_tag{0u};
    const char* cmdqu_device{"/dev/cvi-rtos-cmdqu"};
    bool tx_enabled{true};
    bool rx_enabled{true};
  };

  struct TopicConfig
  {
    const char* name;
    const char* domain = "libxr_def_domain";
  };

  explicit LinuxPageLink(
      const Config& config,
      TopicConfig command = {"shared_command", "guidance_vision"},
      TopicConfig telemetry = {"guidance_telemetry", "libxr_def_domain"})
      : config_(config),
        telemetry_domain_(LibXR::Topic::Domain(telemetry.domain)),
        telemetry_topic_(
            config_.rx_enabled
                ? LibXR::Topic::FindOrCreate<PageTelemetryFrame>(telemetry.name,
                                                                 &telemetry_domain_)
                : nullptr),
        mailbox_(config_.cmdqu_device)
  {
    if (OpenPage() != LibXR::PageOpenStatus::OK || !mailbox_.Ready())
    {
      if (!mailbox_.Ready())
      {
        XR_LOG_ERROR("[linux-page-link] cannot open %s\n", config_.cmdqu_device);
      }
      libxr_fatal_error(__FILE__, __LINE__, false);
    }

    if (config_.tx_enabled)
    {
      SetupCommandTx(command);
      tx_thread_.Create(this, TxThread, "page_cmd_tx", 8192,
                        LibXR::Thread::Priority::MEDIUM);
    }

    if (config_.rx_enabled)
    {
      rx_thread_.Create(this, RxThread, "page_telemetry", 4096,
                        LibXR::Thread::Priority::LOW);
    }
  }

  LinuxPageLink(const LinuxPageLink&) = delete;
  LinuxPageLink& operator=(const LinuxPageLink&) = delete;

  void OnMonitor()
  {
    XR_LOG_INFO(
        "[linux-page-link] rx(samples=%llu dropped=%llu busy=%llu) "
        "tx(sent=%u failed=%u queued=%u)\n",
        static_cast<unsigned long long>(published_.load()),
        static_cast<unsigned long long>(dropped_.load()),
        static_cast<unsigned long long>(busy_.load()), sent_.load(), failed_.load(),
        queued_.load());
  }

 private:
  static constexpr std::size_t MAX_PAYLOAD_BYTES = 64u;

  struct SnapshotSlot
  {
    std::array<std::uint8_t, MAX_PAYLOAD_BYTES> bytes{};
  };

  [[nodiscard]] LibXR::PageOpenStatus OpenPage()
  {
    const long os_page = ::sysconf(_SC_PAGESIZE);
    mapping_ = LibXR::UIOMapping::OpenNamed(
        config_.uio_name, config_.map_name, 1u,
        os_page > 0 ? static_cast<std::size_t>(os_page) : 0u);
    if (!mapping_)
    {
      XR_LOG_ERROR("[linux-page-link] %s: %s (map \"%s\")\n", config_.uio_name,
                   LibXR::OpenName(LibXR::PageOpenStatus::NO_MAPPING), config_.map_name);
      return LibXR::PageOpenStatus::NO_MAPPING;
    }
    const auto* header = reinterpret_cast<const LibXR::PageHeader*>(mapping_.Data());
    const LibXR::PageOpenStatus opened =
        LibXR::CheckPageHeader(*header, mapping_.Size(), config_.expect_tag, &layout_);
    if (opened != LibXR::PageOpenStatus::OK)
    {
      XR_LOG_ERROR("[linux-page-link] %s: %s (map \"%s\")\n", config_.uio_name,
                   LibXR::OpenName(opened), config_.map_name);
      return opened;
    }

    if (config_.rx_enabled)
    {
      if (layout_.sample_size > sizeof(PageTelemetryFrame::slot))
      {
        XR_LOG_ERROR("[linux-page-link] %s: slot of %u B does not fit the frame\n",
                     mapping_.DevicePath(), layout_.sample_size);
        return LibXR::PageOpenStatus::SIZE_MISMATCH;
      }

      const std::uint64_t ring_end =
          static_cast<std::uint64_t>(LibXR::telemetry_offset()) +
          static_cast<std::uint64_t>(layout_.sample_size) * layout_.slot_count +
          2u * sizeof(std::uint32_t);
      if (layout_.slot_count == 0u || ring_end > layout_.page_size)
      {
        XR_LOG_ERROR(
            "[linux-page-link] %s: ring does not fit the page (%u slots of %u B, page "
            "%u)\n",
            mapping_.DevicePath(), layout_.slot_count, layout_.sample_size,
            layout_.page_size);
        return LibXR::PageOpenStatus::SIZE_MISMATCH;
      }

      capacity_ = layout_.slot_count;
      slots_.reset(
          new (std::nothrow)
              std::uint8_t[static_cast<std::size_t>(capacity_) * layout_.sample_size]);
      if (!slots_)
      {
        XR_LOG_ERROR("[linux-page-link] %s: cannot reserve %u slots of %u B\n",
                     mapping_.DevicePath(), capacity_, layout_.sample_size);
        return LibXR::PageOpenStatus::SIZE_MISMATCH;
      }

      telemetry_core_ = LibXR::TelemetryCore<LibXR::NoCoherence>(
          mapping_.Data(), layout_, LibXR::NoCoherence{});
    }

    if (config_.tx_enabled)
    {
      payload_bytes_ = layout_.payload_size;
      region_offset_ = layout_.region_offset;
      if (payload_bytes_ > MAX_PAYLOAD_BYTES ||
          static_cast<std::size_t>(region_offset_) + payload_bytes_ +
                  2u * sizeof(std::uint32_t) >
              mapping_.Size())
      {
        XR_LOG_ERROR(
            "[linux-page-link] page geometry is not usable: region %u payload %u\n",
            region_offset_, payload_bytes_);
        return LibXR::PageOpenStatus::SIZE_MISMATCH;
      }

      command_region_ = LibXR::ReferenceCore<LibXR::NoCoherence>(
          mapping_.Data(), layout_, LibXR::NoCoherence{});
    }

    return LibXR::PageOpenStatus::OK;
  }

  void SetupCommandTx(const TopicConfig& command)
  {
    LibXR::Topic::Domain domain(command.domain);
    LibXR::Topic::TopicHandle handle = LibXR::Topic::Find(command.name, &domain);
    if (handle == nullptr)
    {
      XR_LOG_ERROR("[linux-page-link] topic not found: %s/%s\n", command.domain,
                   command.name);
      libxr_fatal_error(__FILE__, __LINE__, false);
    }
    if (LibXR::Topic(handle).PayloadSize() != payload_bytes_)
    {
      XR_LOG_ERROR(
          "[linux-page-link] %s payload is %zu bytes, the page region is %u\n",
          command.name, LibXR::Topic(handle).PayloadSize(), payload_bytes_);
      libxr_fatal_error(__FILE__, __LINE__, false);
    }

    void (*forward)(bool, LinuxPageLink*, const LibXR::Topic::RawMessageView&) =
        [](bool /*in_isr*/, LinuxPageLink* self,
           const LibXR::Topic::RawMessageView& message)
    {
      ASSERT(message.payload.size_ == self->payload_bytes_);
      self->Send(message.payload.addr_);
    };
    command_callback_ = LibXR::Topic::Callback::Create(forward, this);
    LibXR::Topic(handle).RegisterCallback(command_callback_);

    XR_LOG_INFO("[linux-page-link] page %s region %u payload %u bytes, topic %s\n",
                mapping_.DevicePath(), region_offset_, payload_bytes_, command.name);
  }

  void Send(const void* payload)
  {
    SnapshotSlot next{};
    std::memcpy(next.bytes.data(), payload, payload_bytes_);
    snapshot_.Store(next);
    ++queued_;
    tx_semaphore_.Post();
  }

  static void TxThread(LinuxPageLink* self)
  {
    SnapshotSlot tx_slot{};
    for (;;)
    {
      if (self->tx_semaphore_.Wait(UINT32_MAX) != LibXR::ErrorCode::OK)
      {
        continue;
      }
      if (!self->snapshot_.LoadLatest(tx_slot))
      {
        continue;
      }
      (void)self->SendBlocking(tx_slot.bytes.data());
    }
  }

  [[nodiscard]] LibXR::ErrorCode SendBlocking(const void* payload)
  {
    const std::uint32_t seq_out = command_region_.Write(payload);
    if (seq_out == 0u)
    {
      ++failed_;
      return LibXR::ErrorCode::BUSY;
    }

    mailbox_.View().Signal();
    ++sent_;
    return LibXR::ErrorCode::OK;
  }

  void PublishRange()
  {
    const std::uint32_t observed = telemetry_core_.Head();
    if (observed < last_head_)
    {
      XR_LOG_INFO("[linux-page-link] head rewound %u -> %u; starting a new epoch\n",
                  static_cast<unsigned>(last_head_), static_cast<unsigned>(observed));
      last_head_ = observed == 0u ? 0u : observed - 1u;
    }

    LibXR::SinceResult range{};
    const LibXR::ErrorCode moved =
        telemetry_core_.Since(last_head_, slots_.get(), capacity_, &range);
    if (moved == LibXR::ErrorCode::EMPTY)
    {
      last_head_ = range.next;
      dropped_ += range.dropped;
      return;
    }

    if (moved != LibXR::ErrorCode::OK)
    {
      ++busy_;
      return;
    }

    PublishSlots(range);
  }

  void PublishSlots(const LibXR::SinceResult& range)
  {
    const std::uint32_t stride = layout_.sample_size;
    const std::uint32_t first = range.next - range.written + 1u;
    for (std::uint32_t index = 0; index < range.written; ++index)
    {
      PageTelemetryFrame frame{};
      frame.head = first + index;
      frame.gap = index == 0u ? range.dropped : 0u;
      frame.slot_bytes = static_cast<std::uint16_t>(stride);
      std::memcpy(frame.slot, slots_.get() + static_cast<std::size_t>(index) * stride,
                  stride);
      LibXR::Topic(telemetry_topic_).Publish(frame);
    }
    published_ += range.written;
    dropped_ += range.dropped;
    last_head_ = range.next;
  }

  static void RxThread(LinuxPageLink* self)
  {
    const std::uint32_t head = self->telemetry_core_.Head();
    self->last_head_ = head == 0u ? 0u : head - 1u;
    self->PublishRange();

    for (;;)
    {
      const LibXR::ErrorCode waited = self->mailbox_.View().Wait(0xFFFFFFFFu);
      if (waited == LibXR::ErrorCode::TIMEOUT)
      {
        continue;
      }
      if (waited != LibXR::ErrorCode::OK)
      {
        XR_LOG_ERROR("[linux-page-link] wait event failed: %d\n",
                     static_cast<int>(waited));
        return;
      }
      self->PublishRange();
    }
  }

  Config config_;
  LibXR::Topic::Domain telemetry_domain_;
  LibXR::Topic telemetry_topic_{};
  LibXR::UIOMapping mapping_{};
  LibXR::PageLayout layout_{};
  LibXR::CmdquMailbox mailbox_;

  // RX state
  LibXR::TelemetryCore<LibXR::NoCoherence> telemetry_core_;
  std::uint32_t last_head_{};
  std::unique_ptr<std::uint8_t[]> slots_{};
  std::uint32_t capacity_{};
  std::atomic<std::uint64_t> published_{0u};
  std::atomic<std::uint64_t> dropped_{0u};
  std::atomic<std::uint64_t> busy_{0u};
  LibXR::Thread rx_thread_{};

  // TX state
  std::uint32_t region_offset_{0u};
  std::uint32_t payload_bytes_{0u};
  LibXR::ReferenceCore<LibXR::NoCoherence> command_region_;
  std::atomic<std::uint32_t> sent_{0u};
  std::atomic<std::uint32_t> failed_{0u};
  std::atomic<std::uint32_t> queued_{0u};
  LibXR::LatestSnapshot<SnapshotSlot> snapshot_{SnapshotSlot{}};
  LibXR::Semaphore tx_semaphore_;
  LibXR::Thread tx_thread_{};
  LibXR::Topic::Callback command_callback_{};
};
