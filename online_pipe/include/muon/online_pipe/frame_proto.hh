#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "muon/edm/batch_frame.hh"
#include "muon/edm/column_schema.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/telemetry.pb.h"

namespace muon::online_pipe {

/// Slab protocol constants shared with muon::daq publishers (daq:slab_protocol.hh).
inline constexpr std::uint32_t kSlabFlagNone = 0U;
inline constexpr std::uint32_t kSlabFlagRunStart = 1U << 0U;
inline constexpr std::uint32_t kSlabFlagEndOfStream = 1U << 1U;
inline constexpr std::uint32_t kSlabFlagSync = 1U << 2U;

/// Canonical StateBus topics published by muon-piped.
inline constexpr const char* kTopicPipelineMetrics = "state/pipeline/metrics";
inline constexpr const char* kTopicPipelineTracks = "state/pipeline/tracks";
inline constexpr const char* kTopicPipelineTracksTight = "state/pipeline/tracks/tight";
inline constexpr const char* kTopicPipelineTracksMva = "state/pipeline/tracks/mva";
inline constexpr const char* kTopicPipelineTapPrefix = "tap/pipeline/";

/// Populates a protobuf Timestamp from host clocks with explicit sync state.
void FillHostTimestamp(muon::v1::Timestamp& out) noexcept;

/// Converts a BatchFrame + BatchSchema into a structured PipelineTapSample protobuf.
/// Respects max_rows_per_collection (0 = unlimited up to max_sample_bytes budget) and
/// optional collections_filter without clobbering columns of the same EDM type.
void PopulateTapSampleFromFrame(const muon::edm::BatchFrame& frame,
                                const muon::edm::BatchSchema& schema,
                                std::string_view stage_id,
                                std::string_view run_id,
                                std::uint64_t seq_id,
                                muon::v1::PipelineTapSample& out,
                                std::size_t max_rows_per_collection = 64U,
                                const std::vector<std::string>& collections_filter = {},
                                std::size_t max_sample_bytes = 0U);

/// Projects a populated `PipelineTapSample` into a single working-point category (`"tight"` for
/// Tier-1 `analytic_baseline`, `"mva"` for Tier-2 `gbdt_phys`) without re-scanning EDM columns.
void FilterTapSampleTracksByWorkingPoint(const muon::v1::PipelineTapSample& src,
                                         bool tier2_mva_category,
                                         muon::v1::PipelineTapSample& out);

}  // namespace muon::online_pipe
