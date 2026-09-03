#pragma once

// C-compatible wire layout shared by the hl-node LD_PRELOAD mirror and the
// order-book consumer.  Atomic access is deliberately performed with the
// __atomic builtins so the same layout can be used from C and C++ processes.

#include <stdint.h>

#define HL_BLOCK_RING_MAGIC UINT64_C(0x484c424c4f434b52) /* "HLBLOCKR" */
#define HL_BLOCK_RING_VERSION UINT32_C(1)
#define HL_BLOCK_RING_HEADER_BYTES UINT32_C(4096)
#define HL_BLOCK_RECORD_MAGIC UINT32_C(0x484c4252) /* "HLBR" */
#define HL_BLOCK_RECORD_VERSION UINT16_C(1)
#define HL_BLOCK_RING_ALIGNMENT UINT32_C(8)
#define HL_BLOCK_RECORD_FLAG_CHECKSUM UINT8_C(1)

enum hl_block_source {
    HL_BLOCK_SOURCE_FILLS = 1,
    HL_BLOCK_SOURCE_ORDER_STATUSES = 2,
    HL_BLOCK_SOURCE_ORDER_DIFFS = 3,
    HL_BLOCK_SOURCE_TWAP_STATUSES = 4,
    HL_BLOCK_SOURCE_FAST_TIMES = 5,
};

struct hl_block_ring_header {
    uint64_t magic;
    uint32_t version;
    uint32_t header_bytes;
    uint64_t capacity_bytes;
    uint64_t generation;

    // Monotonic byte positions.  The physical offset is position % capacity.
    uint64_t write_position;
    uint64_t read_position;
    uint64_t next_sequence;

    uint64_t published_records;
    uint64_t published_bytes;
    uint64_t dropped_records;
    uint64_t dropped_bytes;

    // Incremented after each committed record and used as a shared futex word.
    uint32_t notify_word;
    uint32_t producer_pid;
    uint64_t producer_started_realtime_ns;
    uint64_t reserved[8];
};

struct hl_block_record_header {
    uint32_t magic;
    uint16_t version;
    uint8_t source;
    uint8_t flags;
    uint32_t payload_bytes;
    uint32_t record_bytes;
    uint64_t sequence;
    uint64_t published_realtime_ns;
    uint32_t payload_checksum;
    uint32_t reserved;
};

static inline uint64_t hl_block_ring_align(uint64_t value) {
#ifdef __cplusplus
    const uint64_t alignment = static_cast<uint64_t>(HL_BLOCK_RING_ALIGNMENT);
#else
    const uint64_t alignment = (uint64_t)HL_BLOCK_RING_ALIGNMENT;
#endif
    return (value + alignment - 1U) & ~(alignment - 1U);
}

static inline uint32_t hl_block_ring_checksum(const void* data, uint64_t size) {
#ifdef __cplusplus
    const uint8_t* bytes = static_cast<const uint8_t*>(data);
#else
    const uint8_t* bytes = (const uint8_t*)data;
#endif
    uint32_t hash = UINT32_C(2166136261);
    for (uint64_t index = 0; index < size; ++index) {
        hash ^= bytes[index];
        hash *= UINT32_C(16777619);
    }
    return hash;
}
