#define _GNU_SOURCE

#include "block_ring_protocol.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

static int failures;

#define CHECK(condition)                                                               \
    do {                                                                               \
        if (!(condition)) {                                                            \
            fprintf(stderr, "%s:%d: check failed: %s\n", __FILE__, __LINE__, #condition); \
            ++failures;                                                                \
        }                                                                              \
    } while (false)

static void copy_from_ring(
    const struct hl_block_ring_header* header,
    const unsigned char* data,
    uint64_t position,
    void* output,
    uint64_t size) {
    const uint64_t offset = position % header->capacity_bytes;
    const uint64_t first = size < header->capacity_bytes - offset
        ? size
        : header->capacity_bytes - offset;
    memcpy(output, data + offset, (size_t)first);
    if (first != size) {
        memcpy((unsigned char*)output + first, data, (size_t)(size - first));
    }
}

int main(void) {
    const char* ring_path = getenv("HL_BLOCK_RING_PATH");
    CHECK(ring_path != NULL);
    if (ring_path == NULL) return 1;

    char root[] = "/tmp/hl-hook-test-XXXXXX";
    CHECK(mkdtemp(root) != NULL);
    char fills_dir[PATH_MAX];
    char diffs_dir[PATH_MAX];
    char times_dir[PATH_MAX];
    char statuses_dir[PATH_MAX];
    char twap_dir[PATH_MAX];
    char fills_path[PATH_MAX + 16];
    char diffs_path[PATH_MAX + 16];
    char times_path[PATH_MAX + 16];
    char statuses_path[PATH_MAX + 16];
    char twap_path[PATH_MAX + 16];
    (void)snprintf(fills_dir, sizeof(fills_dir), "%s/node_fills_by_block", root);
    (void)snprintf(diffs_dir, sizeof(diffs_dir), "%s/node_raw_book_diffs_by_block", root);
    (void)snprintf(times_dir, sizeof(times_dir), "%s/node_fast_block_times", root);
    (void)snprintf(statuses_dir, sizeof(statuses_dir), "%s/node_order_statuses_by_block", root);
    (void)snprintf(twap_dir, sizeof(twap_dir), "%s/node_twap_statuses_by_block", root);
    CHECK(mkdir(fills_dir, 0700) == 0);
    CHECK(mkdir(diffs_dir, 0700) == 0);
    CHECK(mkdir(times_dir, 0700) == 0);
    CHECK(mkdir(statuses_dir, 0700) == 0);
    CHECK(mkdir(twap_dir, 0700) == 0);
    (void)snprintf(fills_path, sizeof(fills_path), "%s/events", fills_dir);
    (void)snprintf(diffs_path, sizeof(diffs_path), "%s/events", diffs_dir);
    (void)snprintf(times_path, sizeof(times_path), "%s/events", times_dir);
    (void)snprintf(statuses_path, sizeof(statuses_path), "%s/events", statuses_dir);
    (void)snprintf(twap_path, sizeof(twap_path), "%s/events", twap_dir);

    int descriptor = open(fills_path, O_CREAT | O_WRONLY | O_TRUNC, 0600);
    CHECK(descriptor >= 0);
    CHECK(write(descriptor, "fill\n", 5) == 5);
    CHECK(close(descriptor) == 0);

    descriptor = open64(diffs_path, O_CREAT | O_WRONLY | O_TRUNC, 0600);
    CHECK(descriptor >= 0);
    const struct iovec vectors[] = {
        {.iov_base = (void*)"diff", .iov_len = 4},
        {.iov_base = (void*)"\n", .iov_len = 1},
    };
    CHECK(writev(descriptor, vectors, 2) == 5);
    CHECK(close(descriptor) == 0);

    descriptor = open(times_path, O_CREAT | O_WRONLY | O_TRUNC, 0600);
    CHECK(descriptor >= 0);
    CHECK(pwrite(descriptor, "time\n", 5, 0) == 5);
    CHECK(close(descriptor) == 0);

    const int statuses_directory = open(statuses_dir, O_RDONLY | O_DIRECTORY);
    CHECK(statuses_directory >= 0);
    descriptor = openat(
        statuses_directory, "events", O_CREAT | O_WRONLY | O_TRUNC, 0600);
    CHECK(descriptor >= 0);
    CHECK(write(descriptor, "status\n", 7) == 7);
    CHECK(close(descriptor) == 0);
    CHECK(close(statuses_directory) == 0);

    const int twap_directory = open(twap_dir, O_RDONLY | O_DIRECTORY);
    CHECK(twap_directory >= 0);
    descriptor = openat64(
        twap_directory, "events", O_CREAT | O_WRONLY | O_TRUNC, 0600);
    CHECK(descriptor >= 0);
    CHECK(write(descriptor, "twap\n", 5) == 5);
    CHECK(close(descriptor) == 0);
    CHECK(close(twap_directory) == 0);

    FILE* stream = fopen(fills_path, "ab");
    CHECK(stream != NULL);
    if (stream != NULL) {
        CHECK(setvbuf(stream, NULL, _IONBF, 0) == 0);
        CHECK(fwrite("stdio\n", 1, 6, stream) == 6);
        CHECK(fclose(stream) == 0);
    }

    const int ring_descriptor = open(ring_path, O_RDONLY);
    CHECK(ring_descriptor >= 0);
    struct stat status;
    CHECK(fstat(ring_descriptor, &status) == 0);
    void* mapping = mmap(
        NULL, (size_t)status.st_size, PROT_READ, MAP_SHARED, ring_descriptor, 0);
    CHECK(mapping != MAP_FAILED);
    if (mapping != MAP_FAILED) {
        const struct hl_block_ring_header* header =
            (const struct hl_block_ring_header*)mapping;
        const unsigned char* data =
            (const unsigned char*)mapping + HL_BLOCK_RING_HEADER_BYTES;
        CHECK(header->magic == HL_BLOCK_RING_MAGIC);
        CHECK(header->published_records == 7);
        CHECK(header->dropped_records == 0);
        const unsigned char expected_sources[] = {
            HL_BLOCK_SOURCE_FILLS,
            HL_BLOCK_SOURCE_ORDER_DIFFS,
            HL_BLOCK_SOURCE_ORDER_DIFFS,
            HL_BLOCK_SOURCE_FAST_TIMES,
            HL_BLOCK_SOURCE_ORDER_STATUSES,
            HL_BLOCK_SOURCE_TWAP_STATUSES,
            HL_BLOCK_SOURCE_FILLS,
        };
        const char* expected_payloads[] = {
            "fill\n", "diff", "\n", "time\n", "status\n", "twap\n", "stdio\n"};
        uint64_t position = 0;
        for (size_t index = 0; index < 7; ++index) {
            struct hl_block_record_header record;
            copy_from_ring(header, data, position, &record, sizeof(record));
            CHECK(record.magic == HL_BLOCK_RECORD_MAGIC);
            CHECK(record.sequence == index);
            CHECK(record.source == expected_sources[index]);
            char payload[16] = {0};
            CHECK(record.payload_bytes < sizeof(payload));
            copy_from_ring(
                header,
                data,
                position + sizeof(record),
                payload,
                record.payload_bytes);
            CHECK(strlen(expected_payloads[index]) == record.payload_bytes);
            CHECK(memcmp(payload, expected_payloads[index], record.payload_bytes) == 0);
            if ((record.flags & HL_BLOCK_RECORD_FLAG_CHECKSUM) != 0) {
                CHECK(hl_block_ring_checksum(payload, record.payload_bytes) ==
                      record.payload_checksum);
            } else {
                CHECK(record.payload_checksum == 0);
            }
            position += record.record_bytes;
        }
        CHECK(position == header->write_position);
        CHECK(munmap(mapping, (size_t)status.st_size) == 0);
    }
    CHECK(close(ring_descriptor) == 0);

    (void)unlink(fills_path);
    (void)unlink(diffs_path);
    (void)unlink(times_path);
    (void)unlink(statuses_path);
    (void)unlink(twap_path);
    (void)rmdir(fills_dir);
    (void)rmdir(diffs_dir);
    (void)rmdir(times_dir);
    (void)rmdir(statuses_dir);
    (void)rmdir(twap_dir);
    (void)rmdir(root);
    return failures == 0 ? 0 : 1;
}
