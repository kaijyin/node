#include "block_ring_protocol.h"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>

namespace {

void copy_from_ring(
    const hl_block_ring_header& header,
    const std::byte* data,
    std::uint64_t position,
    void* output,
    std::uint64_t size) {
    const std::uint64_t offset = position % header.capacity_bytes;
    const std::uint64_t first = std::min(size, header.capacity_bytes - offset);
    std::memcpy(output, data + offset, static_cast<std::size_t>(first));
    if (first != size) {
        std::memcpy(
            static_cast<std::byte*>(output) + first,
            data,
            static_cast<std::size_t>(size - first));
    }
}

}  // namespace

int main() {
    const char* ring_path = std::getenv("HL_BLOCK_RING_PATH");
    if (ring_path == nullptr) return 1;
    const auto root = std::filesystem::temp_directory_path() /
        ("hl-hook-cpp-" + std::to_string(::getpid()));
    const auto directory = root / "node_fills_by_block";
    const auto output = directory / "events";
    std::filesystem::create_directories(directory);
    {
        std::ofstream stream{output, std::ios::binary | std::ios::trunc};
        stream << "cplusplus\n";
        stream.flush();
        if (!stream) return 1;
    }

    const int descriptor = ::open(ring_path, O_RDONLY | O_CLOEXEC);
    if (descriptor < 0) return 1;
    struct stat status {};
    if (::fstat(descriptor, &status) != 0) return 1;
    void* mapping = ::mmap(
        nullptr, static_cast<std::size_t>(status.st_size), PROT_READ, MAP_SHARED,
        descriptor, 0);
    if (mapping == MAP_FAILED) return 1;
    const auto* header = static_cast<const hl_block_ring_header*>(mapping);
    const auto* data = static_cast<const std::byte*>(mapping) + HL_BLOCK_RING_HEADER_BYTES;
    std::string observed;
    for (std::uint64_t position = 0; position < header->write_position;) {
        hl_block_record_header record{};
        copy_from_ring(*header, data, position, &record, sizeof(record));
        if (record.magic != HL_BLOCK_RECORD_MAGIC ||
            record.source != HL_BLOCK_SOURCE_FILLS) {
            return 1;
        }
        std::string payload(record.payload_bytes, '\0');
        copy_from_ring(
            *header, data, position + sizeof(record), payload.data(), payload.size());
        observed += payload;
        position += record.record_bytes;
    }
    const bool valid = header->published_records != 0 && observed == "cplusplus\n";
    ::munmap(mapping, static_cast<std::size_t>(status.st_size));
    ::close(descriptor);
    std::filesystem::remove_all(root);
    return valid ? 0 : 1;
}
