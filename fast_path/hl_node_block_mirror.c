#define _GNU_SOURCE

#include "block_ring_protocol.h"

#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

// This library is intentionally fail-open: the original filesystem syscall is
// always authoritative.  Any mirror initialization, capacity, or corruption
// problem merely disables/drops the fast copy and never blocks hl-node.

enum {
    kMaxTrackedFd = 65536,
    kDefaultCapacityBytes = 32 * 1024 * 1024,
    kMinimumCapacityBytes = 1024 * 1024,
    kMaximumCapacityBytes = 1024 * 1024 * 1024,
};

static ssize_t (*real_write_fn)(int, const void*, size_t);
static ssize_t (*real_writev_fn)(int, const struct iovec*, int);
static ssize_t (*real_pwrite_fn)(int, const void*, size_t, off_t);
static int (*real_open_fn)(const char*, int, ...);
static int (*real_open64_fn)(const char*, int, ...);
static int (*real_openat_fn)(int, const char*, int, ...);
static int (*real_openat64_fn)(int, const char*, int, ...);
static FILE* (*real_fopen_fn)(const char*, const char*);
static FILE* (*real_fopen64_fn)(const char*, const char*);
static int (*real_fclose_fn)(FILE*);
static size_t (*real_fwrite_fn)(const void*, size_t, size_t, FILE*);
static int (*real_close_fn)(int);
static int (*real_dup_fn)(int);
static int (*real_dup2_fn)(int, int);
static int (*real_dup3_fn)(int, int, int);

static _Atomic unsigned char tracked_sources[kMaxTrackedFd];
static pthread_mutex_t publish_mutex = PTHREAD_MUTEX_INITIALIZER;
static struct hl_block_ring_header* ring_header;
static unsigned char* ring_data;
static size_t ring_mapping_bytes;
static int ring_fd = -1;
static _Atomic bool ring_enabled;
static bool checksum_enabled;
static _Thread_local bool stdio_write_in_progress;

static uint64_t realtime_ns(void) {
    struct timespec value;
    if (clock_gettime(CLOCK_REALTIME, &value) != 0) return 0;
    return (uint64_t)value.tv_sec * UINT64_C(1000000000) + (uint64_t)value.tv_nsec;
}

static uint64_t parse_capacity(void) {
    const char* text = getenv("HL_BLOCK_RING_CAPACITY_BYTES");
    if (text == NULL || *text == '\0') return kDefaultCapacityBytes;
    char* end = NULL;
    errno = 0;
    const unsigned long long parsed = strtoull(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' ||
        parsed < kMinimumCapacityBytes || parsed > kMaximumCapacityBytes) {
        return kDefaultCapacityBytes;
    }
    return (uint64_t)parsed;
}

static mode_t parse_permissions(void) {
    const char* text = getenv("HL_BLOCK_RING_PERMISSIONS");
    if (text == NULL || *text == '\0') return 0660;
    char* end = NULL;
    errno = 0;
    const unsigned long parsed = strtoul(text, &end, 8);
    if (errno != 0 || end == text || *end != '\0' || parsed > 0777UL) return 0660;
    return (mode_t)parsed;
}

static bool process_is_enabled(void) {
    const char* required = getenv("HL_BLOCK_RING_PROCESS");
    if (required == NULL || *required == '\0' || strcmp(required, "*") == 0) return true;
    char executable[PATH_MAX];
    const ssize_t size = (ssize_t)syscall(
        SYS_readlink, "/proc/self/exe", executable, sizeof(executable) - 1U);
    if (size <= 0) return false;
    executable[size] = '\0';
    const char* basename = strrchr(executable, '/');
    basename = basename == NULL ? executable : basename + 1;
    return strcmp(basename, required) == 0;
}

static unsigned char classify_path(const char* path) {
    if (path == NULL) return 0;
    if (strstr(path, "node_fills_by_block") != NULL) {
        return HL_BLOCK_SOURCE_FILLS;
    }
    if (strstr(path, "node_order_statuses_by_block") != NULL) {
        return HL_BLOCK_SOURCE_ORDER_STATUSES;
    }
    if (strstr(path, "node_raw_book_diffs_by_block") != NULL) {
        return HL_BLOCK_SOURCE_ORDER_DIFFS;
    }
    if (strstr(path, "node_twap_statuses_by_block") != NULL) {
        return HL_BLOCK_SOURCE_TWAP_STATUSES;
    }
    if (strstr(path, "node_fast_block_times") != NULL) {
        return HL_BLOCK_SOURCE_FAST_TIMES;
    }
    return 0;
}

static void remember_fd(int fd, const char* path) {
    if (fd >= 0 && fd < kMaxTrackedFd) {
        atomic_store_explicit(
            &tracked_sources[fd], classify_path(path), memory_order_release);
    }
}

static void remember_fd_at(int fd, int directory_fd, const char* path) {
    if (fd < 0 || fd >= kMaxTrackedFd) return;
    unsigned char source = classify_path(path);
    if (source == 0 && directory_fd != AT_FDCWD) {
        char descriptor_path[64];
        char directory_path[PATH_MAX];
        const int size = snprintf(
            descriptor_path, sizeof(descriptor_path), "/proc/self/fd/%d", directory_fd);
        if (size > 0 && (size_t)size < sizeof(descriptor_path)) {
            const ssize_t resolved = (ssize_t)syscall(
                SYS_readlink, descriptor_path, directory_path, sizeof(directory_path) - 1U);
            if (resolved > 0) {
                directory_path[resolved] = '\0';
                source = classify_path(directory_path);
            }
        }
    }
    atomic_store_explicit(&tracked_sources[fd], source, memory_order_release);
}

static void copy_to_ring(uint64_t position, const void* source, uint64_t size) {
    const uint64_t capacity = ring_header->capacity_bytes;
    const uint64_t offset = position % capacity;
    const uint64_t first = size < capacity - offset ? size : capacity - offset;
    memcpy(ring_data + offset, source, (size_t)first);
    if (first != size) {
        memcpy(ring_data, (const unsigned char*)source + first, (size_t)(size - first));
    }
}

static void publish_bytes(unsigned char source, const void* payload, size_t payload_size) {
    if (source == 0 || payload == NULL || payload_size == 0 ||
        !atomic_load_explicit(&ring_enabled, memory_order_acquire)) {
        return;
    }

    if (pthread_mutex_trylock(&publish_mutex) != 0) {
        // Never make a node writer wait behind another mirror copy. A skipped
        // sequence forces the consumer onto its reliable file replay path.
        __atomic_fetch_add(&ring_header->next_sequence, UINT64_C(1), __ATOMIC_RELAXED);
        __atomic_fetch_add(&ring_header->dropped_records, UINT64_C(1), __ATOMIC_RELAXED);
        __atomic_fetch_add(
            &ring_header->dropped_bytes, (uint64_t)payload_size, __ATOMIC_RELAXED);
        return;
    }
    if (!atomic_load_explicit(&ring_enabled, memory_order_relaxed) || ring_header == NULL) {
        pthread_mutex_unlock(&publish_mutex);
        return;
    }

    const uint64_t sequence = __atomic_fetch_add(
        &ring_header->next_sequence, UINT64_C(1), __ATOMIC_RELAXED);
    const uint64_t record_bytes = hl_block_ring_align(
        sizeof(struct hl_block_record_header) + (uint64_t)payload_size);
    const uint64_t capacity = ring_header->capacity_bytes;
    const uint64_t write_position = __atomic_load_n(
        &ring_header->write_position, __ATOMIC_RELAXED);
    const uint64_t read_position = __atomic_load_n(
        &ring_header->read_position, __ATOMIC_ACQUIRE);
    const bool invalid_positions = read_position > write_position ||
        write_position - read_position > capacity;
    const bool no_capacity = record_bytes > capacity || invalid_positions ||
        capacity - (write_position - read_position) < record_bytes;
    if (no_capacity) {
        __atomic_fetch_add(&ring_header->dropped_records, UINT64_C(1), __ATOMIC_RELAXED);
        __atomic_fetch_add(
            &ring_header->dropped_bytes, (uint64_t)payload_size, __ATOMIC_RELAXED);
        pthread_mutex_unlock(&publish_mutex);
        return;
    }

    const struct hl_block_record_header record = {
        .magic = HL_BLOCK_RECORD_MAGIC,
        .version = HL_BLOCK_RECORD_VERSION,
        .source = source,
        .flags = checksum_enabled ? HL_BLOCK_RECORD_FLAG_CHECKSUM : 0,
        .payload_bytes = (uint32_t)payload_size,
        .record_bytes = (uint32_t)record_bytes,
        .sequence = sequence,
        .published_realtime_ns = realtime_ns(),
        .payload_checksum = checksum_enabled
            ? hl_block_ring_checksum(payload, (uint64_t)payload_size)
            : 0,
        .reserved = 0,
    };
    copy_to_ring(write_position, &record, sizeof(record));
    copy_to_ring(write_position + sizeof(record), payload, (uint64_t)payload_size);
    const uint64_t padding = record_bytes - sizeof(record) - (uint64_t)payload_size;
    if (padding != 0) {
        const uint64_t zeros = 0;
        copy_to_ring(
            write_position + sizeof(record) + (uint64_t)payload_size,
            &zeros,
            padding);
    }
    __atomic_store_n(
        &ring_header->write_position, write_position + record_bytes, __ATOMIC_RELEASE);
    __atomic_fetch_add(&ring_header->published_records, UINT64_C(1), __ATOMIC_RELAXED);
    __atomic_fetch_add(
        &ring_header->published_bytes, (uint64_t)payload_size, __ATOMIC_RELAXED);
    __atomic_fetch_add(&ring_header->notify_word, UINT32_C(1), __ATOMIC_RELEASE);
    (void)syscall(
        SYS_futex, &ring_header->notify_word, 1 /* FUTEX_WAKE */, INT_MAX, NULL, NULL, 0);
    pthread_mutex_unlock(&publish_mutex);
}

// Optional sidecar entry point used only for shadow validation when restarting
// the production node to install LD_PRELOAD is not permitted.
__attribute__((visibility("default"))) int hl_block_ring_publish(
    unsigned char source,
    const void* payload,
    size_t payload_size) {
    if (source < HL_BLOCK_SOURCE_FILLS || source > HL_BLOCK_SOURCE_FAST_TIMES ||
        !atomic_load_explicit(&ring_enabled, memory_order_acquire)) {
        errno = ENODEV;
        return -1;
    }
    publish_bytes(source, payload, payload_size);
    return 0;
}

static void resolve_functions(void) {
#define LOAD_FUNCTION(target, name)            \
    do {                                       \
        void* symbol = dlsym(RTLD_NEXT, name); \
        memcpy(&(target), &symbol, sizeof(target)); \
    } while (false)
    LOAD_FUNCTION(real_write_fn, "write");
    LOAD_FUNCTION(real_writev_fn, "writev");
    LOAD_FUNCTION(real_pwrite_fn, "pwrite");
    LOAD_FUNCTION(real_open_fn, "open");
    LOAD_FUNCTION(real_open64_fn, "open64");
    LOAD_FUNCTION(real_openat_fn, "openat");
    LOAD_FUNCTION(real_openat64_fn, "openat64");
    LOAD_FUNCTION(real_fopen_fn, "fopen");
    LOAD_FUNCTION(real_fopen64_fn, "fopen64");
    LOAD_FUNCTION(real_fclose_fn, "fclose");
    LOAD_FUNCTION(real_fwrite_fn, "fwrite");
    LOAD_FUNCTION(real_close_fn, "close");
    LOAD_FUNCTION(real_dup_fn, "dup");
    LOAD_FUNCTION(real_dup2_fn, "dup2");
    LOAD_FUNCTION(real_dup3_fn, "dup3");
#undef LOAD_FUNCTION
}

__attribute__((constructor)) static void initialize_mirror(void) {
    resolve_functions();
    if (!process_is_enabled()) return;
    const char* path = getenv("HL_BLOCK_RING_PATH");
    if (path == NULL || *path == '\0') return;
    const char* checksum = getenv("HL_BLOCK_RING_CHECKSUM");
    checksum_enabled = checksum != NULL && strcmp(checksum, "1") == 0;

    const uint64_t capacity = parse_capacity();
    const uint64_t mapping_bytes = HL_BLOCK_RING_HEADER_BYTES + capacity;
    const int fd = (int)syscall(
        SYS_openat, AT_FDCWD, path, O_RDWR | O_CREAT | O_CLOEXEC, 0660);
    if (fd < 0) return;
    if (syscall(SYS_flock, fd, 2 /* LOCK_EX */) != 0 ||
        syscall(SYS_ftruncate, fd, (off_t)mapping_bytes) != 0 ||
        syscall(SYS_fchmod, fd, parse_permissions()) != 0) {
        (void)syscall(SYS_close, fd);
        return;
    }
    void* mapping = mmap(
        NULL, (size_t)mapping_bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (mapping == MAP_FAILED) {
        (void)syscall(SYS_close, fd);
        return;
    }

    ring_fd = fd;
    ring_mapping_bytes = (size_t)mapping_bytes;
    ring_header = (struct hl_block_ring_header*)mapping;
    ring_data = (unsigned char*)mapping + HL_BLOCK_RING_HEADER_BYTES;
    memset(ring_header, 0, sizeof(*ring_header));
    ring_header->version = HL_BLOCK_RING_VERSION;
    ring_header->header_bytes = HL_BLOCK_RING_HEADER_BYTES;
    ring_header->capacity_bytes = capacity;
    ring_header->generation = realtime_ns() ^ ((uint64_t)getpid() << 32U);
    ring_header->producer_pid = (uint32_t)getpid();
    ring_header->producer_started_realtime_ns = realtime_ns();
    __atomic_store_n(&ring_header->magic, HL_BLOCK_RING_MAGIC, __ATOMIC_RELEASE);
    atomic_store_explicit(&ring_enabled, true, memory_order_release);
    (void)syscall(SYS_flock, fd, 8 /* LOCK_UN */);
}

__attribute__((destructor)) static void destroy_mirror(void) {
    atomic_store_explicit(&ring_enabled, false, memory_order_release);
    if (ring_header != NULL) {
        (void)munmap(ring_header, ring_mapping_bytes);
    }
    if (ring_fd >= 0) (void)syscall(SYS_close, ring_fd);
}

int open(const char* path, int flags, ...) {
    mode_t mode = 0;
    if ((flags & O_CREAT) != 0) {
        va_list arguments;
        va_start(arguments, flags);
        mode = (mode_t)va_arg(arguments, int);
        va_end(arguments);
    }
    const int fd = real_open_fn != NULL
        ? real_open_fn(path, flags, mode)
        : (int)syscall(SYS_openat, AT_FDCWD, path, flags, mode);
    remember_fd(fd, path);
    return fd;
}

int open64(const char* path, int flags, ...) {
    mode_t mode = 0;
    if ((flags & O_CREAT) != 0) {
        va_list arguments;
        va_start(arguments, flags);
        mode = (mode_t)va_arg(arguments, int);
        va_end(arguments);
    }
    const int fd = real_open64_fn != NULL
        ? real_open64_fn(path, flags, mode)
        : (int)syscall(SYS_openat, AT_FDCWD, path, flags, mode);
    remember_fd(fd, path);
    return fd;
}

int openat(int directory_fd, const char* path, int flags, ...) {
    mode_t mode = 0;
    if ((flags & O_CREAT) != 0) {
        va_list arguments;
        va_start(arguments, flags);
        mode = (mode_t)va_arg(arguments, int);
        va_end(arguments);
    }
    const int fd = real_openat_fn != NULL
        ? real_openat_fn(directory_fd, path, flags, mode)
        : (int)syscall(SYS_openat, directory_fd, path, flags, mode);
    remember_fd_at(fd, directory_fd, path);
    return fd;
}

int openat64(int directory_fd, const char* path, int flags, ...) {
    mode_t mode = 0;
    if ((flags & O_CREAT) != 0) {
        va_list arguments;
        va_start(arguments, flags);
        mode = (mode_t)va_arg(arguments, int);
        va_end(arguments);
    }
    const int fd = real_openat64_fn != NULL
        ? real_openat64_fn(directory_fd, path, flags, mode)
        : (int)syscall(SYS_openat, directory_fd, path, flags, mode);
    remember_fd_at(fd, directory_fd, path);
    return fd;
}

FILE* fopen(const char* path, const char* mode) {
    FILE* stream = real_fopen_fn != NULL ? real_fopen_fn(path, mode) : NULL;
    if (stream != NULL) remember_fd(fileno(stream), path);
    return stream;
}

FILE* fopen64(const char* path, const char* mode) {
    FILE* stream = real_fopen64_fn != NULL ? real_fopen64_fn(path, mode) : NULL;
    if (stream != NULL) remember_fd(fileno(stream), path);
    return stream;
}

size_t fwrite(const void* data, size_t size, size_t count, FILE* stream) {
    stdio_write_in_progress = true;
    const size_t written = real_fwrite_fn != NULL
        ? real_fwrite_fn(data, size, count, stream)
        : 0;
    stdio_write_in_progress = false;
    if (written != 0 && size != 0) {
        const int fd = fileno(stream);
        if (fd >= 0 && fd < kMaxTrackedFd && written <= SIZE_MAX / size) {
            publish_bytes(
                atomic_load_explicit(&tracked_sources[fd], memory_order_acquire),
                data,
                written * size);
        }
    }
    return written;
}

int fclose(FILE* stream) {
    const int fd = fileno(stream);
    if (fd >= 0 && fd < kMaxTrackedFd) {
        atomic_store_explicit(&tracked_sources[fd], 0, memory_order_release);
    }
    return real_fclose_fn != NULL ? real_fclose_fn(stream) : EOF;
}

ssize_t write(int fd, const void* data, size_t size) {
    const ssize_t result = real_write_fn != NULL
        ? real_write_fn(fd, data, size)
        : (ssize_t)syscall(SYS_write, fd, data, size);
    if (!stdio_write_in_progress && result > 0 && fd >= 0 && fd < kMaxTrackedFd) {
        publish_bytes(
            atomic_load_explicit(&tracked_sources[fd], memory_order_acquire),
            data,
            (size_t)result);
    }
    return result;
}

ssize_t pwrite(int fd, const void* data, size_t size, off_t offset) {
    const ssize_t result = real_pwrite_fn != NULL
        ? real_pwrite_fn(fd, data, size, offset)
        : (ssize_t)syscall(SYS_pwrite64, fd, data, size, offset);
    if (result > 0 && fd >= 0 && fd < kMaxTrackedFd) {
        publish_bytes(
            atomic_load_explicit(&tracked_sources[fd], memory_order_acquire),
            data,
            (size_t)result);
    }
    return result;
}

ssize_t writev(int fd, const struct iovec* vectors, int count) {
    const ssize_t result = real_writev_fn != NULL
        ? real_writev_fn(fd, vectors, count)
        : (ssize_t)syscall(SYS_writev, fd, vectors, count);
    if (stdio_write_in_progress || result <= 0 || fd < 0 || fd >= kMaxTrackedFd) {
        return result;
    }
    const unsigned char source = atomic_load_explicit(
        &tracked_sources[fd], memory_order_acquire);
    size_t remaining = (size_t)result;
    for (int index = 0; index < count && remaining != 0; ++index) {
        const size_t size = vectors[index].iov_len < remaining
            ? vectors[index].iov_len
            : remaining;
        publish_bytes(source, vectors[index].iov_base, size);
        remaining -= size;
    }
    return result;
}

int close(int fd) {
    if (fd >= 0 && fd < kMaxTrackedFd) {
        atomic_store_explicit(&tracked_sources[fd], 0, memory_order_release);
    }
    return real_close_fn != NULL ? real_close_fn(fd) : (int)syscall(SYS_close, fd);
}

static void copy_fd_source(int old_fd, int new_fd) {
    if (new_fd >= 0 && new_fd < kMaxTrackedFd) {
        const unsigned char source = old_fd >= 0 && old_fd < kMaxTrackedFd
            ? atomic_load_explicit(&tracked_sources[old_fd], memory_order_acquire)
            : 0;
        atomic_store_explicit(&tracked_sources[new_fd], source, memory_order_release);
    }
}

int dup(int old_fd) {
    const int result = real_dup_fn != NULL
        ? real_dup_fn(old_fd)
        : (int)syscall(SYS_dup, old_fd);
    copy_fd_source(old_fd, result);
    return result;
}

int dup2(int old_fd, int new_fd) {
    const int result = real_dup2_fn != NULL
        ? real_dup2_fn(old_fd, new_fd)
        : (int)syscall(SYS_dup2, old_fd, new_fd);
    copy_fd_source(old_fd, result);
    return result;
}

int dup3(int old_fd, int new_fd, int flags) {
    const int result = real_dup3_fn != NULL
        ? real_dup3_fn(old_fd, new_fd, flags)
        : (int)syscall(SYS_dup3, old_fd, new_fd, flags);
    copy_fd_source(old_fd, result);
    return result;
}
