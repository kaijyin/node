"""Read raw archives or independent Zstd frames with a standard seekable footer.

Offsets always refer to the original uncompressed stream (HMD, index or JSON). The bounded
block cache avoids decompressing a whole snapshot for a small metadata read.
"""
import bisect
import ctypes
import io
import os
from pathlib import Path
import struct

BLOCK_SIZE = 256 * 1024
_lib = None


def zstd():
    global _lib
    if _lib is None:
        lib = ctypes.CDLL('libzstd.so.1')
        lib.ZSTD_getFrameContentSize.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
        lib.ZSTD_getFrameContentSize.restype = ctypes.c_ulonglong
        lib.ZSTD_findFrameCompressedSize.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
        lib.ZSTD_findFrameCompressedSize.restype = ctypes.c_size_t
        lib.ZSTD_decompress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t]
        lib.ZSTD_decompress.restype = ctypes.c_size_t
        lib.ZSTD_isError.argtypes = [ctypes.c_size_t]
        lib.ZSTD_isError.restype = ctypes.c_uint
        _lib = lib
    return _lib


class ArchiveFile:
    def __init__(self, path):
        self.fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        self.position = 0
        self.frames = []
        self.starts = []
        self.cached = -1
        self.data = b''
        try:
            self.size = os.fstat(self.fd).st_size
            self.compressed = self.size >= 4 and self._physical(0, 4) == b'\x28\xb5\x2f\xfd'
            if not self.compressed:
                return
            if self.size < 26:
                raise ValueError('truncated compressed archive footer')
            count, descriptor, magic = struct.unpack('<IBI', self._physical(self.size - 9, 9))
            table_size = count * 8 + 17
            if magic != 0x8F92EAB1 or descriptor or not 0 < count <= 2**20 or table_size > self.size:
                raise ValueError('invalid compressed archive seek footer')
            table_start = self.size - table_size
            table = self._physical(table_start, table_size)
            if struct.unpack_from('<II', table) != (0x184D2A5E, table_size - 8):
                raise ValueError('invalid compressed archive seek table')
            physical = logical = 0
            for i in range(count):
                stored, decoded = struct.unpack_from('<II', table, 8 + i * 8)
                if not 0 < decoded <= BLOCK_SIZE or not 0 < stored <= BLOCK_SIZE + 2048 or physical + stored > table_start:
                    raise ValueError('invalid compressed archive frame bounds')
                self.starts.append(logical)
                self.frames.append((physical, stored, decoded))
                physical += stored
                logical += decoded
            if physical != table_start:
                raise ValueError('compressed archive seek table does not cover data')
            self.size = logical
        except BaseException:
            self.close()
            raise

    def _physical(self, at, size):
        chunks = []
        remaining = size
        while remaining:
            chunk = os.pread(self.fd, remaining, at)
            if not chunk:
                raise ValueError('truncated archive input')
            chunks.append(chunk)
            at += len(chunk)
            remaining -= len(chunk)
        return b''.join(chunks)

    def read_at(self, at, size):
        if at < 0 or size < 0 or at > self.size or size > self.size - at:
            raise ValueError('truncated archive logical read')
        if not self.compressed:
            return self._physical(at, size)
        result = []
        remaining = size
        while remaining:
            index = bisect.bisect_right(self.starts, at) - 1
            if index != self.cached:
                physical, stored, decoded = self.frames[index]
                data = self._physical(physical, stored)
                lib = zstd()
                if lib.ZSTD_getFrameContentSize(data, len(data)) != decoded or lib.ZSTD_findFrameCompressedSize(data, len(data)) != len(data):
                    raise ValueError('compressed archive frame size mismatch')
                out = ctypes.create_string_buffer(decoded)
                n = lib.ZSTD_decompress(out, decoded, data, len(data))
                if lib.ZSTD_isError(n) or n != decoded:
                    raise ValueError('compressed archive checksum/decode failure')
                self.data, self.cached = out.raw, index
            offset = at - self.starts[index]
            n = min(remaining, len(self.data) - offset)
            result.append(self.data[offset:offset + n])
            at += n
            remaining -= n
        return b''.join(result)

    def read(self, size=-1):
        size = self.size - self.position if size < 0 else min(size, max(0, self.size - self.position))
        result = self.read_at(self.position, size)
        self.position += len(result)
        return result

    def lines(self, chunk_size=64 * 1024):
        """Stream original lines without decoding the entire JSON archive."""
        pending = []
        while block := self.read(chunk_size):
            parts = block.split(b'\n')
            if len(parts) == 1:
                pending.append(block)
                continue
            yield b''.join(pending) + parts[0] + b'\n'
            pending = [parts[-1]] if parts[-1] else []
            for part in parts[1:-1]:
                yield part + b'\n'
        if pending:
            yield b''.join(pending)

    def seek(self, offset, whence=io.SEEK_SET):
        base = 0 if whence == io.SEEK_SET else self.position if whence == io.SEEK_CUR else self.size if whence == io.SEEK_END else None
        if base is None or base + offset < 0:
            raise ValueError('invalid archive seek')
        self.position = base + offset
        return self.position

    def tell(self):
        return self.position

    def close(self):
        if self.fd >= 0:
            os.close(self.fd)
            self.fd = -1

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


if __name__ == '__main__':
    import argparse
    import sys
    parser = argparse.ArgumentParser(description='Stream original bytes from a raw or seekable-Zstd archive')
    parser.add_argument('path', type=Path)
    parser.add_argument('--offset', type=int, default=0)
    parser.add_argument('--size', type=int)
    args = parser.parse_args()
    with ArchiveFile(args.path) as source:
        if args.offset < 0 or args.offset > source.size or (args.size is not None and args.size < 0):
            parser.error('invalid logical offset or size')
        remaining = source.size - args.offset if args.size is None else args.size
        if remaining > source.size - args.offset:
            parser.error('requested range exceeds logical file size')
        source.seek(args.offset)
        while remaining:
            data = source.read(min(1024 * 1024, remaining))
            sys.stdout.buffer.write(data)
            remaining -= len(data)
