#!/usr/bin/env python3
"""Checkpoint-aware retention for Hunter time-bucket-v3 archives.

Default is a read-only plan. Applying requires retention-aware readers and an
explicit --apply flag. Only recognized files beneath the supplied root qualify.
"""
import argparse
import ctypes
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import re
import struct
import sys
import time
from urllib.parse import quote
from collections import OrderedDict
sys.path.insert(0, str(Path(__file__).resolve().parent))
from archive_codec import ArchiveFile

SECOND = 1_000_000_000
BUCKET = re.compile(r"^[0-9]{8}T[0-9]{6}Z$")
DATA = re.compile(r"^(l4_full|hyper_bbo|binance_bbo|binance_trades|fills|trades|feed|volume|mark_px|alo_request_latency|mempool_txn)\.([0-9]+)\.(checkpoint-)?([0-9]+)\.(hmd|snapshot)(\.pending)?$")
DERIVED = re.compile(r"^derived\.(?:trigger|liquidation|twap|bbo)\.([1-9][0-9]*)\.jsonl\.zst$")
MEMPOOL = re.compile(r"^mempool_txn\.([0-9]+)\.jsonl\.zst$")
ARCHIVE_ROOT = re.compile(r"^market-data-v[0-9]+-[0-9]{8}T[0-9]{6}Z$")
NAMES = ['l4_full.hmd', 'binance_bbo.hmd', 'fills.hmd', 'feed.hmd', 'l4_full.snapshot', 'volume.hmd', 'fills.snapshot', 'mempool_txn.jsonl.zst', 'mark_px.hmd', 'mempool_txn.hmd', 'binance_trades.hmd', 'alo_request_latency.hmd', 'hyper_bbo.hmd']
FILE_MAGIC = 0x31454c4946444d48
INDEX_MAGIC = 0x31584449444d48
FOOTER_MAGIC = 0x32444e4558444d48
_crc_lib = None
_zstd_lib = None
_archive_readers = OrderedDict()


def mempool_frame(data):
    global _zstd_lib
    if _zstd_lib is None:
        lib = ctypes.CDLL('libzstd.so.1')
        lib.ZSTD_getFrameContentSize.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
        lib.ZSTD_getFrameContentSize.restype = ctypes.c_ulonglong
        lib.ZSTD_decompress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t]
        lib.ZSTD_decompress.restype = ctypes.c_size_t
        lib.ZSTD_isError.argtypes = [ctypes.c_size_t]
        lib.ZSTD_isError.restype = ctypes.c_uint
        _zstd_lib = lib
    size = _zstd_lib.ZSTD_getFrameContentSize(data, len(data))
    if size > 512 * 1024 * 1024:
        raise ValueError('invalid mempool frame size')
    out = ctypes.create_string_buffer(size)
    result = _zstd_lib.ZSTD_decompress(out, size, data, len(data))
    if _zstd_lib.ZSTD_isError(result) or result != size:
        raise ValueError('corrupt mempool Zstd frame')
    return json.loads(out.raw)


def crc(data):
    global _crc_lib
    if _crc_lib is None:
        library = os.environ.get('ARCHIVE_CRC32C_LIBRARY', str(Path(__file__).with_name('archive_crc32c.so')))
        _crc_lib = ctypes.CDLL(library)
        _crc_lib.archive_crc32c.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
        _crc_lib.archive_crc32c.restype = ctypes.c_uint32
    return _crc_lib.archive_crc32c(data, len(data))


def read_json(path):
    if path.is_symlink():
        raise ValueError('refusing metadata symlink: ' + str(path))
    return json.loads(path.read_text())


def coin_dir(coin):
    return quote(coin.replace(':', '_'), safe='._-')


def parse_coin_days(value, days):
    """Per-coin extensions only; reject ambiguous or shortened policies."""
    result = {}
    if not value:
        return result
    for item in value.split(','):
        match = re.fullmatch(r'([A-Za-z0-9][A-Za-z0-9._:-]*)=([1-9][0-9]*)', item)
        if not match or match[1] in result:
            raise ValueError('invalid or duplicate --coin-days entry: ' + item)
        coin, retention = match[1], int(match[2])
        if retention < days:
            raise ValueError('--coin-days must not shorten the default retention')
        if coin_dir(coin) in {coin_dir(c) for c in result}:
            raise ValueError('ambiguous coin directory in --coin-days: ' + coin)
        result[coin] = retention
    return result


def parse_address_days(value, days, path=None):
    result = {}
    entries = value.split(',') if value else []
    if path is not None:
        lines = (line.strip() for line in path.read_text(encoding='utf-8').splitlines())
        extra = [line for line in lines if line and not line.startswith('#')]
        if not extra:
            raise ValueError(f'empty address retention file: {path}')
        entries.extend(extra)
    for entry in entries:
        match = re.fullmatch(r'(0x[0-9a-f]{40})=([1-9][0-9]*)', entry.lower())
        if not match or match[1] in result:
            raise ValueError('invalid or duplicate --address-days entry: ' + entry)
        retention = int(match[2])
        if retention < days:
            raise ValueError('--address-days must not shorten the default retention')
        result[match[1]] = retention
    return result


def parse_xyz_keep(value):
    """An empty setting disables selective retirement; only XYZ symbols qualify."""
    if not value:
        return None
    coins = value.split(',')
    if (any(not re.fullmatch(r'xyz:[A-Za-z0-9][A-Za-z0-9._-]*', c) for c in coins)
            or len(set(coins)) != len(coins)):
        raise ValueError('invalid or duplicate --xyz-keep symbol')
    return set(coins)


def retired_xyz(coin, xyz_keep):
    return xyz_keep is not None and coin.startswith('xyz:') and coin not in xyz_keep


def bucket_time(name):
    return int(dt.datetime.strptime(name, '%Y%m%dT%H%M%SZ').replace(tzinfo=dt.timezone.utc).timestamp())


def archive_reader(path):
    reader = _archive_readers.pop(str(path), None)
    if reader is None:
        reader = ArchiveFile(path)
    _archive_readers[str(path)] = reader
    while len(_archive_readers) > 32:
        _archive_readers.popitem(last=False)[1].close()
    return reader


def read_at(path, at, size):
    if path.suffix in ('.hmd', '.snapshot', '.idx', '.jsonl'):
        # The maintenance lock excludes atomic migration during this run.
        return archive_reader(path).read_at(at, size)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        data = os.pread(fd, size, at)
    finally:
        os.close(fd)
    if len(data) != size:
        raise ValueError('truncated archive: ' + str(path))
    return data


class Session:
    def __init__(self, root, directory):
        self.root, self.directory = root, directory
        self.meta = read_json(directory / 'session.json')
        self.commit = read_json(directory / 'commit.json')
        self.id = int(directory.name)
        if self.meta.get('layout') != 'time-bucket-v3' or self.meta.get('session_id') != self.id or self.commit.get('session_id') != self.id:
            raise ValueError('unsupported session: ' + directory.name)
        mode = self.meta.get('capture_mode', 'full')
        if mode not in ('full', 'lite', 'bbo'):
            raise ValueError('invalid capture mode')
        self.mode = mode
        self.compact = mode != 'full'
        positions = self.meta.get('positions_enabled')
        if self.compact and not isinstance(positions, bool):
            raise ValueError('invalid compact position capability')
        if mode == 'bbo' and positions:
            raise ValueError('BBO archive cannot contain positions')
        # Full always needs paired checkpoints. Older Lite sessions predate fills.
        self.require_positions = not self.compact or positions
        self.coins = self.meta['coins']
        self.last = self.commit['last_segment']
        self.old = read_json(directory / 'retention.json') if (directory / 'retention.json').exists() else None
        self.first = self.old.get('first_segment', 1) if self.old else 1
        self.bounds_cache = {}

    def index_path(self, segment):
        return self.directory / 'index' / (str(segment) + '.idx')

    def bounds(self, segment):
        if segment not in self.bounds_cache:
            path = self.index_path(segment)
            head = read_at(path, 0, 32)
            size = archive_reader(path).size
            tail = read_at(path, size - 32, 32)
            magic, version, kind, first = struct.unpack_from('<QIIQ', head)
            footer_magic, last, end = struct.unpack_from('<QQQ', tail)
            if (magic != INDEX_MAGIC or version != 2 or kind != 0 or not first or
                    crc(head[:24]) != struct.unpack_from('<I', head, 24)[0] or
                    footer_magic != FOOTER_MAGIC or crc(tail[:24]) != struct.unpack_from('<I', tail, 24)[0] or
                    end != size - 32 or last < first or end != 32 + (last - first + 1) * 48):
                raise ValueError('invalid index bounds: ' + str(path))
            self.bounds_cache[segment] = first, last, end
        return self.bounds_cache[segment]

    def unpack(self, raw):
        if len(raw) != 48 or crc(raw[:44]) != int.from_bytes(raw[44:48], 'little'):
            raise ValueError('index CRC mismatch')
        sequence, bucket, offset, size, coin, kind, part, count = struct.unpack_from('<QQQIHHHH', raw)
        periodic = raw[36]
        segment = int.from_bytes(raw[37:44], 'little')
        if coin >= len(self.coins) or kind >= len(NAMES) or part != 0 or count != 1 or periodic != 0 or not segment or not size or (kind != 7 and offset < 16):
            raise ValueError('invalid index record')
        return dict(sequence=sequence, bucket=bucket, offset=offset, size=size,
                    coin=coin, kind=kind, periodic=False, segment=segment)

    def location(self, sequence):
        lo, hi = self.first, self.last + 1
        if self.old and sequence < self.old['first_sequence']:
            for segment in self.old['context_segments']:
                first, last, _ = self.bounds(segment)
                if first <= sequence <= last:
                    lo = hi = segment
                    break
            else:
                raise ValueError('sequence has already expired')
        while lo < hi:
            mid = (lo + hi) // 2
            if self.bounds(mid)[1] < sequence:
                lo = mid + 1
            else:
                hi = mid
        first, last, _ = self.bounds(lo)
        if not first <= sequence <= last:
            raise ValueError('sequence outside index')
        loc = self.unpack(read_at(self.index_path(lo), 32 + (sequence - first) * 48, 48))
        if loc['sequence'] != sequence or loc['segment'] != lo:
            raise ValueError('index identity mismatch')
        return loc

    def path(self, loc):
        tag = 'checkpoint-' if loc['periodic'] else ''
        bucket = dt.datetime.fromtimestamp(loc['bucket'], dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
        if loc['kind'] == 7:
            name = f'mempool_txn.{self.id}.jsonl.zst'
        else:
            stem, suffix = NAMES[loc['kind']].split('.')
            name = f'{stem}.{self.id}.{tag}{loc["segment"]}.{suffix}'
        path = self.root / coin_dir(self.coins[loc['coin']]) / bucket / name
        if not path.exists() and loc['kind'] in (2, 6):
            path = path.with_name(path.name.replace('fills.', 'trades.', 1))
        if path.is_symlink():
            raise ValueError('refusing payload symlink')
        return path

    def event(self, loc, verify=False, *, checkpoint_context=False):
        path = self.path(loc)
        if loc['kind'] == 7:
            if loc['size'] > 512 * 1024 * 1024 or loc['periodic']:
                raise ValueError('invalid mempool frame location')
            row = mempool_frame(read_at(path, loc['offset'], loc['size']))
            if (row.get('schema_version') != 1 or row['session_id'] != self.id or
                    row['sequence'] != loc['sequence'] or row['coin'] != self.coins[loc['coin']] or
                    row['receive_time_ns'] < 0 or row['publish_time_ns'] < row['receive_time_ns']):
                raise ValueError('invalid mempool archive identity')
            return row['publish_time_ns'], (loc['coin'], 7, None)
        magic, version, kind = struct.unpack('<QII', read_at(path, 0, 16))
        frame = read_at(path, loc['offset'], 24)
        encoded_size, checksum, sequence, session = struct.unpack('<IIQQ', frame)
        size = encoded_size & 0x7fffffff
        if magic != FILE_MAGIC or version != 1 or kind != loc['kind'] or size != loc['size'] or sequence != loc['sequence'] or session != self.id or bool(encoded_size & 0x80000000) != loc['periodic']:
            raise ValueError('invalid archive frame: ' + str(path))
        data = read_at(path, loc['offset'] + 24, size if verify else min(size, 512))
        if verify and crc(data) != checksum:
            raise ValueError('payload CRC mismatch: ' + str(path))
        if kind == 9:
            if len(data) < 16 or loc['periodic']:
                raise ValueError('invalid binary mempool header')
            prepared_magic, prepared_version, event_size = struct.unpack_from('<QII', data)
            if prepared_magic != 0x31434552434D4848 or prepared_version != 1 or not 57 <= event_size <= size - 16:
                raise ValueError('invalid binary mempool envelope')
            data = data[16:16 + event_size]
        if len(data) < 57:
            raise ValueError('truncated event header')
        version, sid, seq, connection, source, received, published, length = struct.unpack_from('<IQQQqqqI', data)
        if version not in range(2, 16 if self.compact else 15) or sid != self.id or seq != sequence or received < 0 or published < received:
            raise ValueError('invalid event identity')
        if length > len(data) - 57 or data[56:56 + length].decode() != self.coins[loc['coin']]:
            raise ValueError('event coin mismatch')
        if kind == 9 and data[56 + length] not in (5, 6):
            raise ValueError('invalid binary mempool event category')
        if kind == 12 and (not self.compact or version != 15 or data[56 + length] != 10):
            raise ValueError('invalid Hyperliquid BBO event')
        if self.compact and kind == 4 and loc['periodic'] and (version != 15 or data[56 + length] != 11):
            raise ValueError('invalid compact checkpoint')
        if kind == 11 and (version < 14 or data[56 + length] != 9):
            raise ValueError('invalid ALO latency event category')
        if kind == 11 and checkpoint_context:
            nonce, delay, block_time, oid, reason_size = struct.unpack_from('<qqqQI', data, 57 + length)
            if reason_size or not oid or nonce <= 0 or delay < 0 or block_time - nonce < delay:
                return published, None
        feed = data[57 + length] if loc['kind'] == 3 else None
        return published, (loc['coin'], loc['kind'], feed)

    def snapshot_location(self, path, coin, kind, generation):
        size, _, sequence, session = struct.unpack('<IIQQ', read_at(path, 16, 24))
        if not size & 0x80000000 or session != self.id or sequence > self.commit['sequence']:
            raise ValueError('uncommitted checkpoint')
        return dict(sequence=sequence, bucket=bucket_time(path.parent.name), offset=16,
                    size=size & 0x7fffffff, coin=coin, kind=kind, periodic=True, segment=generation)

    def plan(self, cutoff_ns, active, retire=False):
        # Historical manifests keep their final shard IDs after a clean stop.
        # A closed shard is no longer live and may expire in its entirety.
        active = active and not self.commit.get('closed', False)
        if self.old and self.old.get('expired'):
            if active:
                raise ValueError('expired session is still in the live manifest')
            return self.old
        if retire and self.commit.get('closed') is True:
            return {'version': 1, 'session_id': self.id, 'expired': True,
                    'reason': 'xyz_not_in_keep_list',
                    'previous_first_segment': self.old.get('cleanup_from_segment', self.first) if self.old else self.first,
                    'context_segments': self.old['context_segments'] if self.old else []}
        if not self.last:
            return None
        final_time = self.event(self.location(self.commit['sequence']))[0]
        if final_time < cutoff_ns and not active:
            return {'version': 1, 'session_id': self.id, 'expired': True,
                    'previous_first_segment': self.old.get('cleanup_from_segment', self.first) if self.old else self.first,
                    'context_segments': self.old['context_segments'] if self.old else []}
        first_time = self.event(self.location(self.bounds(self.first)[0]))[0]
        if first_time >= cutoff_ns:
            return None
        latest = read_json(self.directory / 'latest_snapshot.json')
        if latest.get('session_id') != self.id:
            raise ValueError('invalid latest checkpoint')
        required_kinds = (4, 6) if self.require_positions else (4,)
        candidates = {}
        # Only enumerate buckets at/before the boundary, never all seven days
        # of tiny payload files. A previous retained anchor remains eligible.
        limit = cutoff_ns // SECOND
        for coin, name in enumerate(self.coins):
            directory = self.root / coin_dir(name)
            for bucket in sorted(directory.iterdir(), reverse=True):
                if bucket.is_symlink() or not BUCKET.fullmatch(bucket.name) or bucket_time(bucket.name) > limit:
                    continue
                for entry in os.scandir(bucket):
                    match = DATA.fullmatch(entry.name)
                    if not match or match[2] != str(self.id) or not match[3] or match[6] or match[1] not in ('l4_full', 'fills', 'trades'):
                        continue
                    kind = 4 if match[1] == 'l4_full' else 6
                    gen = int(match[4])
                    loc = self.snapshot_location(Path(entry.path), coin, kind, gen)
                    boundary = self.event(self.location(loc['sequence']))[0]
                    if boundary < cutoff_ns:
                        candidates.setdefault((loc['sequence'], gen), {})[(coin, kind)] = loc
                # One complete generation per coin can be sufficient, but a
                # multi-coin shard must select a generation shared by all.
                if all(any((coin, k) in vals for vals in candidates.values()) for k in required_kinds):
                    break
        selected = None
        required = {(i, k) for i in range(len(self.coins)) for k in required_kinds}
        for (sequence, generation), locations in sorted(candidates.items(), reverse=True):
            if required <= locations.keys():
                selected = sequence, generation, locations
                break
        if not selected:
            raise ValueError('no complete common L4/fills checkpoint before retention boundary')
        sequence, generation, locations = selected
        context = {}
        targets = set()
        for loc in latest['context']:
            _, key = self.event(loc, checkpoint_context=True)
            if loc['kind'] == 11:
                # Older checkpoints may point to a status instead of a measurement.
                targets.add((loc['coin'], 11, None))
            elif key is not None:
                targets.add(key)
            if key is not None and loc['sequence'] <= sequence:
                context[key] = loc
        # Feed/volume/mark records are sparse. Locate them through their small
        # category files instead of scanning millions of L4 index records.
        for coin, name in enumerate(self.coins):
            wanted = {key for key in targets if key[0] == coin and key[1] in (3, 5, 8, 11) and key not in context}
            if not wanted:
                continue
            found = {}
            for bucket in (self.root / coin_dir(name)).iterdir():
                if bucket.is_symlink() or not BUCKET.fullmatch(bucket.name) or bucket_time(bucket.name) > limit:
                    continue
                for entry in os.scandir(bucket):
                    match = DATA.fullmatch(entry.name)
                    if not match or match[2] != str(self.id) or match[1] not in ('feed', 'volume', 'mark_px', 'alo_request_latency') or match[3] or match[6]:
                        continue
                    path = Path(entry.path)
                    if path.is_symlink():
                        raise ValueError('refusing context symlink')
                    end, offset = path.stat().st_size, 16
                    while offset < end:
                        size, _, seq, sid = struct.unpack('<IIQQ', read_at(path, offset, 24))
                        if size & 0x80000000 or not size or offset + 24 + size > end or sid != self.id:
                            raise ValueError('invalid context file')
                        if seq > sequence:
                            break
                        loc = dict(sequence=seq, bucket=bucket_time(bucket.name), offset=offset, size=size,
                                   coin=coin, kind={'feed': 3, 'volume': 5, 'mark_px': 8, 'alo_request_latency': 11}[match[1]], periodic=False, segment=int(match[4]))
                        _, key = self.event(loc, checkpoint_context=True)
                        if key in wanted and (key not in found or found[key]['sequence'] < seq):
                            found[key] = loc
                        offset += 24 + size
            context.update(found)
        # The sparse probe files cover the available measurements. A retained
        # boundary before the first measurement can legitimately omit this context.
        targets = {key for key in targets if key[1] != 11}
        cut_loc = self.location(sequence)
        segment = cut_loc['segment']
        for index in range(segment, self.first - 1, -1):
            if targets <= context.keys():
                break
            first, last, _ = self.bounds(index)
            last = min(last, sequence)
            with ArchiveFile(self.index_path(index)) as source:
                while last >= first and not targets <= context.keys():
                    begin = max(first, last - 2047)
                    source.seek(32 + (begin - first) * 48)
                    block = source.read((last - begin + 1) * 48)
                    for offset in range(len(block) - 48, -1, -48):
                        loc = self.unpack(block[offset:offset + 48])
                        if loc['kind'] not in (1, 3, 5, 8):
                            continue
                        _, key = self.event(loc)
                        if key in targets and key not in context:
                            context[key] = loc
                    last = begin - 1
        if self.old:
            for loc in self.old['checkpoint']['context']:
                _, key = self.event(loc, checkpoint_context=True)
                if key is not None and loc['sequence'] <= sequence and key not in context:
                    context[key] = loc
        if not targets <= context.keys():
            raise ValueError('checkpoint context is incomplete')
        checkpoint = {'session_id': self.id, 'cutoff_sequence': sequence,
                      'locations': [locations[i, 4] for i in range(len(self.coins))],
                      'positions': [locations[i, 6] for i in range(len(self.coins))] if self.require_positions else [],
                      'context': sorted(context.values(), key=lambda x:x['sequence'])}
        protected = []
        for seed in (checkpoint, latest):
            for key in ('locations', 'positions', 'context'):
                for loc in seed.get(key, []):
                    self.event(loc, verify=True)
                    protected.append(loc)
        context_segments = sorted({v['segment'] for v in protected if not v['periodic'] and v['segment'] < segment})
        return {'version': 1, 'session_id': self.id, 'first_segment': segment,
                'first_sequence': self.bounds(segment)[0], 'cutoff_ns': cutoff_ns,
                'checkpoint_time_ns': self.event(cut_loc)[0], 'checkpoint': checkpoint,
                'context_segments': context_segments,
                'cleanup_from_segment': self.old.get('cleanup_from_segment', self.first) if self.old else self.first,
                'cleanup_context_segments': sorted(set(self.old.get('cleanup_context_segments', []) + self.old['context_segments'])) if self.old else [],
                'protected_files': sorted({str(self.path(v).relative_to(self.root)) for v in protected})}


def atomic_json(path, value):
    temporary = path.with_name(path.name + '.tmp-pruner')
    with temporary.open('w') as f:
        json.dump(value, f, separators=(',', ':'))
        f.flush()
        os.fsync(f.fileno())
    os.replace(temporary, path)
    fd = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def run(root, days, now_ns, apply, coin_days=None, xyz_keep=None, address_days=None, lite_days=None):
    root = root.resolve(strict=True)
    # The file lives on the shared bind mount, so host migration and container
    # retention coordinate on the same inode rather than separate /tmp locks.
    fd = os.open(root / '.archive-maintenance.lock', os.O_RDONLY | os.O_CREAT | os.O_NOFOLLOW, 0o644)
    with os.fdopen(fd, 'rb') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            # Do not hold up the cron entrypoint: raw node stream cleanup must
            # continue on subsequent runs while a long archive migration runs.
            return {'root': str(root), 'apply': apply, 'retention_days': days,
                    'coin_retention_days': coin_days or {},
                    'address_retention_days': address_days or {},
                    'deferred': 'archive maintenance running', 'sessions_pruned': 0,
                    'sessions_expired': 0, 'sessions_skipped': [], 'files': 0,
                    'allocated_bytes': 0, 'logical_bytes': 0, 'failures': []}, {}
        try:
            return run_locked(root, days, now_ns, apply, coin_days, xyz_keep, address_days, lite_days)
        finally:
            for reader in _archive_readers.values():
                reader.close()
            _archive_readers.clear()


def native_replay_cutoff(root, cutoff):
    """Retain a complete native price seed plus the ordinary book checkpoint
    and updates leading from it. No node directory or wall-clock mtime is used.
    """
    paths = sorted((root / 'replica/markPx').glob('*/__native_state__.jsonl.zst'), reverse=True)
    # A stopped native capture has no replay to bootstrap inside a later
    # retention window. Its last seed must not pin ordinary archives forever.
    native_paths = paths + list((root / 'replica/markPx').glob('*/__native_replay__.jsonl.zst'))
    latest_native_end = max(((bucket_time(p.parent.name) + 300) * SECOND
                             for p in native_paths if not p.is_symlink() and
                             not p.parent.is_symlink() and BUCKET.fullmatch(p.parent.name)), default=0)
    for path in paths:
        if path.is_symlink() or path.parent.is_symlink() or not BUCKET.fullmatch(path.parent.name):
            continue
        # Fresh state projections normally follow completion by <=15 seconds.
        # Avoid decompressing the next seven days to find an older anchor.
        if bucket_time(path.parent.name) > cutoff // SECOND + 900:
            continue
        data = path.read_bytes()
        if len(data) > 64*1024*1024:
            raise ValueError('oversized native price checkpoint archive')
        lib = ctypes.CDLL('libzstd.so.1')
        lib.ZSTD_findFrameCompressedSize.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
        lib.ZSTD_findFrameCompressedSize.restype = ctypes.c_size_t
        lib.ZSTD_getFrameContentSize.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
        lib.ZSTD_getFrameContentSize.restype = ctypes.c_ulonglong
        lib.ZSTD_decompress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t]
        lib.ZSTD_decompress.restype = ctypes.c_size_t
        lib.ZSTD_isError.argtypes = [ctypes.c_size_t]
        lib.ZSTD_isError.restype = ctypes.c_uint
        at, eligible, partial = 0, [], b''
        while at < len(data):
            rest = data[at:]
            size = lib.ZSTD_findFrameCompressedSize(rest, len(rest))
            plain = lib.ZSTD_getFrameContentSize(rest, len(rest))
            if lib.ZSTD_isError(size) or not size or plain > 64*1024*1024:
                raise ValueError('invalid native price checkpoint frame')
            out = ctypes.create_string_buffer(plain)
            count = lib.ZSTD_decompress(out, plain, rest, size)
            if lib.ZSTD_isError(count) or count != plain:
                raise ValueError('corrupt native price checkpoint frame')
            lines = (partial + out.raw).split(b'\n')
            partial = lines.pop()
            for line in lines:
                row = json.loads(line)['data']['replay']
                if row['schema'] != 1 or row['kind'] != 'state':
                    raise ValueError('unsupported native price checkpoint schema')
                ctx = row['state']['ctx']
                # Floor to the UTC second: retaining slightly more is safe;
                # rounding nanoseconds up could delete the initial book cut.
                t = dt.datetime.strptime(ctx['time'][:19], '%Y-%m-%dT%H:%M:%S').replace(tzinfo=dt.timezone.utc)
                ns = int(t.timestamp()) * SECOND
                if ns <= cutoff:
                    eligible.append((ns, ctx['height']))
            at += size
        if partial:
            raise ValueError('incomplete native price checkpoint record')
        if eligible:
            # Validate the candidate first, including corrupt/partial frames,
            # even when all native capture buckets have already expired.
            if latest_native_end < cutoff:
                return cutoff, None
            ns, height = max(eligible)
            return min(cutoff, ns), {'path': str(path.relative_to(root)), 'height': height, 'time_ns': ns}
    return cutoff, None


def run_locked(root, days, now_ns, apply, coin_days=None, xyz_keep=None, address_days=None, lite_days=None):
    root = root.resolve(strict=True)
    manifest_path = root / 'manifest.json'
    manifest_text = manifest_path.read_text()
    manifest = json.loads(manifest_text)
    if manifest.get('journal_layout') != 'time-bucket-v3':
        raise ValueError('unsupported market-data root')
    active = {s['session_id'] for s in manifest['shards']}
    coin_days = coin_days or {}
    address_days = address_days or {}
    if lite_days is None:
        lite_days = days
    if days < 1 or any(n < days for n in (lite_days, *coin_days.values(), *address_days.values())):
        raise ValueError('retention extensions must be at least the positive default')
    cutoffs, seeds = {}, {}
    for duration in sorted({days, lite_days, *coin_days.values()}):
        cutoffs[duration], seeds[duration] = native_replay_cutoff(root, now_ns - duration * 86400 * SECOND)
    requested_cutoff = now_ns - days * 86400 * SECOND
    cutoff, native_seed = cutoffs[days], seeds[days]
    coin_cutoffs = {coin_dir(c): cutoffs[n] for c, n in coin_days.items()}
    address_cutoffs = {address.lower(): now_ns - n * 86400 * SECOND for address, n in address_days.items()}
    # A longer Lite window only extends market sessions, not independent auxiliary archives.
    shared_cutoff = min(cutoff, *coin_cutoffs.values()) if coin_cutoffs else cutoff
    summary = {'root': str(root), 'apply': apply, 'retention_days': days,
               'cutoff_utc': dt.datetime.fromtimestamp(cutoff / SECOND, dt.timezone.utc).isoformat(),
               'sessions_pruned': 0, 'sessions_expired': 0, 'sessions_skipped': [],
               'files': 0, 'allocated_bytes': 0, 'logical_bytes': 0, 'failures': [],
               'requested_cutoff_ns': requested_cutoff, 'native_mark_seed': native_seed,
               'coin_retention_days': coin_days, 'address_retention_days': address_days,
               'lite_retention_days': lite_days,
               'effective_cutoffs_ns': cutoffs,
               'native_mark_seeds': seeds, 'shared_cutoff_ns': shared_cutoff,
               'xyz_keep_coins': sorted(xyz_keep) if xyz_keep is not None else None,
               'xyz_sessions_retired': [], 'xyz_mixed_sessions_retained': []}
    plans, sessions, coins, session_cutoffs, scan_cutoffs = {}, {}, set(), {}, {}
    retired_sessions, retired_directories, live_coins = set(), set(), set()
    for directory in (root / '.sessions').iterdir():
        if directory.is_symlink() or not directory.is_dir() or not directory.name.isdigit():
            continue
        try:
            session = Session(root, directory)
            sessions[session.id] = session
            coins.update(coin_dir(c) for c in session.coins)
            if xyz_keep is not None and session.commit.get('closed') is not True:
                live_coins.update(session.coins)
            excluded = {c for c in session.coins if retired_xyz(c, xyz_keep)}
            retire = bool(excluded) and len(excluded) == len(session.coins) and session.commit.get('closed') is True
            if retire:
                retired_sessions.add(session.id)
                retired_directories.update(coin_dir(c) for c in excluded)
                summary['xyz_sessions_retired'].append(session.id)
            # A shared session's index and checkpoints are indivisible.
            minimum = lite_days if lite_days > days and session.mode == 'lite' else days
            duration = max([minimum] + [coin_days.get(c, days) for c in session.coins])
            session_cutoffs[session.id] = cutoffs[duration]
            for coin in session.coins:
                name = coin_dir(coin)
                scan_cutoffs[name] = max(scan_cutoffs.get(name, cutoffs[duration]), cutoffs[duration])
            plan = (session.plan(cutoffs[duration], session.id in active, retire=True) if retire
                    else session.plan(cutoffs[duration], session.id in active))
            if excluded and len(excluded) < len(session.coins) and not (plan and plan.get('expired')):
                summary['xyz_mixed_sessions_retained'].append(session.id)
            if plan:
                plans[session.id] = plan
                print(json.dumps({'planned_session': session.id,
                    'retention_days': duration,
                    'expired': bool(plan.get('expired')), 'first_segment': plan.get('first_segment')}), file=sys.stderr, flush=True)
        except (OSError, ValueError, KeyError, struct.error) as exc:
            summary['sessions_skipped'].append({'session': directory.name, 'reason': str(exc)})
    if manifest_path.read_text() != manifest_text:
        raise ValueError('collector manifest changed during planning; retry next run')
    # Mempool and derived JSONL files can span multiple index segments.
    # Keep the entire UTC bucket containing the first retained publication.
    publish_boundaries = {sid: sessions[sid].event(sessions[sid].location(plan['first_sequence']))[0]
                          for sid, plan in plans.items() if not plan.get('expired')}
    if apply:
        for sid, plan in plans.items():
            atomic_json(sessions[sid].directory / 'retention.json', plan)

    def remove(path):
        if path.is_symlink() or not path.is_file():
            return
        stat = path.stat()
        if apply:
            path.unlink()
        summary['files'] += 1
        summary['logical_bytes'] += stat.st_size
        summary['allocated_bytes'] += stat.st_blocks * 512

    for sid, plan in plans.items():
        session = sessions[sid]
        if plan.get('expired'):
            summary['sessions_expired'] += 1
            # Iterate known index names, avoiding giant directory listings.
            protected_old = plan['context_segments']
            for segment in sorted(set(protected_old)):
                remove(session.index_path(segment))
            for segment in range(plan['previous_first_segment'], session.last + 1):
                remove(session.index_path(segment))
        else:
            summary['sessions_pruned'] += 1
            keep = set(plan['context_segments'])
            prior = plan['cleanup_context_segments']
            for segment in set(prior):
                if segment not in keep:
                    remove(session.index_path(segment))
            for segment in range(plan['cleanup_from_segment'], plan['first_segment']):
                if segment not in keep:
                    remove(session.index_path(segment))

    for coin in sorted(coins):
        directory = root / coin
        if directory.is_symlink() or not directory.is_dir():
            continue
        for bucket in directory.iterdir():
            if (bucket.is_symlink() or not BUCKET.fullmatch(bucket.name) or
                    (coin not in retired_directories and bucket_time(bucket.name) + 300 > scan_cutoffs.get(coin, cutoff) // SECOND)):
                continue
            for entry in os.scandir(bucket):
                bucket_file = MEMPOOL.fullmatch(entry.name) or DERIVED.fullmatch(entry.name)
                if bucket_file:
                    sid = int(bucket_file[1])
                    plan = plans.get(sid)
                    if not plan or (bucket_file.re is DERIVED and coin not in map(coin_dir, sessions[sid].coins)):
                        continue
                    end = (bucket_time(bucket.name) + sessions[sid].meta['saveInterval_s']) * SECOND
                    if sid in retired_sessions or (end <= session_cutoffs[sid] and (plan.get('expired') or end <= publish_boundaries[sid])):
                        remove(Path(entry.path))
                    continue
                match = DATA.fullmatch(entry.name)
                if not match:
                    continue
                sid = int(match[2])
                plan = plans.get(sid)
                if not plan:
                    continue
                end = (bucket_time(bucket.name) + sessions[sid].meta['saveInterval_s']) * SECOND
                if sid not in retired_sessions and end > session_cutoffs[sid]:
                    continue
                path = Path(entry.path)
                if not plan.get('expired'):
                    if match[6] or str(path.relative_to(root)) in plan['protected_files']:
                        continue
                    if not match[3] and int(match[4]) >= plan['first_segment']:
                        continue
                    if match[3] and int(match[4]) >= plan['checkpoint']['locations'][0]['segment']:
                        continue
                remove(path)
    # Unknown session state must never authorize early auxiliary deletion.
    auxiliary_keep = xyz_keep if not summary['sessions_skipped'] else None
    prune_auxiliary(root, cutoff, remove, summary, coin_cutoffs, shared_cutoff,
                    auxiliary_keep, live_coins, address_cutoffs)
    # Keep small session tombstones: old historical manifests can still open
    # them as empty streams, and late-source buckets remain identifiable.
    # Empty timestamp directories stay in place to avoid racing writer opens.
    if apply:
        for sid, plan in plans.items():
            if plan.get('expired'):
                plan['previous_first_segment'] = sessions[sid].last + 1
                plan['context_segments'] = []
            else:
                plan['cleanup_from_segment'] = plan['first_segment']
                plan['cleanup_context_segments'] = []
            atomic_json(sessions[sid].directory / 'retention.json', plan)
    return summary, plans


def prune_auxiliary(root, cutoff, remove, summary, coin_cutoffs=None, shared_cutoff=None,
                    xyz_keep=None, live_coins=(), address_cutoffs=None):
    coin_cutoffs = coin_cutoffs or {}
    address_cutoffs = address_cutoffs or {}
    shared_cutoff = cutoff if shared_cutoff is None else shared_cutoff
    limit = max([cutoff, shared_cutoff, *coin_cutoffs.values()]) // SECOND
    def retired_directory(name):
        coin = 'xyz:' + name[4:] if name.startswith('xyz_') else name
        return retired_xyz(coin, xyz_keep) and coin not in live_coins

    for name in ('markPx', 'markPx_computed', 'replicaActions'):
        channel = root / 'replica' / name
        if channel.is_symlink() or not channel.is_dir():
            continue
        for bucket in channel.iterdir():
            if bucket.is_symlink() or not BUCKET.fullmatch(bucket.name):
                continue
            bucket_end = bucket_time(bucket.name) + 300
            recent_bucket = bucket_end > limit
            if recent_bucket and xyz_keep is None:
                continue
            for path in bucket.iterdir():
                # A late source event may still be replacing an old bucket.
                identity = path.name.removesuffix('.jsonl.zst')
                if name.startswith('markPx') and retired_directory(identity):
                    if path.name.endswith('.jsonl.zst'):
                        remove(path)
                    continue
                if recent_bucket:
                    continue
                boundary = shared_cutoff if identity.startswith('__') else coin_cutoffs.get(identity, cutoff)
                if name == 'replicaActions':
                    boundary = min(boundary, address_cutoffs.get(identity.lower(), boundary))
                if bucket_end * SECOND > boundary:
                    continue
                if path.name.endswith('.jsonl.zst') and not path.is_symlink() and path.stat().st_mtime_ns < boundary:
                    remove(path)
    monitor = root / 'monitor_address'
    if monitor.is_symlink() or not monitor.is_dir():
        return
    for coin in monitor.iterdir():
        if not coin.is_symlink() and coin.is_dir():
            prune_monitor_coin(coin, coin_cutoffs.get(coin.name, cutoff), address_cutoffs,
                               retired_directory(coin.name), remove, summary)


def prune_monitor_coin(coin, coin_cutoff, address_cutoffs, retired, remove, summary):
    address_file = re.compile(r'^0x[0-9a-fA-F]{40}\.(jsonl|snapshot)$')
    anchors = {}
    retained_on_retired_coin = set()
    for bucket in sorted(coin.iterdir(), reverse=True):
        if bucket.is_symlink() or not BUCKET.fullmatch(bucket.name) or not bucket.is_dir():
            continue
        bucket_end = (bucket_time(bucket.name) + 3600) * SECOND
        if not retired and bucket_end > coin_cutoff:
            continue
        for path in bucket.iterdir():
            if path.is_symlink() or not address_file.fullmatch(path.name):
                continue
            address = path.stem.lower()
            if retired and address not in address_cutoffs:
                remove(path)
                continue
            boundary = min(coin_cutoff, address_cutoffs.get(address, coin_cutoff))
            if bucket_end > boundary:
                if retired:
                    retained_on_retired_coin.add(address)
                continue
            # A retired market only needs a baseline while it has in-window records.
            if retired and address not in retained_on_retired_coin:
                if path.stat().st_mtime_ns < boundary:
                    remove(path)
                continue
            # Newest buckets come first. Keep the last pre-window snapshot and
            # every event from its bucket forward, separately for each address.
            if address not in anchors and path.suffix == '.snapshot':
                try:
                    with ArchiveFile(path) as source:
                        value = json.loads(source.read())
                    if (not isinstance(value, dict) or value.get('schema_version') != 1 or
                            value.get('channel') != 'monitorSnapshot' or
                            value.get('monitor_address', '').lower() != address or
                            coin_dir(value.get('coin', '')) != coin.name or
                            not isinstance(value.get('position'), dict) or
                            not isinstance(value.get('openOrders'), list) or
                            not isinstance(value.get('local_time_ns'), int) or
                            not 0 < value['local_time_ns'] < boundary):
                        raise ValueError('invalid monitor checkpoint identity or state')
                    anchors[address] = bucket.name
                except (OSError, ValueError):
                    anchors[address] = ''
                    summary['failures'].append('invalid monitor checkpoint: ' + str(path))
            if anchors.get(address) and bucket.name < anchors[address] and path.stat().st_mtime_ns < boundary:
                remove(path)


def archive_roots(active_path, data_root):
    """Find the configured archive and versioned siblings in the mounted data root.

    Host-absolute aliases are not necessarily resolvable inside Docker. Rebase
    only a recognized archive basename onto its real, non-symlink sibling; the
    manifest and session checks still apply before any files can be removed.
    """
    data_root = data_root.resolve(strict=True)
    roots = set()
    rebased = None
    if active_path.is_symlink() and not active_path.exists():
        target = Path(os.readlink(active_path))
        candidate = data_root / target.name
        if (not target.is_absolute() or active_path.parent.resolve() != data_root or
                not ARCHIVE_ROOT.fullmatch(target.name) or candidate.is_symlink() or
                not candidate.is_dir()):
            raise ValueError('unresolvable market archive alias: ' + str(active_path))
        roots.add(candidate.resolve(strict=True))
        rebased = {'alias': str(active_path), 'target': str(target), 'resolved': str(candidate)}
    elif active_path.exists():
        roots.add(active_path.resolve(strict=True))
    for candidate in data_root.iterdir():
        if not ARCHIVE_ROOT.fullmatch(candidate.name):
            continue
        if candidate.is_symlink() or not candidate.is_dir():
            raise ValueError('invalid versioned archive directory: ' + str(candidate))
        roots.add(candidate.resolve(strict=True))
    for root in sorted(roots):
        manifest = read_json(root / 'manifest.json')
        if manifest.get('journal_layout') != 'time-bucket-v3':
            raise ValueError('unsupported market-data root: ' + str(root))
    return sorted(roots), rebased


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', required=True, type=Path)
    parser.add_argument('--all-versions', action='store_true',
                        help='Also prune versioned archives under --data-root')
    parser.add_argument('--data-root', type=Path,
                        help='Mounted node data directory (defaults to --root parent)')
    parser.add_argument('--days', type=int, default=7)
    parser.add_argument('--lite-days', type=int, help='Minimum retention for Lite market sessions only')
    parser.add_argument('--coin-days', default='', help='Extensions, e.g. BTC=14,ETH=14,HYPE=14; others use --days')
    parser.add_argument('--address-days', default='', help='Per-address extensions for replicaActions and monitor_address, as 0x<40 hex digits>=days')
    parser.add_argument('--address-days-file', type=Path,
                        help='Additional address extensions, one 0x<40 hex digits>=days entry per line')
    parser.add_argument('--xyz-keep', default='', help='Keep these XYZ contracts; retire closed standalone sessions of other XYZ contracts')
    parser.add_argument('--validate-only', action='store_true', help='Validate retention settings without accessing data')
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--now-ns', type=int, help='Fixed time for reproducible offline tests/plans')
    parser.add_argument('--plan-output', type=Path)
    args = parser.parse_args()
    if args.days < 1:
        parser.error('--days must be positive')
    if args.lite_days is not None and args.lite_days < args.days:
        parser.error('--lite-days must not shorten the default retention')
    try:
        coin_days = parse_coin_days(args.coin_days, args.days)
        address_days = parse_address_days(args.address_days, args.days, args.address_days_file)
        xyz_keep = parse_xyz_keep(args.xyz_keep)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    if args.validate_only:
        return
    with open('/tmp/hunter-market-data-prune.lock', 'a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(json.dumps({'skipped': 'another market-data cleanup is running'}))
            return
        now_ns = args.now_ns or time.time_ns()
        if not args.all_versions:
            summary, plans = run(args.root, args.days, now_ns, args.apply, coin_days, xyz_keep, address_days, args.lite_days)
            if args.plan_output:
                atomic_json(args.plan_output, {'summary': summary, 'plans': plans})
            print(json.dumps(summary, sort_keys=True), flush=True)
            if summary['sessions_skipped'] or summary['failures']:
                sys.exit(1)
            return
        roots, rebased = archive_roots(args.root, args.data_root or args.root.parent)
        print(json.dumps({'event': 'market_archive_cleanup_started',
                          'roots': [str(root) for root in roots], 'rebased_alias': rebased,
                          'retention_days': args.days, 'coin_retention_days': coin_days,
                          'address_retention_days': address_days,
                          'xyz_keep_coins': sorted(xyz_keep) if xyz_keep is not None else None,
                          'apply': args.apply}), flush=True)
        results, failures = [], []
        for root in roots:
            try:
                summary, plans = run(root, args.days, now_ns, args.apply, coin_days, xyz_keep, address_days, args.lite_days)
                results.append({'summary': summary, 'plans': plans})
                print(json.dumps(summary, sort_keys=True), flush=True)
                if summary['sessions_skipped'] or summary['failures']:
                    failures.append({'root': str(root), 'reason': 'archive validation failed'})
            except (OSError, ValueError, KeyError, struct.error) as exc:
                failure = {'root': str(root), 'reason': str(exc)}
                failures.append(failure)
                print(json.dumps(failure), file=sys.stderr, flush=True)
        summary = {'event': 'market_archive_cleanup_completed', 'archive_roots': len(roots),
                   'lite_retention_days': args.lite_days or args.days,
                   'coin_retention_days': coin_days,
                   'address_retention_days': address_days,
                   'xyz_keep_coins': sorted(xyz_keep) if xyz_keep is not None else None,
                   'apply': args.apply, 'retention_days': args.days, 'failures': failures,
                   'files': sum(r['summary']['files'] for r in results),
                   'allocated_bytes': sum(r['summary']['allocated_bytes'] for r in results),
                   'logical_bytes': sum(r['summary']['logical_bytes'] for r in results)}
        if args.plan_output:
            atomic_json(args.plan_output, {'summary': summary, 'archives': results,
                                          'rebased_alias': rebased})
        print(json.dumps(summary, sort_keys=True), flush=True)
        if failures:
            sys.exit(1)


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, KeyError, struct.error) as exc:
        print(json.dumps({'error': str(exc)}), file=sys.stderr)
        sys.exit(1)
