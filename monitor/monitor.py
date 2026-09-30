#!/usr/bin/env python3
"""One-second node/system telemetry with a rolling SQLite retention window."""
import argparse
import calendar
import csv
import datetime as dt
import fcntl
import heapq
import json
import math
import os
from pathlib import Path
import re
import shlex
import signal
import sqlite3
import subprocess
import sys
import time

NS = 1_000_000_000
CLOCK_TICKS = os.sysconf('SC_CLK_TCK')
COMMAND_BYTES = 2048
NODE_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = NODE_ROOT / 'data/system-monitor/monitor.sqlite'


def utc(ns):
    seconds, nano = divmod(ns, NS)
    return dt.datetime.fromtimestamp(seconds, dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S') + f'.{nano:09d}Z'


def parse_ns(value):
    value = value.removesuffix('Z').removesuffix('+00:00')
    whole, _, fraction = value.partition('.')
    if fraction and (not fraction.isdigit() or len(fraction) > 9):
        raise ValueError('invalid timestamp fraction')
    seconds = calendar.timegm(dt.datetime.strptime(whole, '%Y-%m-%dT%H:%M:%S').timetuple())
    return seconds * NS + int(fraction.ljust(9, '0') or '0')


def percentile(values, fraction):
    if not values:
        return None
    values = sorted(values)
    at = (len(values) - 1) * fraction
    lo = math.floor(at)
    hi = math.ceil(at)
    return values[lo] + (values[hi] - values[lo]) * (at - lo)


def pressure(text):
    return {row[0]: {k: float(v) if k != 'total' else int(v)
                    for k, v in (part.split('=') for part in row[1:])}
            for row in (line.split() for line in text.splitlines()) if row}


def pressure_delta(current, previous, seconds, kind):
    if current is None or previous is None or kind not in current or kind not in previous:
        return None
    change = current[kind]['total'] - previous[kind]['total']
    return change / (seconds * 10_000) if change >= 0 else None


def disk_delta(current, previous, seconds):
    names = ['read_MB_s', 'write_MB_s', 'total_MB_s', 'read_iops', 'write_iops',
             'r_await_ms', 'w_await_ms', 'aqu_sz', 'util_pct']
    if current is None or previous is None:
        return dict.fromkeys(names)
    delta = [a - b for a, b in zip(current, previous)]
    # In-flight requests (field 9) are a gauge, not a cumulative counter.
    if any(delta[i] < 0 for i in (0, 2, 3, 4, 6, 7, 9, 10)):
        return dict.fromkeys(names)
    read, write = delta[2] * 512 / seconds / 1e6, delta[6] * 512 / seconds / 1e6
    return dict(zip(names, [read, write, read + write, delta[0] / seconds,
        delta[4] / seconds, delta[3] / delta[0] if delta[0] else None,
        delta[7] / delta[4] if delta[4] else None, delta[10] / seconds / 1000,
        delta[9] / seconds / 10]))


def read_text(path, errors, label):
    try:
        return Path(path).read_text()
    except OSError as exc:
        errors.append(f'{label}: {exc.strerror}')
        return None


def counters(text):
    return {key.rstrip(':'): int(value) for key, value in (line.split()[:2] for line in text.splitlines())}


def process_stat(text):
    closing = text.rfind(')')
    rest = text[closing + 2:].split()
    return {'name': text[text.find('(') + 1:closing], 'ppid': int(rest[1]),
            'cpu_ticks': int(rest[11]) + int(rest[12]), 'start_ticks': int(rest[19])}


def scan_processes(proc_root='/proc'):
    result, denied, vanished = {}, 0, 0
    for entry in os.scandir(proc_root):
        if not entry.name.isdigit():
            continue
        try:
            root = Path(entry.path)
            pid = int(entry.name)
            item = {'pid': pid, **process_stat((root / 'stat').read_text()), 'io': None}
            result[pid] = item
            # CPU ranking remains usable when I/O counters cannot be read.
            item['io'] = counters((root / 'io').read_text())
        except PermissionError:
            denied += 1
        except (FileNotFoundError, ProcessLookupError):
            vanished += 1
        except (OSError, ValueError, IndexError):
            vanished += 1
    return result, denied, vanished


def process_activity(current, previous, seconds, previous_boot_ticks):
    activity = []
    for pid, item in current.items():
        old = previous.get(pid)
        if old is not None and old['start_ticks'] != item['start_ticks']:
            old = None
        if old is None and item['start_ticks'] < previous_boot_ticks:
            continue  # An old process newly visible is not a one-second burst.
        row = {'pid': pid, 'ppid': item.get('ppid'), 'start_ticks': item['start_ticks'],
               'name': item['name'], 'new_process': old is None, 'cpu_usage_pct': None,
               'write_MB_s': None, 'read_MB_s': None, 'total_MB_s': None,
               'cancelled_write_MB_s': None}
        ticks = item.get('cpu_ticks')
        before_ticks = old.get('cpu_ticks') if old else 0
        if ticks is not None and before_ticks is not None and ticks >= before_ticks:
            row['cpu_usage_pct'] = (ticks - before_ticks) / CLOCK_TICKS / seconds * 100
        before_io = old.get('io') if old else {}
        if item['io'] is not None and before_io is not None:
            delta = {key: item['io'].get(key, 0) - before_io.get(key, 0)
                     for key in ('write_bytes', 'read_bytes', 'cancelled_write_bytes')}
            if min(delta.values()) >= 0:
                row.update(write_MB_s=delta['write_bytes'] / seconds / 1e6,
                           read_MB_s=delta['read_bytes'] / seconds / 1e6,
                           total_MB_s=(delta['read_bytes'] + delta['write_bytes']) / seconds / 1e6,
                           cancelled_write_MB_s=delta['cancelled_write_bytes'] / seconds / 1e6)
        activity.append(row)
    return activity


def rank_processes(activity, key, count):
    return heapq.nsmallest(count, (row for row in activity if (row[key] or 0) > 0),
                          key=lambda row: (-row[key], row['pid']))


def process_writers(current, previous, seconds, previous_boot_ticks, count):
    return rank_processes(process_activity(current, previous, seconds, previous_boot_ticks),
                          'write_MB_s', count)


def format_command(raw):
    """Bound command storage and mask obvious credential options/assignments."""
    truncated = len(raw) > COMMAND_BYTES
    bounded = raw[:COMMAND_BYTES]
    if bounded.endswith(b'\0'):
        bounded = bounded[:-1]
    argv = bounded.decode('utf-8', errors='replace').split('\0')
    sensitive = {'key', 'privatekey', 'apikey', 'secret', 'secretkey', 'token',
                 'accesstoken', 'authtoken', 'password', 'passwd', 'passphrase',
                 'awssecretaccesskey', 'awssessiontoken', 'authorization'}
    redact_next, redacted = False, False
    for i, arg in enumerate(argv):
        if redact_next:
            argv[i], redact_next, redacted = '[REDACTED]', False, True
            continue
        key, equals, _value = arg.partition('=')
        normalized = key.lstrip('-').lower().replace('-', '').replace('_', '')
        if normalized in sensitive and (equals or arg.startswith('-')):
            if equals:
                argv[i], redacted = key + '=[REDACTED]', True
            else:
                redact_next = True
        elif re.match(r'(?i)^(authorization|proxy-authorization)\s*:', arg):
            argv[i], redacted = arg.split(':', 1)[0] + ': [REDACTED]', True
    return shlex.join(argv), truncated, redacted


def process_details(row, proc_root='/proc'):
    root = Path(proc_root) / str(row['pid'])
    result = {'exe': None, 'command': None, 'command_status': 'unavailable',
              'command_truncated': False, 'command_redacted': False, 'cgroup': None}
    try:
        if process_stat((root / 'stat').read_text())['start_ticks'] != row['start_ticks']:
            result['command_status'] = 'pid_reused'
            return result
        with (root / 'cmdline').open('rb') as f:
            raw = f.read(COMMAND_BYTES + 1)
        command, truncated, redacted = format_command(raw) if raw else (None, False, False)
        try:
            result['exe'] = os.readlink(root / 'exe').removesuffix(' (deleted)')
        except OSError:
            pass
        try:
            result['cgroup'] = next((line[3:] for line in (root / 'cgroup').read_text().splitlines()
                                     if line.startswith('0::')), None)
        except OSError:
            pass
        # Never attach another process's command to counters from a recycled PID.
        if process_stat((root / 'stat').read_text())['start_ticks'] != row['start_ticks']:
            return {**result, 'exe': None, 'cgroup': None, 'command_status': 'pid_reused'}
        result.update(command=command, command_status='ok' if raw else 'empty',
                      command_truncated=truncated, command_redacted=redacted)
        if result['exe']:
            result['name'] = Path(result['exe']).name
    except PermissionError:
        result.update(exe=None, cgroup=None, command_status='permission_denied')
    except (OSError, ValueError, IndexError):
        result.update(exe=None, cgroup=None, command_status='exited_or_unreadable')
    return result


def process_rankings(current, previous, seconds, previous_boot_ticks, count):
    activity = process_activity(current, previous, seconds, previous_boot_ticks)
    rankings = {name: rank_processes(activity, key, count) for name, key in
                [('top_cpu', 'cpu_usage_pct'), ('top_io', 'total_MB_s'), ('top_writers', 'write_MB_s')]}
    # Shared winners need just one command/exe/cgroup lookup per sample. Refresh
    # every sample because exec() can change a command without changing start ticks.
    selected = {(row['pid'], row['start_ticks']): row for rows in rankings.values() for row in rows}
    for row in selected.values():
        row.update(process_details(row))
    return rankings


class NodeContainer:
    def __init__(self, name):
        self.name = name
        self.last_checked = -100.0
        self.identity = None
        self.path = None
        self.error = None

    def resolve(self):
        if time.monotonic() - self.last_checked < 10 and self.path and self.path.exists():
            return
        self.last_checked = time.monotonic()
        self.identity = self.path = self.error = None
        try:
            output = subprocess.run(['docker', 'inspect', '--format',
                '{{.State.Running}} {{.State.Pid}} {{.Id}}', self.name],
                capture_output=True, text=True, timeout=2, check=True).stdout.split()
            running, pid, identity = output
            if running != 'true':
                raise ValueError('container is not running')
            relative = next(line[3:] for line in Path(f'/proc/{pid}/cgroup').read_text().splitlines()
                            if line.startswith('0::'))
            self.identity = identity
            self.path = Path('/sys/fs/cgroup') / relative.lstrip('/')
        except (OSError, ValueError, StopIteration, subprocess.SubprocessError):
            self.error = 'cannot resolve running node container/cgroup'


def snapshot(device, container):
    started = time.monotonic_ns()
    container.resolve()
    errors = [container.error] if container.error else []
    wall, mono = time.time_ns(), time.monotonic_ns()
    boot_ticks = int(time.clock_gettime(time.CLOCK_BOOTTIME) * CLOCK_TICKS)
    raw_disk = read_text(f'/sys/class/block/{device}/stat', errors, 'disk')
    raw_cpu = read_text('/proc/stat', errors, 'cpu')
    raw_memory = read_text('/proc/meminfo', errors, 'memory')
    host_io = read_text('/proc/pressure/io', errors, 'host io pressure')
    host_cpu = read_text('/proc/pressure/cpu', errors, 'host cpu pressure')
    node = {'identity': container.identity, 'pid': None, 'start_ticks': None}
    if container.path:
        node['cgroup'] = str(container.path)
        for key in ('io.pressure', 'cpu.pressure', 'cpu.stat', 'io.stat', 'io.max'):
            node[key] = read_text(container.path / key, errors, 'node ' + key)
    # Capture device and cgroup counters together, before the slower PID scan.
    scan_started = time.monotonic_ns()
    processes, denied, vanished = scan_processes()
    process_scan_ms = (time.monotonic_ns() - scan_started) / 1e6
    if container.path:
        candidates = []
        expected = '/' + str(container.path.relative_to('/sys/fs/cgroup'))
        for item in processes.values():
            if item['name'] != 'hl-node':
                continue
            try:
                membership = Path(f'/proc/{item["pid"]}/cgroup').read_text().splitlines()
                if '0::' + expected in membership:
                    candidates.append(item)
            except OSError:
                continue
        if candidates:
            chosen = max(candidates, key=lambda value: value['start_ticks'])
            node.update(pid=chosen['pid'], start_ticks=chosen['start_ticks'])
        node['process_count'] = len(candidates)
    self_memory = read_text('/proc/self/statm', errors, 'monitor memory')
    rss_mib = int(self_memory.split()[1]) * os.sysconf('SC_PAGE_SIZE') / 1024**2 if self_memory else None
    return {'wall': wall, 'mono': mono, 'boot_ticks': boot_ticks,
            'disk': [int(v) for v in raw_disk.split()] if raw_disk else None,
            'cpu': [int(v) for v in raw_cpu.splitlines()[0].split()[1:9]] if raw_cpu else None,
            'memory': counters(raw_memory) if raw_memory else {},
            'host_io': pressure(host_io) if host_io else None,
            'host_cpu': pressure(host_cpu) if host_cpu else None,
            'processes': processes, 'node': node, 'errors': errors,
            'process_denied': denied, 'process_vanished': vanished,
            'monitor_cpu_ns': time.process_time_ns(), 'monitor_rss_MiB': rss_mib,
            'process_scan_ms': process_scan_ms,
            'collection_ms': (time.monotonic_ns() - started) / 1e6}


def build_metrics(current, previous, device, top_count):
    started = time.monotonic_ns()
    seconds = (current['mono'] - previous['mono']) / NS
    metrics = {'metrics_version': 2, 'interval_s': seconds, 'collection_ms': current['collection_ms'],
               'process_scan_ms': current['process_scan_ms'],
               'device': device, 'disk': disk_delta(current['disk'], previous['disk'], seconds)}
    system = dict.fromkeys(('cpu_busy_pct', 'iowait_pct', 'steal_pct'))
    for prefix, key, kinds in [('io', 'host_io', ('some', 'full')), ('cpu', 'host_cpu', ('some',))]:
        for kind in kinds:
            system[prefix + '_' + kind + '_pct'] = pressure_delta(current[key], previous[key], seconds, kind)
    if current['cpu'] and previous['cpu']:
        delta = [a - b for a, b in zip(current['cpu'], previous['cpu'])]
        total = sum(delta)
        if total > 0 and min(delta) >= 0:
            system.update(cpu_busy_pct=(total - delta[3] - delta[4]) / total * 100,
                          iowait_pct=delta[4] / total * 100, steal_pct=delta[7] / total * 100)
    system['dirty_MiB'] = current['memory'].get('Dirty', 0) / 1024
    system['writeback_MiB'] = current['memory'].get('Writeback', 0) / 1024
    metrics['system'] = system
    now, old = current['node'], previous['node']
    node = {key: now.get(key) for key in ('identity', 'cgroup', 'pid', 'start_ticks', 'process_count')}
    node['io_max'] = now.get('io.max')
    same = now.get('identity') is not None and now.get('identity') == old.get('identity')
    for kind in ('io', 'cpu'):
        key = kind + '.pressure'
        present = pressure(now[key]) if now.get(key) else None
        before = pressure(old[key]) if same and old.get(key) else None
        for state in ('some', 'full'):
            node[kind + '_' + state + '_pct'] = pressure_delta(present, before, seconds, state)
        node[kind + '_pressure'] = present
    node['cpu_usage_pct'] = None
    if same and now.get('cpu.stat') and old.get('cpu.stat'):
        delta = counters(now['cpu.stat'])['usage_usec'] - counters(old['cpu.stat'])['usage_usec']
        if delta >= 0:
            node['cpu_usage_pct'] = delta / seconds / 10_000
    metrics['node'] = node
    metrics.update(process_rankings(current['processes'], previous['processes'], seconds,
                                    previous['boot_ticks'], top_count))
    metrics['monitor'] = {'pid': os.getpid(), 'rss_MiB': current['monitor_rss_MiB'],
                          'cpu_usage_pct': (current['monitor_cpu_ns'] - previous['monitor_cpu_ns'])
                          / NS / seconds * 100}
    metrics['health'] = {'errors': current['errors'], 'processes_seen': len(current['processes']),
                         'process_permission_denied': current['process_denied'],
                         'processes_disappeared': current['process_vanished'],
                         'sample_overrun': seconds > 1.5,
                         'wall_clock_step': abs((current['wall'] - previous['wall']) / NS - seconds) > 0.25}
    metrics['collection_ms'] += (time.monotonic_ns() - started) / 1e6
    return metrics


class BlockTail:
    """Follow today/yesterday, tolerating partial lines, midnight and inode changes."""
    def __init__(self, directory):
        self.directory = Path(directory)
        self.files = {}
        self.last_begin_ns = None

    def read(self, now_ns):
        today = dt.datetime.fromtimestamp(now_ns / NS, dt.timezone.utc).date()
        names = [(today - dt.timedelta(days=n)).strftime('%Y%m%d') for n in (1, 0)]
        self.files = {k: v for k, v in self.files.items() if k in names}
        result, invalid, backlog, found, errors = [], 0, 0, 0, []
        for name in names:
            path = self.directory / name
            try:
                with path.open('rb') as f:
                    stat = os.fstat(f.fileno())
                    identity = (stat.st_dev, stat.st_ino)
                    state = self.files.get(name)
                    if state is None:
                        offset = max(0, stat.st_size - 256 * 1024)
                        if offset:
                            f.seek(offset)
                            offset += len(f.readline())
                    elif state[0] != identity or state[1] > stat.st_size:
                        offset = 0
                    else:
                        offset = state[1]
                    f.seek(offset)
                    data = f.read(4 * 1024 * 1024)
                    complete = data.rfind(b'\n') + 1
                    if not complete and len(data) == 4 * 1024 * 1024:
                        complete = len(data)
                        invalid += 1
                    else:
                        for line in data[:complete].splitlines():
                            try:
                                row = json.loads(line)
                                begin = parse_ns(row['begin_block_wall_time'])
                                origin = parse_ns(row['block_time'])
                                apply = float(row['apply_duration'])
                                if not math.isfinite(apply) or apply < 0:
                                    raise ValueError('invalid apply duration')
                                result.append((begin, int(row['height']), begin - origin, round(apply * NS)))
                                self.last_begin_ns = max(self.last_begin_ns or begin, begin)
                            except (ValueError, KeyError, TypeError):
                                invalid += 1
                    self.files[name] = (identity, offset + complete)
                    backlog += max(0, stat.st_size - offset - len(data))
                    found += 1
            except FileNotFoundError:
                continue
            except OSError as exc:
                errors.append(f'{name}: {exc.strerror}')
        return result, {'files_available': found, 'invalid_lines': invalid, 'backlog_bytes': backlog,
                        'read_errors': errors,
                        'last_block_age_s': max(0, (now_ns - self.last_begin_ns) / NS) if self.last_begin_ns else None}


class Store:
    def __init__(self, path):
        self.connection = sqlite3.connect(path, timeout=5)
        self.connection.row_factory = sqlite3.Row
        self.last_cleanup_mono = None
        version = self.connection.execute('PRAGMA user_version').fetchone()[0]
        if version not in (0, 1):
            raise ValueError('unsupported monitor database schema')
        self.connection.executescript('''
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            PRAGMA cache_size=-8192;
            PRAGMA wal_autocheckpoint=256;
            PRAGMA journal_size_limit=4194304;
            CREATE TABLE IF NOT EXISTS samples (
                end_ns INTEGER PRIMARY KEY, start_ns INTEGER NOT NULL, utc TEXT NOT NULL,
                metrics TEXT NOT NULL, block_count INTEGER NOT NULL DEFAULT 0,
                first_height INTEGER, last_height INTEGER,
                ingress_p50_ms REAL, ingress_p95_ms REAL, ingress_max_ms REAL,
                apply_p95_ms REAL, apply_max_ms REAL, timing_updated_ns INTEGER);
            CREATE TABLE IF NOT EXISTS blocks (
                begin_ns INTEGER NOT NULL, height INTEGER NOT NULL,
                ingress_ns INTEGER NOT NULL, apply_ns INTEGER NOT NULL,
                PRIMARY KEY (begin_ns, height)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS maintenance (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            PRAGMA user_version=1;
        ''')

    def cleanup(self, now_ns, mono_ns, retention_ns, interval_s=300):
        if self.last_cleanup_mono is not None and mono_ns - self.last_cleanup_mono < interval_s * NS:
            return None
        cutoff = now_ns - retention_ns
        with self.connection:
            samples = self.connection.execute('DELETE FROM samples WHERE end_ns < ?', (cutoff,)).rowcount
            blocks = self.connection.execute('DELETE FROM blocks WHERE begin_ns < ?', (cutoff,)).rowcount
            report = {'utc': utc(now_ns), 'cutoff_utc': utc(cutoff), 'interval_s': interval_s,
                      'retention_hours': retention_ns / NS / 3600,
                      'samples_deleted': samples, 'blocks_deleted': blocks}
            self.connection.execute('INSERT OR REPLACE INTO maintenance VALUES (?,?)',
                                    ('last_cleanup', json.dumps(report)))
        self.last_cleanup_mono = mono_ns
        return report

    def append(self, start, end, metrics, blocks, retention_ns):
        db = self.connection
        cutoff = end - retention_ns
        with db:
            db.execute('INSERT INTO samples(end_ns,start_ns,utc,metrics) VALUES (?,?,?,?)',
                       (end, start, utc(end), json.dumps(metrics, separators=(',', ':'), allow_nan=False)))
            changed = {end}
            for block in blocks:
                if block[0] < cutoff:
                    continue
                inserted = db.execute('INSERT OR IGNORE INTO blocks VALUES (?,?,?,?)', block).rowcount
                if not inserted:
                    continue
                window = db.execute('SELECT end_ns,start_ns FROM samples WHERE end_ns>? ORDER BY end_ns LIMIT 1',
                                    (block[0],)).fetchone()
                if window and window['start_ns'] <= block[0]:
                    changed.add(window['end_ns'])
            for target in changed:
                begin = db.execute('SELECT start_ns FROM samples WHERE end_ns=?', (target,)).fetchone()[0]
                events = db.execute('SELECT * FROM blocks WHERE begin_ns>=? AND begin_ns<?', (begin, target)).fetchall()
                ingress = [row['ingress_ns'] / 1e6 for row in events]
                apply = [row['apply_ns'] / 1e6 for row in events]
                heights = [row['height'] for row in events]
                db.execute('''UPDATE samples SET block_count=?,first_height=?,last_height=?,
                    ingress_p50_ms=?,ingress_p95_ms=?,ingress_max_ms=?,apply_p95_ms=?,apply_max_ms=?,
                    timing_updated_ns=? WHERE end_ns=?''',
                    (len(events), min(heights, default=None), max(heights, default=None),
                     percentile(ingress, .5), percentile(ingress, .95), max(ingress, default=None),
                     percentile(apply, .95), max(apply, default=None), end, target))


def read_status(path):
    with sqlite3.connect(f'{path.resolve().as_uri()}?mode=ro', uri=True, timeout=5) as db:
        db.row_factory = sqlite3.Row
        first, last, count = db.execute('SELECT min(end_ns),max(end_ns),count(*) FROM samples').fetchone()
        result = {'database': str(path), 'samples': count, 'first_utc': utc(first) if first else None,
                  'last_utc': utc(last) if last else None,
                  'sample_age_s': (time.time_ns() - last) / NS if last else None}
        latest = db.execute('SELECT * FROM samples ORDER BY end_ns DESC LIMIT 1').fetchone()
        if latest:
            result['latest'] = dict(latest)
            result['latest']['metrics'] = json.loads(result['latest']['metrics'])
        maintenance = db.execute("SELECT value FROM maintenance WHERE key='last_cleanup'").fetchone()
        result['last_cleanup'] = json.loads(maintenance[0]) if maintenance else None
        print(json.dumps(result, indent=2))


def export_csv(path, destination, minutes):
    with sqlite3.connect(f'{path.resolve().as_uri()}?mode=ro', uri=True, timeout=5) as db:
        db.row_factory = sqlite3.Row
        cursor = db.execute('SELECT * FROM samples WHERE end_ns>=? ORDER BY end_ns',
                            (time.time_ns() - int(minutes * 60 * NS),))
        with destination.open('x', newline='') as out:
            writer = None
            for row in cursor:
                record = {k: row[k] for k in row.keys() if k != 'metrics'}
                values = json.loads(row['metrics'])
                for key in ('metrics_version', 'interval_s', 'collection_ms', 'process_scan_ms', 'device'):
                    record[key] = values.get(key)
                for section in ('disk', 'system', 'node'):
                    for key, value in values[section].items():
                        if key not in ('io_pressure', 'cpu_pressure') and not isinstance(value, dict):
                            record[section + '_' + key] = value
                for section in ('top_cpu', 'top_io', 'top_writers'):
                    record[section + '_json'] = json.dumps(values.get(section, []), separators=(',', ':'))
                record['monitor_json'] = json.dumps(values.get('monitor', {}), separators=(',', ':'))
                record['health_json'] = json.dumps(values['health'], separators=(',', ':'))
                if writer is None:
                    writer = csv.DictWriter(out, fieldnames=list(record))
                    writer.writeheader()
                writer.writerow(record)


def run(args):
    args.database.parent.mkdir(parents=True, exist_ok=True)
    with args.database.with_suffix('.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        store = Store(args.database)
        retention_ns = args.retention_hours * 3600 * NS
        store.cleanup(time.time_ns(), time.monotonic_ns(), retention_ns, args.cleanup_seconds)
        tail = BlockTail(args.blocks)
        container = NodeContainer(args.container)
        stopping = False
        def stop(_signal, _frame):
            nonlocal stopping
            stopping = True
        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        previous = snapshot(args.device, container)
        latest = store.connection.execute('SELECT max(end_ns) FROM samples').fetchone()[0]
        last_written = latest or previous['wall']
        print(f'monitor started: database={args.database} retention_hours={args.retention_hours} '
              f'cleanup_seconds={args.cleanup_seconds}', flush=True)
        due = time.monotonic() + 1
        samples = 0
        try:
            while not stopping and (not args.samples or samples < args.samples):
                time.sleep(max(0, due - time.monotonic()))
                if stopping:
                    break
                current = snapshot(args.device, container)
                blocks, tail_health = tail.read(current['wall'])
                metrics = build_metrics(current, previous, args.device, args.top_processes)
                metrics['health']['block_log'] = tail_health
                if current['wall'] <= previous['wall'] or previous['wall'] < last_written:
                    # Never manufacture overlapping intervals after a backwards clock step.
                    previous = current
                    due = time.monotonic() + 1
                    continue
                store.append(previous['wall'], current['wall'], metrics, blocks,
                             retention_ns)
                last_written = current['wall']
                store.cleanup(current['wall'], current['mono'], retention_ns, args.cleanup_seconds)
                previous = current
                samples += 1
                due += 1
                if due < time.monotonic():
                    due = time.monotonic() + 1
        finally:
            store.connection.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            store.connection.close()
            print('monitor stopped', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database', type=Path, default=DEFAULT_DB)
    parser.add_argument('--blocks', type=Path, default=NODE_ROOT / 'data/node_fast_block_times')
    parser.add_argument('--device', default='nvme0n1')
    parser.add_argument('--container', default='hyperliquid-mainnet-node-1')
    parser.add_argument('--retention-hours', type=int, default=24)
    parser.add_argument('--cleanup-seconds', type=int, default=300)
    parser.add_argument('--top-processes', '--top-writers', dest='top_processes', type=int, default=5,
                        help='Entries in each CPU, total I/O and write ranking (default: 5)')
    parser.add_argument('--samples', type=int, default=0, help='Stop after N samples; zero runs continuously')
    parser.add_argument('--status', action='store_true')
    parser.add_argument('--export-csv', type=Path)
    parser.add_argument('--minutes', type=float, default=60)
    args = parser.parse_args()
    if (not 1 <= args.retention_hours <= 168 or not 1 <= args.top_processes <= 50 or
            args.samples < 0 or args.minutes <= 0 or args.cleanup_seconds < 1):
        parser.error('invalid retention, process count, sample count or export window')
    if not args.device or '/' in args.device:
        parser.error('device must be a block device name')
    if args.status:
        read_status(args.database)
    elif args.export_csv:
        export_csv(args.database, args.export_csv, args.minutes)
    else:
        run(args)


if __name__ == '__main__':
    main()
