"""On-disk cache of each instrument's grids, so a restart only downloads the missing tail
(this keeps start-up fast and far below Binance's REST weight limits). Plain JSON, git-ignored."""
from __future__ import annotations

import math
import os
import re
import time
from pathlib import Path

from . import clock, jsonutil
from .series import Instrument, NaN

# 2: a step its feed did not cover is never flagged live (it is empty until back-filled). A version-1
# cache can hold a sleep's or an outage's flat stretch flagged live (25 Nov: Bitcoin flat for 26
# steps), so its whole range is downloaded again once.
# 3: an ETF's steps outside its regular session hold the session's last close. Older caches can hold
# pre- and post-market bars there (carried over nights and weekends): they are rewritten on loading.
# 4: ... and none of them is empty: a download with no bar for an ETF (a weekend, a holiday, before its
# first print) carried nothing, so older caches can hold an empty night or weekend: filled on loading
# (any version: a start-up download that failed until after the first roll left them empty too).
# 5: ... and an ETF's sessions that a sleep or an outage from before its first trade of a run passed over
# are a gap, not its last close carried (not live, no gap, never fetched): an ETF's cache of format 4 or
# older can hold such sessions, so its whole range is downloaded again once.
VERSION = 5


def _file(dirpath: Path, inst: Instrument) -> Path:
    safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", inst.key)
    return dirpath / f"{safe}.json"


def _pack(vals) -> list:
    """NaN as null (JSON has no NaN); the floats as they are (rounding each one was half of a save's
    time, for files no smaller)."""
    return [None if (v != v) else v for v in vals]


def _oldest_first(ring, last_k: int, size: int) -> list:
    """A ring buffer's steps last_k - size + 1 .. last_k, oldest first (slices, not a get per step:
    the final save at a stop took seconds on a busy PC)."""
    i = (last_k + 1) % size
    return list(ring[i:] + ring[:i])


def _rings(inst: Instrument) -> list:
    return [r for r in (inst.g1, inst.g5, inst.v5) if r is not None]


def _meta(inst: Instrument) -> tuple:
    """What the cache keeps besides the grids: its gaps and how far back its downloads reach."""
    return tuple(sorted((n, h) for n, h in inst.holes.items() if h is not None)), inst.dl_from


def _remark(rings, marks) -> None:
    """A write that failed: what it took as written is marked again (with what was marked since)."""
    for r, m in zip(rings, marks):
        if m is not None and (r.dirty is None or m < r.dirty):
            r.dirty = m


def save(dirpath: Path, inst: Instrument) -> bool:
    if inst.g5.last_k is None and inst.g1.last_k is None:
        return False                    # (minutes only, no 5-minute step yet: a file too, for the journal)
    dirpath.mkdir(parents=True, exist_ok=True)
    # what is written from here on is marked again (the journal's next entry); a failed save marks
    # back what it took
    rings = _rings(inst)
    marks = [r.dirty for r in rings]
    for r in rings:
        r.dirty = None
    meta = _meta(inst)
    gen = f"{time.time():.6f}.{os.getpid()}"
    try:
        out = {"v": VERSION, "key": inst.key, "gen": gen}
        for name in ("g1", "g5"):
            g = getattr(inst, name)
            if g.last_k is None:
                continue
            k0 = g.last_k - g.size + 1
            vals = _oldest_first(g.vals, g.last_k, g.size)
            live = _oldest_first(g.live, g.last_k, g.size)
            # trim leading unknowns
            i = next((n for n, v in enumerate(vals) if v == v), len(vals))
            out[name] = {"k0": k0 + i, "c": _pack(vals[i:]), "l": live[i:]}
        if inst.v5 is not None and inst.v5.last_k is not None:
            v = inst.v5
            k0 = v.last_k - v.size + 1
            qs, tbs = _oldest_first(v.q, v.last_k, v.size), _oldest_first(v.tb, v.last_k, v.size)
            i = next((n for n, x in enumerate(qs) if x == x), len(qs))
            out["v5"] = {"k0": k0 + i, "q": _pack(qs[i:]), "tb": _pack(tbs[i:])}
        # the gaps a download has yet to fill: an old cache's one-time whole download (mark_holes) is a
        # gap at its first value that nothing in the data shows, so a stop before it succeeded lost it
        holes = dict(meta[0])
        if holes:
            out["holes"] = holes
        # how far back real downloads reach (None: never; a cache of only live minutes)
        out["from"] = inst.dl_from
        # this process's own temporary file: a copy started while this one still saves (the port is
        # free by then) must not write into the same one
        tmp = _file(dirpath, inst).with_suffix(f".{os.getpid()}.tmp")
        tmp.write_bytes(jsonutil.dumps_compact_bytes(out))
        for wait in (0.05, 0.1, 0.2, 0.4, None):
            try:
                tmp.replace(_file(dirpath, inst))
                break
            except PermissionError:
                # Windows refuses while another process has the file open (a copy loading it at its
                # start): try again shortly, and leave no temporary file behind if it stays refused
                if wait is None:
                    tmp.unlink(missing_ok=True)
                    raise
                time.sleep(wait)
    except BaseException:
        _remark(rings, marks)
        raise
    inst._cache_gen, inst._saved_meta = gen, meta
    return True


# ── the journal: what changed since each cache file was written ─────────────────────────────────────
# Each minute (and at a close) the steps written since, with the gaps and download reach, are appended
# to this process's journal, one line, made against each file's generation: a close writes one small
# file instead of every instrument's (Windows ends the process about 4.5 s after a console window is
# closed, saved or not: on a busy PC the whole save took up to 1.5 s, and a forced end lost up to the 10
# minutes since the last full save). The load applies a file's own entries after it; a full save of
# every instrument makes them all older than the files.
JOURNAL_GLOB = "journal.*.jsonl"
JOURNAL_MAX_AGE = 40 * 86400.0               # (a journal of an ended copy kept for files it did not save)


def _journal_file(dirpath: Path) -> Path:
    return dirpath / f"journal.{os.getpid()}.jsonl"


def _steps(ring, k0: int, last_k: int, size: int) -> list:
    """A ring buffer's steps k0 .. last_k (at most `size`), oldest first."""
    n = last_k - k0 + 1
    i = k0 % size
    if i + n <= size:
        return list(ring[i:i + n])
    return list(ring[i:]) + list(ring[:i + n - size])


def journal_entry(inst: Instrument):
    """(entry, undo): what changed in `inst` since its cache file or its last entry was written: the
    steps from the oldest one written since, its gaps and download reach. None: nothing changed, or it
    has no cache file of this format yet (its next full save writes one). The marks are taken here (a
    step written meanwhile is marked again, for the next entry); `undo()` puts them back if the entry
    is not written."""
    gen = inst._cache_gen
    if gen is None:
        return None
    rings = _rings(inst)
    marks = [r.dirty for r in rings]
    for r in rings:
        r.dirty = None
    out: dict = {"b": gen}
    for name, r, m in zip(("g1", "g5", "v5"), rings, marks):
        if m is None or r.last_k is None:
            continue
        k0 = max(m, r.last_k - r.size + 1)
        if name == "v5":
            out[name] = {"k0": k0, "q": _pack(_steps(r.q, k0, r.last_k, r.size)),
                         "tb": _pack(_steps(r.tb, k0, r.last_k, r.size))}
        else:
            out[name] = {"k0": k0, "c": _pack(_steps(r.vals, k0, r.last_k, r.size)),
                         "l": _steps(r.live, k0, r.last_k, r.size)}
    meta, before = _meta(inst), inst._saved_meta
    if len(out) == 1 and meta == before:
        return None
    out["h"], out["f"] = dict(meta[0]), inst.dl_from
    inst._saved_meta = meta

    def undo():
        _remark(rings, marks)
        inst._saved_meta = before
    return out, undo


def append_journal(dirpath: Path, entries: dict, now: float) -> int:
    """One line of entries ({instrument key: journal entry}) appended to this process's journal and
    flushed to the disk (a power cut keeps it). Returns the bytes written."""
    if not entries:
        return 0
    dirpath.mkdir(parents=True, exist_ok=True)
    line = jsonutil.dumps_compact_bytes({"t": now, "i": entries}) + b"\n"
    with open(_journal_file(dirpath), "ab") as f:
        f.write(line)
        f.flush()
        os.fsync(f.fileno())
    return len(line)


_journals: dict = {}


def _journal_entries(dirpath: Path) -> dict:
    """{instrument key: [entry, ...] in the order written} from every journal in the folder (this
    process's and those of copies that ended), read once while they are unchanged. A line cut short (a
    process ended while writing it) is skipped."""
    sig = []
    try:
        files = sorted(dirpath.glob(JOURNAL_GLOB))
        for f in files:
            st = f.stat()
            sig.append((f.name, st.st_size, st.st_mtime_ns))
    except OSError:
        return {}
    hit = _journals.get(str(dirpath))
    if hit is not None and hit[0] == sig:
        return hit[1]
    rows = []
    for f in files:
        try:
            rows.extend(_rows(f.read_bytes()))
        except OSError:
            continue
    rows.sort(key=lambda r: r[0])
    by_key: dict = {}
    for _, key, e in rows:
        by_key.setdefault(key, []).append(e)
    _journals[str(dirpath)] = (sig, by_key)
    return by_key


JOURNAL_RUNNING_MAX_AGE = 86400.0             # (a running copy writes its journal each minute)


def clean_journals(dirpath: Path, saved: set, failed: set = frozenset()) -> int:
    """After a full save of every instrument (`saved`: their keys; `failed`: those whose file was not
    replaced), what the journals hold of the instruments just written is older than their files; of an
    instrument this process does not have (a stock a copy that ended had picked) it is dropped: picked
    again, a stock downloads from its newest cached value, so at most those minutes are fetched again.
    (Kept for an ended copy, such a journal stayed up to 40 days and was read again at every full save
    and every picked stock's load: one more for each run that ended with a pick.) What is left, the
    entries of an instrument whose file was not replaced (they apply to its older file), moves into this
    process's journal, merged into one entry per instrument and file: one file Windows kept refusing to
    replace had left every minute's line of every instrument in it for as long as the refusal held. A
    running copy's journal is its own (one untouched for a day is not: a process id used again).
    Returns how many files were removed."""
    now = time.time()
    try:
        files = list(dirpath.glob(JOURNAL_GLOB))
    except OSError:
        return 0
    own, rows, done = _journal_file(dirpath), [], []
    for f in files:
        parts = f.name.split(".")
        pid = int(parts[1]) if len(parts) == 3 and parts[1].isdigit() else None
        try:
            if f != own and pid is not None and _alive(pid) and now - f.stat().st_mtime < JOURNAL_RUNNING_MAX_AGE:
                continue
            if failed:
                rows.extend(r for r in _rows(f.read_bytes()) if r[1] in failed and now - r[0] < JOURNAL_MAX_AGE)
            done.append(f)
        except OSError:
            pass                                      # (unread: left as it is)
    kept = False
    if rows:
        # written before the files it replaces are removed (a stop in between leaves entries twice:
        # applied again, an entry changes nothing)
        tmp = own.with_suffix(".tmp")
        try:
            tmp.write_bytes(b"".join(jsonutil.dumps_compact_bytes({"t": t, "i": {key: e}}) + b"\n"
                                     for t, key, e in _merged(rows)))
            tmp.replace(own)
            kept = True
        except OSError:
            tmp.unlink(missing_ok=True)
            return 0                                  # (nothing removed that was not moved)
    n = 0
    for f in done:
        if kept and f == own:
            continue
        try:
            f.unlink()
            n += 1
        except OSError:
            pass
    _journals.pop(str(dirpath), None)
    return n


def _rows(raw: bytes) -> list:
    """[(time, instrument key, entry)] of a journal's lines (a line cut short is skipped)."""
    out = []
    for line in raw.split(b"\n"):
        if not line.strip():
            continue
        try:
            d = jsonutil.loads(line)
            t, items = float(d["t"]), list(d["i"].items())
        except (ValueError, KeyError, TypeError, AttributeError):
            continue
        out.extend((t, key, e) for key, e in items if isinstance(e, dict))
    return out


def _merged(rows: list) -> list:
    """[(time, key, entry)]: an instrument's entries made against one file, one after another, as one
    entry (the steps written last win; the gaps and download reach of the last one), at the time of the
    last one. Each entry starts at or before the step after the previous one's end: the steps are one run."""
    by: dict = {}
    for t, key, e in sorted(rows, key=lambda r: r[0]):
        by.setdefault((key, e.get("b")), []).append((t, e))
    out = []
    for (key, b), es in by.items():
        m: dict = {"b": b}
        for name, cols in (("g1", ("c", "l")), ("g5", ("c", "l")), ("v5", ("q", "tb"))):
            steps: dict = {}
            for _, e in es:
                part = e.get(name)
                if isinstance(part, dict):
                    for i, vals in enumerate(zip(*(part.get(c) or [] for c in cols))):
                        steps[part["k0"] + i] = vals
            if steps:
                k0, k1 = min(steps), max(steps)
                blank = (None, False) if name != "v5" else (None, None)
                m[name] = {"k0": k0, **{c: [steps.get(k, blank)[j] for k in range(k0, k1 + 1)]
                                        for j, c in enumerate(cols)}}
        last = es[-1][1]
        for f in ("h", "f"):
            if f in last:
                m[f] = last[f]
        out.append((es[-1][0], key, m))
    return sorted(out, key=lambda r: r[0])


def _put_steps(g, part: dict, now: float) -> None:
    k_now = int(now // g.step)
    for n, (v, lv) in enumerate(zip(part["c"], part["l"])):
        k = part["k0"] + n
        if k >= k_now or k <= k_now - g.size:
            continue
        g.put(k, NaN if v is None else float(v), bool(lv))


def _put_volumes(v5, part: dict, now: float) -> None:
    k_now = int(now // v5.step)
    for n, (q, tb) in enumerate(zip(part["q"], part["tb"])):
        k = part["k0"] + n
        if k >= k_now or k <= k_now - v5.size:
            continue
        v5.put(k, NaN if q is None else q, NaN if tb is None else tb)


DAILY_FILE = "daily.json"


def save_daily(dirpath: Path, insts) -> int:
    """Every instrument's daily closes (series.Daily, the 1M window's σ) in one small file, written
    after each daily download (they change once a day: the final save at a close has none of them to
    write). Returns the instruments written."""
    out = {}
    for i in insts:
        d = i.daily
        if not d.rows:
            continue
        days = sorted(d.rows)
        out[i.key] = {"d": days, "c": [d.rows[k][0] for k in days], "q": _pack([d.rows[k][1] for k in days]),
                      "at": d.fetched_at, "src": d.source, "own": d.own}
    dirpath.mkdir(parents=True, exist_ok=True)
    p = dirpath / DAILY_FILE
    tmp = p.with_suffix(f".{os.getpid()}.tmp")
    tmp.write_text(jsonutil.dumps_compact({"v": 1, "instruments": out}), encoding="utf-8")
    tmp.replace(p)
    return len(out)


def load_daily(dirpath: Path, insts, now: float) -> int:
    """The daily closes saved by save_daily, for the instruments given (by key). Returns how many."""
    try:
        d = jsonutil.loads((dirpath / DAILY_FILE).read_bytes())
    except (OSError, ValueError):
        return 0
    saved = (d.get("instruments") or {}) if d.get("v") == 1 else {}
    n = 0
    for i in insts:
        e = saved.get(i.key)
        if not e:
            continue
        rows = [(k * 86400, c, NaN if q is None else q) for k, c, q in zip(e.get("d", []), e.get("c", []), e.get("q", []))]
        i.daily.merge(rows, now)
        i.daily.fetched_at, i.daily.source, i.daily.own = e.get("at"), e.get("src"), bool(e.get("own", True))
        n += 1
    return n


TMP_MAX_AGE = 600.0


def clean_tmp(dirpath: Path, max_age: float = TMP_MAX_AGE) -> int:
    """Remove temporary files no save is writing any more (a save killed midway, or one whose replace
    stayed refused): those of a process that has ended (the id in `<name>.<pid>.tmp`), and any ten
    minutes old (a save writes and replaces its file within seconds; a reused process id waits that long)."""
    n = 0
    now = time.time()
    try:
        files = list(dirpath.glob("*.tmp"))
    except OSError:
        return 0
    for f in files:
        parts = f.name.rsplit(".", 2)
        pid = int(parts[1]) if len(parts) == 3 and parts[1].isdigit() else None
        try:
            if now - f.stat().st_mtime > max_age or (pid is not None and not _alive(pid)):
                f.unlink()
                n += 1
        except OSError:
            pass
    return n


def _alive(pid: int) -> bool:
    """Is a process with this id running? (Unsure counts as yes.)"""
    if pid == os.getpid():
        return True
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.OpenProcess.restype = wintypes.HANDLE
        h = k32.OpenProcess(0x1000, False, pid)            # PROCESS_QUERY_LIMITED_INFORMATION
        if not h:
            return ctypes.get_last_error() != 87             # ERROR_INVALID_PARAMETER: no such process
        try:
            code = wintypes.DWORD()
            return not k32.GetExitCodeProcess(h, ctypes.byref(code)) or code.value == 259   # STILL_ACTIVE
        finally:
            k32.CloseHandle(h)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:
        return True
    return True


def load(dirpath: Path, inst: Instrument, now: float) -> int | None:
    """Load cached grids; returns the newest cached 5-minute step (or None)."""
    p = _file(dirpath, inst)
    try:
        d = jsonutil.loads(p.read_bytes())
    except (OSError, ValueError):
        return None
    version = d.get("v")
    if version not in (1, 2, 3, 4, VERSION) or d.get("key") != inst.key:
        return None
    for name in ("g1", "g5"):
        if d.get(name):
            _put_steps(getattr(inst, name), d[name], now)
    if inst.v5 is not None and d.get("v5"):
        _put_volumes(inst.v5, d["v5"], now)
    # ...then what the journal holds of what changed since this file was written (its own entries only:
    # one made against an older file is older than this one; a cache written before has none)
    gen = d.get("gen")
    inst._cache_gen = gen if isinstance(gen, str) else None
    last = None
    if inst._cache_gen is not None:
        for e in _journal_entries(dirpath).get(inst.key, ()):
            if e.get("b") != inst._cache_gen:
                continue
            for name in ("g1", "g5"):
                if e.get(name):
                    _put_steps(getattr(inst, name), e[name], now)
            if inst.v5 is not None and e.get("v5"):
                _put_volumes(inst.v5, e["v5"], now)
            last = e
    if inst.hours == "us_regular":
        # any version: a start-up download that failed until after the first roll left shut hours
        # empty in format 4 too (and later starts download only from the newest value)
        for g in (inst.g1, inst.g5):
            _session_closes(g, inst.hours, rewrite=version < 3)
    g = inst.g5
    if g.last_k is not None and not (inst.price == inst.price):
        # the newest step that held data (its live flag), not a stretch carried after it: a cache saved
        # in the evening ends in hours of the close carried over shut hours (or, written by an older
        # version, over a start whose download had not landed: a stale price), and dated at the save,
        # that carried value outranked a newer download
        ks = range(g.last_k, g.first_k() - 1, -1)
        k = next((k for k in ks if g.is_live(k) and g.get(k) == g.get(k)), None)
        if k is None:
            k = next((k for k in ks if g.get(k) == g.get(k)), None)
        if k is not None:
            inst.price = g.get(k)
            inst.ts = (k + 1) * g.step
    src = last if last is not None and "f" in last else None
    if src is not None or "from" in d:
        f = src["f"] if src is not None else d["from"]
        inst.dl_from = float(f) if isinstance(f, (int, float)) and math.isfinite(f) else None
    elif inst.g5.last_k is not None:
        # an older cache: its first value is as far as it reaches (a first download cut short left one
        # of only live minutes: downloaded again from the history window's start), with the shut hours
        # just before it (nothing traded there: an ETF's first bar is the window's first session)
        g = inst.g5
        k = next((k for k in range(g.first_k(), g.last_k + 1) if g.get(k) == g.get(k)), None)
        if k is not None:
            j = k
            while j > k - 1440 and not clock.market_open(inst.hours, j * g.step - 1):
                j -= 1
            k = j
        inst.dl_from = None if k is None else k * g.step
    mark_holes(inst, untrusted=version == 1 or (inst.hours == "us_regular" and version < 5), now=now)
    saved = last.get("h") if last is not None else d.get("holes")   # (the journal's are the newer)
    for name, h in (saved if isinstance(saved, dict) else {}).items():   # (at the oldest step its grid holds)
        g = getattr(inst, name, None) if name in inst.holes else None
        if g is not None and isinstance(h, (int, float)) and math.isfinite(h):
            inst._hole(name, max(float(h), (int(now // g.step) - g.size + 1) * g.step))
    # what was just read is in the cache already: nothing to journal until something changes
    for r in _rings(inst):
        r.dirty = None
    inst._saved_meta = _meta(inst)
    return inst.g5.last_k


def _session_closes(g, hours: str, rewrite: bool = True) -> None:
    """Steps outside the session take the session's last close, as the live series and the download
    write them: an empty one is filled, and with `rewrite` (format 2 and older) one holding a pre- or
    post-market print is replaced (unknown before the grid's first session step)."""
    if g.last_k is None:
        return
    if not rewrite:
        # the steps outside the session hold that close already: an empty one takes the value before
        # it (market hours looked up for empty steps only: this runs at every start, for every ETF),
        # never across an empty session step: the close after it is unknown (carried over one, a night
        # after a gap over the close took the price from before the gap)
        carry = NaN
        for k in range(g.first_k(), g.last_k + 1):
            v = g.get(k)
            if v == v:
                carry = v
            elif clock.market_open(hours, (k + 1) * g.step - 1):
                carry = NaN
            elif carry == carry:
                g.put(k, carry, False)
        return
    carry = NaN
    for k in range(g.first_k(), g.last_k + 1):
        v = g.get(k)
        if clock.market_open(hours, (k + 1) * g.step - 1):
            if v == v:
                carry = v
        elif v != v:
            if carry == carry:
                g.put(k, carry, False)
        elif rewrite and v != carry:
            g.put(k, carry, False)


def mark_holes(inst: Instrument, untrusted: bool = False, now: float | None = None) -> None:
    """Register what a loaded cache lacks, so the history download fills it: steps of an open market
    with no value (a past sleep or outage), the time from the cache's last value to now (the app was
    off: should the first download fail, a retry must still fetch it, not just the minutes since the
    start), and, from a version-1 cache (an ETF's: format 4 or older), its whole range."""
    for name in ("g1", "g5"):
        g = getattr(inst, name)
        if g.last_k is None:
            continue
        first = next((k for k in range(g.first_k(), g.last_k + 1) if g.get(k) == g.get(k)), None)
        if first is None:
            continue
        if untrusted:
            inst._hole(name, first * g.step)
            continue
        for k in range(first, g.last_k + 1):
            if g.get(k) != g.get(k) and clock.market_open(inst.hours, (k + 1) * g.step - 1):
                inst._hole(name, k * g.step)
                break
        last = next((k for k in range(g.last_k, first - 1, -1) if g.get(k) == g.get(k)), None)
        if now is not None and last is not None:
            # from the first closed step its market was open in (none if it stayed shut, e.g. an ETF
            # over a weekend: no download, no "no exchange data" give-up)
            k = _first_open(inst, g, last + 1, min(int(now // g.step), last + 1 + g.size))
            if k is not None:
                inst._hole(name, k * g.step)
    # a cache older than the 1-day grid leaves the 1-minute grid empty: its share of the time off is
    # a hole too, from the 5-minute one or from the grid's first minute (its first open one: an ETF's
    # Sunday or 2:00 never fills, and the back-fill fetched every ETF again for nothing). Without it the
    # minutes until the first live price carried the cache's 30-48 h old close into TODAY and 1H.
    g1, h5 = inst.g1, inst.holes.get("g5")
    if now is not None and h5 is not None and _empty(g1):
        k_now = int(now // g1.step)
        k = _first_open(inst, g1, max(int(h5 // g1.step), k_now - g1.size + 1), k_now)
        if k is not None:
            inst._hole("g1", k * g1.step)


def _first_open(inst: Instrument, g, k0: int, k1: int) -> int | None:
    """The first step from k0 (to before k1) the instrument's market was open in."""
    return next((k for k in range(k0, k1) if clock.market_open(inst.hours, (k + 1) * g.step - 1)), None)


def _empty(g) -> bool:
    return g.last_k is None or all(g.get(k) != g.get(k) for k in range(g.first_k(), g.last_k + 1))


def last_good_ts(inst: Instrument, max_back: int = 50) -> float | None:
    """End time of the newest step with a value, in the 5-minute grid, looking back `max_back` steps."""
    g = inst.g5
    if g.last_k is None:
        return None
    for k in range(g.last_k, max(g.last_k - max_back, g.last_k - g.size), -1):
        v = g.get(k)
        if v == v and not math.isinf(v):
            return (k + 1) * g.step
    return None
