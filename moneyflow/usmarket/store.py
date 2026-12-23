"""The US view's files (data/cache/us/, git-ignored): one binary file per trade date holding every stock's 5-minute
close, dollars traded and net buying pressure (float32, bucket-major), and small JSON files (the universe, the
taxonomy, the probe's capabilities). Nothing here is committed: it is provider data and GICS assignments.

A day file: a 4-byte header length, a JSON header (version, trade date, symbols, fields, buckets, CRC32 of the
body, and the size its nets were measured with: bvc.NET_SIZE), then the body. Written to a temp file of this
process and swapped in (retried: Windows refuses a replace while another handle holds the file); a file whose CRC
or version does not check out is renamed `.bad` and fetched again. Writes run off the event loop (the caller's
thread)."""
from __future__ import annotations

import datetime as dt
import json
import os
import struct
import time
import zlib
from array import array
from pathlib import Path

from . import bvc

VERSION = 1
FIELDS = ("close", "gross", "net")


class Corrupt(Exception):
    pass


def csv_cell(v):
    """A CSV cell that a spreadsheet will not run: text starting with = + - @ (or a tab or a return) gets a leading
    apostrophe (a group name from Wikipedia's tables is written as it came)."""
    if isinstance(v, str) and v[:1] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + v
    return v


def us_dir(data_dir: Path) -> Path:
    d = Path(data_dir) / "cache" / "us"
    (d / "days").mkdir(parents=True, exist_ok=True)
    return d


def swap_in(tmp: Path, path: Path, tries: int = 8) -> None:
    for n in range(tries):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            if n == tries - 1:
                raise
            time.sleep(0.05 * (n + 1))


def write_json(path: Path, obj) -> None:
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(obj, separators=(",", ":")), encoding="utf-8")
    swap_in(tmp, path)


def read_json(path: Path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default


def day_path(base: Path, trade_date: dt.date) -> Path:
    return base / "days" / f"{trade_date.isoformat()}.bin"


def write_day(base: Path, trade_date: dt.date, symbols: list[str], cols: dict[str, list[array]],
              ext: bool = False, fetched_ts: float | None = None, fetched_by: dict | None = None) -> Path:
    """`cols[field][k]`: an array('f') of len(symbols) per bucket k (bucket-major). `ext`: it holds the pre- and
    post-market too (a whole day, or a regular session with its extended hours merged in). `fetched_ts`: when its
    bars were fetched (a split after that is applied when it is read: splits.py)."""
    body = bytearray()
    nk = None
    for f in FIELDS:
        rows = cols[f]
        nk = len(rows) if nk is None else nk
        for r in rows:
            a = r if (isinstance(r, array) and r.typecode == "f") else array("f", r)
            body += a.tobytes()
    meta = {"v": VERSION, "date": trade_date.isoformat(), "symbols": symbols, "fields": list(FIELDS),
            "buckets": nk, "ext": bool(ext), "net_size": bvc.NET_SIZE, "crc": zlib.crc32(bytes(body))}
    if fetched_ts is not None:
        meta["fetched_ts"] = round(float(fetched_ts), 3)
    if fetched_by:
        meta["fetched_by"] = fetched_by         # (stocks merged in later: when theirs were fetched)
    head = json.dumps(meta, separators=(",", ":")).encode("utf-8")
    path = day_path(base, trade_date)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    with open(tmp, "wb") as fh:
        fh.write(struct.pack("<I", len(head)))
        fh.write(head)
        fh.write(body)
    swap_in(tmp, path)
    return path


def write_table(path: Path, symbols: list[str], cols: dict[str, list], **meta) -> Path:
    """Any table in the day files' format (a JSON header with its CRC, then float32 rows per field, read back by
    read_day): `cols[field]` is a list of rows of len(symbols); `meta` goes into the header."""
    fields = list(cols)
    body = bytearray()
    nk = None
    for f in fields:
        rows = cols[f]
        nk = len(rows) if nk is None else nk
        for r in rows:
            a = r if (isinstance(r, array) and r.typecode == "f") else array("f", r)
            body += a.tobytes()
    head = json.dumps({"v": VERSION, **meta, "symbols": symbols, "fields": fields, "buckets": nk or 0,
                       "crc": zlib.crc32(bytes(body))}, separators=(",", ":")).encode("utf-8")
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    with open(tmp, "wb") as fh:
        fh.write(struct.pack("<I", len(head)))
        fh.write(head)
        fh.write(body)
    swap_in(tmp, path)
    return path


def read_day(path: Path) -> tuple[dict, dict[str, list[array]]]:
    """(header, {field: [array('f') per bucket]}), the nets at today's size (bvc.NET_SIZE), whichever theirs was
    (a file that names none: 1). Raises Corrupt (the file is renamed .bad)."""
    path = Path(path)
    try:
        raw = path.read_bytes()
        (n,) = struct.unpack("<I", raw[:4])
        head = json.loads(raw[4:4 + n].decode("utf-8"))
        body = raw[4 + n:]
        if head.get("v") != VERSION or zlib.crc32(body) != head.get("crc"):
            raise Corrupt(f"{path.name}: version or CRC")
        ns, nk = len(head["symbols"]), head["buckets"]
        cols, pos = {}, 0
        for f in head["fields"]:
            rows = []
            for _ in range(nk):
                a = array("f")
                a.frombytes(body[pos:pos + 4 * ns])
                pos += 4 * ns
                rows.append(a)
            cols[f] = rows
        scale = bvc.NET_SIZE / head.get("net_size", 1.0)
        if scale != 1.0:
            for a in cols.get("net") or ():
                for i, x in enumerate(a):
                    if x:
                        a[i] = x * scale
        return head, cols
    except (OSError, ValueError, KeyError, struct.error, Corrupt) as e:
        try:
            if path.exists():
                os.replace(path, path.with_suffix(".bad"))
        except OSError:
            pass
        raise Corrupt(str(e)) from None


def read_head(path: Path) -> dict | None:
    """A day file's header alone (None if unreadable)."""
    try:
        with open(path, "rb") as fh:
            (n,) = struct.unpack("<I", fh.read(4))
            return json.loads(fh.read(n).decode("utf-8"))
    except (OSError, ValueError, struct.error):
        return None


def days_on_disk(base: Path) -> list[dt.date]:
    out = []
    for p in (base / "days").glob("*.bin"):
        try:
            out.append(dt.date.fromisoformat(p.stem))
        except ValueError:
            continue
    return sorted(out)


def prune(base: Path, keep: int) -> None:
    """Keep the newest `keep` day files; remove stale temp files."""
    days = days_on_disk(base)
    for d in days[:-keep] if keep > 0 else days:
        try:
            day_path(base, d).unlink()
        except OSError:
            pass
    for p in list((base / "days").glob("*.tmp")) + list(base.glob("*.tmp")):
        try:
            if time.time() - p.stat().st_mtime > 3600:
                p.unlink()
        except OSError:
            pass
