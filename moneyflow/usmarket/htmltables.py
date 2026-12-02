"""HTML tables to rows of cell text (pure, standard library only): `<table>` by `<table>`, with rowspan and colspan
expanded, so a cell spanning rows repeats in each of them. Used on Wikipedia's pages, fetched at runtime."""
from __future__ import annotations

import html
import re
from html.parser import HTMLParser


class _Tables(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.tables: list[list[list[tuple[str, int, int]]]] = []
        self.stack: list[list] = []              # nested tables: their raw rows
        self.row: list | None = None
        self.cell: list | None = None
        self.span = (1, 1)
        self.skip = 0                            # inside <sup> (footnote marks) or <style>

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == "table":
            self.stack.append([])
        elif tag == "tr" and self.stack:
            self.row = []
        elif tag in ("td", "th") and self.row is not None:
            self.cell = []
            self.span = (_int(a.get("rowspan")), _int(a.get("colspan")))
        elif tag in ("sup", "style"):
            self.skip += 1
        elif tag == "br" and self.cell is not None:
            self.cell.append(" ")

    def handle_endtag(self, tag):
        if tag in ("td", "th") and self.cell is not None and self.row is not None:
            text = re.sub(r"\s+", " ", "".join(self.cell)).strip()
            self.row.append((text, *self.span))
            self.cell = None
        elif tag == "tr" and self.row is not None and self.stack:
            self.stack[-1].append(self.row)
            self.row = None
        elif tag == "table" and self.stack:
            self.tables.append(self.stack.pop())
        elif tag in ("sup", "style") and self.skip:
            self.skip -= 1

    def handle_data(self, data):
        if self.cell is not None and not self.skip:
            self.cell.append(data)


def _int(v) -> int:
    try:
        return max(1, int(str(v).strip()))
    except (TypeError, ValueError):
        return 1


def tables(text: str) -> list[list[list[str]]]:
    """Every table's rows as lists of cell text, rowspans and colspans expanded."""
    p = _Tables()
    p.feed(text or "")
    out = []
    for raw in p.tables:
        grid: list[list[str]] = []
        carry: dict[int, tuple[str, int]] = {}          # column -> (text, rows left)
        for r in raw:
            row: list[str] = []
            cells = list(r)
            col = 0
            while cells or col in carry:
                if col in carry:
                    t, left = carry[col]
                    row.append(t)
                    if left > 1:
                        carry[col] = (t, left - 1)
                    else:
                        del carry[col]
                    col += 1
                    continue
                t, rs, cs = cells.pop(0)
                for _ in range(cs):
                    row.append(t)
                    if rs > 1:
                        carry[col] = (t, rs - 1)
                    col += 1
            grid.append(row)
        out.append(grid)
    return out


def unescape(s: str) -> str:
    return html.unescape(s)
