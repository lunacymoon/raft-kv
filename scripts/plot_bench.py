"""Render docs/img/*.svg from docs/data/bench.jsonl (no dependencies).

python scripts/plot_bench.py
"""

from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BLUE, ORANGE = "#257de0", "#f47230"  # categorical slots 1, 2
INK, INK2, GRID = "#191919", "#666666", "#e5e5e5"
FONT = 'font-family="-apple-system,Segoe UI,Helvetica,Arial,sans-serif"'


def load() -> list[dict]:
    return [json.loads(x) for x in (ROOT / "docs/data/bench.jsonl").read_text().splitlines()]


def line_chart(rows: list[dict]) -> str:
    W, H, L, R, T, B = 640, 340, 64, 120, 48, 48
    xs = [1, 4, 16, 64, 128]
    series = []
    for nodes, color in ((3, BLUE), (5, ORANGE)):
        pts = {
            r["clients"]: r["throughput"]
            for r in rows
            if r["label"] == f"nodes={nodes} fsync=1 batch=1" and r["mix"] == "put"
        }
        series.append((f"{nodes} nodes", color, [pts[x] for x in xs]))
    ymax = 12000
    px = lambda i: L + i * (W - L - R) / (len(xs) - 1)  # noqa: E731
    py = lambda v: T + (H - T - B) * (1 - v / ymax)  # noqa: E731
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" {FONT} font-size="12">',
        f'<rect width="{W}" height="{H}" fill="#ffffff"/>',
        f'<text x="{L}" y="22" font-size="14" font-weight="600" fill="{INK}">'
        "Write throughput vs. concurrent clients (fsync on, group commit)</text>",
    ]
    for v in range(0, ymax + 1, 3000):
        out.append(
            f'<line x1="{L}" x2="{W - R}" y1="{py(v):.1f}" y2="{py(v):.1f}" '
            f'stroke="{GRID}" stroke-width="1"/>'
        )
        out.append(
            f'<text x="{L - 8}" y="{py(v) + 4:.1f}" text-anchor="end" fill="{INK2}">{v:,}</text>'
        )
    for i, x in enumerate(xs):
        out.append(
            f'<text x="{px(i):.1f}" y="{H - B + 18}" text-anchor="middle" fill="{INK2}">{x}</text>'
        )
    out.append(
        f'<text x="{(L + W - R) / 2}" y="{H - 10}" text-anchor="middle" fill="{INK2}">'
        "concurrent clients (closed loop)</text>"
    )
    out.append(
        f'<text x="14" y="{(T + H - B) / 2}" fill="{INK2}" '
        f'transform="rotate(-90 14 {(T + H - B) / 2})" text-anchor="middle">writes / s</text>'
    )
    ends = []
    for name, color, ys in series:
        d = " ".join(f"{'M' if i == 0 else 'L'}{px(i):.1f},{py(y):.1f}" for i, y in enumerate(ys))
        out.append(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="2"/>')
        for i, y in enumerate(ys):
            out.append(
                f'<circle cx="{px(i):.1f}" cy="{py(y):.1f}" r="4" fill="{color}" '
                f'stroke="#ffffff" stroke-width="2"><title>{name}, {xs[i]} clients: '
                f"{y:,.0f} writes/s</title></circle>"
            )
        ends.append((py(ys[-1]), name, ys[-1], color))
    ends.sort()
    if len(ends) == 2 and ends[1][0] - ends[0][0] < 16:  # keep end labels apart
        mid = (ends[0][0] + ends[1][0]) / 2
        ends = [(mid - 9, *ends[0][1:]), (mid + 9, *ends[1][1:])]
    for y, name, v, color in ends:
        out.append(f'<circle cx="{W - R + 14}" cy="{y - 4:.1f}" r="4" fill="{color}"/>')
        out.append(f'<text x="{W - R + 22}" y="{y:.1f}" fill="{INK}">{name}: {v:,.0f}</text>')
    out.append("</svg>")
    return "\n".join(out)


def bar_chart(rows: list[dict]) -> str:
    bars = []
    for label, name in (
        ("nodes=3 fsync=0 batch=1", "no fsync (unsafe)"),
        ("nodes=3 fsync=1 batch=1", "fsync + group commit (default)"),
        ("nodes=3 fsync=1 batch=0", "fsync per event, no batching"),
    ):
        r = next(
            r for r in rows if r["label"] == label and r["mix"] == "put" and r["clients"] == 128
        )
        bars.append((name, r["throughput"], r["p99_ms"]))
    W, L, R, T, BH, GAP = 640, 220, 150, 48, 28, 14
    H = T + len(bars) * (BH + GAP) + 24
    vmax = max(b[1] for b in bars)
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" {FONT} font-size="12">',
        f'<rect width="{W}" height="{H}" fill="#ffffff"/>',
        f'<text x="16" y="22" font-size="14" font-weight="600" fill="{INK}">'
        "What durability and group commit cost: 3 nodes, 128 writers</text>",
    ]
    for i, (name, v, p99) in enumerate(bars):
        y = T + i * (BH + GAP)
        w = (W - L - R) * v / vmax
        out.append(
            f'<text x="{L - 10}" y="{y + BH / 2 + 4}" text-anchor="end" fill="{INK}">{name}</text>'
        )
        out.append(
            f'<path d="M{L},{y} h{w - 4:.1f} a4,4 0 0 1 4,4 v{BH - 8} a4,4 0 0 1 -4,4 '
            f'h{-(w - 4):.1f} z" fill="{BLUE}"><title>{name}: {v:,.0f} writes/s, '
            f"p99 {p99} ms</title></path>"
        )
        out.append(
            f'<text x="{L + w + 8:.1f}" y="{y + BH / 2 + 4}" fill="{INK}">'
            f"{v:,.0f}/s · p99 {p99:g} ms</text>"
        )
    out.append("</svg>")
    return "\n".join(out)


def main() -> None:
    rows = load()
    (ROOT / "docs/img/throughput.svg").write_text(line_chart(rows))
    (ROOT / "docs/img/durability.svg").write_text(bar_chart(rows))
    print("wrote docs/img/throughput.svg, docs/img/durability.svg")


if __name__ == "__main__":
    main()
