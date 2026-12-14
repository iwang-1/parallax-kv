#!/usr/bin/env python3
"""Draw docs/benchmark.svg from benchmarks/raw/W3_batched_apple_m3max.txt."""
import math, re, statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
runs, key = {}, None
for line in (ROOT / "benchmarks/raw/W3_batched_apple_m3max.txt").read_text().splitlines():
    if m := re.match(r"### (before|after) c=(\d+)", line):
        key = (m[1], int(m[2]))
    elif key and (m := re.search(r"throughput\s*:\s*([\d.]+)", line)):
        runs.setdefault(key, []).append(float(m[1]))
        key = None
med = {k: statistics.median(v) for k, v in runs.items()}
clients = [1, 8, 64, 256]
assert round(med["after", 256]) == 5800 and round(med["after", 64]) == 1408, med

y = lambda v: 320 - 250 * (math.log10(v) - 1) / 3  # 10 to 10,000 writes/s
out = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 760 390" font-family="system-ui,sans-serif" font-size="13">',
       '<rect width="760" height="390" rx="8" fill="#fff"/>',
       '<text x="24" y="30" font-size="16" font-weight="600" fill="#1f2328">Durable writes per second, before and after batching</text>',
       '<rect x="24" y="44" width="11" height="11" fill="#9aa4b2"/><text x="41" y="54" fill="#57606a">one write per disk flush</text>',
       '<rect x="220" y="44" width="11" height="11" fill="#2f6feb"/><text x="237" y="54" fill="#57606a">batched</text>']
for v in (10, 100, 1000, 10000):
    out.append(f'<line x1="70" x2="736" y1="{y(v):.1f}" y2="{y(v):.1f}" stroke="#e5e7eb"/>'
               f'<text x="62" y="{y(v)+4:.1f}" text-anchor="end" fill="#57606a">{v:,}</text>')
for i, c in enumerate(clients):
    x = 100 + i * 166
    for j, (kind, color) in enumerate((("before", "#9aa4b2"), ("after", "#2f6feb"))):
        v = med[kind, c]
        out.append(f'<rect x="{x+j*52}" y="{y(v):.1f}" width="46" height="{320-y(v):.1f}" fill="{color}"/>'
                   f'<text x="{x+j*52+23}" y="{y(v)-6:.1f}" text-anchor="middle" fill="#1f2328">{v:,.0f}</text>')
    out.append(f'<text x="{x+49}" y="340" text-anchor="middle" fill="#1f2328">{c} client{"s" if c > 1 else ""}</text>')
out.append('<text x="24" y="372" fill="#57606a">Log scale. Medians of the recorded runs; three server processes on one Apple M3 Max.</text></svg>')
(ROOT / "docs/benchmark.svg").write_text("\n".join(out) + "\n")
