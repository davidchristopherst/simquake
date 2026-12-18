"""Draws a run as a space-time diagram, with one lane per host and time going right.

I added this because reading a log of three nodes talking over each other gets old
quickly. Most bugs are much easier to see in a picture.
"""

from __future__ import annotations

from html import escape

from .scenario import Result
from .trace import Event

_LEFT, _RIGHT, _TOP, _LANE = 96, 24, 64, 84
_BAND = {"down": "#f4a7a3", "paused": "#f6d08a", "cut off": "#c9b8ea", "slow": "#bfe3d0"}
_OPENS = {
    "kill": "down",
    "power": "down",
    "pause": "paused",
    "partition": "cut off",
    "oneway": "cut off",
    "slow": "slow",
}
_CLOSES = {"start": "down", "resume": "paused", "heal": "cut off", "fast": "slow"}


def render_svg(
    result: Result, *, start: float | None = None, stop: float | None = None, width: int = 1400
) -> str:
    """Render the window from ``start`` to ``stop``, by default the whole run."""
    assert result.trace is not None, "rendering needs a result that still has its trace"
    events = result.trace.events
    begin = 0.0 if start is None else start
    end = result.virtual_time if stop is None else stop
    end = max(end, begin + 1e-6)

    hosts = list(dict.fromkeys(e.host for e in events if e.kind == "start"))
    if any(e.host == "driver" and e.kind in ("note", "op") for e in events):
        hosts.append("driver")
    lane = {host: _TOP + _LANE * i + _LANE // 2 for i, host in enumerate(hosts)}
    height = _TOP + _LANE * len(hosts) + 40
    scale = (width - _LEFT - _RIGHT) / (end - begin)

    def x(time: float) -> float:
        return round(_LEFT + (min(max(time, begin), end) - begin) * scale, 1)

    def visible(event: Event) -> bool:
        return begin <= event.time <= end

    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" '
        f'font-family="ui-sans-serif, system-ui, sans-serif" font-size="12">',
        f'<rect width="{width}" height="{height}" fill="#ffffff"/>',
    ]
    headline = result.message.splitlines()[0] if result.message else "passed"
    out.append(
        f'<text x="{_LEFT}" y="22" font-size="15" font-weight="600" fill="#1f2430">'
        f"seed {result.seed}: {escape(headline)}</text>"
    )
    out += _legend()
    out += _axis(begin, end, x, height)

    for host, state, since, until in _bands(events, result.virtual_time):
        if host in lane and until >= begin and since <= end:
            left = x(since)
            out.append(
                f'<rect x="{left}" y="{lane[host] - 26}" width="{max(x(until) - left, 1.5)}" height="52" '
                f'fill="{_BAND[state]}"><title>{host} {state} {since:.3f}s to {until:.3f}s</title></rect>'
            )
    for host, y in lane.items():
        out.append(f'<line x1="{_LEFT}" y1="{y}" x2="{width - _RIGHT}" y2="{y}" stroke="#8a91a3"/>')
        out.append(
            f'<text x="{_LEFT - 12}" y="{y + 4}" text-anchor="end" font-weight="600" fill="#1f2430">'
            f"{escape(host)}</text>"
        )

    messages = [
        e for e in events if e.kind in ("net.data", "net.datagram") and e.time >= begin and e.sent_at <= end
    ]
    opacity = max(0.12, min(0.7, 250 / (len(messages) + 1)))
    for e in messages:
        if e.host in lane and e.peer in lane and e.host != e.peer:
            out.append(
                f'<line x1="{x(e.sent_at)}" y1="{lane[e.peer]}" x2="{x(e.time)}" y2="{lane[e.host]}" '
                f'stroke="#4a6fa5" stroke-opacity="{opacity:.2f}"/>'
            )
    rows: dict[str, list[float]] = {}
    for e in events:
        if e.host not in lane or not visible(e):
            continue
        y = lane[e.host]
        if e.kind == "op":
            left = x(e.sent_at)
            out.append(
                f'<rect x="{left}" y="{y - 5}" width="{max(x(e.time) - left, 2)}" height="10" rx="3" '
                f'fill="#2f7d5b" fill-opacity="0.8"><title>{escape(e.detail)}</title></rect>'
            )
            out += _label(e, e.detail, left, y, rows, "#1c5b40")
        elif e.kind in ("note", "log"):
            out.append(
                f'<circle cx="{x(e.time)}" cy="{y}" r="3" fill="#1f2430">'
                f"<title>{e.time:.4f}s {escape(e.detail)}</title></circle>"
            )
            out += _label(e, e.detail, x(e.time), y, rows, "#1f2430")
    if not result.ok and begin <= result.virtual_time <= end:
        at = x(result.virtual_time)
        out.append(
            f'<line x1="{at}" y1="{_TOP}" x2="{at}" y2="{height - 40}" stroke="#c0271d" stroke-width="2"/>'
        )
    out.append("</svg>")
    return "\n".join(out) + "\n"


def _label(
    event: Event, text: str, left: float, y: int, rows: dict[str, list[float]], color: str
) -> list[str]:
    """Place a label in the first free row next to the lane, or drop it if all are taken."""
    text = text if len(text) <= 44 else text[:43] + "…"
    ends = rows.setdefault(event.host, [0.0, 0.0, 0.0, 0.0])
    for row, offset in enumerate((-10, 20, -22, 32)):
        if ends[row] <= left:
            ends[row] = left + 6.2 * len(text) + 8
            return [f'<text x="{left}" y="{y + offset}" font-size="11" fill="{color}">{escape(text)}</text>']
    return []


def _bands(events: list[Event], end: float) -> list[tuple[str, str, float, float]]:
    # Overlapping faults of one kind nest, so count them.
    opened: dict[tuple[str, str], list[float]] = {}
    bands = []
    for e in events:
        if e.kind in _OPENS:
            opened.setdefault((e.host, _OPENS[e.kind]), []).append(e.time)
        elif e.kind in _CLOSES and opened.get((e.host, _CLOSES[e.kind])):
            bands.append((e.host, _CLOSES[e.kind], opened[e.host, _CLOSES[e.kind]].pop(), e.time))
    for (host, state), starts in opened.items():
        bands += [(host, state, since, end) for since in starts]
    return bands


def _legend() -> list[str]:
    out, left = [], _LEFT
    for name, color in _BAND.items():
        out.append(f'<rect x="{left}" y="34" width="14" height="12" fill="{color}"/>')
        out.append(f'<text x="{left + 20}" y="44" fill="#4b5263">{name}</text>')
        left += 88
    out.append(f'<rect x="{left}" y="35" width="14" height="10" rx="3" fill="#2f7d5b"/>')
    out.append(f'<text x="{left + 20}" y="44" fill="#4b5263">client operation</text>')
    return out


def _axis(begin: float, end: float, x: object, height: int) -> list[str]:
    assert callable(x)
    span = end - begin
    step = next(
        (
            s
            for s in (0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 20, 60)
            if span / s <= 14
        ),
        span / 10,
    )
    out, tick = [], (int(begin / step) + (begin % step > 0)) * step
    while tick <= end:
        at = x(tick)
        out.append(f'<line x1="{at}" y1="{_TOP}" x2="{at}" y2="{height - 40}" stroke="#eceef3"/>')
        out.append(f'<text x="{at}" y="{height - 20}" text-anchor="middle" fill="#4b5263">{tick:.6g}s</text>')
        tick += step
    return out
