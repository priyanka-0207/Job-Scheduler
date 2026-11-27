"""Status view for Jupyter. Needs IPython only when live_status is called."""

from __future__ import annotations

import html
import time
from collections import Counter

COLOURS = {
    "pending": "#9e9e9e",
    "ready": "#1e88e5",
    "running": "#fb8c00",
    "retry_wait": "#8e24aa",
    "success": "#43a047",
    "failed": "#e53935",
    "upstream_failed": "#6d4c41",
}


def _fmt(value, scale=1.0, digits=3) -> str:
    return "" if value is None else f"{value / scale:.{digits}f}"


def status_html(rows: list[dict]) -> str:
    counts = Counter(r["status"] for r in rows)
    summary = " · ".join(f"{k}: {v}" for k, v in sorted(counts.items()))
    out = [
        f"<div style='font-family:monospace'><b>{len(rows)} jobs</b> — {html.escape(summary)}</div>",
        "<table style='font-family:monospace;border-collapse:collapse'>",
        "<tr>" + "".join(
            f"<th style='text-align:left;padding:2px 8px'>{h}</th>"
            for h in ("job", "status", "prio", "tries", "pid", "wall s", "cpu s", "peak MB", "error")
        ) + "</tr>",
    ]
    for r in rows:
        colour = COLOURS.get(r["status"], "#000")
        cells = [
            html.escape(r["id"]),
            f"<span style='color:{colour};font-weight:bold'>{r['status']}</span>",
            str(r["priority"]),
            str(r["attempts"]),
            "" if r["pid"] is None else str(r["pid"]),
            _fmt(r["wall_s"]),
            _fmt(r["cpu_s"]),
            _fmt(r["peak_mem_bytes"], 1e6, 2),
            html.escape(r["error"][:80]),
        ]
        out.append("<tr>" + "".join(f"<td style='padding:2px 8px'>{c}</td>" for c in cells) + "</tr>")
    out.append("</table>")
    return "\n".join(out)


def live_status(scheduler, interval: float = 0.5):
    """Redraw one output cell until the scheduler's background run finishes.

    Call scheduler.start() first. Returns the RunReport.
    """
    from IPython.display import HTML, display

    handle = display(HTML(status_html(scheduler.snapshot())), display_id=True)
    if handle is None:
        return scheduler.wait()
    while scheduler.running:
        time.sleep(interval)
        handle.update(HTML(status_html(scheduler.snapshot())))
    handle.update(HTML(status_html(scheduler.snapshot())))
    return scheduler.wait()
