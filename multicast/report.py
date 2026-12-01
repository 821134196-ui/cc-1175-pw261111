"""Compare break-before-make and short overlap across path-delay pairs.

Run:  python -m multicast.report
"""

from __future__ import annotations

from .sim import latency_sweep, overlap_sweep, render_overlap_sweep, render_table


def main() -> None:
    print("Each receiver switches at t=20; the old source keeps publishing through")
    print("the overlap window.  3 receivers, one payload per tick.\n")
    print(render_table(latency_sweep(switch_at=20, duration=40, overlap_ticks=4)))
    print(
        "\nmissed = logical stream positions a subscribed receiver never got\n"
        "dups   = positions delivered twice (dedup at the receiver)\n"
        "suppr  = duplicate copies suppressed at the receiver\n"
        "tbl_*  = forwarder table entries (memberships + ingress + delivery dedup)\n"
        "trees  = max trees a single receiver sat on simultaneously\n"
    )

    print("\nOverlap window sweep: old path delay 6, new path delay 1.\n")
    print(render_overlap_sweep(overlap_sweep(old_delay=6, new_delay=1)))


if __name__ == "__main__":
    main()
