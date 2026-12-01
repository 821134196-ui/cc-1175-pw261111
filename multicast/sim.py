"""Convenience entry points: build scenarios, compare strategies, render tables."""

from __future__ import annotations

from typing import Dict, Iterable, List, Tuple

from .forwarder import DeliveryOutcome
from .model import ReceiverReport, Result, Scenario, Strategy, SwitchPlan, simulate

__all__ = [
    "DeliveryOutcome",
    "ReceiverReport",
    "Result",
    "Scenario",
    "Strategy",
    "SwitchPlan",
    "simulate",
    "compare_strategies",
    "latency_sweep",
    "overlap_sweep",
    "render_table",
    "render_overlap_sweep",
]

DEFAULT_DELAYS: Tuple[Tuple[int, int], ...] = (
    (0, 0),
    (0, 1),
    (0, 2),
    (0, 4),
    (2, 0),
    (4, 0),
    (3, 1),
    (1, 3),
)


def _scenario(
    strategy: Strategy,
    old_delay: int,
    new_delay: int,
    *,
    switch_at: int,
    duration: int,
    overlap_ticks: int,
    receivers: Tuple[str, ...],
    emission_period: int = 1,
    dedup_mode: str = "content",
    join_at: Dict[str, int] | None = None,
    leave_at: Dict[str, int] | None = None,
    rejoin_at: Dict[str, int] | None = None,
) -> Scenario:
    return Scenario(
        old_source="s-old",
        new_source="s-new",
        old_delay=old_delay,
        new_delay=new_delay,
        duration=duration,
        switch=SwitchPlan(
            at=switch_at,
            targets=tuple(receivers),
            strategy=strategy,
            overlap_ticks=overlap_ticks if strategy is Strategy.OVERLAP else 0,
        ),
        receivers=receivers,
        emission_period=emission_period,
        dedup_mode=dedup_mode,
        join_at=dict(join_at or {}),
        leave_at=dict(leave_at or {}),
        rejoin_at=dict(rejoin_at or {}),
    )


def compare_strategies(
    old_delay: int,
    new_delay: int,
    *,
    switch_at: int = 20,
    duration: int = 40,
    overlap_ticks: int = 4,
    receivers: Tuple[str, ...] = ("r0", "r1", "r2"),
    **kwargs: object,
) -> Dict[Strategy, Result]:
    """Replay the same hand-over under both strategies."""
    return {
        strategy: simulate(
            _scenario(
                strategy,
                old_delay,
                new_delay,
                switch_at=switch_at,
                duration=duration,
                overlap_ticks=overlap_ticks,
                receivers=receivers,
                **kwargs,  # type: ignore[arg-type]
            )
        )
        for strategy in (Strategy.BREAK_BEFORE_MAKE, Strategy.OVERLAP)
    }


def latency_sweep(
    switch_at: int = 20,
    duration: int = 40,
    delays: Tuple[Tuple[int, int], ...] = DEFAULT_DELAYS,
    overlap_ticks: int = 4,
    receivers: Tuple[str, ...] = ("r0", "r1", "r2"),
) -> List[Tuple[Strategy, int, int, Result]]:
    """Replay one switch across a set of ``(old_delay, new_delay)`` pairs."""
    rows: List[Tuple[Strategy, int, int, Result]] = []
    for old_delay, new_delay in delays:
        for strategy, result in compare_strategies(
            old_delay,
            new_delay,
            switch_at=switch_at,
            duration=duration,
            overlap_ticks=overlap_ticks,
            receivers=receivers,
        ).items():
            rows.append((strategy, old_delay, new_delay, result))
    return rows


def overlap_sweep(
    old_delay: int = 6,
    new_delay: int = 1,
    *,
    switch_at: int = 20,
    duration: int = 50,
    windows: Tuple[int, ...] = (0, 1, 2, 3, 4, 6, 8, 10),
    receivers: Tuple[str, ...] = ("r0", "r1", "r2"),
) -> List[Tuple[int, Result]]:
    """Residual loss / duplicate / capacity as the overlap window grows.

    A window of 0 is the break-before-make baseline.
    """
    rows: List[Tuple[int, Result]] = []
    for window in windows:
        if window == 0:
            result = simulate(
                _scenario(
                    Strategy.BREAK_BEFORE_MAKE,
                    old_delay,
                    new_delay,
                    switch_at=switch_at,
                    duration=duration,
                    overlap_ticks=0,
                    receivers=receivers,
                )
            )
        else:
            result = simulate(
                _scenario(
                    Strategy.OVERLAP,
                    old_delay,
                    new_delay,
                    switch_at=switch_at,
                    duration=duration,
                    overlap_ticks=window,
                    receivers=receivers,
                )
            )
        rows.append((window, result))
    return rows


def render_overlap_sweep(rows: Iterable[Tuple[int, Result]]) -> str:
    header = (
        f"{'window':>7}{'missed':>8}{'dups':>6}{'suppr':>7}"
        f"{'members':>9}{'tbl_peak':>10}{'tbl_end':>9}{'trees':>7}"
    )
    lines = [header, "-" * len(header)]
    for window, result in rows:
        lines.append(
            f"{window:>7}{result.missed:>8}{result.duplicated:>6}"
            f"{result.duplicate_suppressed:>7}{result.membership_peak:>9}"
            f"{result.forward_table_peak:>10}"
            f"{result.forward_table_final:>9}{result.max_simultaneous_trees:>7}"
        )
    return "\n".join(lines)


def render_table(rows: Iterable[Tuple[Strategy, int, int, Result]]) -> str:
    header = (
        f"{'strategy':<18}{'old_d':>6}{'new_d':>6}{'missed':>8}"
        f"{'dups':>6}{'suppr':>7}{'deliv':>8}{'members':>9}{'tbl_peak':>10}{'tbl_end':>9}{'trees':>7}"
    )
    lines = [header, "-" * len(header)]
    for strategy, old_delay, new_delay, result in rows:
        lines.append(
            f"{strategy.value:<18}{old_delay:>6}{new_delay:>6}{result.missed:>8}"
            f"{result.duplicated:>6}{result.duplicate_suppressed:>7}"
            f"{result.delivered:>8}{result.membership_peak:>9}"
            f"{result.forward_table_peak:>10}"
            f"{result.forward_table_final:>9}{result.max_simultaneous_trees:>7}"
        )
    return "\n".join(lines)
