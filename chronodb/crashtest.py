"""Crash-recovery harness.

Each scenario (one seed) runs the real engine on the simulated disk in
``fs.py`` and cuts the power at a random file operation: in the middle of a
log append, a block write, a checkpoint, a compaction, a retention delete,
or recovery from the previous cut. After every cut the database is reopened
and compared with a plain dict that recorded what was acknowledged:

* every acknowledged sample is still there, bit for bit
  (unless it is older than the retention period, when it may be gone);
* nothing is there that was never written;
* a batch that was in flight when the power went is there in full or not
  at all;
* the database opens, and ``verify`` finds no damage.

Then the workload carries on from the recovered state and the power is cut
again, several times per scenario.
"""

from __future__ import annotations

import random
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field

from chronodb import faults
from chronodb.db import DB, Options
from chronodb.errors import ChronoError
from chronodb.fs import MemFileSystem, PowerCut
from chronodb.gorilla import bits_to_float, float_to_bits
from chronodb.labels import Labels, make_labels
from chronodb.verify import verify

Batch = list[tuple[Labels, int, float]]


@dataclass
class ScenarioResult:
    seed: int
    violations: list[str] = field(default_factory=list)
    power_cuts: int = 0
    cuts_by_phase: dict[str, int] = field(default_factory=dict)
    acked_samples: int = 0
    acked_batches: int = 0
    checks: int = 0
    samples_checked: int = 0
    blocks_written: int = 0
    compactions: int = 0
    retention_deletes: int = 0
    torn_tails: int = 0


def _value(rng: random.Random) -> float:
    roll = rng.random()
    if roll < 0.4:
        return float(rng.randrange(1000))
    if roll < 0.8:
        return round(rng.uniform(-50, 50), 2)
    if roll < 0.9:
        return bits_to_float(rng.getrandbits(64))  # any bit pattern, NaNs included
    return rng.choice([0.0, -0.0, float("inf"), float("-inf"), 5e-324, 1.7976931348623157e308])


def run_scenario(seed: int, bug: str | None = None, ops: int = 120) -> ScenarioResult:
    """Run one seeded scenario. Never raises for a failure: it reports it."""
    with faults.planted(bug):
        return _run(seed, ops)


def _run(seed: int, ops: int) -> ScenarioResult:
    rng = random.Random(seed)
    result = ScenarioResult(seed)
    fs = MemFileSystem(seed)
    block_range = rng.choice([50, 200, 1000])
    retention = rng.choice([0, 0, block_range * 12])
    options = Options(
        block_range=block_range,
        max_chunk_samples=rng.choice([3, 8, 120]),
        wal_segment_bytes=rng.choice([1024, 4096, 1 << 20]),
        retention=retention,
        compaction_levels=rng.choice([1, 2, 3]),
    )
    series = [
        make_labels({"__name__": rng.choice(["cpu", "mem"]), "host": f"h{i}", "zone": z})
        for i, z in enumerate(rng.choices(["a", "b", "ü"], k=rng.randrange(1, 6)))
    ]
    # labels -> {timestamp: value bits}
    acked: dict[Labels, dict[int, int]] = {}
    in_flight: list[Batch] = []  # batches sent but never acknowledged
    clock = rng.randrange(-5000, 5000)
    newest_sent = clock
    bad = result.violations

    def check(db: DB) -> None:
        nonlocal in_flight
        result.checks += 1
        stored: dict[Labels, dict[int, int]] = {}
        for labels, ts, vs in db.select([]):
            stored[labels] = {t: float_to_bits(v) for t, v in zip(ts, vs, strict=True)}
            result.samples_checked += len(ts)
        # Samples older than this may have been deleted by retention.
        floor = newest_sent - retention if retention else None
        for batch in in_flight:
            present = [float_to_bits(v) == stored.get(lb, {}).get(t) for lb, t, v in batch]
            if all(present):
                for labels, t, v in batch:
                    acked.setdefault(labels, {})[t] = float_to_bits(v)
            elif any(present):
                bad.append(
                    f"half-applied batch: {sum(present)} of {len(batch)} samples of an "
                    f"unacknowledged write survived the power cut"
                )
        in_flight = []
        for labels, wanted in acked.items():
            have = stored.get(labels, {})
            for t, bits in wanted.items():
                got = have.get(t)
                if got is None:
                    if floor is None or t >= floor:
                        bad.append(f"acknowledged sample lost: {dict(labels)} at t={t}")
                        return
                elif got != bits:
                    bad.append(
                        f"wrong value: {dict(labels)} at t={t} holds bits {got:#x}, "
                        f"was written as {bits:#x}"
                    )
                    return
        for labels, have in stored.items():
            wanted = acked.get(labels, {})
            for t in have:
                if t not in wanted:
                    bad.append(f"phantom sample: {dict(labels)} at t={t} was never written")
                    return

    db: DB | None = None
    done = 0
    cuts_wanted = rng.randrange(2, 6)
    # Half the time aim the cut at a random operation of the whole run so
    # far, half the time soon after the previous one (to hit recovery).
    fs.crash_at = fs.ops + rng.randrange(1, 400)
    while done < ops and not bad:
        try:
            if db is None:
                db = DB.open(fs=fs, options=options)
                if db.recovery.torn_tail:
                    result.torn_tails += 1
                check(db)
                if bad:
                    break
            roll = rng.random()
            done += 1
            if roll < 0.86:
                batch: Batch = []
                for _ in range(rng.randrange(1, 12)):
                    if rng.random() < 0.7:
                        clock += rng.choice([1, 1, 2, 5, block_range // 4 + 1])
                    for labels in rng.sample(series, rng.randrange(1, len(series) + 1)):
                        batch.append((labels, clock, _value(rng)))
                    clock += 1
                newest_sent = max(newest_sent, clock)
                in_flight.append(batch)
                outcome = db.append(batch)
                in_flight.pop()
                if outcome.accepted != len(batch):
                    bad.append(
                        f"a batch of {len(batch)} in-order samples had only "
                        f"{outcome.accepted} accepted"
                    )
                    break
                for labels, t, v in batch:
                    acked.setdefault(labels, {})[t] = float_to_bits(v)
                result.acked_samples += len(batch)
                result.acked_batches += 1
            elif roll < 0.89:
                db.flush()
            elif roll < 0.92:
                db.compact()
            elif roll < 0.96:
                clock += block_range * rng.randrange(1, 8)  # a quiet period
            else:
                _harvest(db, result)
                db.close()
                db = None
        except PowerCut:
            phase = db.phase if db is not None else "recover"
            result.cuts_by_phase[phase] = result.cuts_by_phase.get(phase, 0) + 1
            result.power_cuts += 1
            if db is not None:
                _harvest(db, result)
            db = None
            fs.crash()
            if result.power_cuts < cuts_wanted:
                near = rng.random() < 0.5
                fs.crash_at = fs.ops + rng.randrange(1, 12 if near else 400)
        except ChronoError as exc:
            bad.append(f"database failed after a power cut: {exc}")

    # Final check with no more power cuts.
    fs.crash_at = None
    if not bad:
        try:
            if db is None:
                db = DB.open(fs=fs, options=options)
            check(db)
            _harvest(db, result)
            db.close()
            report = verify(fs)
            if not report.ok:
                bad.append(f"verify found damage: {report.problems[0]}")
        except ChronoError as exc:
            bad.append(f"database failed after a power cut: {exc}")
    return result


def _harvest(db: DB, result: ScenarioResult) -> None:
    result.blocks_written += db.counters["blocks_written"]
    result.compactions += db.counters["compactions"]
    result.retention_deletes += db.counters["blocks_deleted_by_retention"]


def _worker(args: tuple[int, str | None, int]) -> ScenarioResult:
    return run_scenario(*args)


def run_many(seeds: range, bug: str | None = None, ops: int = 120, workers: int = 1) -> dict:
    """Run a range of seeds and add up the results."""
    started = time.perf_counter()
    jobs = [(seed, bug, ops) for seed in seeds]
    if workers > 1 and len(jobs) > 1:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(_worker, jobs, chunksize=max(1, len(jobs) // (workers * 8))))
    else:
        results = [_worker(job) for job in jobs]
    phases: dict[str, int] = {}
    for r in results:
        for phase, count in r.cuts_by_phase.items():
            phases[phase] = phases.get(phase, 0) + count
    failed = [r for r in results if r.violations]
    return {
        "bug": bug or "none",
        "seeds": len(results),
        "first_seed": seeds[0] if len(seeds) else None,
        "seeds_with_violations": len(failed),
        "first_failing_seed": failed[0].seed if failed else None,
        "examples": [f"seed {r.seed}: {r.violations[0]}" for r in failed[:5]],
        "power_cuts": sum(r.power_cuts for r in results),
        "power_cuts_by_phase": dict(sorted(phases.items())),
        "acknowledged_batches": sum(r.acked_batches for r in results),
        "acknowledged_samples": sum(r.acked_samples for r in results),
        "recovery_checks": sum(r.checks for r in results),
        "samples_compared": sum(r.samples_checked for r in results),
        "torn_log_tails_repaired": sum(r.torn_tails for r in results),
        "blocks_written": sum(r.blocks_written for r in results),
        "compactions": sum(r.compactions for r in results),
        "blocks_deleted_by_retention": sum(r.retention_deletes for r in results),
        "seconds": round(time.perf_counter() - started, 2),
    }
