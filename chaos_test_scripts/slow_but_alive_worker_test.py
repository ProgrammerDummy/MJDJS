"""Chaos test: a worker that is slow but alive. Freeze w2 with SIGSTOP, resume it with SIGCONT.

The SIGKILL test (killtest.py) measured one side of the failure detector: how fast a real crash
is detected. This test measures the other side: what happens when a healthy worker merely goes
silent for a while (a long GC pause, a swapped-out process, a stalled VM). From outside, a frozen
worker and a dead one look the same until the frozen one wakes up.

Detection model (DECISIONS 35): a worker heartbeats every I = 5s and is declared dead D = 15s after
its last heartbeat. A freeze of F seconds that starts u seconds after the last heartbeat, with u
uniform on [0, I), gets the worker declared dead exactly when u + F > D. So:

    P(declared dead) = clamp((F - (D - I)) / I, 0, 1)

  survive   F = 8s   below D - I = 10s: never declared dead, whatever the phase. No job may rerun.
  boundary  F = 12s  declared dead in (12 - 10) / 5 = 40% of runs. Measures the false-positive
                     rate at a pause length the detector cannot distinguish from a crash.
  zombie    F = 18s  above D = 15s: always declared dead. Its jobs rerun elsewhere, and when w2
                     wakes up and reports its old results, the server must reject them: the
                     dispatch token (fencing token) of a reclaimed dispatch is stale.

Every run, whatever the scenario, must hold:
  - every job ends `succeeded`                         (no job lost)
  - every job has exactly one accepted result          (fencing works, no double completion)
  - no result from w2's old registration is accepted after it was declared dead

Setup per run (same as killtest scenario A, so w2 holds jobs and the survivors are idle):
w2 takes 3 jobs alone, w1 and w3 join with free slots, then after a random 1-6s (a random point of
the heartbeat cycle) w2 is frozen for F seconds and resumed. The jobs are 8-12s long, so they are
all still running when the freeze starts.

Usage:
  python3 slow_but_alive_worker_test.py                          # all three scenarios, 10 runs each
  python3 slow_but_alive_worker_test.py --scenario boundary --runs 40
Results go to runs/<timestamp>-freeze/: results.csv, summary.md, and one log folder per run.
"""

import argparse
import math
import random
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Set

import harness
from killtest import MSG_ACCEPTED, MSG_DEAD, MSG_DISPATCHED, wait_until_w2_holds

HERE = Path(__file__).resolve().parent

HEARTBEAT_INTERVAL_S = 5.0  # worker-agent HEARTBEAT_INTERVAL
DEADLINE_S = 15.0  # SchedulerState heartbeat_deadline

SCENARIOS = {"survive": 8.0, "boundary": 12.0, "zombie": 18.0}  # freeze length in seconds

PAYLOAD_MS = (8000, 12000)  # longer than the longest phase delay, so w2 holds all 3 when frozen
PHASE_DELAY_RANGE_S = (1.0, 6.0)  # one full heartbeat interval past 1s, as in killtest
COMPLETION_TIMEOUT_S = 90

MSG_REGISTERED = "worker registered"  # server log
MSG_REPORT_REJECTED = "report request was rejected"  # worker log (report_with_retry)

HEADERS = [
    "scenario", "run", "seed", "freeze_s", "phase_delay_s", "expected_p_dead", "declared_dead",
    "detection_from_freeze_s", "held_at_freeze", "reassigned", "reruns", "duplicate_accepts",
    "zombie_accepts", "zombie_reports_rejected", "w2_reregistered", "lost", "passed", "error",
]


def expected_p_dead(freeze_s: float) -> float:
    """Probability that a freeze of freeze_s seconds at a random heartbeat phase is declared dead."""
    p = (freeze_s - (DEADLINE_S - HEARTBEAT_INTERVAL_S)) / HEARTBEAT_INTERVAL_S
    return min(1.0, max(0.0, p))


# ---------------------------------------------------------------------------------------------
# Analysis (after every process is stopped, from the complete logs)
# ---------------------------------------------------------------------------------------------


@dataclass
class Analysis:
    declared_dead: bool
    detection_from_freeze_s: Optional[float]
    held_at_freeze: Set[str]
    not_reassigned: Set[str]  # held jobs with no dispatch to another worker after the death
    reruns: int  # jobs dispatched more than once
    duplicate_accepts: int  # jobs with more than one accepted result
    zombie_accepts: int  # results accepted from w2's old registration after it was declared dead
    zombie_reports_rejected: int  # reports w2 sent that the server refused
    w2_reregistered: bool


def analyze(
    server: List[harness.LogEvent],
    w2_log: List[harness.LogEvent],
    w2_id: str,
    t_freeze: datetime,
) -> Analysis:
    def is_old_w2(e: harness.LogEvent) -> bool:
        return e.fields.get("worker_id") == w2_id

    dispatched = [e for e in server if e.message == MSG_DISPATCHED]
    accepted = [e for e in server if e.message == MSG_ACCEPTED]

    held = (
        {e.fields["job_id"] for e in dispatched if is_old_w2(e) and e.ts <= t_freeze}
        - {e.fields["job_id"] for e in accepted if is_old_w2(e) and e.ts <= t_freeze}
    )

    dead = next((e for e in server if e.message == MSG_DEAD and is_old_w2(e) and e.ts > t_freeze), None)

    reassigned_jobs: Set[str] = set()
    zombie_accepts = 0
    if dead is not None:
        reassigned_jobs = {
            e.fields["job_id"] for e in dispatched
            if e.fields["job_id"] in held and e.ts > dead.ts and not is_old_w2(e)
        }
        zombie_accepts = sum(1 for e in accepted if is_old_w2(e) and e.ts > dead.ts)

    def counts(events: List[harness.LogEvent]) -> Dict[str, int]:
        c: Dict[str, int] = {}
        for e in events:
            c[e.fields["job_id"]] = c.get(e.fields["job_id"], 0) + 1
        return c

    registrations = [e for e in server if e.message == MSG_REGISTERED and e.fields.get("hostname") == "w2"]

    return Analysis(
        declared_dead=dead is not None,
        detection_from_freeze_s=(dead.ts - t_freeze).total_seconds() if dead else None,
        held_at_freeze=held,
        not_reassigned=held - reassigned_jobs if dead else set(),
        reruns=sum(1 for n in counts(dispatched).values() if n > 1),
        duplicate_accepts=sum(1 for n in counts(accepted).values() if n > 1),
        zombie_accepts=zombie_accepts,
        zombie_reports_rejected=sum(1 for e in w2_log if e.message == MSG_REPORT_REJECTED),
        w2_reregistered=len(registrations) > 1,
    )


def problems_for(scenario: str, a: Analysis, lost: List[str], final: Dict[str, Optional[str]]) -> List[str]:
    """Pass/fail rules. Empty list = pass."""
    p = []
    if lost:
        p.append(f"{len(lost)} job(s) not succeeded: {', '.join(f'{j}={final[j]}' for j in lost)}")
    if a.duplicate_accepts:
        p.append(f"{a.duplicate_accepts} job(s) had more than one result accepted")
    if a.zombie_accepts:
        p.append(f"{a.zombie_accepts} result(s) accepted from w2 after it was declared dead")
    if not a.held_at_freeze:
        p.append("w2 held no jobs when frozen, so nothing was tested")

    # what declared_dead must be: fixed for survive and zombie, either way for boundary
    must_die = {"survive": False, "zombie": True}.get(scenario)
    if must_die is not None and a.declared_dead != must_die:
        p.append(f"w2 {'was' if a.declared_dead else 'was not'} declared dead (expected the opposite)")

    if a.declared_dead:
        if a.not_reassigned:
            p.append(f"held jobs never reassigned: {sorted(a.not_reassigned)}")
    elif a.reruns:
        p.append(f"w2 was never declared dead, yet {a.reruns} job(s) were dispatched twice")
    return p


# ---------------------------------------------------------------------------------------------
# One run, and the batch
# ---------------------------------------------------------------------------------------------


def run_freeze_test(bin_dir: Path, scenario: str, seed: int, run_num: int, run_dir: Path, port: int) -> list:
    freeze_s = SCENARIOS[scenario]
    rng = random.Random(seed)  # payloads: the same jobs every run
    phase_delay_s = random.Random(f"phase-{seed}-{scenario}-{run_num}").uniform(*PHASE_DELAY_RANGE_S)
    p_dead = expected_p_dead(freeze_s)
    job_ids: List[str] = []
    final: Dict[str, Optional[str]] = {}

    try:
        with harness.Cluster(bin_dir, run_dir=run_dir, addr=f"127.0.0.1:{port}") as cluster:
            cluster.start_server()
            w2_id = cluster.start_worker("w2", max_jobs=3)
            job_ids = [cluster.submit("sleep", payload=rng.randint(*PAYLOAD_MS)) for _ in range(3)]
            wait_until_w2_holds(cluster, w2_id, count=3, timeout=30)
            for host in ("w1", "w3"):
                cluster.start_worker(host, max_jobs=3)

            time.sleep(phase_delay_s)
            t_freeze = harness.to_datetime(cluster.freeze("w2"))
            time.sleep(freeze_s)
            cluster.resume("w2")

            final = cluster.wait_for_terminal(job_ids, timeout=COMPLETION_TIMEOUT_S)
            # give a resumed zombie time to send its stale reports and re-register before we stop
            time.sleep(2.0)
    except Exception as e:
        lost_n = len([j for j in job_ids if final.get(j) != "succeeded"]) if final else None
        return [scenario, run_num, seed, freeze_s, phase_delay_s, p_dead, None, None, None, None,
                None, None, None, None, None, lost_n, False, repr(e)]

    server = harness.LogFollower(run_dir / "server.log")
    server.poll()
    w2_log = harness.LogFollower(run_dir / "w2.log")
    w2_log.poll()
    a = analyze(server.events, w2_log.events, w2_id, t_freeze)

    lost = sorted(j for j, s in final.items() if s != "succeeded")
    problems = problems_for(scenario, a, lost, final)

    return [
        scenario, run_num, seed, freeze_s, phase_delay_s, p_dead, a.declared_dead,
        a.detection_from_freeze_s, len(a.held_at_freeze),
        len(a.held_at_freeze - a.not_reassigned) if a.declared_dead else 0,
        a.reruns, a.duplicate_accepts, a.zombie_accepts, a.zombie_reports_rejected,
        a.w2_reregistered, len(lost), not problems, "; ".join(problems),
    ]


def summary_markdown(rows: List[list]) -> str:
    col = {h: i for i, h in enumerate(HEADERS)}
    out = ["### False-positive rate by freeze length\n"]
    table = []
    for scenario in SCENARIOS:
        mine = [r for r in rows if r[col["scenario"]] == scenario]
        if not mine:
            continue
        valid = [r for r in mine if r[col["declared_dead"]] is not None]
        n, k = len(valid), sum(1 for r in valid if r[col["declared_dead"]])
        p_hat = k / n if n else None
        # standard error of a proportion: sqrt(p(1-p)/n), using the model's p so it is defined at 0 and 1
        p = expected_p_dead(SCENARIOS[scenario])
        se = math.sqrt(p * (1 - p) / n) if n else None
        table.append([
            scenario, SCENARIOS[scenario], f"{sum(1 for r in mine if r[col['passed']])}/{len(mine)}",
            f"{k}/{n}", p_hat, p, se,
        ])
    out.append(harness.markdown_table(
        ["scenario", "freeze_s", "passed", "declared dead", "observed p", "model p", "model SE"], table))
    out.append("\nObserved p within about 2 model SEs of the model p is consistent with the model.")

    det = [r[col["detection_from_freeze_s"]] for r in rows if r[col["detection_from_freeze_s"]] is not None]
    if det:
        s = harness.summarize(det)
        out.append("\n### Detection time from the start of the freeze (runs declared dead)\n")
        out.append(harness.markdown_table(["metric"] + list(s), [["detection_from_freeze_s"] + list(s.values())]))

    shown = [h for h in HEADERS if h != "error"]
    out.append("\n### All runs\n")
    out.append(harness.markdown_table(shown, [[r[col[h]] for h in shown] for r in rows]))
    failures = [r for r in rows if not r[col["passed"]]]
    if failures:
        out.append("\n### Failures\n")
        out += [f"- {r[col['scenario']]} run {r[col['run']]}: {r[col['error']]}" for r in failures]
    return "\n".join(out) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description="SIGSTOP/SIGCONT chaos test: a slow but alive worker")
    parser.add_argument("--scenario", choices=list(SCENARIOS) + ["all"], default="all")
    parser.add_argument("--runs", type=int, default=10, help="runs per scenario")
    parser.add_argument("--seed", type=int, default=423, help="payload seed, the same for every run")
    parser.add_argument("--base-port", type=int, default=21000,
                        help="run N uses its own port, counting up from here; keep the range below 32768")
    args = parser.parse_args()

    bin_dir = harness.build()
    batch_dir = HERE / "runs" / (datetime.now().strftime("%Y%m%d-%H%M%S") + "-freeze")
    scenarios = list(SCENARIOS) if args.scenario == "all" else [args.scenario]

    rows = []
    port = args.base_port
    for scenario in scenarios:
        for run in range(1, args.runs + 1):
            run_dir = batch_dir / f"{scenario}_run_{run:02d}"
            row = run_freeze_test(bin_dir, scenario, args.seed, run, run_dir, port)
            port += 1
            rows.append(row)
            r = dict(zip(HEADERS, row))
            print(f"[{scenario} {run:02d}] {'PASS' if r['passed'] else 'FAIL'}  freeze={r['freeze_s']}s  "
                  f"phase={r['phase_delay_s']:.2f}s  dead={r['declared_dead']}  "
                  f"zombie_rejected={r['zombie_reports_rejected']}  {r['error']}")
            harness.write_csv(batch_dir / "results.csv", HEADERS, rows)

    summary = summary_markdown(rows)
    (batch_dir / "summary.md").write_text(summary)
    print()
    print(summary)
    print(f"logs and results: {batch_dir}")


if __name__ == "__main__":
    main()
