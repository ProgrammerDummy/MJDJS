"""chaos kill test: SIGKILL one worker in the middle of its jobs and prove no job is lost.

Two scenarios, because they measure different things:

  B "loaded"  (the roadmap's test): 3 workers x 3 slots, 30 jobs. w2 is killed while every slot
              is busy. Proves zero job loss under load. Its reassignment time is mostly queueing
              delay: a reclaimed job waits until a survivor finishes one of its own jobs, so the
              number describes the workload (payload lengths) more than the scheduler.

  A "spare"   w2 alone takes 3 jobs; w1 and w3 join afterwards with nothing to do. w2 is killed
              while the survivors are idle with free slots, so reassignment time is only how
              fast an idle worker's poll picks the job up (pull-model latency, up to ~2s of
              idle backoff). This is the number that describes the recovery mechanism.

Detection time (SIGKILL -> "worker declared dead") depends only on heartbeat timing, so it is
valid in both scenarios.

Each run has two phases:
  1. live:     start processes, submit, wait for w2 to hold jobs, SIGKILL it, poll every job
               until all are finished or the deadline passes. Only things that decide what to
               do next happen here.
  2. analysis: after every process is stopped, read the complete server log and compute the
               timings and orphans from it. The log is kept, so a run can be re-analysed later.

Usage:
  python3 killtest.py                      # both scenarios, 10 runs each
  python3 killtest.py --scenario B --runs 3
  python3 killtest.py --scenario A --runs 100   # enough runs for p99 (roughly 45 minutes)
Results go to runs/<timestamp>/: results.csv (one row per run, raw), summary.md, and one folder
of process logs per run.
"""

import argparse
import random
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Set

import harness

HERE = Path(__file__).resolve().parent

MSG_DISPATCHED = "job dispatched"
MSG_ACCEPTED = "result accepted"
MSG_DEAD = "heartbeat deadline expired, worker declared dead"

# Each job sleeps a random time in this range. Scenario A's jobs are longer: w2 gets no new work
# there, so its 3 jobs must outlast the longest kill delay or w2 would be idle when it dies.
PAYLOAD_MS = {"A": (8000, 12000), "B": (3000, 6000)}

# After w2 is known to hold jobs, wait a random time in this range before the kill. It spans one
# whole heartbeat interval (5s), so the kill lands at a random point in w2's heartbeat cycle.
# A fixed delay would hit the same point every run and detection would always measure the same
# value (13.7s in the first trial) instead of its real 10-15s spread. The 1s minimum makes sure
# the job has started on w2.
KILL_DELAY_RANGE_S = (1.0, 6.0)
COMPLETION_TIMEOUT_S = 90  # 15s detection + ~22s of work on the surviving slots, with margin

HEADERS = [
    "scenario", "run", "seed", "kill_delay_s", "jobs", "orphans", "jobs_held", "detection_s",
    "reassign_first_s", "reassign_last_s", "lost", "duplicate_results", "passed", "error",
]


# ---------------------------------------------------------------------------------------------
# Phase 1: live
# ---------------------------------------------------------------------------------------------


def wait_until_w2_holds(cluster: harness.Cluster, w2_id: str, count: int, timeout: float) -> None:
    """Waits until the server has dispatched `count` jobs to w2."""
    deadline = time.monotonic() + timeout
    while True:
        held = cluster.server_log.find_all(
            lambda e: e.message == MSG_DISPATCHED and e.fields.get("worker_id") == w2_id
        )
        if len(held) >= count:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"w2 got {len(held)} of {count} jobs within {timeout}s")
        time.sleep(0.05)


def live_loaded(cluster: harness.Cluster, rng: random.Random) -> List[str]:
    """Scenario B: 3 workers x 3 slots, 30 jobs, kill w2 while everything is busy."""
    for host in ("w1", "w2", "w3"):
        cluster.start_worker(host, max_jobs=3)
    w2_id = cluster.worker_ids["w2"]

    job_ids = [cluster.submit("sleep", payload=rng.randint(*PAYLOAD_MS["B"])) for _ in range(30)]
    wait_until_w2_holds(cluster, w2_id, count=1, timeout=30)
    return job_ids


def live_spare(cluster: harness.Cluster, rng: random.Random) -> List[str]:
    """Scenario A: w2 takes 3 jobs alone, then two idle workers with free slots join."""
    cluster.start_worker("w2", max_jobs=3)
    w2_id = cluster.worker_ids["w2"]

    job_ids = [cluster.submit("sleep", payload=rng.randint(*PAYLOAD_MS["A"])) for _ in range(3)]
    wait_until_w2_holds(cluster, w2_id, count=3, timeout=30)

    # joining only now guarantees w2 holds all 3 and the survivors start with every slot free
    for host in ("w1", "w3"):
        cluster.start_worker(host, max_jobs=3)
    return job_ids


SCENARIOS = {"A": ("spare", live_spare), "B": ("loaded", live_loaded)}


# ---------------------------------------------------------------------------------------------
# Phase 2: analysis
# ---------------------------------------------------------------------------------------------


@dataclass
class Analysis:
    orphans: Set[str]
    jobs_held: Optional[int]
    detection_s: Optional[float]
    reassign_first_s: Optional[float]
    reassign_last_s: Optional[float]
    not_reassigned: Set[str]
    duplicate_results: int


def analyze(events: List[harness.LogEvent], w2_id: str, t_kill: datetime) -> Analysis:
    """Computes everything the run measures from the complete server log."""

    def is_w2(e: harness.LogEvent) -> bool:
        return e.fields.get("worker_id") == w2_id

    # Orphans: jobs the server had dispatched to w2 and not yet received a result for when w2
    # died. A job that w2 finished before the kill is not an orphan.
    dispatched = {e.fields["job_id"] for e in events if e.message == MSG_DISPATCHED and is_w2(e) and e.ts <= t_kill}
    finished = {e.fields["job_id"] for e in events if e.message == MSG_ACCEPTED and is_w2(e) and e.ts <= t_kill}
    orphans = dispatched - finished

    dead = next((e for e in events if e.message == MSG_DEAD and is_w2(e)), None)
    if dead is None:
        return Analysis(orphans, None, None, None, None, set(orphans), 0)

    # Reassignment: the first dispatch of each orphan after the death, to a different worker.
    reassigned_at: Dict[str, datetime] = {}
    for e in events:
        job_id = e.fields.get("job_id")
        if (
            e.message == MSG_DISPATCHED
            and job_id in orphans
            and job_id not in reassigned_at
            and e.ts > dead.ts
            and not is_w2(e)
        ):
            reassigned_at[job_id] = e.ts

    def seconds_after_death(ts: datetime) -> float:
        return (ts - dead.ts).total_seconds()

    # At-least-once delivery allows a job to be reported twice; count it rather than fail on it.
    accepted_counts: Dict[str, int] = {}
    for e in events:
        if e.message == MSG_ACCEPTED:
            accepted_counts[e.fields["job_id"]] = accepted_counts.get(e.fields["job_id"], 0) + 1

    return Analysis(
        orphans=orphans,
        jobs_held=int(dead.fields["jobs_held"]),
        detection_s=(dead.ts - t_kill).total_seconds(),
        reassign_first_s=seconds_after_death(min(reassigned_at.values())) if reassigned_at else None,
        reassign_last_s=seconds_after_death(max(reassigned_at.values())) if reassigned_at else None,
        not_reassigned=orphans - set(reassigned_at),
        duplicate_results=sum(1 for n in accepted_counts.values() if n > 1),
    )


# ---------------------------------------------------------------------------------------------
# One run, and the batch
# ---------------------------------------------------------------------------------------------


def run_kill_chaos_test(bin_dir: Path, scenario: str, seed: int, run_num: int, run_dir: Path, port: int) -> list:
    """Runs one scenario once and returns its results row (see HEADERS)."""
    name, live = SCENARIOS[scenario]
    # Two generators on purpose. The payloads use only `seed`, so every run gets the same jobs and
    # runs differ only in timing. The kill delay must differ between runs, so its generator also
    # takes the scenario and run number (still reproducible: the same run always gets the same delay).
    rng = random.Random(seed)
    kill_delay_s = random.Random(f"kill-{seed}-{scenario}-{run_num}").uniform(*KILL_DELAY_RANGE_S)
    job_ids: List[str] = []
    final: Dict[str, Optional[str]] = {}

    try:
        with harness.Cluster(bin_dir, run_dir=run_dir, addr=f"127.0.0.1:{port}") as cluster:
            cluster.start_server()
            job_ids = live(cluster, rng)
            w2_id = cluster.worker_ids["w2"]

            time.sleep(kill_delay_s)
            t_kill = harness.to_datetime(cluster.sigkill("w2"))

            final = cluster.wait_for_terminal(job_ids, timeout=COMPLETION_TIMEOUT_S)
        # every process is stopped here, so the log file is complete
    except Exception as e:
        # the run broke before completion was checked, so "lost" is unknown unless polling ran
        lost = len([j for j in job_ids if final.get(j) != "succeeded"]) if final else None
        return [name, run_num, seed, kill_delay_s, len(job_ids), None, None, None, None, None, lost, None, False, repr(e)]

    events = harness.LogFollower(run_dir / "server.log")
    events.poll()
    a = analyze(events.events, w2_id, t_kill)

    lost = sorted(j for j, s in final.items() if s != "succeeded")
    problems = []
    if lost:
        problems.append(f"{len(lost)} job(s) not succeeded: {', '.join(f'{j}={final[j]}' for j in lost)}")
    if a.detection_s is None:
        problems.append("w2 never declared dead")
    if a.jobs_held is not None and a.jobs_held != len(a.orphans):
        problems.append(f"server says w2 held {a.jobs_held}, log shows {len(a.orphans)} orphans")
    if not a.orphans:
        problems.append("w2 held no jobs at the kill, so nothing was tested")
    if a.not_reassigned:
        problems.append(f"orphans never reassigned: {sorted(a.not_reassigned)}")

    return [
        name, run_num, seed, kill_delay_s, len(job_ids), len(a.orphans), a.jobs_held, a.detection_s,
        a.reassign_first_s, a.reassign_last_s, len(lost), a.duplicate_results,
        not problems, "; ".join(problems),
    ]


def summary_markdown(rows: List[list]) -> str:
    """Per-scenario statistics of the timing columns, then the per-run table."""
    col = {h: i for i, h in enumerate(HEADERS)}
    parts = []
    for name in sorted({r[col["scenario"]] for r in rows}):
        mine = [r for r in rows if r[col["scenario"]] == name]
        passed = sum(1 for r in mine if r[col["passed"]])
        stat_rows = []
        stat_names: List[str] = []
        for metric in ("detection_s", "reassign_first_s", "reassign_last_s"):
            values = [r[col[metric]] for r in mine if r[col[metric]] is not None]
            s = harness.summarize(values)
            stat_names = list(s)
            stat_rows.append([metric] + list(s.values()))
        parts.append(f"### Scenario {name}: {passed}/{len(mine)} passed\n")
        parts.append(harness.markdown_table(["metric"] + stat_names, stat_rows))
        parts.append("\n`-` under a percentile means too few runs for it: p90 needs 10, p95 needs 20, p99 needs 100.")
        parts.append("")

    shown = [h for h in HEADERS if h != "error"]
    parts.append("### All runs\n")
    parts.append(harness.markdown_table(shown, [[r[col[h]] for h in shown] for r in rows]))
    failures = [r for r in rows if not r[col["passed"]]]
    if failures:
        parts.append("\n### Failures\n")
        parts += [f"- {r[col['scenario']]} run {r[col['run']]}: {r[col['error']]}" for r in failures]
    return "\n".join(parts) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description="SIGKILL chaos test for one worker")
    parser.add_argument("--scenario", choices=["A", "B", "both"], default="both")
    parser.add_argument("--runs", type=int, default=10, help="runs per scenario (roadmap: 10)")
    parser.add_argument("--seed", type=int, default=423,
                        help="payload seed; the same for every run so only timing differs between runs")
    # Ports must stay below Linux's ephemeral range (32768-60999 by default, see
    # /proc/sys/net/ipv4/ip_local_port_range). Every scheduler-client call connects from a
    # kernel-chosen port in that range, and when the client exits its port sits in TIME_WAIT for
    # 60s. Linux lets a listener bind a port still held by a TIME_WAIT connection only if that
    # connection's socket also had SO_REUSEADDR, and client sockets don't. With ~1000 client calls
    # per run, a server port inside the range is sometimes taken (B_run_05 at 50114 hit this).
    parser.add_argument("--base-port", type=int, default=20100,
                        help="run N uses its own port, counting up from here; keep the range below 32768")
    args = parser.parse_args()

    bin_dir = harness.build()
    batch_dir = HERE / "runs" / datetime.now().strftime("%Y%m%d-%H%M%S")
    scenarios = ["A", "B"] if args.scenario == "both" else [args.scenario]

    rows = []
    port = args.base_port
    for scenario in scenarios:
        for run in range(1, args.runs + 1):
            run_dir = batch_dir / f"{scenario}_run_{run:02d}"
            row = run_kill_chaos_test(bin_dir, scenario, args.seed, run, run_dir, port)
            port += 1
            rows.append(row)
            r = dict(zip(HEADERS, row))
            print(f"[{scenario} {run:02d}] {'PASS' if r['passed'] else 'FAIL'}  "
                  f"detection={r['detection_s']}s  reassign_last={r['reassign_last_s']}s  {r['error']}")
            # rewritten after every run, so a crash or Ctrl-C keeps everything finished so far
            harness.write_csv(batch_dir / "results.csv", HEADERS, rows)

    summary = summary_markdown(rows)
    (batch_dir / "summary.md").write_text(summary)
    print()
    print(summary)
    print(f"logs and results: {batch_dir}")


if __name__ == "__main__":
    main()
