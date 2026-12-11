"""Plumbing for the chaos tests: building the binaries, starting and killing processes,
calling the scheduler-client CLI, and reading the server's log.

Nothing in here decides what a test does. The test script decides when to kill what, what
counts as a pass, and what to measure; this module only gives it the parts.

Typical use:

    bin_dir = build()
    with Cluster(bin_dir, run_dir=Path("runs/run_01")) as cluster:
        cluster.start_server()
        w2_id = cluster.start_worker("w2", max_jobs=3)
        job_id = cluster.submit("sleep", payload=5000)
        event = cluster.server_log.wait_for(
            lambda e: e.message == "job dispatched" and e.fields.get("worker_id") == w2_id,
            timeout=30,
        )
        t_kill = cluster.sigkill("w2")
    # leaving the `with` block kills every process the cluster started, even after an exception

Requires Python 3.8+.
"""

import csv
import json
import math
import os
import statistics
import re
import subprocess
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Dict, List, Optional, Sequence, Tuple

REPO = Path(__file__).resolve().parent.parent

# Any valid UUID that no job will ever have. `status` on it answers NotFound (exit 1) once the
# server is up, which is how start_server knows the server is accepting connections.
NIL_JOB_ID = "00000000-0000-0000-0000-000000000000"

# scheduler-client exit codes (see scheduler-client/src/main.rs)
EXIT_OK, EXIT_NOT_FOUND, EXIT_SERVER_ERROR, EXIT_VALIDATION, EXIT_TIMEOUT = 0, 1, 2, 3, 4

# States a job never leaves (CompletedJobOutcome on the server). Every other state can still change.
TERMINAL_STATES = ("succeeded", "dead_lettered", "abandoned")


# ---------------------------------------------------------------------------------------------
# Building
# ---------------------------------------------------------------------------------------------


def build(release: bool = False) -> Path:
    """Builds all three binaries once and returns the directory they are in.

    Run the binaries directly instead of through `cargo run`: every `cargo run` re-checks the
    whole build (slow on WSL when the source is under /mnt/c), and 30 of them at once queue up on
    cargo's build-directory lock.
    """
    cmd = ["cargo", "build", "--workspace", "--bins"] + (["--release"] if release else [])
    subprocess.run(cmd, cwd=REPO, check=True)

    # the target directory is not ./target here (.cargo/config.toml moves it), so ask cargo
    meta = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--no-deps"],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
    )
    target_dir = Path(json.loads(meta.stdout)["target_directory"])
    return target_dir / ("release" if release else "debug")


# ---------------------------------------------------------------------------------------------
# Reading the server's log
# ---------------------------------------------------------------------------------------------

# One line of tracing-subscriber's default format, e.g.
# 2026-11-20T00:45:25.054821Z  INFO scheduler_server::worker_service: job dispatched job_id=01a1... worker_id=01a1... dispatch_token=1
_LINE = re.compile(r"^(\S+Z)\s+(TRACE|DEBUG|INFO|WARN|ERROR)\s+(\S+?):\s(.*)$")

# key=value pairs. A value is either a quoted string (may contain spaces and \" escapes) or a
# run of non-space characters.
_FIELD = re.compile(r'(\w+)=("(?:[^"\\]|\\.)*"|\S+)')


@dataclass
class LogEvent:
    ts: datetime  # UTC, microsecond precision
    level: str  # INFO, WARN, ...
    target: str  # module path, e.g. scheduler_server::worker_service
    message: str  # e.g. "job dispatched"
    fields: Dict[str, str]  # e.g. {"job_id": "...", "worker_id": "...", "dispatch_token": "1"}
    raw: str  # the whole line

    def __str__(self) -> str:
        return self.raw


def parse_timestamp(text: str) -> datetime:
    """Parses tracing's RFC 3339 UTC timestamp, e.g. 2026-11-20T00:45:25.054821Z.

    datetime.fromisoformat only accepts the trailing Z from Python 3.11, and the number of
    fractional digits can vary, so this normalises both.
    """
    text = text.rstrip("Z")
    if "." in text:
        whole, frac = text.split(".", 1)
        text = whole + "." + (frac + "000000")[:6]
    else:
        text += ".000000"
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%f").replace(tzinfo=timezone.utc)


def parse_line(line: str) -> Optional[LogEvent]:
    """Parses one log line. Returns None for lines not in tracing's format (e.g. a println)."""
    m = _LINE.match(line)
    if m is None:
        return None
    ts, level, target, rest = m.groups()

    fields: Dict[str, str] = {}
    first_field_start = len(rest)
    for f in _FIELD.finditer(rest):
        first_field_start = min(first_field_start, f.start())
        value = f.group(2)
        if value.startswith('"') and value.endswith('"'):
            value = value[1:-1].replace('\\"', '"').replace("\\\\", "\\")
        fields[f.group(1)] = value

    return LogEvent(
        ts=parse_timestamp(ts),
        level=level,
        target=target,
        message=rest[:first_field_start].strip(),
        fields=fields,
        raw=line,
    )


class LogFollower:
    """Reads a log file that another process is still writing, like `tail -f`.

    Each call to poll() reads only what was appended since the last call. Every parsed event is
    also kept in .events, so after a run you can search the whole log without reading it again.

    Why a file and not stdout=PIPE: a pipe holds about 64 KiB. If the test stops reading it (for
    example while it sleeps or polls status), the server's next log write blocks once the pipe is
    full, and the server hangs in the middle of the test. A file never fills up, nothing is lost
    while you are not looking, and the full log is left on disk to inspect after a failed run.
    """

    def __init__(self, path: Path):
        self.path = path
        self.events: List[LogEvent] = []
        self._offset = 0
        self._partial = ""  # an unfinished last line, kept until its newline arrives

    def poll(self) -> List[LogEvent]:
        """Returns the events appended since the last call (possibly none)."""
        try:
            with open(self.path, "r", encoding="utf-8", errors="replace") as f:
                f.seek(self._offset)
                chunk = f.read()
                self._offset = f.tell()
        except FileNotFoundError:
            return []

        # The writer can be in the middle of a line when we read. Only complete lines (ending
        # in \n) are parsed; the unfinished tail waits for the next poll.
        text = self._partial + chunk
        lines = text.split("\n")
        self._partial = lines.pop()

        new = [e for e in (parse_line(line) for line in lines) if e is not None]
        self.events.extend(new)
        return new

    def wait_for(
        self,
        predicate: Callable[[LogEvent], bool],
        timeout: float,
        include_past: bool = True,
        interval: float = 0.02,
    ) -> LogEvent:
        """Returns the first event matching `predicate`, polling every `interval` seconds.

        With include_past=True (the default) events already read are searched first, so an
        event that happened before you started waiting is still found. Raises TimeoutError if
        nothing matches within `timeout` seconds.
        """
        if include_past:
            self.poll()
            for e in self.events:
                if predicate(e):
                    return e

        deadline = time.monotonic() + timeout
        while True:
            for e in self.poll():
                if predicate(e):
                    return e
            if time.monotonic() >= deadline:
                raise TimeoutError(f"no matching log line in {self.path} within {timeout}s")
            time.sleep(interval)

    def find_all(self, predicate: Callable[[LogEvent], bool]) -> List[LogEvent]:
        """Every event so far (after reading anything new) that matches `predicate`."""
        self.poll()
        return [e for e in self.events if predicate(e)]


# ---------------------------------------------------------------------------------------------
# Processes and the client
# ---------------------------------------------------------------------------------------------


@dataclass
class ClientResult:
    code: int  # exit code, see EXIT_* above
    out: str  # stdout, stripped
    err: str  # stderr, stripped


def to_datetime(epoch_seconds: float) -> datetime:
    """Converts a time.time() value to a UTC datetime, comparable with LogEvent.ts."""
    return datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)


@dataclass
class Cluster:
    """One server, its workers and the client, with every log written under run_dir.

    Use it as a context manager: leaving the `with` block kills everything it started,
    whether the test passed, failed an assert, or was stopped with Ctrl-C.
    """

    bin_dir: Path
    run_dir: Path
    addr: str = "127.0.0.1:50051"
    procs: Dict[str, subprocess.Popen] = field(default_factory=dict)
    worker_ids: Dict[str, str] = field(default_factory=dict)  # hostname -> worker_id
    server_log: Optional[LogFollower] = None

    # --- lifecycle -----------------------------------------------------------------------

    def __enter__(self) -> "Cluster":
        self.run_dir.mkdir(parents=True, exist_ok=True)
        return self

    def __exit__(self, *exc) -> None:
        self.stop_all()

    def _spawn(self, name: str, cmd: List[str], env: Optional[Dict[str, str]] = None) -> None:
        log_path = self.run_dir / f"{name}.log"
        # The child gets its own copy of the file descriptor, so closing ours right after
        # Popen is fine; the child keeps writing.
        with open(log_path, "w") as log:
            self.procs[name] = subprocess.Popen(
                cmd,
                stdout=log,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                env={**os.environ, **(env or {})},
            )

    def start_server(self, ready_timeout: float = 10.0) -> None:
        """Starts scheduler-server and returns once it answers RPCs.

        The server prints "listening on" *before* it binds the port, so that line does not mean
        it is ready. Instead this asks for a job that cannot exist and waits for NotFound
        (exit 1): only a server that is up can answer that.
        """
        self._spawn("server", [str(self.bin_dir / "scheduler-server")], {"SCHEDULER_ADDR": self.addr})
        self.server_log = LogFollower(self.run_dir / "server.log")

        deadline = time.monotonic() + ready_timeout
        while True:
            if self.procs["server"].poll() is not None:
                raise RuntimeError(f"scheduler-server exited early, see {self.run_dir / 'server.log'}")
            if self.client("status", NIL_JOB_ID, timeout_s=1).code == EXIT_NOT_FOUND:
                return
            if time.monotonic() >= deadline:
                raise TimeoutError(f"scheduler-server not answering on {self.addr} after {ready_timeout}s")
            time.sleep(0.1)

    def start_worker(self, hostname: str, max_jobs: int = 1, ready_timeout: float = 10.0) -> str:
        """Starts a worker-agent and returns its worker_id once the server logged its registration."""
        assert self.server_log is not None, "start_server first"
        self._spawn(
            hostname,
            [
                str(self.bin_dir / "worker-agent"),
                "--scheduler-addr", self.addr,
                "--hostname", hostname,
                "--max-concurrent-jobs", str(max_jobs),
            ],
        )
        event = self.server_log.wait_for(
            lambda e: e.message == "worker registered" and e.fields.get("hostname") == hostname,
            timeout=ready_timeout,
        )
        self.worker_ids[hostname] = event.fields["worker_id"]
        return event.fields["worker_id"]

    def sigkill(self, name: str) -> float:
        """Sends SIGKILL to one process and returns time.time() taken right before the signal.

        SIGKILL cannot be caught: no Drop runs, no shutdown code, the process just stops,
        the same as a crash or a power cut.
        """
        proc = self.procs[name]
        t_kill = time.time()
        proc.kill()  # SIGKILL on Linux
        proc.wait()
        return t_kill

    def is_alive(self, name: str) -> bool:
        return self.procs[name].poll() is None

    def stop_all(self) -> None:
        """Kills every process still running and reaps it, so no zombies or held ports are left."""
        for proc in self.procs.values():
            if proc.poll() is None:
                proc.kill()
        for proc in self.procs.values():
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass

    # --- client --------------------------------------------------------------------------

    def client(self, *args: str, timeout_s: int = 5) -> ClientResult:
        """Runs `scheduler-client --scheduler-addr ADDR --timeout T <args...>` and captures it."""
        cmd = [
            str(self.bin_dir / "scheduler-client"),
            "--scheduler-addr", self.addr,
            "--timeout", str(timeout_s),
            *args,
        ]
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout_s + 5)
        return ClientResult(r.returncode, r.stdout.strip(), r.stderr.strip())

    def submit(self, job_type: str, payload: int, priority: int = 5) -> str:
        """Submits one job and returns its id. Raises if the submit fails: a job that was never
        submitted must fail the test, not quietly shrink it."""
        r = self.client("submit", "--type", job_type, "--payload", str(payload), "--priority", str(priority))
        if r.code != EXIT_OK:
            raise RuntimeError(f"submit failed (exit {r.code}): {r.err}")
        return r.out

    def status(self, job_id: str) -> Tuple[Optional[str], Dict[str, str]]:
        """Returns (state, fields) for one job, e.g. ("succeeded", {"result": "5000", ...}).

        Returns (None, {}) on NotFound: a job can briefly be in no map while it moves between
        them, so callers should treat None as "not yet", not as "lost".
        Raises on any other failure, because then we did not learn anything about the job.
        """
        r = self.client("status", job_id)
        if r.code == EXIT_NOT_FOUND:
            return None, {}
        if r.code != EXIT_OK:
            raise RuntimeError(f"status {job_id} failed (exit {r.code}): {r.err}")

        # plain output: "<state> key=value key=value ..."
        state, _, rest = r.out.partition(" ")
        fields = {}
        for f in _FIELD.finditer(rest):
            value = f.group(2)
            fields[f.group(1)] = value[1:-1] if value.startswith('"') else value
        return state, fields

    def wait_for_terminal(
        self, job_ids: Sequence[str], timeout: float, interval: float = 0.5
    ) -> Dict[str, Optional[str]]:
        """Polls `status` until every job is in a TERMINAL_STATE or `timeout` seconds pass.

        Returns {job_id: last state seen} for every job, in both cases; None means the last
        check answered NotFound. It never raises on timeout: the caller decides what a job that
        is still "running" at the deadline means, and gets the full picture to report it.

        A job is checked again only while it is not terminal, so each round costs one client
        call per unfinished job, not one per job.
        """
        last: Dict[str, Optional[str]] = {job_id: None for job_id in job_ids}
        pending = set(job_ids)
        deadline = time.monotonic() + timeout

        while pending:
            for job_id in list(pending):
                state, _ = self.status(job_id)
                last[job_id] = state
                if state in TERMINAL_STATES:
                    pending.discard(job_id)
            if not pending or time.monotonic() >= deadline:
                break
            time.sleep(interval)

        return last


# ---------------------------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------------------------


def percentile(values: Sequence[float], q: float) -> Optional[float]:
    """The q-th percentile (0 < q < 1) by the nearest-rank method, or None if there are too few
    values for it to mean anything.

    Nearest rank: sort, take the value at position ceil(q * n). The result is always a value
    that was actually measured, which is the usual convention for latency reports.

    Guard: a pq estimate needs at least 1 / (1 - q) samples, otherwise there is not even one
    sample above it and "p99" is just the max under another name. So p90 needs 10 values,
    p95 needs 20, p99 needs 100. Even at the minimum the estimate is rough; the tail is where
    you have the fewest samples.
    """
    n = len(values)
    if n == 0 or n < math.ceil(round(1 / (1 - q), 9)):
        return None
    rank = math.ceil(q * n)  # 1-based
    return sorted(values)[rank - 1]


def summarize(values: Sequence[float]) -> Dict[str, Optional[float]]:
    """n, min, mean, stdev, variance, p50, p90, p95, p99 and max of a list of measurements.

    stdev and variance are the sample versions (divide by n - 1) and need at least 2 values.
    Percentiles that don't have enough samples behind them are None (see percentile()).
    """
    n = len(values)
    return {
        "n": n,
        "min": min(values) if n else None,
        "mean": statistics.mean(values) if n else None,
        "stdev": statistics.stdev(values) if n >= 2 else None,
        "variance": statistics.variance(values) if n >= 2 else None,
        "p50": percentile(values, 0.50),
        "p90": percentile(values, 0.90),
        "p95": percentile(values, 0.95),
        "p99": percentile(values, 0.99),
        "max": max(values) if n else None,
    }


def _cell(value: object, decimals: int) -> str:
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, float):
        return f"{value:.{decimals}f}"
    return str(value)


def markdown_table(headers: Sequence[str], rows: Sequence[Sequence[object]], decimals: int = 3) -> str:
    """A GitHub Markdown table with padded columns, readable both raw and rendered.

    Floats are shown with `decimals` places, None as "-", booleans as yes/no.
    """
    cells = [[_cell(v, decimals) for v in row] for row in rows]
    widths = [max([len(h)] + [len(r[i]) for r in cells]) for i, h in enumerate(headers)]

    def line(values: Sequence[str]) -> str:
        return "| " + " | ".join(v.ljust(w) for v, w in zip(values, widths)) + " |"

    out = [line(headers), "|" + "|".join("-" * (w + 2) for w in widths) + "|"]
    out += [line(r) for r in cells]
    return "\n".join(out)


def write_csv(path: Path, headers: Sequence[str], rows: Sequence[Sequence[object]]) -> None:
    """Writes the raw rows, full precision, one row per run. Keep this file even when you only
    publish the summary: every number in the summary can be recomputed from it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(headers)
        w.writerows(rows)
