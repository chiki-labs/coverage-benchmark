"""Local-only benchmark for Proofline async coverage upload scheduling."""

from __future__ import annotations

import argparse
import contextlib
import csv
import gc
import hashlib
import importlib.metadata
import json
import math
import os
import platform
import random
import socket
import statistics as stats
import subprocess
import sys
import threading
import tracemalloc
from dataclasses import asdict, dataclass, fields
from datetime import UTC, datetime
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from time import perf_counter_ns
from unittest.mock import patch
from urllib.request import ProxyHandler, Request, build_opener
from uuid import UUID

import anyio
import httpx2
import psutil

MIB = 1024**2
SIZES = (
    10 * 1024,
    100 * 1024,
    500 * 1024,
    *(x * MIB for x in (1, 2, 5, 10, 15, 20, 25, 30)),
)
SHA = "a" * 40
ORG = UUID(int=1)
REPO = UUID(int=2)
TOKEN = "local-benchmark-fixture"
UPLOAD = f"/api/v1/organizations/{ORG}/repositories/{REPO}/coverage-reports"
RECEIPT = {
    "report_id": str(UUID(int=3)),
    "tested_sha": SHA,
    "created": True,
    "covered_lines": 1,
    "instrumented_lines": 1,
    "formats": ["LCOV"],
}
RECEIPT_BYTES = json.dumps(RECEIPT).encode()
OPEN_LOCAL = build_opener(ProxyHandler({})).open
JSON_OPTIONS = dict(ensure_ascii=False, separators=(",", ":"), allow_nan=False)
TICK_NS = 1_000_000


class LocalServer(ThreadingHTTPServer):
    daemon_threads = False
    request_queue_size = 32

    def __init__(self):
        super().__init__(("127.0.0.1", 0), LocalPeer)
        self.lock = threading.Lock()
        self.expected = {}
        self.uploads = self.bad = self.pings = 0
        self.first_error = None


class LocalPeer(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        super().setup()
        self.connection.settimeout(30)
        self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def log_message(self, *_args):
        pass

    def reply(self, status, content):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def do_GET(self):
        if self.path == "/ping":
            with self.server.lock:
                self.server.pings += 1
            self.reply(200, b"{}")
        elif self.path == "/stats":
            with self.server.lock:
                status = [
                    self.server.uploads,
                    self.server.bad,
                    self.server.pings,
                    self.server.first_error,
                ]
            self.reply(200, json.dumps(status).encode())
        else:
            self.reply(404, b"{}")

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        if self.path == "/expect":
            with self.server.lock:
                self.server.expected = json.loads(self.rfile.read(length))
                self.server.uploads = self.server.bad = self.server.pings = 0
                self.server.first_error = None
            self.reply(200, b"{}")
            return
        chunked = self.headers.get("Transfer-Encoding", "").lower() == "chunked"
        if self.path != UPLOAD or not (chunked or 0 < length <= 30 * MIB):
            self.close_connection = True
            self.reply(400, b"{}")
            return
        fingerprint = hashlib.sha256()
        received = 0
        for part in self.body_parts(length, chunked):
            received += len(part)
            fingerprint.update(part)
        sent = {"bytes": received, "sha256": fingerprint.hexdigest()}
        valid = (
            sent == self.server.expected
            and self.headers.get("Content-Type") == "application/json"
            and self.headers.get("Authorization") == f"Bearer {TOKEN}"
        )
        with self.server.lock:
            self.server.uploads += 1
            self.server.bad += not valid
            if not valid and self.server.first_error is None:
                self.server.first_error = sent
        self.reply(201 if valid else 422, RECEIPT_BYTES if valid else b"{}")

    def body_parts(self, length, chunked):
        remaining = 30 * MIB
        while True:
            if chunked:
                length = int(self.rfile.readline(128).split(b";", 1)[0], 16)
                if length == 0:
                    while (trailer := self.rfile.readline(8192)) not in (b"\r\n", b""):
                        if not trailer.endswith(b"\r\n"):
                            raise ValueError("invalid chunked trailer")
                    return
            if not 0 <= length <= remaining:
                raise ValueError("body exceeds local benchmark limit")
            remaining -= length
            while length:
                chunk = self.rfile.read(min(length, 256 * 1024))
                if not chunk:
                    raise EOFError("incomplete benchmark upload")
                length -= len(chunk)
                yield chunk
            if not chunked:
                return
            if self.rfile.read(2) != b"\r\n":
                raise ValueError("invalid chunked request")


def serve():
    with LocalServer() as server:
        print(server.server_port, flush=True)
        server.serve_forever()


def rss_monitor(pid):
    process = psutil.Process(pid)
    lock = threading.Lock()
    state = {"start": None, "peak": None, "samples": 0}
    stopped = threading.Event()

    def sample():
        while not stopped.wait(0.002):
            with lock:
                if state["start"] is not None:
                    state["peak"] = max(state["peak"], process.memory_info().rss)
                    state["samples"] += 1

    thread = threading.Thread(target=sample, daemon=True)
    thread.start()
    try:
        for command in sys.stdin:
            with lock:
                if command.strip() == "start":
                    rss = process.memory_info().rss
                    state.update(start=rss, peak=rss, samples=1)
                    print("ok", flush=True)
                elif command.strip() == "stop":
                    state["peak"] = max(state["peak"], process.memory_info().rss)
                    print(json.dumps(state), flush=True)
                    state["start"] = None
    finally:
        stopped.set()
        thread.join()


@dataclass(frozen=True)
class Case:
    backend: str
    transport: str
    variant: str
    payload_bytes: int
    jobs: int = 1
    shape: str = "ascii"
    reports: int = 1
    profile: str = "timing"
    scenario: str = "solo"
    extended: bool = False

    @property
    def key(self):
        return "/".join(str(getattr(self, field.name)) for field in fields(self))


@dataclass(frozen=True)
class Fixture:
    model: object
    wire: bytes
    sha256: str

    @property
    def expected(self):
        return {"bytes": len(self.wire), "sha256": self.sha256}


def encoded_size(value):
    return len(json.dumps(value, **JSON_OPTIONS).encode("utf-8"))


def lc_notes(count, cost):
    remaining = count
    first = 1
    digits = 1
    result = 0
    while remaining:
        group = min(remaining, first * 9)
        result += group * (digits + cost)
        remaining -= group
        first *= 10
        digits += 1
    return result


def coverage_report(index, size, shape):
    separator = "\r\n" if shape == "crlf" else "\n"
    source = {
        "ascii": "src/file",
        "unicode": "src/café-東京-🙂",
        "escaped": 'src/a"b\\c',
        "crlf": "src/file",
    }[shape]
    head = f"TN:benchmark{separator}SF:{source}-{index}"
    tail = f"{separator}end_of_record{separator}"
    budget = size - encoded_size(head + tail) + 2
    cost = 9 if shape == "crlf" else 7
    lo, hi = 0, budget // (cost + 1) + 1
    while lo + 1 < hi:
        mid = (lo + hi) // 2
        if lc_notes(mid, cost) <= budget:
            lo = mid
        else:
            hi = mid
    if lo == 0:
        raise ValueError("fixture is too small for one LCOV line record")
    padding = "x" * (budget - lc_notes(lo, cost))
    chunks = (
        "".join(
            f"{separator}DA:{line},1"
            for line in range(first, min(lo + 1, first + 8192))
        )
        for first in range(1, lo + 1, 8192)
    )
    return "".join((head, padding, "".join(chunks), tail))


@lru_cache(maxsize=2)
def fixture(target, shape, count):
    from proofline import CoverageUploadRequest, UploadedReport

    names = [f"report-{index}.lcov" for index in range(count)]
    empty = CoverageUploadRequest(
        reports=[UploadedReport(name=name, content="") for name in names],
        tested_sha=SHA,
    )
    available = target - encoded_size(empty.to_dict())
    reports = [
        UploadedReport(
            name=name,
            content=coverage_report(
                index, available // count + (index < available % count), shape
            ),
        )
        for index, name in enumerate(names)
    ]
    model = CoverageUploadRequest(reports=reports, tested_sha=SHA)
    payload = model.to_dict()
    wire = httpx2.Request("POST", "http://127.0.0.1", json=payload).content
    assert len(wire) == target <= 30 * MIB and json.loads(wire) == payload
    return Fixture(model, wire, hashlib.sha256(wire).hexdigest())


def matrix(suite, backends, aggregate_mib):
    cases = []
    skipped = []
    for backend in backends:
        cases.append(Case(backend, "mock", "idle", 0))
        for size in SIZES:
            for transport in ("mock", "loopback"):
                for variant in ("sdk", "preencoded"):
                    cases.append(Case(backend, transport, variant, size))
            for variant in ("sync-json", "worker-json"):
                cases.append(Case(backend, "mock", variant, size))
            cases.append(Case(backend, "mock", "sdk", size, profile="phases"))
        for size in (MIB, 10 * MIB):
            for jobs in (2, 4, 8):
                for transport in ("mock", "loopback"):
                    for variant in ("sdk", "preencoded"):
                        case = Case(
                            backend,
                            transport,
                            variant,
                            size,
                            jobs,
                            scenario="concurrent",
                        )
                        (
                            cases if size * jobs <= aggregate_mib * MIB else skipped
                        ).append(case)
        for size in (MIB, 20 * MIB):
            for shape, count in (
                ("ascii", 10),
                ("unicode", 1),
                ("escaped", 1),
                ("crlf", 1),
            ):
                cases.append(
                    Case(
                        backend,
                        "mock",
                        "sdk",
                        size,
                        shape=shape,
                        reports=count,
                        scenario="shape",
                    )
                )
        for size in (MIB, 10 * MIB, 30 * MIB):
            for variant in ("sdk", "preencoded", "worker-json"):
                cases.append(Case(backend, "mock", variant, size, scenario="cancel"))
            for variant in ("sdk", "preencoded", "worker-json"):
                cases.append(Case(backend, "mock", variant, size, profile="memory"))
            for variant in ("sdk", "preencoded"):
                cases.append(Case(backend, "mock", variant, size, profile="bare"))
        for jobs in (2, 4, 8):
            case = Case(
                backend,
                "mock",
                "sdk",
                10 * MIB,
                jobs,
                profile="memory",
                scenario="concurrent",
            )
            (
                cases if case.payload_bytes * jobs <= aggregate_mib * MIB else skipped
            ).append(case)
    if "asyncio" in backends:
        for variant in ("sdk", "preencoded"):
            cases.append(Case("asyncio", "mock", variant, 20 * MIB, extended=True))
    if suite == "quick":
        cases = [
            c
            for c in cases
            if c.payload_bytes in (0, 10 * 1024, MIB, 10 * MIB)
            and c.jobs <= 2
            and not c.extended
        ]
    return cases, skipped


class TrialWire:
    def __init__(self, sample, cancel=False):
        self.sample = sample
        self.cancel = cancel
        self.arrivals = []

    async def __call__(self, request):
        assert request.method == "POST" and request.url.path == UPLOAD
        assert request.headers["content-type"] == "application/json"
        assert request.headers["authorization"] == f"Bearer {TOKEN}"
        self.arrivals.append((perf_counter_ns(), request.content))
        if self.cancel:
            await anyio.sleep_forever()
        await anyio.lowlevel.checkpoint()
        return httpx2.Response(201, json=RECEIPT)

    def verify(self, expected):
        assert len(self.arrivals) == expected
        for _arrival, wire in self.arrivals:
            assert len(wire) == len(self.sample.wire)
            assert (
                wire is self.sample.wire
                or hashlib.sha256(wire).hexdigest() == self.sample.sha256
            )


class PhaseProbe:
    """Observe the installed HTTP library, outside the primary timing matrix."""

    def __init__(self):
        self.events = {}
        self.building_request = False

    def __enter__(self):
        import httpx2._content as content
        from proofline import CoverageUploadRequest

        self.stack = contextlib.ExitStack()
        for obj, attr, name in (
            (CoverageUploadRequest, "to_dict", "model_to_dict"),
            (content, "json_dumps", "json_dumps"),
            (content, "encode_json", "encode_json"),
            (httpx2.AsyncClient, "build_request", "build_request"),
        ):
            original = getattr(obj, attr)
            self.stack.enter_context(
                patch.object(obj, attr, self.wrapper(original, name))
            )
        return self

    def wrapper(self, func, name):
        def wrapped(*args, **kwargs):
            is_builder = name == "build_request"
            previous = self.building_request
            if is_builder:
                self.building_request = True
            start = perf_counter_ns()
            try:
                return func(*args, **kwargs)
            finally:
                # The mock can also encode a receipt, outside this request builder.
                if self.building_request or name == "model_to_dict":
                    self.events.setdefault(name, perf_counter_ns() - start)
                self.building_request = previous

        return wrapped

    def __exit__(self, *exc):
        return self.stack.__exit__(*exc)


def serialize(model):
    return httpx2.Request("POST", "http://127.0.0.1", json=model.to_dict()).content


async def probe_heartbeat(started, stop, gaps, lateness):
    last = perf_counter_ns()
    started.set()
    while not stop.is_set():
        due = last + TICK_NS
        await anyio.sleep(max(0, (due - perf_counter_ns()) / 1e9))
        actual = perf_counter_ns()
        gaps.append(actual - last)
        lateness.append(max(0, actual - due))
        last = actual


async def operation(case, sdk, client, sample):
    if case.variant == "idle":
        await anyio.sleep(TICK_NS / 1e9)
        return
    if case.variant == "sdk":
        response = await sdk.upload_coverage_reports(ORG, REPO, body=sample.model)
        assert (
            str(response.report_id) == RECEIPT["report_id"]
            and response.tested_sha == SHA
        )
        return
    if case.variant == "preencoded":
        wire = sample.wire
    elif case.variant == "sync-json":
        wire = serialize(sample.model)
    else:
        wire = await anyio.to_thread.run_sync(serialize, sample.model)
    response = await client.post(
        UPLOAD, content=wire, headers={"Content-Type": "application/json"}
    )
    assert response.status_code == 201 and response.json() == RECEIPT


async def trial(case, sdk, client, ping, state, sample, rss):
    measured = {}
    wire = TrialWire(sample, case.scenario == "cancel")
    state["wire"] = wire
    gaps, lateness = [], []
    timings = [None] * case.jobs
    stop, ready = anyio.Event(), anyio.Event()
    probe_ready = anyio.Event()
    heartbeat_ready = anyio.Event()
    scope = anyio.CancelScope()
    active = case.profile == "timing"
    start = 0

    async def ping_or_cancel():
        probe_ready.set()
        await ready.wait()
        due = start + TICK_NS
        await anyio.sleep(max(0, (due - perf_counter_ns()) / 1e9))
        fired = perf_counter_ns()
        if case.scenario == "cancel":
            measured["cancel_requested_ns"] = fired - start
            measured["cancel_timer_late_ns"] = max(0, fired - due)
            scope.cancel()
        else:
            response = await ping.get("/ping")
            finished = perf_counter_ns()
            response.raise_for_status()
            measured["ping_dispatch_to_response_ns"] = finished - fired
            measured["ping_due_to_response_ns"] = finished - due

    async def one(index):
        entered = perf_counter_ns()
        try:
            await operation(case, sdk, client, sample)
        finally:
            timings[index] = (entered, perf_counter_ns())

    if rss is not None:
        rss.stdin.write("start\n")
        rss.stdin.flush()
        assert rss.stdout.readline().strip() == "ok"
        tracemalloc.start()
    diagnosis = PhaseProbe() if case.profile == "phases" else None
    try:
        with diagnosis if diagnosis else contextlib.nullcontext():
            async with anyio.create_task_group() as group:
                if active:
                    group.start_soon(
                        probe_heartbeat, heartbeat_ready, stop, gaps, lateness
                    )
                    group.start_soon(ping_or_cancel)
                    await heartbeat_ready.wait()
                    await probe_ready.wait()
                start = perf_counter_ns()
                ready.set()
                with scope:
                    if case.jobs == 1:
                        await one(0)
                    else:
                        async with anyio.create_task_group() as uploads:
                            for index in range(case.jobs):
                                uploads.start_soon(one, index)
                end = perf_counter_ns()
                stop.set()
    finally:
        if rss is not None:
            allocation = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            rss.stdin.write("stop\n")
            rss.stdin.flush()
            process_memory = json.loads(rss.stdout.readline())
    duration = end - start
    result = dict(
        duration_ns=duration,
        operation_start_ns=start,
        first_transport_entry_ns=(
            wire.arrivals[0][0] - start if wire.arrivals else None
        ),
        job_service_ns=[b - a for a, b in timings],
        job_start_offsets_ns=[a - start for a, b in timings],
        job_end_offsets_ns=[b - start for a, b in timings],
    )
    if case.scenario == "cancel":
        assert scope.cancel_called
        assert len(wire.arrivals) <= 1
        result["cancel_due_to_finished_ns"] = duration - TICK_NS
        result["cancel_request_to_finished_ns"] = (
            duration - measured["cancel_requested_ns"]
        )
        expected = len(wire.arrivals)
    else:
        expected = 0 if case.variant == "idle" else case.jobs
        if case.variant != "idle":
            result["throughput_mib_s"] = (
                case.payload_bytes * case.jobs * 1e9 / duration / MIB
            )
    if active:
        result.update(
            heartbeat_gaps_ns=gaps,
            heartbeat_lateness_ns=lateness,
            max_heartbeat_gap_ns=max(gaps),
            max_heartbeat_late_ns=max(lateness),
        )
    if case.transport == "mock":
        wire.verify(expected)
        result["mock_posts"] = len(wire.arrivals)
    if diagnosis:
        result.update({name + "_ns": value for name, value in diagnosis.events.items()})
        if {"encode_json", "json_dumps"} <= diagnosis.events.keys():
            result["encode_minus_dumps_ns"] = (
                diagnosis.events["encode_json"] - diagnosis.events["json_dumps"]
            )
        content = sample.model.to_dict()
        begin = perf_counter_ns()
        as_text = json.dumps(content, **JSON_OPTIONS)
        split = perf_counter_ns()
        encoded = as_text.encode("utf-8")
        finished = perf_counter_ns()
        assert encoded == sample.wire
        result.update(
            isolated_dumps_ns=split - begin, isolated_utf8_ns=finished - split
        )
    if rss is not None:
        result.update(
            python_peak_bytes=allocation[1],
            rss_start_bytes=process_memory["start"],
            rss_peak_bytes=process_memory["peak"],
            rss_samples=process_memory["samples"],
            rss_delta_bytes=process_memory["peak"] - process_memory["start"],
        )
    state["wire"] = None
    return {**result, **measured}


async def run_case(case, url, warmups, runs, rss, progress):
    from proofline import AsyncProoflineClient

    sample = (
        fixture(case.payload_bytes, case.shape, case.reports)
        if case.payload_bytes
        else None
    )
    state = {"wire": None}

    async def dispatch(request):
        return await state["wire"](request)

    async with contextlib.AsyncExitStack() as stack:
        sdk = await stack.enter_async_context(
            AsyncProoflineClient(TOKEN, base_url=url, timeout=30)
        )
        client = sdk._http
        if case.transport == "mock":
            client = await stack.enter_async_context(
                httpx2.AsyncClient(
                    base_url=url,
                    transport=httpx2.MockTransport(dispatch),
                    auth=sdk._http.auth,
                    trust_env=False,
                )
            )
            stack.enter_context(patch.object(sdk, "_http", client))
            sdk._api.set_async_httpx_client(client)
        ping = await stack.enter_async_context(
            httpx2.AsyncClient(base_url=url, timeout=30, trust_env=False)
        )
        await ping.get("/ping")
        for index in range(warmups + runs):
            result = await trial(case, sdk, client, ping, state, sample, rss)
            progress(
                dict(
                    **asdict(case),
                    case=case.key,
                    sample_kind="warmup" if index < warmups else "measured",
                    run=index if index < warmups else index - warmups,
                    **result,
                )
            )


async def scheduler_check(url):
    """Test ordering directly. No durations or CPU-speed thresholds affect the result."""
    import httpx2._content as content
    from proofline import AsyncProoflineClient

    sample = fixture(MIB, "ascii", 1)
    woken = anyio.Event()
    ready = anyio.Event()
    progressed = anyio.Event()
    order = []
    loop_thread = threading.get_ident()
    dumps = content.json_dumps

    async def independent_task():
        ready.set()
        await woken.wait()
        order.append("independent-task")
        progressed.set()

    def observed_dumps(*args, **kwargs):
        # Only compare calls from the event-loop thread; future worker encodes
        # are a different execution path. Do not share an AnyIO Event across threads.
        if threading.get_ident() != loop_thread:
            return dumps(*args, **kwargs)
        order.append("dumps-enter")
        woken.set()
        result = dumps(*args, **kwargs)
        order.append("dumps-exit")
        return result

    async def send(request):
        order.append("transport-enter")
        woken.set()
        await progressed.wait()
        assert request.content == sample.wire
        return httpx2.Response(201, content=RECEIPT_BYTES)

    async with AsyncProoflineClient(TOKEN, base_url=url) as sdk:
        async with httpx2.AsyncClient(
            base_url=url, transport=httpx2.MockTransport(send)
        ) as transport:
            sdk._api.set_async_httpx_client(transport)
            with (
                patch.object(content, "json_dumps", observed_dumps),
                patch.object(sdk, "_http", transport),
            ):
                async with anyio.create_task_group() as group:
                    group.start_soon(independent_task)
                    await ready.wait()
                    await sdk.upload_coverage_reports(ORG, REPO, body=sample.model)
    observed = "dumps-enter" in order
    atomic = (
        (
            order.index("dumps-enter")
            < order.index("dumps-exit")
            < order.index("independent-task")
        )
        if observed
        else None
    )
    return {
        "order": order,
        "observed_inline_dumps": observed,
        "no_checkpoint_inside": atomic,
    }


def git(root, *args):
    return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()


def source_state(root):
    def blob(body):
        return hashlib.sha1(f"blob {len(body)}\0".encode() + body).hexdigest()

    sha = git(root, "rev-parse", "HEAD")
    git_root = Path(git(root, "rev-parse", "--show-toplevel")).resolve()
    changed, absent, checked = [], [], 0
    for entry in git(root, "ls-tree", "-r", "--full-tree", "HEAD").splitlines():
        meta, relative = entry.split("\t", 1)
        _, kind, oid = meta.split()
        if kind != "blob":
            continue
        file = root / relative
        if not file.is_file():
            absent.append(relative)
            continue
        checked += 1
        data = file.read_bytes()
        if blob(data) != oid and blob(data.replace(b"\r\n", b"\n")) != oid:
            changed.append(relative)
    return {
        "commit": sha,
        "sdk_path": str(root),
        "git_root": str(git_root),
        "tracked_files_verified": checked,
        "changed": changed,
        "missing": absent,
    }


def metadata(root, args):
    cpu = os.environ.get("PROCESSOR_IDENTIFIER") or platform.processor()
    if sys.platform == "win32":
        import winreg

        with winreg.OpenKey(
            winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0"
        ) as key:
            cpu = winreg.QueryValueEx(key, "ProcessorNameString")[0].strip()
    elif sys.platform == "darwin":
        with contextlib.suppress(OSError, subprocess.CalledProcessError):
            cpu = subprocess.check_output(
                ["sysctl", "-n", "machdep.cpu.brand_string"], text=True
            ).strip()
    elif Path("/proc/cpuinfo").exists():
        cpu = next(
            (
                line.split(":", 1)[1].strip()
                for line in Path("/proc/cpuinfo").read_text().splitlines()
                if line.startswith("model name")
            ),
            cpu,
        )
    return dict(
        source=source_state(root),
        timestamp_utc=datetime.now(UTC).isoformat(),
        os=platform.platform(),
        cpu=cpu,
        arch=platform.machine(),
        python=platform.python_version(),
        python_implementation=platform.python_implementation(),
        cpu_logical=psutil.cpu_count(),
        cpu_physical=psutil.cpu_count(logical=False),
        ram_bytes=psutil.virtual_memory().total,
        available_ram_bytes=psutil.virtual_memory().available,
        packages={
            package: importlib.metadata.version(package)
            for package in (
                "httpx2",
                "httpcore2",
                "anyio",
                "trio",
                "pydantic",
                "attrs",
                "psutil",
                "matplotlib",
                "numpy",
            )
        },
        settings={
            k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()
        },
    )


def percentiles(seq):
    values = sorted(seq)

    def quantile(q):
        index = (len(values) - 1) * q
        low = int(index)
        return values[low] + (values[math.ceil(index)] - values[low]) * (index - low)

    return {
        "n": len(values),
        "min": values[0],
        "max": values[-1],
        "mean": stats.fmean(values),
        "median": stats.median(values),
        "p95": quantile(0.95),
        "p99": quantile(0.99),
        "stdev": stats.stdev(values) if len(values) > 1 else 0,
    }


def summarize(samples):
    groups = {}
    for row in samples:
        if row["sample_kind"] == "measured":
            groups.setdefault(row["case"], []).append(row)
    summary = {}
    for name, rows in groups.items():
        candidate = set().union(*(row.keys() for row in rows))
        metrics = {
            key: percentiles([row[key] for row in rows if row.get(key) is not None])
            for key in sorted(candidate)
            if key.endswith(("_ns", "_bytes", "_s", "_posts", "_samples"))
            and key not in ("operation_start_ns", "payload_bytes")
            and any(isinstance(row.get(key), (int, float)) for row in rows)
        }
        summary[name] = {
            "case": {f.name: rows[0][f.name] for f in fields(Case)},
            "metrics": metrics,
        }
    return summary


def start_process(*arguments):
    return subprocess.Popen(
        [sys.executable, "-B", str(Path(__file__).resolve()), *arguments],
        text=True,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    )


def api(url, endpoint, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    with OPEN_LOCAL(Request(url + endpoint, data=data), timeout=30) as response:
        return json.load(response)


def write_results(directory, info, samples):
    summary = summarize(samples)
    full = {"metadata": info, "summary": summary, "samples": samples}
    (directory / "results.json").write_text(
        json.dumps(full, separators=(",", ":")), encoding="utf-8"
    )
    array_columns = {
        "heartbeat_gaps_ns",
        "heartbeat_lateness_ns",
        "job_service_ns",
        "job_start_offsets_ns",
        "job_end_offsets_ns",
    }
    columns = sorted(set().union(*(row.keys() for row in samples)) - array_columns)
    with (directory / "results.csv").open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(samples)
    return full


def clock_overhead():
    rows = []
    for _ in range(10000):
        before = perf_counter_ns()
        rows.append(perf_counter_ns() - before)
    return {"clock_pair_ns": rows, "clock_pair_summary_ns": percentiles(rows)}


def run(args):
    root = args.sdk.resolve()
    assert (root / "proofline" / "client.py").is_file(), root
    sys.path.insert(0, str(root))
    from proofline import __version__

    args.output.mkdir(parents=True, exist_ok=True)
    info = metadata(root, args)
    info["sdk_version"] = __version__
    info["instrumentation"] = clock_overhead()
    ram_limit = max(10, info["available_ram_bytes"] // (12 * MIB))
    cases, skipped = matrix(
        args.suite, args.backends, min(args.aggregate_mib, ram_limit)
    )
    info["aggregate_mib_cap"] = min(args.aggregate_mib, ram_limit)
    if args.profile:
        cases = [case for case in cases if case.profile in args.profile]
    order = random.Random(args.seed)
    order.shuffle(cases)
    info["configuration_order"] = [case.key for case in cases]
    info["skipped_for_memory"] = [asdict(case) for case in skipped]
    info["loopback_wire_checks"] = {}
    samples = []
    server = start_process("--server")
    rss = (
        start_process("--rss", str(os.getpid()))
        if any(c.profile == "memory" for c in cases)
        else None
    )
    try:
        url = "http://127.0.0.1:" + str(int(server.stdout.readline()))
        info["scheduler_checks"] = {
            backend: anyio.run(scheduler_check, url, backend=backend)
            for backend in args.backends
        }
        if args.expect_inline_dumps:
            assert all(
                check["no_checkpoint_inside"] is True
                for check in info["scheduler_checks"].values()
            ), info["scheduler_checks"]
        with (args.output / "measurements.ndjson").open(
            "w", encoding="utf-8"
        ) as checkpoint:

            def append(row):
                row["global_index"] = len(samples)
                samples.append(row)
                checkpoint.write(json.dumps(row, separators=(",", ":")) + "\n")

            for index, case in enumerate(cases, 1):
                gc.collect()
                base = (
                    fixture(case.payload_bytes, case.shape, case.reports)
                    if case.payload_bytes
                    else None
                )
                api(url, "/expect", base.expected if base is not None else {})
                count = args.tail_runs if case.extended else args.runs
                anyio.run(
                    run_case,
                    case,
                    url,
                    args.warmups,
                    count,
                    rss if case.profile == "memory" else None,
                    append,
                    backend=case.backend,
                )
                actual, bad, pings, error = api(url, "/stats")
                expected_posts = (
                    (args.warmups + count) * case.jobs
                    if case.transport == "loopback"
                    else 0
                )
                expected_pings = 1 + (
                    (args.warmups + count)
                    if case.profile == "timing" and case.scenario != "cancel"
                    else 0
                )
                assert (actual, bad, pings) == (expected_posts, 0, expected_pings), (
                    case,
                    actual,
                    bad,
                    pings,
                    error,
                )
                info["loopback_wire_checks"][case.key] = dict(
                    posts=actual, invalid=bad, pings=pings
                )
                checkpoint.flush()
                print(f"[{index}/{len(cases)}] {case.key} {count} measured", flush=True)
    finally:
        if rss is not None:
            rss.stdin.close()
            rss.wait(timeout=10)
        server.terminate()
        server.wait(timeout=10)
    write_results(args.output, info, samples)
    print(
        f"Saved {len(samples)} warm-up and measured rows for {len(cases)} configurations",
        flush=True,
    )


def main():
    if sys.argv[1:2] == ["--server"]:
        serve()
        return
    if sys.argv[1:2] == ["--rss"]:
        rss_monitor(int(sys.argv[2]))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sdk",
        type=Path,
        default=Path(__file__).resolve().parent.parent / "sdk-python",
    )
    parser.add_argument("--output", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--suite", choices=("full", "quick"), default="full")
    parser.add_argument(
        "--profile", nargs="+", choices=("timing", "phases", "memory", "bare")
    )
    parser.add_argument(
        "--backends",
        nargs="+",
        choices=("asyncio", "trio"),
        default=["asyncio", "trio"],
    )
    parser.add_argument("--warmups", type=int, default=5)
    parser.add_argument("--runs", type=int, default=30)
    parser.add_argument("--tail-runs", type=int, default=300)
    parser.add_argument("--seed", type=int, default=679099)
    parser.add_argument("--aggregate-mib", type=int, default=80)
    parser.add_argument(
        "--expect-inline-dumps",
        action="store_true",
        help="assert the baseline scheduling order without using a time threshold",
    )
    args = parser.parse_args()
    if args.warmups < 1 or args.runs < 1 or args.tail_runs < 1 or args.aggregate_mib < 1:
        parser.error("run counts and aggregate memory cap must be positive")
    run(args)


if __name__ == "__main__":
    main()
