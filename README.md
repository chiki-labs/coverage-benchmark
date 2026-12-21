# Proofline coverage upload benchmark

This reproduces event-loop scheduling stalls during large `AsyncProoflineClient.upload_coverage_reports()` calls. It generates synthetic LCOV reports and sends requests to a mock transport or an independent HTTP server bound to `127.0.0.1`. The client uses a synthetic token. The runner reads the SDK checkout and writes results to the directory passed with `--output`.

## Run it locally

Use Python 3.11 or newer and Git. Run the commands from `coverage-benchmark/`. Supply the path to the actual SDK root, which contains `proofline/` and `pyproject.toml`.

**PowerShell**

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -B benchmark.py --sdk ..\sdk-python --output runs\baseline
```

**Linux or macOS**

```sh
python3.13 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -B benchmark.py --sdk ../sdk-python --output runs/baseline
```

- The default full suite uses 5 warm-ups and 30 measured trials per configuration. The extended asyncio comparison uses 300 measured trials at 20 MiB. Expect several minutes, with runtime varying by CPU, disk, memory and loopback performance.
- For a short smoke run, add `--suite quick --warmups 1 --runs 1`. A smoke run verifies wiring and assertions and provides too few samples for percentiles.
- For standalone diagnostics, use `--profile phases`, `--profile memory` or `--profile bare`. Combine them by listing the desired profiles after one `--profile`. Use `--backends asyncio` or `--backends trio` to isolate a runtime. Run power-intensive jobs separately from the benchmark.
- Add `--expect-inline-dumps` to assert the original scheduler ordering without a time limit. Omit it when evaluating a change intended to move serialization off that path.
- Concurrent cases are bounded by `--aggregate-mib` and available RAM. The cap counts payload bytes across tasks. Model objects, wire buffers, the interpreter and operating-system overhead require additional memory. Lower the cap on a memory-constrained machine. Skipped cases appear in the metadata.
- The runner uses assertions to validate the payloads, response models and request counts. Run without `-O` and without `PYTHONOPTIMIZE`.

## Read the output

- [report.md](report.md) explains the root cause, measurements and limitations.
- [results.csv](results.csv) contains one scalar row per warm-up or measured trial. Durations are in nanoseconds, byte counts are integer bytes, and throughput is in MiB/s. Empty values mean that the metric does not apply to the trial.
- [results.json](results.json) contains the same rows, all raw heartbeat samples, individual upload start/end offsets, the metadata, request-count checks, scheduling traces, and per-configuration statistics. Supplementary and excluded diagnostic rows are identified separately. The runner also writes `measurements.ndjson` as an incremental checkpoint.

## Compare a future SDK change

Check out the baseline and proposed SDK revisions in separate directories. Run the same benchmark file with the same seed, profiles, run counts, Python, dependencies and hardware. Alternate baseline and comparison runs if the machine is shared or thermally constrained. Compare identical case IDs and confirmed wire sizes. Focus on heartbeat and cancellation timing, and check total duration, request counts, and memory for regressions.

The loopback verifier accepts Content-Length and chunked uploads. The included controls depend on the existing UTF-8 JSON wire bytes. The runner checks those bytes against the same fixture so the network comparison stays controlled. A deliberate wire-format change needs a new explicit comparison baseline. The optional HTTPX phase probes target the installed dependency version. The public-method timing, loopback and cancellation measurements remain the primary outcomes if a later implementation bypasses those probes.

## Run the cross-platform workflow

The supplied [workflow](.github/workflows/benchmark.yml) belongs in a separate benchmark repository. To run it, create that repository yourself and copy `benchmark.py`, `requirements.txt`, and `.github/workflows/benchmark.yml` to its root. Put the workflow on the benchmark repository's default branch. In **Actions**, open **Proofline async coverage benchmark**, select **Run workflow**, and enter a public SDK repository and commit SHA. The job checks out the SDK separately with read-only permissions and uploads results as artifacts. For a proposed SDK change, point it at the public fork and exact commit that contains the change.

The matrix configures Ubuntu, Windows and macOS with Python 3.11, 3.12, 3.13 and 3.14. The report lists the environments actually executed for the included results. Use each runner's SDK-to-control ratios alongside absolute numbers because processor speed, core allocation and OS timer resolution differ. [GitHub Actions Python guide](https://docs.github.com/en/actions/tutorials/build-and-test-code/python)
