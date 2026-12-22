# Process offloading benchmark

Tested on Windows 11, Intel Core i7-8750H, CPython 3.13.12, AnyIO 4.16.0, httpx2 2.18.1 and SDK commit 6790a99d5bc18fd86fb7388af1134d4bfa7fe01c. The SDK was unchanged. The original public async upload, thread serialization, and process serialization each sent the same verified JSON bytes to a local mock transport.

Each timing configuration used three warm-ups and ten measured trials. Configurations were shuffled. Results are medians, and individual timings and metadata are in [results.json](results.json) and [results.csv](results.csv). The mock measures request preparation and dispatch, excluding a real network and server. The pre-existing 12-platform baseline is retained separately.

| Body | asyncio SDK duration / gap | asyncio thread duration / gap | asyncio process duration / gap | Trio SDK duration / gap | Trio process duration / gap |
| --- | ---: | ---: | ---: | ---: | ---: |
| 10 KiB | 0.40 / 14.40 ms | 0.62 / 14.22 ms | 0.81 / 14.50 ms | 0.48 / 14.56 ms | 0.91 / 8.57 ms |
| 100 KiB | 0.73 / 14.34 ms | 0.87 / 14.01 ms | 1.20 / 1.26 ms | 0.81 / 12.71 ms | 1.29 / 1.34 ms |
| 1 MiB | 4.86 / 5.25 ms | 5.64 / 8.18 ms | 9.23 / 5.76 ms | 4.95 / 4.90 ms | 8.97 / 5.92 ms |
| 5 MiB | 22.21 / 22.72 ms | 24.19 / 21.13 ms | 46.60 / 15.98 ms | 22.58 / 22.62 ms | 38.23 / 15.75 ms |
| 10 MiB | 44.11 / 44.56 ms | 45.75 / 41.49 ms | 92.75 / 15.97 ms | 44.87 / 44.97 ms | 74.95 / 17.79 ms |
| 20 MiB | 87.65 / 88.13 ms | 88.29 / 82.10 ms | 190.79 / 18.94 ms | 87.23 / 87.34 ms | 145.89 / 27.62 ms |
| 30 MiB | 131.00 / 131.58 ms | 131.55 / 124.48 ms | 284.98 / 27.94 ms | 131.46 / 131.57 ms | 228.11 / 43.77 ms |

The gap is the maximum heartbeat interval per trial. Windows scheduling and timer resolution affect the approximately 1–15 ms control floor. Small-payload gap differences cannot support a threshold decision. Process offloading materially reduced long stalls at 10–30 MiB on both event loops, with a substantial increase in elapsed time.

## Handoff and concurrency

AnyIO pickles the input before sending it to the worker and unpickles the returned bytes in the parent. Instrumentation around the live pickle calls measured the following median parent-side durations. They are included in end-to-end times above. IPC, waiting for a worker, and protocol work also contribute.

| Payload | asyncio pickle / unpickle | Trio pickle / unpickle | asyncio worker JSON serialization |
| --- | ---: | ---: | ---: |
| 1 MiB | 0.25 / 0.22 ms | 0.28 / 0.22 ms | 4.53 ms |
| 10 MiB | 1.87 / 2.03 ms | 1.90 / 2.06 ms | 43.95 ms |
| 20 MiB | 3.63 / 3.85 ms | 3.85 / 4.02 ms | 87.65 ms |
| 30 MiB | 5.82 / 5.89 ms | 5.74 / 6.59 ms | 131.96 ms |

The input and output transfers therefore introduce synchronous parent-side work. The worst measured individual pickle or unpickle time at 30 MiB was 8.48 ms. The largest process heartbeat gap at that size was 30.76 ms on asyncio and 53.37 ms on Trio. Other causes, including IPC scheduling and OS load, are possible contributors. The process path reduces blocking, while leaving measurable stalls.

For four concurrent 10 MiB requests, asyncio's median total batch time / maximum heartbeat gap was 176.71 / 176.41 ms for the SDK, 178.39 / 125.74 ms for threads, and 231.75 / 18.19 ms for processes. At eight requests the process result was 475.38 / 44.72 ms versus 352.06 / 351.71 ms for the SDK. Trio's four-request process result was 152.79 / 42.21 ms versus 176.92 / 176.40 ms for the SDK. Concurrent outcomes depend on worker count, CPU cores, memory and scheduling.

## Startup, cancellation and resources

Eight separate fresh-interpreter trials per backend measured the first AnyIO process call using a small no-argument function. The median first-call time was 846.60 ms for asyncio and 846.70 ms for Trio. The median of the subsequent no-op calls was 0.205 ms and 0.267 ms respectively. These are observed cold-start costs on this Windows host. They exclude the cost of serializing a coverage payload and should not be assumed to apply to other machines.

For a 20 MiB request, an independent task attempted cancellation after 1 ms. Median lateness in issuing the cancellation was 85.99 ms for the asyncio SDK path, 82.11 ms for threads, and 2.87 ms for processes. Once the cancellation was actually issued, median completion took 0.11, 5.21 and 0.06 ms respectively. Trio process cancellation showed 6.61 ms timer lateness and 4.36 ms to completion after the signal. Process tests used cancellable=True, which changes the worker lifecycle. Cancellation timing depends on when the request reaches the worker and does not prove whether a remote HTTP server has received an upload.

A separate asyncio resource pass sampled the benchmark process tree every 5 ms from a Python thread. For a single 20 MiB request, median sampled sum of individual process RSS peaks was 289.1 MiB for SDK and threads, and 380.8 MiB for processes. With four concurrent 10 MiB requests, it was 359.3 MiB for SDK, 359.4 MiB for threads and 755.2 MiB for processes. Those are absolute sampled working sets, including previously resident fixture data and cached workers. Summing individual peaks can overstate simultaneous RSS. The sampler runs in a thread and may miss peaks while the GIL is held.

Approximate summed observed process CPU-time deltas in the same 20 MiB trials were 0.062 seconds for SDK, 0.078 seconds for threads and 0.328 seconds for processes. At four concurrent 10 MiB requests they were 0.250, 0.234 and 0.656 seconds. Five measured trials per case and 5 ms sampling make these rough measurements. Newly started or short-lived workers, OS CPU-time granularity and cached process state affect the totals. They are not a controlled utilization percentage.

## Recommendation

Use process offloading only if improved responsiveness is worth the observed latency and memory costs. A **provisional 10 MiB threshold** is a reasonable experiment on this host. At 5 MiB the median gap improvement was close to the Windows timer floor. At 10 MiB the asyncio gap fell from 44.56 to 15.97 ms, while request duration increased from 44.11 to 92.75 ms. The first process startup was much more expensive than either serialization time. This threshold is not portable or production-ready without repeat measurements on Linux and macOS, a representative workload, and an explicit latency/memory budget. A configurable policy or cooperative chunking may fit some callers better.

The benchmark uses anyio.to_process.run_sync with cancellable=True and an importable top-level worker. It verifies byte equality after successful mock sends. Worker-pool behavior, process availability and packaging need integration tests before changing the SDK. Compare normal and error responses, exceptions, cancellation before and after send, both async backends and supported platforms. AnyIO documents the cancellation behavior and worker process constraints in its [process API](https://anyio.readthedocs.io/en/stable/api.html#anyio.to_process.run_sync).

Run the experiment with python -B process_benchmark.py --sdk ../sdk-python --runs 10 --warmups 3 --output process-benchmark. The CPU and RSS pass is separate from the latency pass. The SDK benchmark uses synthetic credentials and no production network calls.
