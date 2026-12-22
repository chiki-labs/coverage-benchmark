# Async coverage uploads block the event loop during JSON preparation

## Conclusion

**Confirmed at SDK commit `6790a99d5bc18fd86fb7388af1134d4bfa7fe01c`.** `AsyncProoflineClient.upload_coverage_reports()` synchronously builds the complete JSON text and encodes it as UTF-8 on the event-loop thread before HTTP transmission. At 20 MiB the median maximum asyncio heartbeat gap across 300 trials was **89.45 ms**, compared with **14.46 ms** for the same pre-encoded body through the same mock transport. The instrumented request builder spent **82.98 ms** in JSON serialization and **88.39 ms** in total. A separate UTF-8 control took **3.84 ms**. Both asyncio and Trio reproduced the scheduling order without a timing threshold.

## Exact execution path

The benchmark exercised the public Python method at SDK commit `6790a99d5bc18fd86fb7388af1134d4bfa7fe01c`. Source line numbers below refer to that commit and the installed dependencies recorded in the results.

| Step | Location | Work on this path |
| --- | --- | --- |
| Public entry point | [`proofline/client.py:926–938`](https://github.com/prooflinedev/sdk-python/blob/6790a99d5bc18fd86fb7388af1134d4bfa7fe01c/proofline/client.py#L926) | `AsyncProoflineClient.upload_coverage_reports` awaits its generic `_call` adapter. |
| SDK adapter | [`proofline/client.py:698–710`](https://github.com/prooflinedev/sdk-python/blob/6790a99d5bc18fd86fb7388af1134d4bfa7fe01c/proofline/client.py#L698) | `_call` awaits the generated operation, runs SDK error mapping and validates the parsed receipt's model type. |
| Endpoint and request body | [`upload_coverage_reports.py:17–36`](https://github.com/prooflinedev/sdk-python/blob/6790a99d5bc18fd86fb7388af1134d4bfa7fe01c/proofline/_generated/api/default/upload_coverage_reports.py#L17) and [`:157–196`](https://github.com/prooflinedev/sdk-python/blob/6790a99d5bc18fd86fb7388af1134d4bfa7fe01c/proofline/_generated/api/default/upload_coverage_reports.py#L157) | `asyncio_detailed` calls the synchronous `_get_kwargs`, which builds the URL and passes the result of `body.to_dict()` as `json=`. `CoverageUploadRequest.to_dict()` and each `UploadedReport.to_dict()` assemble containers and reuse the report strings. |
| HTTPX request construction | `httpx2/_client.py:321–380, 1580–1635`, `httpx2/_models.py:413–447` | `AsyncClient.request` calls `build_request` inline. The request constructor invokes `encode_request` when given `json=`. The call has reached an async function, but has yet to await a scheduling operation. |
| JSON and UTF-8 | `httpx2/_content.py:175–180, 183–215` | `encode_json` calls `json.dumps(..., ensure_ascii=False, separators=(",", ":"), allow_nan=False)` and immediately calls `.encode("utf-8")`. The complete text and byte strings are produced on the event-loop thread. |
| Send, pooling and socket writes | `httpx2/_client.py:1635, 1787–1833, 1904–1924`, [`proofline/_transport.py:656–672`](https://github.com/prooflinedev/sdk-python/blob/6790a99d5bc18fd86fb7388af1134d4bfa7fe01c/proofline/_transport.py#L656), `httpx2/_transports/default.py:373–400`, `httpcore2/_async/http11.py:63–96, 135–160` | The library awaits `send` and passes the request through bearer auth and the SDK's retry transport to the pooled HTTP/1.1 connection. The socket path awaits the writes. The SDK's transport deadline applies here, after JSON preparation. Mock runs replace this downstream transport. Loopback runs retain the normal SDK transport. |

The await in the public method permits suspension only when a lower layer reaches a scheduling point. The primary experiment and the phase measurements below distinguish the synchronous preparation from the socket path.

## Experimental design

- **Payloads.** Exact serialized JSON sizes of 10 KiB, 100 KiB, 500 KiB, 1, 2, 5, 10, 15, 20, 25 and 30 MiB. The largest body is exactly 31,457,280 bytes. Each body has a synthetic 40-character commit identifier and LCOV trace data using test-name, source, line-count and end-of-record entries. Equivalent-size shape comparisons use one or ten reports, UTF-8 paths, escaped path characters and CRLF records. The JSON is validated against the model, and every transmitted body is checked for the expected byte count and fingerprint. [SDK upload limits](https://github.com/prooflinedev/sdk-python/blob/6790a99d5bc18fd86fb7388af1134d4bfa7fe01c/README.md#coverage-uploads) · [LCOV tracefile format](https://github.com/linux-test-project/lcov/blob/master/docs/man/geninfo.rst#tracefile-format)
- **Isolation.** The public SDK operation is used for all rows labelled `sdk`. Other rows use an idle event loop, an inline serialize-and-send control, pre-encoded JSON, or identical serialization in one AnyIO worker call. The primary comparison replaces transmission with an async mock. The real server is a separate process, has no deliberate network delay, listens only on loopback and validates receipt counts. A concurrent GET uses an independent client and connection to the loopback server in each timing trial. It is scheduled for 1 ms after the upload starts.
- **Timing.** The runner records `perf_counter_ns()` times. A heartbeat sleeps until the next one-millisecond interval. Its maximum actual interval estimates the longest scheduling stall, and its lateness subtracts the intended interval. Cancellation is requested by an independent task scheduled 1 ms after the upload starts. A parked mock send keeps a fast request active so that the timer can cancel it. The report separates the timer's delay from time taken to finish after the signal. Total duration runs from workload launch to completion or cancellation. Throughput is completed JSON bytes divided by the total duration.
- **Instrumentation.** Latency, HTTPX phase tracing and memory run separately. Phase probes wrap the installed serializer and request builder. A distinct control times standalone `json.dumps` and UTF-8 encoding separately. Pure UTF-8 time cannot be extracted exactly from inside the live request's chained call. The difference between HTTPX's encoding wrapper and its JSON call therefore includes minor wrapper and allocation overhead. Idle, bare and timing trials quantify instrumentation costs. Python allocation peaks come from `tracemalloc`. RSS is sampled every 2 ms by a separate process so that the benchmark process's global interpreter lock cannot stop the sampler. Peaks can still fall between RSS samples.
- **Sampling.** The full configuration order was shuffled with seed 679099. Each configuration ran in one block with five warm-up trials followed by 30 measured trials. Two independent 20 MiB asyncio configurations used 300 measured trials. The results preserve warm-ups and outliers. Summary statistics include min, max, mean, median, P95, P99 and sample standard deviation. Percentiles use linear interpolation. With 30 trials, P99 is effectively near the maximum. Even 300 trials place it near the upper few observations, so it is descriptive and sensitive to machine load. The block design controls order at configuration granularity. It does not eliminate drift between blocks. [Python clock documentation](https://docs.python.org/3.13/library/time.html#time.perf_counter_ns)

## Results

The main matrix produced **8,820 measured trials and 1,380 warm-ups across 276 configurations**. The loopback server accounted for **5,460 POSTs and 7,816 GET probes or connection warm-ups** across those configurations, with zero body or count mismatches. The 2, 4 and 8 upload cases all ran within the memory cap.

### Payload size and transport

Median values in milliseconds. Gap is the largest heartbeat interval in each trial. Loopback duration includes request preparation, the client/server socket path, and the peer's body hashing and response.

| Actual JSON | asyncio mock gap, SDK / pre-encoded | Trio mock gap, SDK / pre-encoded | asyncio loopback duration, SDK / pre-encoded |
| --- | ---: | ---: | ---: |
| 10 KiB | 14.78 / 13.75 | 13.97 / 14.00 | 2.07 / 1.02 |
| 100 KiB | 7.40 / 6.20 | 14.18 / 14.53 | 1.98 / 1.44 |
| 500 KiB | 2.61 / 14.50 | 2.33 / 14.61 | 4.23 / 3.12 |
| 1 MiB | 5.36 / 14.27 | 5.02 / 8.13 | 9.02 / 4.66 |
| 2 MiB | 10.07 / 6.28 | 9.84 / 7.40 | 15.74 / 6.75 |
| 5 MiB | 23.06 / 14.18 | 22.52 / 13.98 | 37.75 / 14.58 |
| 10 MiB | 44.97 / 14.53 | 46.54 / 14.07 | 73.30 / 29.27 |
| 15 MiB | 67.71 / 14.44 | 67.18 / 14.41 | 108.90 / 55.72 |
| 20 MiB | 91.13 / 14.44 | 89.61 / 14.62 | 146.58 / 56.95 |
| 25 MiB | 112.92 / 14.47 | 113.04 / 14.68 | 199.38 / 70.65 |
| 30 MiB | 134.17 / 14.30 | 136.15 / 14.03 | 221.49 / 84.94 |

The idle median maximum gap was 8.72 ms on asyncio and 13.57 ms on Trio, with individual idle gaps spanning about 1.38–15.70 ms. The one-millisecond heartbeat is subject to Windows scheduling and timer granularity. Values near that floor are noisy and explain why the ordering of small SDK and pre-encoded gaps can reverse. At larger sizes, the SDK gap grows with the payload on both event loops. The matched mock and loopback results show the effect before network transmission and in the complete socket path.



### Tail latency and instrumentation

The extended runs used the same 20 MiB body and asyncio mock transport. All entries below are milliseconds and summarize the maximum heartbeat gap from each of 300 trials.

| Path | Min | Max | Mean | Median | P95 | P99 | Sample SD |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SDK | 87.28 | 105.19 | 90.13 | 89.45 | 95.66 | 101.46 | 2.56 |
| Pre-encoded | 1.22 | 18.87 | 14.42 | 14.46 | 14.90 | 15.25 | 0.90 |

The SDK's median gap was **6.19×** the identical-body pre-encoded control in this session. In the regular 30-sample asyncio runs at the same size, the inline serialization control's median gap was 91.09 ms and the monolithic worker control's was 84.25 ms. The worker control reduced the gap modestly on this CPython build and retained most of the stall. At 30 MiB the asyncio medians were 134.17 ms for the SDK and 124.48 ms for the worker.

The median back-to-back clock-read delta was 100 ns across 10,000 observations. At 30 MiB, the asyncio SDK's median total duration was 133.70 ms with scheduling and GET probes and 133.34 ms in the bare timing block. The matching pre-encoded medians were 0.313 ms and 0.223 ms. These are between-block comparisons, so they estimate probe overhead and include normal runtime drift. The mock median throughput at 30 MiB was 224.39 MiB/s for the SDK. Mock throughput primarily reflects client preparation and is unsuitable as a network bandwidth estimate.


### Where the request time goes

Medians in milliseconds from the separately instrumented CPython 3.13 asyncio mock trials.

| JSON body | Model to dictionary | SDK request builder | SDK JSON serialization | Encoding wrapper minus JSON serialization | Isolated UTF-8 conversion |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 MiB | 0.005 | 4.93 | 4.34 | 0.31 | 0.25 |
| 10 MiB | 0.005 | 44.81 | 41.70 | 2.53 | 2.02 |
| 20 MiB | 0.005 | 88.39 | 82.98 | 5.05 | 3.84 |
| 30 MiB | 0.007 | 133.93 | 125.48 | 7.95 | 6.16 |

The original phase probe also observed JSON encoding of the mock receipt and recorded the last call. I restricted it to the request builder and reran all 22 phase configurations with the same warm-up and sample counts. The 770 superseded rows remain in `excluded_phase_samples` for traceability. They do not contribute to the statistics. The primary timing, cancellation and memory trials were unaffected.

The isolated and in-path measurements agree on the dominant cost. UTF-8 encoding adds a smaller synchronous interval. Other request-building work is small at these sizes. The mock handler is downstream of request construction, and the real transport adds network and peer work on top of that preparation.

### Concurrent uploads, unrelated HTTP and cancellation

The table shows median scheduled-to-response latency in milliseconds for an unrelated GET during batches of **10 MiB per upload**. Each cell gives SDK / pre-encoded. The same matrices also ran with 1 MiB per upload. Individual task start and finish offsets are in the raw results.

| Uploads | asyncio mock upload | asyncio loopback upload | Trio mock upload | Trio loopback upload |
| ---: | ---: | ---: | ---: | ---: |
| 2 | 90.98 / 14.59 | 93.96 / 5.14 | 89.19 / 13.96 | 92.57 / 5.18 |
| 4 | 209.88 / 1.21 | 193.75 / 10.07 | 178.09 / 1.31 | 188.19 / 9.37 |
| 8 | 361.50 / 1.81 | 382.65 / 22.52 | 357.34 / 2.00 | 378.61 / 21.96 |

In the solo 20 MiB asyncio mock run, the unrelated GET's median scheduled-to-response time was 90.68 ms. Its median dispatch-to-response time was 1.01 ms. The intervening wait was before the GET could be dispatched.

For a 30 MiB asyncio upload, median cancellation completion was 133.25 ms after the scheduled cancellation time. The cancellation task itself ran 133.12 ms late, and the caller finished 0.111 ms after the actual signal. Pre-encoded control values were 7.14 ms, 6.99 ms and 0.146 ms. Trio showed 131.55 ms due-to-completion for the SDK and 14.52 ms for pre-encoded. This is primarily a delay in delivering the cancellation signal. In the asyncio worker control, the timer was 123.11 ms late and completion followed the emitted signal by 8.07 ms under the default worker policy. The metrics include 1, 10 and 30 MiB cancellation cases in both runtimes.


### Report layout and memory

At a fixed 20 MiB body size, median asyncio SDK mock gaps were 91.13 ms for one ASCII report, 100.80 ms for ten ASCII reports, 144.80 ms for the Unicode-path fixture, 89.38 ms for the escaped-path fixture, and 86.83 ms for the CRLF fixture. The Trio observations followed the same broad pattern. These fixtures vary report layout and the contents the JSON encoder sees. The data describe these shapes on this runtime.

With one 30 MiB asyncio upload, median additional peak Python allocations were 75.01 MiB for the SDK and 0.011 MiB for the pre-encoded control. Median sampled RSS increases were 49.69 MiB and 0.00 MiB. The worker still allocated 75.01 MiB at the Python peak. With eight concurrent 10 MiB SDK uploads, median additional peak Python allocations reached 95.09 MiB and sampled RSS grew by 80.03 MiB. The fixture and pre-encoded reference were already resident before the memory trials. In very fast runs the RSS sampler can only observe the endpoints of the interval.


## Hardware-independent scheduling check

Using the actual SDK call, the runner starts an independent coroutine and waits for it to register. A wrapper around HTTPX's live `json_dumps` signals that coroutine before entering the real serializer. The mock transport waits for the other coroutine to progress before returning. On the measured baseline, the sequence under both asyncio and Trio was:

```text
dumps-enter → dumps-exit → transport-enter → independent-task
```

The task was ready before serialization started. It could not execute until the serializer had returned and the upload path yielded. This check depends on ordering only and has no elapsed-time threshold. A future implementation can route preparation through a different encoder or worker. In that case the result records whether the original inline encoder was observed, and the end-to-end timing, cancellation and wire checks remain applicable.

## Environment and verification scope

| Run | Environment | Scope |
| --- | --- | --- |
| Primary and corrected phase runs | Windows 11 build 26300, x86-64, Intel Core i7-8750H nominal 2.20 GHz, 6 cores and 12 logical CPUs, 16,977,694,720 bytes RAM, CPython 3.13.12 | Full matrix with both event loops. Corrected phase observations from a separate 22-configuration session. |
| Python compatibility run | Same Windows host, CPython 3.11.16 | Six configurations at 10 KiB, 1 MiB and 10 MiB, with both event loops. Five warm-ups and 30 measured trials per configuration. Both deterministic checks reproduced. At 10 MiB, median in-path JSON serialization was 46.47 ms for asyncio and 46.54 ms for Trio. |
| GitHub Actions | Ubuntu, Windows and macOS with Python 3.11, 3.12, 3.13 and 3.14 | All 12 hosted jobs completed successfully. See the cross-platform baseline table. |

The principal dependencies were HTTPX2 2.18.1, HTTPCore2 2.18.1, AnyIO 4.16.0, Trio 0.35.0, attrs 26.1.0 and Pydantic 2.14.4. The analysis used psutil 7.2.2, Matplotlib 3.11.2 and NumPy 2.5.5. The Python 3.11 run used NumPy 2.3.5. Exact environments, ordered configurations, raw observations and summaries are in [results.json](results.json). [results.csv](results.csv) contains all 10,200 primary rows, including the corrected phase rows. The 210 supplemental Python 3.11 rows and the superseded phase rows are in the JSON under separate keys.

The runner checked all 1,154 SDK files against Git at the recorded SHA, allowing CRLF normalization. No SDK file differed. The deterministic order demonstrates the architectural scheduling restriction in the tested code path. The magnitude of the delay remains dependent on runtime, CPU, payload and host load.

## GitHub Actions cross-platform baseline

Run [50918207092](https://github.com/chiki-labs/coverage-benchmark/actions/runs/50918207092) completed successfully on all 12 OS and Python combinations. Each artifact records SDK commit 6790a99d5bc18fd86fb7388af1134d4bfa7fe01c and 10,200 warm-up and measured rows. The table reports median maximum heartbeat gaps in milliseconds for the 20 MiB mock-transport case, with 30 measured trials per cell. Each pair is SDK / pre-encoded control.

| Runner | Python | asyncio SDK / control (ms) | Trio SDK / control (ms) |
| --- | --- | ---: | ---: |
| macos | 3.11.9 | 56.92 / 1.73 | 56.46 / 1.77 |
| macos | 3.12.10 | 51.83 / 1.73 | 54.23 / 1.74 |
| macos | 3.13.17 | 52.27 / 1.71 | 51.15 / 1.73 |
| macos | 3.14.11 | 49.94 / 1.75 | 47.93 / 1.78 |
| ubuntu | 3.11.18 | 64.28 / 1.33 | 64.47 / 1.39 |
| ubuntu | 3.12.16 | 82.59 / 1.36 | 82.28 / 1.53 |
| ubuntu | 3.13.18 | 95.27 / 1.38 | 95.44 / 1.49 |
| ubuntu | 3.14.11 | 63.02 / 1.37 | 40.02 / 1.49 |
| windows | 3.11.9 | 75.24 / 0.18 | 75.50 / 14.52 |
| windows | 3.12.10 | 75.53 / 0.20 | 75.57 / 14.58 |
| windows | 3.13.17 | 82.84 / 14.75 | 81.64 / 14.52 |
| windows | 3.14.11 | 88.46 / 14.53 | 87.85 / 14.50 |

All 12 combinations reproduced the deterministic scheduling order on both asyncio and Trio. In every combination, the SDK median heartbeat gap exceeded its corresponding pre-encoded control. These are separate hosted machines, so compare each SDK result with its own control. Windows timer granularity contributes to variation in small control values. The baseline establishes behavior across three operating systems and four CPython minor versions, while individual timings depend on runner hardware and load.

The artifacts preserve the original full-run phase probe, which also captured JSON encoding of the mock receipt. Its per-phase JSON duration fields should not be used for the request-encoding breakdown. The independent scheduling checks, primary heartbeat timings, and loopback measurements do not use that probe. The corrected local phase results remain in the existing results.json. All 12 original artifacts are preserved as verified ZIP archives under baseline-archives/run-50918207092/. The manifest records SHA-256 hashes for every archived file and archive.

## User impact and severity

**Medium performance and responsiveness issue.** Long-running async applications and CI orchestrators can delay unrelated timers, requests and cancellations while preparing a permitted upload. Multiple uploads can accumulate that delay on one loop. The effect is workload-dependent and generally less important in a one-shot process that performs one upload. There was no demonstrated payload corruption, duplicate POST, authentication issue or production response failure.

The server here does no application work beyond validating and acknowledging requests. TLS, real remote latency, service-side parse costs and production load were outside the experiment. RSS includes allocator behavior and should be interpreted with the Python allocation peaks and pre-encoded control. Concurrent trials share an already constructed immutable payload across tasks. They measure additional upload costs rather than peak memory for constructing separate application-owned reports. Absolute times represent the tested system.

## Potential solutions

| Approach | Trade-offs |
| --- | --- |
| Cooperatively encode bounded JSON chunks in the async upload path | Offers predictable scheduling opportunities and can reduce large temporary buffers. It requires careful preservation of UTF-8, escaping, request size accounting and cancellation behavior. If chunks are assembled before the POST, the server can still receive a known Content-Length. |
| Stream encoded chunks to the transport | Can bound working memory as well as scheduling gaps. It needs compatibility checks for chunked transfer or a separately calculated content length, and must preserve the existing one-POST behavior, error mapping and server-side limit. |
| Use a worker thread with bounded encoding units | A thread avoids running the encoder directly on the loop. The tested monolithic worker still held up scheduling. Bounding the amount of work in each encoder call limits that effect. The caller also needs clear cancellation and worker lifetime semantics. |
| Use a worker process or an encoder that releases the GIL | Can isolate CPU-intensive work from the loop. IPC, extra copies, packaging and cancellation complexity may outweigh the benefit for an SDK. Any new encoder must preserve wire behavior. |

The scope can stay in the handwritten async coverage path. Regression tests should verify JSON and request counts, preserve response and failure behavior, and use deterministic asyncio and Trio scheduling checks. Compare performance with the same payloads, dependencies and configured controls. [Python guidance on thread offloading and the GIL](https://docs.python.org/3.13/library/asyncio-task.html#asyncio.to_thread)

## PR problem statement

`AsyncProoflineClient.upload_coverage_reports()` passes large coverage bodies through synchronous JSON serialization and UTF-8 encoding on the calling event-loop thread before the HTTP transport starts. A standalone benchmark reproduces the resulting delay with the public SDK method on asyncio and Trio. It verifies that the same pre-encoded body has materially lower scheduling delay, and that unrelated requests and cancellation are delayed during the unmodified upload. Preserve the API response and one-POST wire contract while giving other tasks scheduling opportunities during request preparation.

See [README.md](README.md) for exact commands, the standalone GitHub Actions matrix, and before-and-after comparison instructions. This investigation added benchmark artifacts outside the SDK checkout.
