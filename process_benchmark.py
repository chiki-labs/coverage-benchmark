"""Compare SDK, thread and process serialization with local-only requests."""
import argparse
import csv
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import threading
from time import perf_counter_ns

import anyio
import anyio.to_process
import psutil

import benchmark as base


def encode(model):
    start = perf_counter_ns()
    wire = base.serialize(model)
    return wire, perf_counter_ns() - start


async def process_operation(case, sdk, client, sample):
    if case.variant != "process":
        return await original_operation(case, sdk, client, sample)
    data, duration = await anyio.to_process.run_sync(encode, sample.model, cancellable=True)
    process_times.append(duration)
    response = await client.post(
        base.UPLOAD, content=data, headers={"Content-Type": "application/json"}
    )
    assert response.status_code == 201 and response.json() == base.RECEIPT


original_operation = base.operation
process_times = []


async def run_group(cases, url, warmups, count, rows):
    base.operation = process_operation
    transfer = {"pickle_ns": [], "unpickle_ns": []}
    import anyio.to_process as module
    old_dump, old_load = module.pickle.dumps, module.pickle.loads
    def dumps(*args, **kwargs):
        start = perf_counter_ns()
        try:
            return old_dump(*args, **kwargs)
        finally:
            transfer["pickle_ns"].append(perf_counter_ns() - start)
    def loads(*args, **kwargs):
        start = perf_counter_ns()
        try:
            return old_load(*args, **kwargs)
        finally:
            transfer["unpickle_ns"].append(perf_counter_ns() - start)

    def append(row):
        row["worker_encode_ns"] = list(process_times)
        process_times.clear()
        row["pickle_ns"] = sum(transfer["pickle_ns"])
        row["unpickle_ns"] = sum(transfer["unpickle_ns"])
        transfer["pickle_ns"].clear()
        transfer["unpickle_ns"].clear()
        rows.append(row)

    try:
        for case in cases:
            sample = base.fixture(case.payload_bytes, "ascii", 1)
            base.api(url, "/expect", sample.expected)
            if case.variant == "process":
                module.pickle.dumps, module.pickle.loads = dumps, loads
            try:
                before = len(rows)
                await base.run_case(case, url, warmups, count, None, append)
                assert len(rows) == before + warmups + count
            finally:
                module.pickle.dumps, module.pickle.loads = old_dump, old_load
            actual,bad,pings,error=base.api(url,"/stats")
            assert actual==bad==0, (actual,bad,error)
            print(case.key, flush=True)
    finally:
        base.operation = original_operation


async def resource_group(cases, url, rows, excluded_pid):
    original_trial = base.trial

    async def measured_trial(*args):
        parent = psutil.Process()
        stop = threading.Event()
        observed = {}

        def sample():
            while not stop.wait(0.005):
                for proc in [parent, *parent.children(recursive=True)]:
                    if proc.pid == excluded_pid:
                        continue
                    try:
                        rss = proc.memory_info().rss
                        times = proc.cpu_times()
                        cpu = times.user + times.system
                        value = observed.setdefault(proc.pid, {"peak_rss": 0, "first_cpu": cpu, "last_cpu": cpu})
                        value["peak_rss"] = max(value["peak_rss"], rss)
                        value["last_cpu"] = cpu
                    except (psutil.NoSuchProcess, psutil.AccessDenied):
                        pass

        thread = threading.Thread(target=sample, daemon=True)
        thread.start()
        try:
            result = await original_trial(*args)
        finally:
            stop.set()
            thread.join()
        result["resource_processes"] = observed
        result["sampled_sum_individual_peak_rss"] = sum(x["peak_rss"] for x in observed.values())
        result["sampled_cpu_seconds"] = sum(x["last_cpu"] - x["first_cpu"] for x in observed.values())
        return result

    base.trial = measured_trial
    try:
        await run_group(cases, url, 2, 5, rows)
    finally:
        base.trial = original_trial


async def cold_start():
    start=perf_counter_ns()
    pid=await anyio.to_process.run_sync(os.getpid)
    cold=perf_counter_ns()-start
    values=[]
    for _ in range(30):
        start=perf_counter_ns()
        same=await anyio.to_process.run_sync(os.getpid)
        values.append(perf_counter_ns()-start)
        assert same==pid
    return {"cold_ns":cold,"warm_ns":values,"pid":pid}


def child_probe():
    if "--cold" in sys.argv:
        backend=sys.argv[-1]
        print(json.dumps(anyio.run(cold_start, backend=backend)))
        return True
    return False


def main():
    if child_probe():
        return
    parser=argparse.ArgumentParser()
    parser.add_argument("--sdk",type=Path,default=Path("../sdk-python"))
    parser.add_argument("--output",type=Path,default=Path("process-benchmark"))
    parser.add_argument("--runs",type=int,default=20)
    parser.add_argument("--warmups",type=int,default=3)
    args=parser.parse_args()
    sdk=args.sdk.resolve()
    sys.path.insert(0,str(sdk))
    os.environ["PYTHONPATH"]=os.pathsep.join([str(sdk),str(Path(__file__).resolve().parent),os.environ.get("PYTHONPATH","")])
    args.output.mkdir(parents=True,exist_ok=True)
    sizes=[10*1024,100*1024,1024*1024,5*base.MIB,10*base.MIB,20*base.MIB,30*base.MIB]
    cases=[]
    for backend in ("asyncio","trio"):
        for size in sizes:
            for variant in ("sdk","worker-json","process"):
                cases.append(base.Case(backend,"mock",variant,size))
        for size in (base.MIB,10*base.MIB):
            for jobs in (2,4,8):
                for variant in ("sdk","worker-json","process"):
                    cases.append(base.Case(backend,"mock",variant,size,jobs,scenario="concurrent"))
        for size in (base.MIB,20*base.MIB):
            for variant in ("sdk","worker-json","process"):
                cases.append(base.Case(backend,"mock",variant,size,scenario="cancel"))
    random.Random(14022).shuffle(cases)
    grouped={b:[x for x in cases if x.backend==b] for b in ("asyncio","trio")}
    cold={}
    for backend in grouped:
        runs=[]
        for i in range(8):
            output=subprocess.check_output([sys.executable,"-B",__file__,"--cold",backend],text=True)
            runs.append(json.loads(output))
        cold[backend]=runs
    server=base.start_process("--server")
    rows=[]
    resources=[]
    try:
        url="http://127.0.0.1:"+str(int(server.stdout.readline()))
        for backend, subset in grouped.items():
            anyio.run(run_group,subset,url,args.warmups,args.runs,rows,backend=backend)
        resource_cases = [base.Case("asyncio", "mock", variant, size, jobs, scenario="concurrent" if jobs > 1 else "solo")
                          for size, jobs in ((base.MIB, 1), (20 * base.MIB, 1), (10 * base.MIB, 4))
                          for variant in ("sdk", "worker-json", "process")]
        anyio.run(resource_group, resource_cases, url, resources, server.pid, backend="asyncio")
    finally:
        server.terminate()
        server.wait(timeout=10)
    meta=base.metadata(sdk,args)
    out={"metadata":meta,"cold_start":cold,"samples":rows,"summary":base.summarize(rows),"resource_samples":resources}
    (args.output/"results.json").write_text(json.dumps(out,separators=(",",":")),encoding="utf-8")
    columns=sorted(set().union(*(x.keys() for x in rows))-{"heartbeat_gaps_ns","heartbeat_lateness_ns","job_service_ns","job_start_offsets_ns","job_end_offsets_ns"})
    with (args.output/"results.csv").open("w",newline="",encoding="utf-8") as f:
        w=csv.DictWriter(f,columns,extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    print("saved",len(rows),"rows")


if __name__=="__main__":
    main()
