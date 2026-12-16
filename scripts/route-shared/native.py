"""Compare fresh Rust mobile workers through the public C ABI."""
import ctypes as c
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import time

root = Path(sys.argv[1]).resolve()


def load(path):
    lib = c.CDLL(str(Path(path).resolve()))
    lib.rfm_new.restype = c.c_uint64
    lib.rfm_close.argtypes = [c.c_uint64]
    lib.rfm_close.restype = None
    lib.rfm_request.argtypes = [c.c_uint64, c.c_char_p]
    lib.rfm_request.restype = c.c_void_p
    lib.rfm_free.argtypes = [c.c_void_p]
    lib.rfm_free.restype = None
    return lib


libraries = [load(os.environ.get("BASELINE_LIB", sys.argv[2])), load(sys.argv[2])]



def request(worker, method, params):
    raw = json.dumps(dict(method=method, params=params)).encode()
    start = time.perf_counter_ns()
    ptr = lib.rfm_request(worker, raw)
    elapsed = (time.perf_counter_ns() - start) / 1e6
    if not ptr:
        raise RuntimeError("Missing response")
    try:
        result = json.loads(c.string_at(ptr))
    finally:
        lib.rfm_free(ptr)
    if not result["ok"]:
        raise RuntimeError(result)
    return elapsed, result["value"]


def run(worker, query):
    init, info = request(worker, "init", dict(
        routeBase=str(root / query["path"]), routeProfile=query["profile"]))
    if not info["routing"] or info["profile"] != query["profile"]:
        raise RuntimeError(info)
    cold, result = request(worker, "route", query["args"])
    primary = result["primary"]
    timings = []
    warm_bytes = []
    for _ in range(3):
        elapsed, repeat = request(worker, "route", query["args"])
        timings.append(elapsed)
        warm_bytes.append(repeat["primary"]["stats"]["bytesFetched"])
        for key in ("geometry", "seconds", "distanceMeters"):
            if primary[key] != repeat["primary"][key]:
                raise RuntimeError(f"Warm route changed {key}")
    warm = statistics.median(timings)
    return dict(query, init=init, cold=cold, warm=warm, warm_bytes=warm_bytes,
                hash=hashlib.sha256(json.dumps(primary["geometry"]).encode()).hexdigest(),
                sec=round(primary["seconds"], 2), dist=round(primary["distanceMeters"], 2),
                bytes=primary["stats"]["bytesFetched"], reads=primary["stats"]["httpRequests"])


inputs = subprocess.check_output([
    "node", "--input-type=module", "-e",
    "import {queries} from './inputs.mjs'; console.log(JSON.stringify(queries()))"
], cwd=Path(__file__).resolve().parent)
for query in json.loads(inputs):
    lib = libraries[query["arm"]]
    worker = lib.rfm_new()
    if not worker:
        raise RuntimeError("Cannot open mobile worker")
    try:
        print(json.dumps(run(worker, query)), flush=True)
    finally:
        lib.rfm_close(worker)
