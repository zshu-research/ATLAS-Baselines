#!/usr/bin/env python3
"""Run HDTX macrobenchmark points on the 8-CN/1-MN ConnectX-6 cluster."""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import getpass
import json
import os
from pathlib import Path
import re
import selectors
import shlex
import signal
import subprocess
import threading
import time
from typing import Any


ROOT = Path(
    os.environ.get("BASELINE_ROOT", Path(__file__).resolve().parent)
).resolve()
RESULT_DIR = Path(
    os.environ.get("BASELINE_RESULT_ROOT", ROOT / "results")
).resolve()
RUN_USER = os.environ.get("BASELINE_USER", getpass.getuser())
CLIENTS = [(f"node-{i}", f"10.10.99.{i + 1}", i - 1) for i in range(1, 9)]
WORKLOADS = ("smallbank", "tatp", "tpcc")
WORKLOAD_NAMES = {"smallbank": "SmallBank", "tatp": "TATP", "tpcc": "TPCC"}
DEFAULT_COROUTINES = {"smallbank": 9, "tatp": 9, "tpcc": 9}
BUILD_DIR = "build"
RESULT_RE = re.compile(
    r"hdtx\s+throughput=(?P<throughput>[0-9.eE+-]+)\s+"
    r"medianLatency=(?P<p50>[0-9.eE+-]+)\s+"
    r"averageLatency=(?P<average>[0-9.eE+-]+)\s+"
    r"tailLatency=(?P<p99>[0-9.eE+-]+)\s+"
    r"slaRates=(?P<sla>[0-9.eE+-]+)\s+"
    r"committedRates=(?P<committed>[0-9.eE+-]+)\s+"
    r"validationFailureRates=(?P<validation>[0-9.eE+-]+)"
)


def run(
    command: list[str], timeout: int = 120, check: bool = True
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        command,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=timeout,
        check=check,
    )


def ssh_root(
    ip: str, command: str, timeout: int = 120, check: bool = True
) -> subprocess.CompletedProcess[str]:
    return run(
        [
            "sudo",
            "-n",
            "ssh",
            "-o",
            "BatchMode=yes",
            "-o",
            "StrictHostKeyChecking=accept-new",
            "-o",
            "ConnectTimeout=5",
            f"root@{ip}",
            command,
        ],
        timeout=timeout,
        check=check,
    )


def as_user(command: str) -> str:
    return f"sudo -n -u {shlex.quote(RUN_USER)} -H bash -lc " + shlex.quote(command)


def save_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
    os.replace(temporary, path)


def cleanup_cluster() -> None:
    run(["sudo", "-n", "pkill", "-9", "-x", "mem_pool"], check=False)

    def stop_client(node: tuple[str, str, int]) -> None:
        ssh_root(node[1], "pkill -9 -x run_macro 2>/dev/null || true", check=False)

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(CLIENTS)) as executor:
        list(executor.map(stop_client, CLIENTS))


def meta_listener_ready() -> bool:
    target_port = f"{12347:04X}"
    for table in (Path("/proc/net/tcp"), Path("/proc/net/tcp6")):
        for line in table.read_text().splitlines()[1:]:
            fields = line.split()
            if len(fields) >= 4 and fields[1].rsplit(":", 1)[-1] == target_port:
                if fields[3] == "0A":
                    return True
    return False


def start_server(
    workload: str, timeout: int
) -> tuple[subprocess.Popen[str], list[str], threading.Thread]:
    server_dir = ROOT / "hdtx_server" / BUILD_DIR / "memory_pool/server"
    inner = (
        f"cd {shlex.quote(str(server_dir))} && "
        "exec env HDTX_MACHINE_ID=0 HDTX_HEADLESS=1 "
        f"HDTX_WORKLOAD={shlex.quote(WORKLOAD_NAMES[workload])} "
        "numactl --interleave=all stdbuf -oL -eL ./mem_pool"
    )
    process = subprocess.Popen(
        ["sudo", "-n", "-u", RUN_USER, "-H", "bash", "-lc", inner],
        text=True,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        bufsize=1,
        start_new_session=True,
    )
    assert process.stdout is not None
    selector = selectors.DefaultSelector()
    selector.register(process.stdout, selectors.EVENT_READ)
    lines: list[str] = []
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            if process.poll() is not None:
                remainder = process.stdout.read()
                if remainder:
                    lines.extend(remainder.splitlines(keepends=True))
                raise RuntimeError(
                    f"memory node exited during load (rc={process.returncode}):\n"
                    + "".join(lines)[-12000:]
                )
            if meta_listener_ready():
                drain_thread = threading.Thread(
                    target=lambda: lines.extend(process.stdout.readlines()),
                    name="hdtx-mn-log-drain",
                    daemon=True,
                )
                drain_thread.start()
                return process, lines, drain_thread
            for key, _ in selector.select(timeout=1):
                line = key.fileobj.readline()
                if line:
                    lines.append(line)
        raise TimeoutError(f"memory node did not become ready within {timeout}s")
    except Exception:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        raise
    finally:
        selector.close()


def stop_server(
    process: subprocess.Popen[str],
    lines: list[str],
    drain_thread: threading.Thread,
) -> str:
    if process.poll() is None:
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    try:
        process.wait(timeout=15)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait(timeout=30)
    drain_thread.join(timeout=5)
    return "".join(lines)


def coordination_paths(token: str, machine_id: int) -> tuple[str, str]:
    prefix = f"/tmp/{token}_{machine_id}"
    return f"{prefix}.ready", f"{prefix}.start"


def launch_client(
    node: tuple[str, str, int],
    token: str,
    workload: str,
    threads: int,
    coroutines: int,
    duration: float,
) -> dict[str, Any]:
    node_name, ip, machine_id = node
    ready_path, start_path = coordination_paths(token, machine_id)
    prefix = f"/tmp/{token}_{machine_id}"
    log_path = f"{prefix}.log"
    done_path = f"{prefix}.done"
    environment = {
        "BENCH_READY_FILE": ready_path,
        "BENCH_START_FILE": start_path,
        "HDTX_DURATION_SECONDS": str(duration),
        "HDTX_MACHINE_ID": str(machine_id),
    }
    rendered_env = " ".join(
        f"{key}={shlex.quote(value)}" for key, value in sorted(environment.items())
    )
    client_dir = ROOT / "hdtx_client" / BUILD_DIR / "compute_pool/run"
    command = (
        f"cd {shlex.quote(str(client_dir))} && "
        f"env {rendered_env} stdbuf -oL -eL ./run_macro "
        f"{shlex.quote(workload)} hdtx {threads} {coroutines}"
    )
    worker = (
        f"{command} > {shlex.quote(log_path)} 2>&1; "
        f"rc=$?; printf '%s\\n' \"$rc\" > {shlex.quote(done_path)}"
    )
    remove = " ".join(
        map(shlex.quote, (ready_path, start_path, log_path, done_path))
    )
    launcher = (
        f"rm -f {remove}; "
        f"nohup setsid bash -lc {shlex.quote(worker)} </dev/null >/dev/null 2>&1 &"
    )
    result = ssh_root(ip, as_user(launcher), timeout=30, check=False)
    return {
        "node": node_name,
        "ip": ip,
        "machine_id": machine_id,
        "launch_returncode": result.returncode,
        "log_path": log_path,
        "done_path": done_path,
    }


def wait_for_barrier(token: str, timeout: int) -> float:
    started = time.monotonic()
    pending = {node[2] for node in CLIENTS}
    deadline = started + timeout
    while pending and time.monotonic() < deadline:
        def check(node: tuple[str, str, int]) -> tuple[int, bool]:
            _, ip, machine_id = node
            ready_path, _ = coordination_paths(token, machine_id)
            result = ssh_root(ip, f"test -s {shlex.quote(ready_path)}", check=False)
            return machine_id, result.returncode == 0

        with concurrent.futures.ThreadPoolExecutor(max_workers=len(CLIENTS)) as executor:
            for machine_id, ready in executor.map(check, CLIENTS):
                if ready:
                    pending.discard(machine_id)
        if pending:
            time.sleep(0.25)
    if pending:
        raise TimeoutError(f"clients missing from barrier: {sorted(pending)}")
    return time.monotonic() - started


def release_barrier(token: str) -> int:
    start_time_ns = time.time_ns() + 3_000_000_000

    def release(node: tuple[str, str, int]) -> None:
        _, ip, machine_id = node
        _, start_path = coordination_paths(token, machine_id)
        command = f"printf '%s\\n' {start_time_ns} > {shlex.quote(start_path)}"
        ssh_root(ip, as_user(command), timeout=30)

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(CLIENTS)) as executor:
        list(executor.map(release, CLIENTS))
    return start_time_ns


def collect_client(
    launch: dict[str, Any], deadline: float, workload: str
) -> dict[str, Any]:
    ip = str(launch["ip"])
    done_path = str(launch["done_path"])
    while time.monotonic() < deadline:
        result = ssh_root(ip, as_user(f"test -s {done_path} && cat {done_path}"), check=False)
        if result.returncode == 0 and result.stdout.strip():
            returncode = int(result.stdout.strip().splitlines()[-1])
            break
        time.sleep(1)
    else:
        returncode = 124

    log = ssh_root(ip, as_user(f"cat {launch['log_path']}"), check=False).stdout
    abort_path = ROOT / f"hdtx_client/bench_results/{workload}/abort_rate.txt"
    abort_tail = ssh_root(
        ip, as_user(f"tail -n 20 {shlex.quote(str(abort_path))}"), check=False
    ).stdout
    parsed: dict[str, float] | None = None
    matches = list(RESULT_RE.finditer(log))
    if matches:
        parsed = {key: float(value) for key, value in matches[-1].groupdict().items()}
    return {
        **launch,
        "returncode": returncode,
        "stdout": log,
        "abort_tail": abort_tail,
        "result": parsed,
    }


def aggregate(clients: list[dict[str, Any]]) -> dict[str, float]:
    results = [client["result"] for client in clients if client["result"] is not None]
    if len(results) != len(CLIENTS):
        raise RuntimeError(f"parsed {len(results)} of {len(CLIENTS)} client results")
    return {
        "throughput_ktxn_s": sum(result["throughput"] for result in results),
        "average_latency_us": sum(result["average"] for result in results) / len(results),
        "p99_latency_us": sum(result["p99"] for result in results) / len(results),
        "validation_failures_per_thread": sum(result["validation"] for result in results) / len(results),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workloads", nargs="+", choices=WORKLOADS, default=list(WORKLOADS))
    parser.add_argument(
        "--threads", nargs="+", type=int, default=[1, 2, 4, 8, 16, 24, 32, 48, 64]
    )
    parser.add_argument(
        "--coroutines",
        type=int,
        help="command coroutine count, including the polling coroutine",
    )
    parser.add_argument("--duration", type=float, default=60.0)
    parser.add_argument("--load-timeout", type=int, default=3600)
    parser.add_argument("--barrier-timeout", type=int, default=600)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if any(value < 1 or value > 64 for value in args.threads):
        parser.error("--threads values must be in [1, 64]")
    if args.coroutines is not None and not 2 <= args.coroutines <= 16:
        parser.error("--coroutines must be in [2, 16]")
    if args.duration <= 0:
        parser.error("--duration must be positive")

    timestamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output = args.output or RESULT_DIR / f"hdtx_macro_{timestamp}.json"
    raw_dir = output.parent / f"{output.stem}_raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    data: dict[str, Any] = {
        "metadata": {
            "started_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
            "commit": run(["git", "-C", str(ROOT), "rev-parse", "HEAD"]).stdout.strip(),
            "topology": "8 CN + 1 MN",
            "replication_degree": 0,
            "rdma": {"device_index": 2, "port": 1, "gid_index": 1},
            "warmup_seconds": 2,
            "duration_seconds": args.duration,
            "threads_per_cn": args.threads,
            "units": {"throughput": "Ktxn/s", "latency": "us"},
        },
        "runs": {},
    }
    save_json(output, data)

    try:
        for workload in args.workloads:
            coroutines = args.coroutines or DEFAULT_COROUTINES[workload]
            for threads in args.threads:
                key = f"{workload}/t{threads}/c{coroutines}"
                record: dict[str, Any] = {
                    "workload": workload,
                    "build_directory": BUILD_DIR,
                    "record_layout": "dynamic_per_table",
                    "threads_per_cn": threads,
                    "coroutine_arg": coroutines,
                    "transaction_coroutines_per_thread": coroutines - 1,
                    "status": "running",
                    "started_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
                }
                data["runs"][key] = record
                save_json(output, data)
                print(f"\n=== {key} ===", flush=True)
                server: subprocess.Popen[str] | None = None
                server_lines: list[str] = []
                server_drain: threading.Thread | None = None
                started = time.monotonic()
                try:
                    cleanup_cluster()
                    server, server_lines, server_drain = start_server(
                        workload, args.load_timeout
                    )
                    token = f"hdtx_sync_{os.getpid()}_{time.time_ns()}"
                    with concurrent.futures.ThreadPoolExecutor(max_workers=len(CLIENTS)) as executor:
                        launches = list(
                            executor.map(
                                lambda node: launch_client(
                                    node, token, workload, threads, coroutines, args.duration
                                ),
                                CLIENTS,
                            )
                        )
                    failed_launches = [item for item in launches if item["launch_returncode"] != 0]
                    if failed_launches:
                        raise RuntimeError(
                            "client launch failures: "
                            + ", ".join(item["node"] for item in failed_launches)
                        )
                    barrier_wait = wait_for_barrier(token, args.barrier_timeout)
                    start_time_ns = release_barrier(token)
                    deadline = time.monotonic() + args.duration + 180
                    with concurrent.futures.ThreadPoolExecutor(max_workers=len(CLIENTS)) as executor:
                        clients = list(
                            executor.map(
                                lambda launch: collect_client(launch, deadline, workload),
                                launches,
                            )
                        )
                    for client in clients:
                        stem = f"{workload}_t{threads}_c{coroutines}_{client['node']}"
                        (raw_dir / f"{stem}.log").write_text(client.pop("stdout"))
                        (raw_dir / f"{stem}_abort.txt").write_text(client.pop("abort_tail"))
                    failures = [client for client in clients if client["returncode"] != 0]
                    if failures:
                        raise RuntimeError(
                            "client failures: "
                            + ", ".join(
                                f"{client['node']} rc={client['returncode']}" for client in failures
                            )
                        )
                    record.update(
                        {
                            "status": "complete",
                            "elapsed_seconds": time.monotonic() - started,
                            "coordination": {
                                "barrier_wait_seconds": barrier_wait,
                                "start_time_ns": start_time_ns,
                            },
                            "clients": clients,
                            "aggregate": aggregate(clients),
                        }
                    )
                    print(json.dumps(record["aggregate"], indent=2), flush=True)
                except Exception as error:
                    record.update(
                        {
                            "status": "failed",
                            "elapsed_seconds": time.monotonic() - started,
                            "error": f"{type(error).__name__}: {error}",
                        }
                    )
                    print(f"FAILED {key}: {record['error']}", flush=True)
                finally:
                    if server is not None and server_drain is not None:
                        server_log = stop_server(server, server_lines, server_drain)
                        (raw_dir / f"{workload}_t{threads}_c{coroutines}_mn.log").write_text(
                            server_log
                        )
                    cleanup_cluster()
                    data["runs"][key] = record
                    save_json(output, data)
    finally:
        cleanup_cluster()
        data["metadata"]["finished_at_utc"] = dt.datetime.now(dt.timezone.utc).isoformat()
        save_json(output, data)

    failures = [key for key, record in data["runs"].items() if record["status"] != "complete"]
    if failures:
        print("Failed runs: " + ", ".join(failures))
        return 1
    print(f"All runs complete: {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
