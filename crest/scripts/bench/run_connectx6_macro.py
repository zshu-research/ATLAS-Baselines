#!/usr/bin/env python3
"""Run CREST macrobenchmarks on the 8-CN/1-MN ConnectX-6 cluster."""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import getpass
import json
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import time
from typing import Any


ROOT = Path(
    os.environ.get("BASELINE_ROOT", Path(__file__).resolve().parents[2])
).resolve()
RESULT_ROOT = Path(
    os.environ.get("BASELINE_RESULT_ROOT", ROOT / "results")
).resolve()
RUN_USER = os.environ.get("BASELINE_USER", getpass.getuser())
BENCH = ROOT / "build/benchmark/bench_runner"
CLIENTS = [(f"node-{i}", f"10.10.99.{i + 1}", i - 1) for i in range(1, 9)]

DEFAULTS = {
    "smallbank": {"config": "connectx6_smallbank.json", "coro": 9, "txn_num": 10_000_000},
    "tatp": {"config": "connectx6_tatp.json", "coro": 9, "txn_num": 12_000_000},
    "tpcc": {"config": "connectx6_tpcc.json", "coro": 9, "txn_num": 2_000_000},
}

FINAL_RE = re.compile(r"Tried:\s+(\d+)\s+Committed:\s+(\d+)")
THPT_RE = re.compile(
    r"Tried Throughput:\s+([0-9.]+)\s+KOPS,\s+Commit Troughput:\s+([0-9.]+)\s+KOPS"
)
LAT_RE = re.compile(
    r"Average latency:\s+(\d+)\s+us,\s+P50 latency:\s+(\d+)\s+us,\s+"
    r"P90 latency:\s+(\d+)\s+us,\s+P99 latency:\s+(\d+)\s+us"
)
POPULATION_RE = re.compile(
    r"\[Primary\]\s+\[([^\]]+)\]\s+addr:.*?insert:\s*(\d+),\s*failed:\s*(\d+)"
)


def run(command: list[str], timeout: int = 120, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        command,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=timeout,
        check=check,
    )


def ssh_root(ip: str, command: str, timeout: int = 120) -> subprocess.CompletedProcess[str]:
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
        check=False,
    )


def as_user(command: str) -> str:
    return f"sudo -u {shlex.quote(RUN_USER)} -H bash -lc " + shlex.quote(command)


def cleanup_cluster() -> None:
    run(["sudo", "-n", "pkill", "-9", "-x", "bench_runner"], check=False)
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(CLIENTS)) as executor:
        futures = [
            executor.submit(ssh_root, ip, "pkill -9 -x bench_runner 2>/dev/null || true", 30)
            for _, ip, _ in CLIENTS
        ]
        for future in futures:
            future.result()


def port_is_listening(port: int) -> bool:
    target = f"{port:04X}"
    for table in (Path("/proc/net/tcp"), Path("/proc/net/tcp6")):
        for line in table.read_text().splitlines()[1:]:
            fields = line.split()
            if len(fields) >= 4 and fields[1].rsplit(":", 1)[-1] == target and fields[3] == "0A":
                return True
    return False


def start_mn(
    workload: str,
    config: Path,
    threads: int,
    coro: int,
    txn_num: int,
    log_path: Path,
) -> subprocess.Popen[str]:
    args = [
        str(BENCH),
        "--type=mn",
        "--id=0",
        f"--config={config}",
        f"--workload={workload}",
        f"--threads={threads}",
        f"--coro={coro}",
        "--duration=1",
        f"--txn_num={txn_num}",
    ]
    inner = f"cd {shlex.quote(str(ROOT))} && exec stdbuf -oL -eL " + " ".join(
        map(shlex.quote, args)
    )
    log_file = log_path.open("w")
    process = subprocess.Popen(
        ["sudo", "-n", "-u", RUN_USER, "-H", "bash", "-lc", inner],
        text=True,
        stdin=subprocess.PIPE,
        stdout=log_file,
        stderr=subprocess.STDOUT,
        bufsize=1,
        start_new_session=True,
    )
    setattr(process, "_crest_log_file", log_file)
    setattr(process, "_crest_log_path", log_path)
    deadline = time.monotonic() + 1200
    while time.monotonic() < deadline:
        if process.poll() is not None:
            log_file.flush()
            output = log_path.read_text()
            log_file.close()
            raise RuntimeError(f"CREST MN exited before readiness (rc={process.returncode}):\n{output[-12000:]}")
        if port_is_listening(10001):
            return process
        time.sleep(0.25)
    stop_mn(process)
    raise TimeoutError("CREST MN did not listen on TCP 10001 within 1200 seconds")


def stop_mn(process: subprocess.Popen[str]) -> tuple[int, str]:
    if process.poll() is None and process.stdin is not None:
        try:
            process.stdin.write("quit\n")
            process.stdin.flush()
        except BrokenPipeError:
            pass
    try:
        process.wait(timeout=30)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait(timeout=30)
    log_file = getattr(process, "_crest_log_file")
    log_path = getattr(process, "_crest_log_path")
    log_file.flush()
    log_file.close()
    return process.returncode or 0, log_path.read_text()


def parse_client_output(output: str) -> dict[str, Any]:
    final = FINAL_RE.search(output)
    throughput = THPT_RE.search(output)
    latency = LAT_RE.search(output)
    if not final or not throughput or not latency:
        raise ValueError("CREST client output is missing its final result")
    return {
        "tried": int(final.group(1)),
        "committed": int(final.group(2)),
        "tried_kops": float(throughput.group(1)),
        "commit_kops": float(throughput.group(2)),
        "average_us": int(latency.group(1)),
        "p50_us": int(latency.group(2)),
        "p90_us": int(latency.group(3)),
        "p99_us": int(latency.group(4)),
        "local_data_timeouts": output.count("timed out in AccessLocalRecords"),
    }


def parse_population_output(output: str) -> dict[str, Any]:
    tables = [
        {
            "table": match.group(1).strip(),
            "inserted": int(match.group(2)),
            "failed": int(match.group(3)),
        }
        for match in POPULATION_RE.finditer(output)
    ]
    return {
        "complete": bool(tables) and all(table["failed"] == 0 for table in tables),
        "table_count": len(tables),
        "total_inserted": sum(table["inserted"] for table in tables),
        "total_failed": sum(table["failed"] for table in tables),
        "tables": tables,
    }


def run_client(
    node: tuple[str, str, int],
    workload: str,
    config: Path,
    threads: int,
    coro: int,
    duration: int,
    txn_num: int,
    raw_dir: Path,
) -> dict[str, Any]:
    name, ip, cn_id = node
    args = [
        str(BENCH),
        "--type=cn",
        f"--id={cn_id}",
        f"--config={config}",
        f"--workload={workload}",
        f"--threads={threads}",
        f"--coro={coro}",
        f"--duration={duration}",
        f"--txn_num={txn_num}",
    ]
    command = (
        f"cd {shlex.quote(str(ROOT))} && "
        "exec numactl --interleave=all stdbuf -oL -eL "
        + " ".join(map(shlex.quote, args))
    )
    started = time.monotonic()
    result = ssh_root(ip, as_user(command), timeout=1500)
    elapsed = time.monotonic() - started
    log_path = raw_dir / f"{workload}_{name}.log"
    log_path.write_text(result.stdout)
    parsed: dict[str, Any] = {
        "node": name,
        "ip": ip,
        "cn_id": cn_id,
        "rc": result.returncode,
        "elapsed_seconds": elapsed,
        "log": str(log_path),
    }
    if result.returncode == 0:
        try:
            parsed.update(parse_client_output(result.stdout))
        except ValueError as error:
            parsed["parse_error"] = str(error)
    return parsed


def aggregate(clients: list[dict[str, Any]]) -> dict[str, Any]:
    valid = [client for client in clients if client.get("rc") == 0 and "commit_kops" in client]
    if len(valid) != len(CLIENTS):
        return {"complete": False, "valid_clients": len(valid)}
    committed = sum(client["committed"] for client in valid)
    local_data_timeouts = sum(client["local_data_timeouts"] for client in valid)
    weighted_average = (
        sum(client["average_us"] * client["committed"] for client in valid) / committed
        if committed
        else 0.0
    )
    return {
        "complete": local_data_timeouts == 0,
        "valid_clients": len(valid),
        "local_data_timeouts": local_data_timeouts,
        "tried": sum(client["tried"] for client in valid),
        "committed": committed,
        "tried_kops": sum(client["tried_kops"] for client in valid),
        "commit_kops": sum(client["commit_kops"] for client in valid),
        "abort_rate": 1.0 - committed / sum(client["tried"] for client in valid),
        "weighted_average_us": weighted_average,
        "p99_us": sum(client["p99_us"] for client in valid) / len(valid),
    }


def run_workload(
    workload: str,
    threads: int,
    duration: int,
    coro_override: int | None,
    txn_override: int | None,
    raw_dir: Path,
) -> dict[str, Any]:
    defaults = DEFAULTS[workload]
    config = ROOT / "config" / defaults["config"]
    coro = coro_override or int(defaults["coro"])
    txn_num = txn_override or int(defaults["txn_num"])
    cleanup_cluster()
    mn_log_path = raw_dir / f"{workload}_node-0-mn.log"
    mn = start_mn(workload, config, threads, coro, txn_num, mn_log_path)
    clients: list[dict[str, Any]] = []
    mn_rc = -1
    mn_output = ""
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(CLIENTS)) as executor:
            futures = [
                executor.submit(
                    run_client,
                    node,
                    workload,
                    config,
                    threads,
                    coro,
                    duration,
                    txn_num,
                    raw_dir,
                )
                for node in CLIENTS
            ]
            clients = [future.result() for future in futures]
    finally:
        mn_rc, mn_output = stop_mn(mn)
        mn_log_path.write_text(mn_output)
        cleanup_cluster()
    population = parse_population_output(mn_output)
    aggregate_result = aggregate(clients)
    aggregate_result["complete"] = (
        aggregate_result.get("complete", False) and mn_rc == 0 and population["complete"]
    )
    return {
        "workload": workload,
        "config": str(config),
        "threads_per_cn": threads,
        "coroutines_per_thread_including_poller": coro,
        "transaction_coroutines_per_thread": coro - 1,
        "warmup_seconds": 2,
        "duration_seconds": duration,
        "prepared_transactions_per_cn": txn_num,
        "mn_rc": mn_rc,
        "population": population,
        "clients": sorted(clients, key=lambda item: item["cn_id"]),
        "aggregate": aggregate_result,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workloads", nargs="+", choices=DEFAULTS, default=list(DEFAULTS))
    parser.add_argument("--threads", type=int, default=64)
    parser.add_argument("--duration", type=int, default=60)
    parser.add_argument("--coro", type=int, help="override each workload's coroutine setting")
    parser.add_argument("--txn-num", type=int, help="override prepared transactions per CN")
    parser.add_argument("--tag", default="crest_macro")
    args = parser.parse_args()

    timestamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    raw_dir = RESULT_ROOT / f"{args.tag}_raw_{timestamp}"
    raw_dir.mkdir(parents=True, exist_ok=False)
    result: dict[str, Any] = {
        "system": "crest",
        "timestamp_utc": timestamp,
        "cluster": {"memory_nodes": 1, "compute_nodes": 8, "rdma_device": "mlx5_2", "gid": 1},
        "git_commit": run(["git", "rev-parse", "HEAD"], timeout=10).stdout.strip(),
        "git_dirty": bool(run(["git", "status", "--porcelain"], timeout=10).stdout.strip()),
        "runs": [],
    }
    result_path = RESULT_ROOT / f"{args.tag}_{timestamp}.json"
    try:
        for workload in args.workloads:
            workload_result = run_workload(
                workload,
                args.threads,
                args.duration,
                args.coro,
                args.txn_num,
                raw_dir,
            )
            result["runs"].append(workload_result)
            result_path.write_text(json.dumps(result, indent=2) + "\n")
            aggregate_result = workload_result["aggregate"]
            print(f"{workload}: {json.dumps(aggregate_result, sort_keys=True)}", flush=True)
    finally:
        result_path.write_text(json.dumps(result, indent=2) + "\n")
        cleanup_cluster()
    print(result_path)
    return 0 if all(run_result["aggregate"].get("complete") for run_result in result["runs"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
