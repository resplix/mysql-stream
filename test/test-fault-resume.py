#!/usr/bin/env python3
"""Intercept live mysql-stream migration midstream using fault-harness TcpProxy."""

import argparse
import os
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlparse, urlunparse


def replace_host_port(dsn: str, host: str, port: int) -> str:
    parsed = urlparse(dsn)
    userinfo = ""
    if parsed.username is not None:
        userinfo = parsed.username
        if parsed.password is not None:
            userinfo += f":{parsed.password}"
        userinfo += "@"
    netloc = f"{userinfo}{host}:{port}"
    return urlunparse(parsed._replace(netloc=netloc))


def send_proxy(proxy, command: str) -> None:
    proxy.stdin.write(command + "\n")
    proxy.stdin.flush()
    if not select.select([proxy.stdout], [], [], 10)[0]:
        raise AssertionError(f"timed out waiting for proxy ack on '{command}'")
    ack = proxy.stdout.readline().strip()
    assert ack == "applied", f"unexpected proxy response '{ack}' for '{command}'"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin", default="./target/debug/mysql-stream")
    parser.add_argument("--proxy", default="./target/debug/examples/mysql_fault_proxy")
    parser.add_argument(
        "--source",
        default=os.environ.get(
            "MYSQL_SOURCE", "mysql://root:mysql-stream-local@127.0.0.1:33306"
        ),
    )
    parser.add_argument(
        "--target",
        default=os.environ.get(
            "MYSQL_TARGET", "mysql://root:mysql-stream-local@127.0.0.1:33307"
        ),
    )
    parser.add_argument("--schema", default="stream_demo")
    parser.add_argument("--size", default="16MB")
    args = parser.parse_args()

    parsed = urlparse(args.source)
    upstream = f"{parsed.hostname or '127.0.0.1'}:{parsed.port or 3306}"
    if parsed.hostname == "localhost":
        upstream = f"127.0.0.1:{parsed.port or 3306}"

    workdir = tempfile.mkdtemp(prefix="mysql-fault-")
    proxy = None
    try:
        # 1. Seed source via parallel multi-row batch inserts and prepare empty target table.
        subprocess.run(
            [
                args.bin,
                "seed",
                "--target",
                args.source,
                "--schema",
                args.schema,
                "--size",
                args.size,
                "--profile",
                "wide",
                "--workers",
                "4",
                "--reset",
            ],
            check=True,
        )
        subprocess.run(
            [
                args.bin,
                "seed",
                "--target",
                args.target,
                "--schema",
                args.schema,
                "--rows",
                "0",
                "--reset",
            ],
            check=True,
        )

        # 2. Launch runnable fault-harness stdio proxy in front of source MySQL.
        proxy = subprocess.Popen(
            [args.proxy, upstream],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        if not select.select([proxy.stdout], [], [], 10)[0]:
            raise AssertionError("timed out waiting for mysql_fault_proxy listener address")
        proxy_addr = proxy.stdout.readline().strip()
        proxy_host, proxy_port = proxy_addr.rsplit(":", 1)
        proxied_source = replace_host_port(args.source, proxy_host, int(proxy_port))
        spool_dir = os.path.join(workdir, "spool")

        # 3. Start live migration through proxy, then inject latency + outage + SIGKILL midstream.
        migrate = subprocess.Popen(
            [
                args.bin,
                "migrate",
                "--source",
                proxied_source,
                "--target",
                args.target,
                "--schema",
                args.schema,
                "--snapshot-mode",
                "live",
                "--range-rows",
                "200",
                "--batch-rows",
                "50",
                "--spool-dir",
                spool_dir,
            ]
        )
        time.sleep(0.6)
        send_proxy(proxy, "delay 100")
        time.sleep(0.4)
        send_proxy(proxy, "down")
        migrate.send_signal(signal.SIGKILL)
        migrate.wait(timeout=10)

        # 4. Restore link, resume migration from WAL spool, and verify source/target parity.
        send_proxy(proxy, "delay 0")
        send_proxy(proxy, "up")
        subprocess.run(
            [
                args.bin,
                "migrate",
                "--source",
                proxied_source,
                "--target",
                args.target,
                "--schema",
                args.schema,
                "--snapshot-mode",
                "live",
                "--range-rows",
                "200",
                "--batch-rows",
                "50",
                "--spool-dir",
                spool_dir,
            ],
            check=True,
        )
        subprocess.run(
            [
                args.bin,
                "verify",
                "--source",
                args.source,
                "--target",
                args.target,
                "--schema",
                args.schema,
                "--snapshot-mode",
                "live",
                "--range-rows",
                "200",
                "--batch-rows",
                "50",
            ],
            check=True,
        )
        proxy.stdin.write("quit\n")
        proxy.stdin.flush()
        proxy.wait(timeout=5)
        print("Verified MySQL midstream fault-harness interception, SIGKILL resumption, and parity.")
        return 0
    finally:
        if proxy is not None and proxy.poll() is None:
            proxy.kill()
            proxy.wait(timeout=5)
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
