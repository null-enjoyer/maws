#!/usr/bin/env python3
"""Run the pinned upstream Autobahn suite against both server examples."""

import argparse
from collections import Counter
import json
import os
import shutil
import socket
from pathlib import Path
import subprocess
import tempfile
import time
import uuid
from urllib.parse import urlsplit

IMAGE = "crossbario/autobahn-testsuite:25.10.1@sha256:519915fb568b04c9383f70a1c405ae3ff44ab9e35835b085239c258b6fac3074"
ROOT = Path(__file__).resolve().parents[3]


def check_reports(directory):
    index = json.loads((directory / "server" / "index.json").read_text())
    if set(index) != {"maws-conn", "maws-engine"}:
        raise RuntimeError("report must contain both maws-conn and maws-engine")
    failures = []
    for agent, cases in index.items():
        if len(cases) != 517:
            failures.append(f"{agent}: {len(cases)} cases, expected 517")
        counts = Counter(row["behavior"] for row in cases.values())
        print(f"{agent}: {dict(counts)}", flush=True)
        for case, row in cases.items():
            behavior = row["behavior"]
            declined = behavior == "UNIMPLEMENTED" and case.startswith(("13.3.", "13.5."))
            informational = behavior == "INFORMATIONAL" and case in {"7.1.6", "7.13.1", "7.13.2"}
            if behavior != "OK" and not declined and not informational:
                failures.append(f"{agent}/{case}: {behavior}")
            if row["behaviorClose"] != "OK" and not (informational and row["behaviorClose"] == "INFORMATIONAL"):
                failures.append(f"{agent}/{case}: close={row['behaviorClose']}")
    if failures:
        raise RuntimeError("\n".join(failures))


def run(directory):
    for command in ("go", "docker"):
        if shutil.which(command) is None:
            raise RuntimeError(f"required command not found: {command}")
    directory.mkdir(parents=True, exist_ok=False)
    config = json.loads((Path(__file__).parent / "config" / "fuzzingclient.json").read_text())
    addresses = []
    for entry in config["servers"]:
        url = urlsplit(entry["url"])
        address = (url.hostname, url.port)
        addresses.append(address)
        try:
            with socket.create_connection(address, timeout=0.1):
                raise RuntimeError(f"server address already in use: {address}")
        except OSError:
            pass
    config_path = directory / "fuzzingclient.json"
    config_path.write_text(json.dumps(config, indent=2) + "\n")
    servers = []
    logs = []
    container = "maws-autobahn-" + uuid.uuid4().hex[:12]
    with tempfile.TemporaryDirectory(prefix="maws-autobahn-") as build_dir:
        try:
            for example in ("echo", "engine"):
                binary = Path(build_dir) / example
                subprocess.run(["go", "build", "-o", str(binary), "./examples/" + example], cwd=ROOT, check=True)
                log = (directory / (example + ".log")).open("w")
                logs.append(log)
                servers.append(subprocess.Popen([str(binary)], stdout=log, stderr=log))
            pending = set(addresses)
            deadline = time.monotonic() + 10
            while pending:
                if any(server.poll() is not None for server in servers):
                    raise RuntimeError("server exited at startup; check logs")
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"servers did not start listening: {pending}")
                for address in pending.copy():
                    try:
                        with socket.create_connection(address, timeout=0.1):
                            pending.remove(address)
                    except OSError:
                        pass
                if pending:
                    time.sleep(0.05)
            with (directory / "wstest.log").open("w") as log:
                subprocess.run([
                    "docker", "run", "--name", container, "--network", "host",
                    "--platform", "linux/amd64", "--user", f"{os.getuid()}:{os.getgid()}",
                    "-v", f"{config_path}:/config/fuzzingclient.json:ro",
                    "-v", f"{directory}:/reports", IMAGE,
                    "wstest", "-m", "fuzzingclient", "-s", "/config/fuzzingclient.json",
                ], stdout=log, stderr=subprocess.STDOUT, check=True)
        finally:
            try:
                inspected = subprocess.run(
                    ["docker", "inspect", "--format", "{{json .State}}", container],
                    capture_output=True, text=True,
                )
                state = json.loads(inspected.stdout) if inspected.returncode == 0 else {
                    "inspection_error": inspected.stderr.strip(),
                }
                (directory / "container-state.json").write_text(json.dumps(state, indent=2) + "\n")
            except (OSError, ValueError) as error:
                print(f"container state unavailable: {error}", flush=True)
            try:
                subprocess.run(["docker", "rm", "-f", container], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            except OSError:
                pass
            for server in servers:
                if server.poll() is None:
                    server.terminate()
            for server in servers:
                try:
                    server.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()
            for log in logs:
                log.close()
    check_reports(directory)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="new report directory, or existing directory with --check")
    parser.add_argument("--check", action="store_true", help="validate an existing report without running servers")
    args = parser.parse_args()
    directory = args.directory.resolve()
    if args.check:
        check_reports(directory)
    else:
        run(directory)
