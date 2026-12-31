"""The benchmark between machines: a server on one, and producers and receivers on another, in one zone.

    python network.py up NAME VM_TYPE ZONE        two machines, with the binaries of this directory and QuestDB
    python network.py run NAME CASES OUT [LAKE]   the cases of a file; see run.sh for what a line can be
    python network.py transport NAME OUT          the bare transports
    python network.py down NAME

It runs where Coiled and the binaries are. Nodes keep their tables on S3 below LAKE (s3://BUCKET/testing/ticklake-RUN), which
is deleted. `COILED_SOFTWARE` can be an environment with a Dask that fits this one, and the credentials for S3 come from the
variables of this process and go only to the two machines.
"""

from __future__ import annotations

import gzip
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import coiled

QUESTDB = "https://github.com/questdb/questdb/releases/download/10.4.0/questdb-10.4.0-rt-linux-x86-64.tar.gz"
KEYS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_REGION", "AWS_DEFAULT_REGION")
HOME = "/tmp/bench"  # noqa: S108
# Where Coiled mounts the local disk of a machine that has one. QuestDB keeps its tables there.
DATA = "/scratch/bench"
# Those that are over can stay in the list of a container.
ALIVE = "ps -eo pid,stat,comm | awk '$3 == \"rust-questdb\" && $2 !~ /Z/ {print $1}'"
BINARIES = Path(os.environ.get("BINARIES", "target/release"))


def bash(script: str, timeout: float, env: dict[str, str]) -> str:
    done = subprocess.run(
        ["bash", "-c", script], capture_output=True, text=True, timeout=timeout, env={**os.environ, "OMP_NUM_THREADS": "", **env}, check=False
    )
    return done.stdout + (f"\n!! {done.returncode} {done.stderr[-1500:]}" if done.returncode else "")


def put(name: str, data: bytes) -> None:
    path = Path(HOME) / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.decompress(data))
    path.chmod(0o755)


class Machines:
    def __init__(self, name: str) -> None:
        self.cluster = coiled.Cluster(name=name, shutdown_on_close=False, send_dask_config=False, show_widget=False)
        self.client = self.cluster.get_client()
        self.client.wait_for_workers(2, timeout=300)
        workers = sorted(self.client.scheduler_info(n_workers=-1)["workers"])
        self.server, self.sender = workers[:2]
        self.ip = self.server.split("//")[1].split(":")[0]
        self.cluster.send_private_envs({key: os.environ[key] for key in KEYS if os.environ.get(key)})

    def on(self, worker: str, script: str, timeout: float = 300, env: dict[str, str] | None = None) -> str:
        task = self.client.submit(
            bash, script, timeout, env or {}, workers=[worker], pure=False, retries=0
        )
        return task.result(timeout + 60)

    def stop(self, lake: str | None) -> None:
        # Not a pattern that this command itself would match.
        # A server that is still there would keep the next one from starting.
        self.on(self.server, "pkill -x rust-questdb; pkill -f '[Q]uestDB-Runtime'; for i in $(seq 120); do "
                f"[ -z \"$({ALIVE})\" ] && ! pgrep -f '[Q]uestDB-Runtime' > /dev/null && break; sleep 0.5; done; rm -rf "
                + DATA + "; true")
        if lake and not lake.startswith("file:"):
            print(self.on(self.server, f"{HOME}/rust-questdb delete {lake}").strip(), flush=True)


def up(name: str, kind: str, zone: str, count: int = 2) -> None:
    coiled.Cluster(
        name=name,
        n_workers=count,
        worker_vm_types=[kind],
        scheduler_vm_types=["c7i.large"],
        worker_disk_size=200,
        software=os.environ.get("COILED_SOFTWARE"),
        region="us-east-2",
        backend_options={"zone_name": zone, "multizone": False},
        workspace=os.environ.get("COILED_WORKSPACE"),
        idle_timeout="40 minutes",
        compute_purchase_option="on-demand",
        shutdown_on_close=False,
        send_dask_config=False,
        show_widget=False,
        wait_for_workers=True,
        timeout=900,
    )
    send(name)


def send(name: str) -> None:
    machines = Machines(name)
    # Only `transport` needs the second one.
    for binary in ["rust-questdb"] + ["rust-transport"] * (BINARIES / "rust-transport").exists():
        data = gzip.compress((BINARIES / binary).read_bytes(), 4)
        machines.client.run(put, binary, data)
    print(machines.on(machines.server, f"cd {HOME} && [ -d questdb ] || (curl -sSL {QUESTDB} | tar xz && mv questdb-* questdb); ls"))
    look = "nproc; grep -m1 'model name' /proc/cpuinfo; free -g | sed -n 2p; df -h /tmp | tail -1; sysctl net.core.rmem_max"
    print(machines.on(machines.server, look))


def start_node(machines: Machines, lake: str, words: list[str]) -> dict[str, object]:
    # After these: `log`, `disk` for tables on the disk of the machine, and variables such as MEMORY_GB=8.
    flush_ms, flush_mb, net = words[2:5]
    log = f"{DATA}/log" if "log" in words[5:] else ""
    more = " ".join(word for word in words[5:] if "=" in word)
    script = f"""mkdir -p {DATA}; cd {HOME}
        {more} ADDRESS={machines.ip}:7420 setsid ./rust-questdb node {lake} {flush_ms} {flush_mb} {net} {log} > {DATA}/node.log 2>&1 < /dev/null &
        for i in $(seq 200); do grep -q ready {DATA}/node.log && break; sleep 0.3; done
        pid=$({ALIVE} | head -1); setsid ./rust-questdb cpu $pid 7421 > /dev/null 2>&1 < /dev/null &
        sleep 0.5; grep -v ready {DATA}/node.log | head -5"""
    print(machines.on(machines.server, script).strip(), flush=True)
    return {"server": "ticklake", "store": lake.split(":")[0], "flush_ms": int(flush_ms), "flush_mb": int(flush_mb), "net": net, "log": bool(log), "more": more}


def start_questdb(machines: Machines, words: list[str]) -> dict[str, object]:
    conf = "\\n".join([
        "http.net.bind.to=0.0.0.0:9000", "http.min.enabled=false", "pg.enabled=false", "line.tcp.enabled=false",
        "telemetry.enabled=false", f"cairo.commit.mode={words[1]}", *words[2:],
    ])
    script = f"""mkdir -p {DATA}/questdb/conf; cd {HOME}
        printf '{conf}\\n' > {DATA}/questdb/conf/server.conf
        setsid questdb/bin/questdb.sh start -d {DATA}/questdb > {DATA}/server.log 2>&1 < /dev/null
        for i in $(seq 200); do curl -s 'http://127.0.0.1:9000/exec?query=select%201' | grep -q dataset && break; sleep 0.3; done
        pid=$(pgrep -f '[Q]uestDB-Runtime' | head -1); setsid ./rust-questdb cpu $pid 7421 > /dev/null 2>&1 < /dev/null &
        sleep 0.5; [ -n "$(pgrep -f '[Q]uestDB-Runtime')" ] || tail -5 {DATA}/server.log"""
    print(machines.on(machines.server, script).strip(), flush=True)
    return {"server": "questdb", "mode": words[1], "settings": " ".join(words[2:])}


def run(name: str, cases: str, out: str, lake: str) -> None:
    machines, used, runs = Machines(name), None, 0
    connection = f"ws::addr={machines.ip}:9000"
    env = {"SERVER_PID": f"{machines.ip}:7421"}
    with Path(out).open("a") as file:

        def note(line: str) -> None:
            print(line, flush=True)
            file.write(line + "\n")
            file.flush()

        machines.stop(None)
        try:
            for words in filter(None, (line.split() for line in Path(cases).read_text().splitlines())):
                match words[0]:
                    case "node":
                        machines.stop(used)
                        runs += 1
                        # Only programs of the same machine see its disk.
                        used = f"file://{DATA}/lake" if "disk" in words else f"{lake}/{runs}"
                        note(json.dumps(start_node(machines, used, words)))
                    case "server":
                        machines.stop(used)
                        used = None
                        connection = f"ws::addr={machines.ip}:9000"
                        if words[1] == "adaptive":
                            connection += ";request_durable_ack=local;durable_ack_keepalive_interval_millis=10"
                        note(json.dumps(start_questdb(machines, words)))
                    case "bulk" if words[1] == "ticklake":
                        # On the machine of the server, to S3 or to its disk, without a node.
                        machines.stop(used)
                        runs += 1
                        used, disk = f"{lake}/{runs}", words[-1] == "disk"
                        where = f"file://{DATA}/lake" if disk else used
                        words = words[:-1] if disk else words
                        command = f"mkdir -p {DATA}; cd {HOME} && SERVER_PID=self timeout 600 ./rust-questdb bulk ticklake {where} "
                        note(machines.on(machines.server, command + " ".join(words[2:]) + " 2>&1 | tail -4", timeout=700).strip())
                    case "bulk":
                        command = f"cd {HOME} && timeout 600 ./rust-questdb bulk questdb '{connection}' {' '.join(words[2:])} 2>&1 | tail -4"
                        note(machines.on(machines.sender, command, timeout=700, env=env).strip())
                        note(machines.on(machines.server, f"du -sb {DATA}/questdb/db").strip())
                    case "read":
                        system = words[1]
                        where = used if system == "ticklake" else f"'{connection}'"
                        machine = machines.server if system == "ticklake" and where.startswith("file:") else machines.sender
                        command = f"cd {HOME} && timeout 280 ./rust-questdb read {system} {where} {words[2]} 2>&1 | tail -60"
                        note(machines.on(machine, command, env=env).strip())
                    case system:
                        more = " ".join(word for word in words[1:] if "=" in word)
                        words = [word for word in words if "=" not in word]
                        where = used if system == "ticklake" else f"'{connection}'"
                        command = f"cd {HOME} && {more} timeout 280 ./rust-questdb {system} {where} {' '.join(words[1:])} 2>&1 | tail -4"
                        note(machines.on(machines.sender, command, env=env).strip())
        finally:
            machines.stop(used)


def transport(name: str, out: str) -> None:
    machines = Machines(name)
    machines.on(machines.server, f"pkill -x rust-transport; cd {HOME}; setsid ./rust-transport serve {machines.ip} > /dev/null 2>&1 < /dev/null & sleep 1")
    found = machines.on(machines.sender, f"cd {HOME} && timeout 280 ./rust-transport to {machines.ip} 2>&1")
    print(found)
    with Path(out).open("a") as file:
        file.write(found)


if __name__ == "__main__":
    began = time.time()
    match sys.argv[1:]:
        case ["up", name, kind, zone]:
            up(name, kind, zone)
        case ["send", name]:
            send(name)
        case ["run", name, cases, out, *lake]:
            run(name, cases, out, *(lake or [""]))
        case ["transport", name, out]:
            transport(name, out)
        case ["down", name]:
            coiled.Cluster(name=name, shutdown_on_close=False, show_widget=False).close(force_shutdown=True)
        case _:
            sys.exit(__doc__)
    print(f"{time.time() - began:.0f} s")
