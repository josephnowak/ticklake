"""A cluster on several machines, of which some die: how long do writes, subscribers and reads wait, and is anything lost?

    python cluster.py up NAME VM_TYPE ZONE NODES      a machine for each node, and one for the clients
    python cluster.py run NAME LAKE OUT SECONDS ROWS_PER_SECOND EVENT…
    python cluster.py down NAME

An event is SECOND:WHAT. `kill` ends a node that does not lead with SIGKILL, `kill-leader` the one that does, `stop` ends one
well, and `start` starts the one again that ended first. LAKE is s3://BUCKET/testing/ticklake-RUN and is deleted at the end.
See `network.py` for the environment. Nodes have no log on disk, so the producers send again what a dead one had not published.
"""

from __future__ import annotations

import json
import sys
import threading
import time
from pathlib import Path

import coiled
import network
from network import DATA, HOME, Machines, send, up

# The machines do not have this directory, so these functions must travel whole, as those of a script do.
network.bash.__module__ = network.put.__module__ = "__main__"

NODE = f"mkdir -p {DATA}; cd {HOME}; NAME=%s ADDRESS=%s:7420 setsid ./rust-questdb node %s 1000 64 plain > {DATA}/node.log 2>&1 < /dev/null &"


class Cluster(Machines):
    def __init__(self, name: str, lake: str) -> None:
        super().__init__(name)
        *nodes, self.sender = sorted(self.client.scheduler_info(n_workers=-1)["workers"])
        self.nodes = {f"n{at}": worker for at, worker in enumerate(nodes)}
        self.lake, self.down = lake, []

    def start(self, node: str) -> None:
        worker = self.nodes[node]
        self.on(worker, NODE % (node, worker.split("//")[1].split(":")[0], self.lake))

    def ready(self) -> None:
        for worker in self.nodes.values():
            wait = f"for i in $(seq 200); do grep -q ready {DATA}/node.log && break; sleep 0.3; done; cat {DATA}/node.log | tail -3"
            print(self.on(worker, wait).strip(), flush=True)

    def happen(self, what: str) -> str:
        if what == "start":
            node = self.down.pop(0)
            self.start(node)
            return node
        said = self.on(self.sender, f"cd {HOME} && timeout 20 ./rust-questdb who {self.lake}")
        leads = json.loads(said.splitlines()[0])["leads"]
        up = [node for node in self.nodes if node not in self.down]
        node = leads if what == "kill-leader" else next(node for node in up if node != leads)
        self.on(self.nodes[node], f"date +%s.%N; pkill -{'TERM' if what == 'stop' else 'KILL'} -x rust-questdb; true")
        self.down.append(node)
        return node

    def clean(self) -> None:
        for worker in self.client.scheduler_info(n_workers=-1)["workers"]:
            self.on(worker, f"pkill -KILL -x rust-questdb; rm -rf {DATA}; true")
        print(self.on(self.sender, f"{HOME}/rust-questdb delete {self.lake}").strip(), flush=True)


def run(name: str, lake: str, out: str, seconds: int, rate: int, events: list[str]) -> None:
    cluster = Cluster(name, lake)
    for worker in cluster.nodes.values():
        cluster.on(worker, f"pkill -KILL -x rust-questdb; rm -rf {DATA}; true")
    happened: list[dict[str, object]] = []
    try:
        for node in cluster.nodes:
            cluster.start(node)
        cluster.ready()
        began = time.time()

        def act() -> None:
            for event in events:
                second, what = event.split(":")
                time.sleep(max(0.0, began + float(second) - time.time()))
                asked = time.time()
                happened.append({"event": what, "node": cluster.happen(what), "asked": asked, "done": time.time()})

        actor = threading.Thread(target=act)
        actor.start()
        command = f"cd {HOME} && timeout {seconds + 400} ./rust-questdb cluster {lake} {seconds} {rate} 2>&1 | tail -{seconds + 60}"
        said = cluster.on(cluster.sender, command, timeout=seconds + 420)
        actor.join()
        logs = [cluster.on(worker, f"tail -3 {DATA}/node.log").strip() for worker in cluster.nodes.values()]
        Path(out).write_text("\n".join([json.dumps(event) for event in happened] + [said, *logs]) + "\n")
        print(Path(out).read_text())
    finally:
        cluster.clean()


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["up", name, kind, zone, nodes]:
            up(name, kind, zone, int(nodes) + 1)
        case ["send", name]:
            send(name)
        case ["run", name, lake, out, seconds, rate, *events]:
            run(name, lake, out, int(seconds), int(rate), events)
        case ["down", name]:
            coiled.Cluster(name=name, shutdown_on_close=False, show_widget=False).close(force_shutdown=True)
        case _:
            sys.exit(__doc__)
