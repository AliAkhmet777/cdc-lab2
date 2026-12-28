"""One node of the Lab 2 cluster: chat with Lamport and vector clocks, causal delivery,
a replicated key-value store with vector-clock versions, and a Chandy-Lamport snapshot.

Nodes talk to each other over HTTP (POST /internal). Every pair of nodes has a reliable FIFO channel:
each message gets a sequence number, the sender retries until the receiver acknowledges it, and the
receiver accepts only the next expected number. So every message arrives exactly once and in order,
even when the network is cut for a while.
"""
import json
import os
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                                  # e.g. "node-a"
PEERS = [p for p in os.environ["PEERS"].split(",") if p]         # e.g. ["node-b:8000", "node-c:8000"]
PEER_ID = {p.split(":")[0]: p for p in PEERS}                    # "node-b" -> "node-b:8000"
PORT = int(os.environ.get("PORT", "8000"))

lock = threading.Lock()                                          # protects all state below

# ---------------------------------------------------------------- chat state (Parts 1-3)
lamport = 0                       # Lamport clock: one number
vc = {}                           # vector clock: one counter per node
log = []                          # delivered messages, in delivery order
delivered = {}                    # node -> how many of its messages are in our log
holdback = []                     # messages that arrived too early (Part 3)

# ---------------------------------------------------------------- key-value store (Part 4)
store = {}                        # key -> list of {"value", "vc"}
own_counter = {}                  # key -> highest counter this node used for the key

# ---------------------------------------------------------------- bank and snapshot (Part 6)
balance = 1000
snapshots = {}                    # id -> {"balance", "in_flight", "recording", "done"}
snapshot_count = 0


# ================================================================ reliable FIFO channels

class Channel:
    """Outgoing messages to one peer. A background thread sends them in order until they are acknowledged."""

    def __init__(self, peer):
        self.peer = peer                          # "node-b"
        self.addr = PEER_ID[peer]                 # "node-b:8000"
        self.next_seq = 1
        self.queue = []                           # [(seq, msg)] not yet acknowledged
        self.cond = threading.Condition(lock)
        threading.Thread(target=self.run, daemon=True).start()

    def put(self, msg):                           # call with lock held
        self.queue.append({"seq": self.next_seq, **msg})
        self.next_seq += 1
        self.cond.notify()

    def run(self):
        while True:
            with self.cond:
                while not self.queue:
                    self.cond.wait()
                batch = self.queue[:200]
            try:
                body = json.dumps({"from": NODE_ID, "msgs": batch}).encode()
                req = urllib.request.Request(f"http://{self.addr}/internal", body,
                                             {"Content-Type": "application/json"}, method="POST")
                with urllib.request.urlopen(req, timeout=1) as r:      # a cut link hangs: give up after 1 s
                    ack = json.load(r)["ack"]
                with self.cond:
                    self.queue = [m for m in self.queue if m["seq"] > ack]
            except Exception:
                time.sleep(0.2)                    # peer unreachable: keep the messages and try again


channels = {}
expected = {p: 1 for p in PEER_ID}                 # next sequence number we accept from each peer


def send(peer, msg):
    channels[peer].put(msg)


def broadcast(msg):
    for peer in channels:
        send(peer, msg)


def receive(sender, msgs):
    """Called with lock held. Handles every new message once and in order; returns the acknowledgement."""
    for m in msgs:
        if m["seq"] < expected[sender]:
            continue                                # duplicate of a message we already handled
        if m["seq"] > expected[sender]:
            break                                   # a gap: wait until the sender resends the missing one
        expected[sender] += 1
        HANDLERS[m["type"]](sender, m)
    return expected[sender] - 1


# ================================================================ Parts 1-3: chat

def say(text):
    global lamport
    lamport += 1                                    # sending is an event
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    msg = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc),
           "seen": dict(delivered)}                 # Part 3: what we had already shown
    deliver_entry(msg)
    broadcast({"type": "chat", **msg})


def deliver_entry(msg):
    log.append({"text": msg["text"], "from": msg["from"], "lamport": msg["lamport"], "vc": msg["vc"]})
    delivered[msg["from"]] = delivered.get(msg["from"], 0) + 1


def on_chat(sender, m):
    holdback.append(m)
    deliver_ready()


def deliver_ready():
    """Part 3: show every held message whose causes we have already shown."""
    global lamport
    progress = True
    while progress:
        progress = False
        for m in holdback:
            if all(delivered.get(n, 0) >= count for n, count in m["seen"].items()):
                holdback.remove(m)
                lamport = max(lamport, m["lamport"]) + 1         # receiving is an event (Part 1)
                for n, c in m["vc"].items():                       # Part 2: max of every counter ...
                    vc[n] = max(vc.get(n, 0), c)
                vc[NODE_ID] = vc.get(NODE_ID, 0) + 1               # ... then our own counter + 1
                deliver_entry(m)
                progress = True
                break


# ================================================================ Part 4: replicated store

def compare(x, y):
    nodes = x.keys() | y.keys()
    x_le_y = all(x.get(n, 0) <= y.get(n, 0) for n in nodes)
    y_le_x = all(y.get(n, 0) <= x.get(n, 0) for n in nodes)
    return {(True, True): "equal", (True, False): "before", (False, True): "after"}.get((x_le_y, y_le_x), "concurrent")


def apply_version(key, value, clock):
    """Keep a version unless another one is after it (or equal to it)."""
    versions = store.setdefault(key, [])
    if any(compare(clock, v["vc"]) in ("before", "equal") for v in versions):
        return                                      # old or duplicate version: ignore
    store[key] = [v for v in versions if compare(v["vc"], clock) != "before"] + [{"value": value, "vc": clock}]
    own_counter[key] = max(own_counter.get(key, 0), clock.get(NODE_ID, 0))


def put(key, value, context):
    clock = {n: c for n, c in context.items() if c}
    used = max([own_counter.get(key, 0), clock.get(NODE_ID, 0)] + [v["vc"].get(NODE_ID, 0) for v in store.get(key, [])])
    clock[NODE_ID] = used + 1                       # never use the same counter twice for a key
    apply_version(key, value, clock)
    broadcast({"type": "kv", "key": key, "value": value, "vc": clock})


def on_kv(sender, m):
    apply_version(m["key"], m["value"], m["vc"])


# ================================================================ Part 6: Chandy-Lamport snapshot

def start_snapshot(sid):
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in channels},
                      "recording": {p: True for p in channels}, "done": not channels}
    broadcast({"type": "marker", "id": sid})       # FIFO channels: the marker follows earlier transfers


def on_marker(sender, m):
    sid = m["id"]
    if sid not in snapshots:
        start_snapshot(sid)                         # first marker: record own state, channel from sender is empty
    s = snapshots[sid]
    s["recording"][sender] = False                  # stop recording this channel
    s["done"] = not any(s["recording"].values())


def on_transfer(sender, m):
    global balance
    balance += m["amount"]
    for s in snapshots.values():
        if s["recording"].get(sender):
            s["in_flight"][sender].append(m["amount"])   # money that was on the wire during the snapshot


HANDLERS = {"chat": on_chat, "kv": on_kv, "marker": on_marker, "transfer": on_transfer}


# ================================================================ HTTP API

class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def key(self):
        return urllib.parse.unquote(self.path[len("/kv/"):])

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        with lock:
            if self.path == "/log":
                return self.reply(200, {"messages": list(log)})
            if self.path.startswith("/kv/"):
                return self.reply(200, {"versions": list(store.get(self.key(), []))})
            if self.path == "/balance":
                return self.reply(200, {"balance": balance})
            if self.path.startswith("/snapshot/"):
                s = snapshots.get(self.path[len("/snapshot/"):])
                if s is None:
                    return self.reply(404, {"error": "unknown snapshot"})
                return self.reply(200, {"done": s["done"], "balance": s["balance"], "in_flight": s["in_flight"]})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        global balance, snapshot_count
        body = self.body()
        with lock:
            if self.path == "/internal":
                return self.reply(200, {"ack": receive(body["from"], body["msgs"])})
            if self.path == "/say":
                say(body["text"])
                return self.reply(200, {"ok": True})
            if self.path == "/transfer":
                balance -= body["amount"]                # the money leaves at once
                send(body["to"], {"type": "transfer", "amount": body["amount"]})
                return self.reply(200, {"balance": balance})
            if self.path == "/snapshot":
                snapshot_count += 1
                sid = f"{NODE_ID}-{snapshot_count}"
                start_snapshot(sid)
                return self.reply(200, {"id": sid})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            body = self.body()
            with lock:
                put(self.key(), body["value"], body.get("context") or {})
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


channels.update({p: Channel(p) for p in PEER_ID})
server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
server.daemon_threads = True
print(f"{NODE_ID} listening on {PORT}, peers {PEERS}", flush=True)
server.serve_forever()
