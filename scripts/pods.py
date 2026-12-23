#!/usr/bin/env python3
# Copyright 2026 Zed Industries, Inc. Apache-2.0 license.
"""Pairs of celld containers under writes, with celld as the first process.

Each container has 256 MiB, a quarter of a CPU and a disk that goes with it. S3 is
a versitygw container behind a small proxy in this process, which gives it a
latency and makes the writes of one key atomic. The result counts the acknowledged
writes that are lost or there twice, and gives the time of each stop and the time
without a ready node. Logs and results go to $PODS_OUT/<run>.

Run it on the Linux machine of the docker daemon: it talks to the containers by
their addresses. An image has celld as its entry point and is named by its tag:

    docker build -t celld-pods:new .
    scripts/pods.py <run> rows24 new replaced|back [seconds before the signal]
    scripts/pods.py <run> rolling 5 old,new,new,old
    scripts/pods.py <run> oom new ready|at-once [times]
    scripts/pods.py <run> files new <limit of open files> <seconds>

    scripts/pods.py <run> lease new applied|unread|stopping [times]

`lease` holds one renewal of one pod for 3.5 s, or until its next one comes, and then
applies it: alone, with readbacks that take 3 s as well, or while the pod stops and
closes its log.
A last word `slow` makes each request to S3 take 0.4 s, and one in fifty 3 s.
`slow-leases` holds one in six writes of a node lease for 2.6 to 4 s and then
applies it, also when its client is gone, and one in six reads of one."""
import http.client, http.server, json, os, random, resource, socket, subprocess, sys, threading, time, urllib.parse, collections

SLOW, SLOW_LEASES = "slow" in sys.argv, "slow-leases" in sys.argv
RUN, SCENARIO, ARGS = sys.argv[1], sys.argv[2], [a for a in sys.argv[3:] if not a.startswith("slow")]
IMAGES = os.environ.get("PODS_IMAGES", "celld-pods")
P = f"celld-pods-{RUN}"
OUT = os.path.join(os.environ.get("PODS_OUT", "target/pods"), RUN)
os.makedirs(OUT, exist_ok=True)
T0 = time.time()
events = open(f"{OUT}/events.log", "w", buffering=1)
def say(*a):
    line = f"{time.time()-T0:8.2f} " + " ".join(str(x) for x in a)
    events.write(line + "\n"); print(line, flush=True)
def docker(*a, check=True, input=None):
    r = subprocess.run(["docker", *a], capture_output=True, text=True, input=input)
    if check and r.returncode: raise RuntimeError(f"docker {a}: {r.stderr}")
    return r.stdout.strip()

WORKER = r'''
import { DurableObject } from "cloudflare:workers";
export default { fetch(request, env) {
  const url = new URL(request.url);
  if (url.pathname === "/plain") return new Response("plain");
  return env.ROOM.get(env.ROOM.idFromName(url.searchParams.get("cell"))).fetch(request);
} };
export class Room extends DurableObject {
  constructor(state, env) { super(state, env); this.sql = state.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS kept (value TEXT, pad BLOB)"); }
  async fetch(request) {
    const p = new URL(request.url).searchParams;
    if (p.has("put")) { this.sql.exec("INSERT INTO kept VALUES (?, randomblob(200))", p.get("put")); return new Response("ok"); }
    return Response.json(this.sql.exec("SELECT value FROM kept ORDER BY rowid").toArray().map((r) => r.value));
  }
}'''
CONFIG = json.dumps({"name":"pods","main":"index.js","no_bundle":True,"compatibility_date":"2026-01-01",
  "durable_objects":{"bindings":[{"name":"ROOM","class_name":"Room"}]},
  "migrations":[{"tag":"v1","new_sqlite_classes":["Room"]}]})

# ---- the way to S3: one write of a key at a time, a latency, and a switch
class S3(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    backend = None; refuse_rows = False; latency = 0.02; locks = collections.defaultdict(threading.Lock); refused = 0; held = 0
    victim = None; hold = 0; hold_for = 3.5; until_next = False; holding = threading.Event(); next_put = threading.Event(); slow_reads_until = 0
    local = threading.local()
    def log_message(self, *a): pass
    def body(self):
        if self.headers.get("transfer-encoding", "").lower() == "chunked":
            out = b""
            while True:
                n = int(self.rfile.readline().split(b";")[0], 16); part = self.rfile.read(n)
                if len(part) < n or not self.rfile.readline(): raise ConnectionResetError("the body was cut")
                out += part
                if n == 0: return out
        size = int(self.headers.get("content-length") or 0); out = self.rfile.read(size)
        # A node that is killed in the middle of an upload: S3 stores nothing of it.
        if len(out) < size: raise ConnectionResetError("the body was cut")
        return out
    def go(self):
        body = self.body(); path = urllib.parse.unquote(self.path)
        time.sleep(S3.latency if not SLOW else 3 if random.random() < 0.02 else 0.4)
        if "/nodes/" in path and "list-type" not in path and self.client_address[0] == S3.victim:
            if self.command == "PUT" and S3.hold > 0:
                S3.hold -= 1; S3.held += 1; S3.next_put.clear(); S3.holding.set(); S3.next_put.wait(S3.hold_for if not S3.until_next else 9)
            elif self.command == "PUT" and not S3.next_put.is_set(): S3.next_put.set(); time.sleep(0.2)
            elif self.command == "GET" and time.time() < S3.slow_reads_until: S3.held += 1; time.sleep(3)
        if SLOW_LEASES and "/nodes/" in path and "list-type" not in path and random.random() < 1 / 6:
            S3.held += 1
            time.sleep(random.uniform(2.6, 4))
        if S3.refuse_rows and self.command in ("PUT", "POST") and ".ltx" in path:
            S3.refused += 1
            return self.answer(503, [("content-type", "application/xml")], b"<Error><Code>SlowDown</Code><Message>refused by the test</Message></Error>")
        lock = S3.locks[self.path.split("?")[0]] if self.command in ("PUT", "POST", "DELETE") else None
        if lock: lock.acquire()
        try:
            for turn in range(2):
                c = getattr(S3.local, "c", None)
                fresh = c is None
                if fresh: c = S3.local.c = http.client.HTTPConnection(*S3.backend, timeout=60)
                try:
                    c.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
                    for k, v in self.headers.items():
                        if k.lower() not in ("connection", "transfer-encoding", "content-length", "expect"): c.putheader(k, v)
                    if body or self.command in ("PUT", "POST"): c.putheader("content-length", str(len(body)))
                    c.endheaders(body or None)
                    r = c.getresponse(); data = r.read(); break
                except OSError:
                    c.close(); S3.local.c = None
                    if fresh or turn: raise
        finally:
            if lock: lock.release()
        self.answer(r.status, [(k, v) for k, v in r.getheaders() if k.lower() not in ("connection", "transfer-encoding", "content-length", "date", "server")], data,
                    r.getheader("content-length"))
    def answer(self, status, headers, data, length=None):
        self.send_response(status)
        for k, v in headers: self.send_header(k, v)
        if status not in (204, 304): self.send_header("content-length", length if self.command == "HEAD" and length else str(len(data)))
        self.end_headers()
        if self.command != "HEAD": self.wfile.write(data)
    do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = go
class Server(http.server.ThreadingHTTPServer):
    daemon_threads = True; request_queue_size = 256
    def handle_error(self, *a): pass

# ---- pods
def get(ip, path, timeout=15, port=8080):
    c = http.client.HTTPConnection(ip, port, timeout=timeout)
    try:
        c.request("GET", path); r = c.getresponse(); return r.status, r.read().decode(errors="replace")
    finally: c.close()

class Pod:
    count = 0
    def __init__(self, version, extra=()):
        Pod.count += 1
        self.version = version; self.name = f"{P}-n{Pod.count}"; self.ip = f"{NET}.{20+Pod.count}"
        self.ready = False; self.misses = 0; self.leaving = None; self.gone = False; self.crashes = 0; self.became = None; self.started = time.time()
        docker("run", "-d", "--name", self.name, "--network", P, "--ip", self.ip, "--memory", "256m", "--memory-swap", "256m",
               "--cpus", "0.25", *extra, *ENV, f"{IMAGES}:{version}",
               "--no-control-plane", "--bucket", "s3://pods", "--endpoint", ENDPOINT, "--listen", "0.0.0.0:8080",
               "--internal-listen", "0.0.0.0:8081", "--advertise", f"{self.ip}:8081")
        say("start", self.name, version, self.ip)
        pods.append(self)
        threading.Thread(target=self.probe, daemon=True).start()
    def probe(self):   # every 2 s, 1 s to answer, three misses
        while not self.gone:
            at = time.time()
            try: ok = get(self.ip, "/.well-known/celld/health", 1)[0] == 200
            except OSError: ok = False
            except http.client.HTTPException: ok = False
            if ok:
                self.misses = 0
                if not self.ready: self.ready = True; self.became = time.time(); say("ready", self.name, f"{self.became-self.started:.1f}s after its start")
            else:
                self.misses += 1
                if self.ready and self.misses >= 3: self.ready = False; say("NOT ready", self.name, "(it stops)" if self.leaving else "")
                # A container that ended by itself comes back on its disk.
                if RESTARTS and self.leaving is None and not self.gone and docker("inspect", "-f", "{{.State.Running}}", self.name, check=False) == "false":
                    self.crashes += 1
                    say("CRASHED", self.name, self.version, docker("inspect", "-f", "code={{.State.ExitCode}}", self.name, check=False)); self.ready = False
                    if self.leaving is None: self.restart()
            time.sleep(max(0, 2 - (time.time() - at)))
    def serves(self):  # an endpoint of the service; a removal is seen half a second later
        return self.ready and not self.gone and (self.leaving is None or time.time() - self.leaving < 0.5)
    def wait_ready(self, limit=180):
        end = time.time() + limit
        while not (self.ready and self.leaving is None):
            if time.time() > end: say("NEVER READY", self.name); return False
            time.sleep(0.1)
        return True
    def log(self): return docker("logs", self.name, check=False) + subprocess.run(["docker", "logs", self.name], capture_output=True, text=True).stderr
    def fences(self):  # why the processes of this pod ended themselves
        with open(f"{OUT}/{self.name}.{self.version}.log") as log:
            return [line.split("SELF-FENCE: ")[1].split(" — ")[0] for line in log if "SELF-FENCE: " in line]
    def save(self):
        with open(f"{OUT}/{self.name}.{self.version}.log", "w") as f: f.write(self.log())
    def stop(self):    # a pod delete: SIGTERM, 45 s, SIGKILL, and the disk goes
        self.leaving = time.time()
        docker("stop", "-t", "45", self.name)
        took = time.time() - self.leaving
        code = docker("inspect", "-f", "{{.State.ExitCode}}", self.name)
        self.remove()
        log = open(f"{OUT}/{self.name}.{self.version}.log").read()
        notes = [n for n in ("shutdown_leaves_the_last_copy", "shutdown_handoff_stalled", "shutdown_handoff_not_started", "SELF-FENCE", "stop_waits_for_last_copies", "stopped_while_starting") if n in log]
        say("stopped", self.name, self.version, f"{took:.2f}s code={code}", *notes)
        return dict(pod=self.name, version=self.version, took=round(took, 2), code=code, notes=notes)
    def remove(self):
        self.gone = True; self.ready = False
        self.save(); docker("rm", "-f", "-v", self.name)
    def restart(self): # the container comes back on its own disk
        self.ready = False; self.misses = 0; self.started = time.time()
        docker("start", self.name); say("container back", self.name)
pods = []
RESTARTS = SCENARIO == "rolling"

# ---- clients of the service
class Load:
    def __init__(self, writers=8, cells=40, pause=0.15):
        self.acked, self.unknown, self.refused, self.answers = {}, {}, collections.Counter(), collections.Counter()
        self.retried = set(); self.oks = []; self.dark = []; self.on = True; self.lock = threading.Lock(); self.cells = cells; self.pause = pause
        self.threads = [threading.Thread(target=self.write, args=(i,), daemon=True) for i in range(writers)]
        self.threads.append(threading.Thread(target=self.watch, daemon=True))
        for t in self.threads: t.start()
    def watch(self):
        since = None
        while self.on:
            any_ready = any(p.serves() for p in pods)
            if not any_ready and since is None: since = time.time()
            if any_ready and since is not None: self.dark.append((round(since-T0, 1), round(time.time()-since, 1))); since = None
            time.sleep(0.05)
        if since: self.dark.append((round(since-T0, 1), round(time.time()-since, 1)))
    def write(self, me):
        n = 0
        while self.on:
            n += 1; id = f"{RUN}-{me}-{n}"; cell = f"c{random.randrange(self.cells)}"
            while True:
                serving = [p for p in pods if p.serves()]
                if not serving:
                    if not self.on: break
                    time.sleep(0.05); continue
                pod = random.choice(serving)
                try: status, body = get(pod.ip, f"/?cell={cell}&put={id}")
                except (OSError, http.client.HTTPException) as e:
                    kind = "refused connection" if isinstance(e, ConnectionRefusedError) else type(e).__name__
                    with self.lock:
                        self.answers[kind] += 1
                        if kind != "refused connection": self.unknown[id] = (cell, pod.name, kind)
                    if kind == "refused connection" and self.on: time.sleep(0.1); continue
                    break
                with self.lock:
                    self.answers[status] += 1
                    if status == 200: self.acked[id] = (cell, pod.name, round(time.time()-T0, 2)); self.oks.append(time.time())
                    elif status != 503: self.unknown[id] = (cell, pod.name, f"{status} {body[:120]}")
                if status == 503 and self.on:   # nothing ran, so the client sends it again
                    self.retried.add(id); time.sleep(0.1); continue
                break
            time.sleep(self.pause)
    def stop(self):
        self.on = False
        for t in self.threads: t.join(20)
    def gap(self):
        o = sorted(self.oks); return round(max((b-a for a, b in zip(o, o[1:])), default=0), 2)
    def result(self, pod):
        rows = read_cells(pod, [f"c{i}" for i in range(self.cells)])
        lost, doubled = [], []
        for id, (cell, via, at) in self.acked.items():
            n = rows[cell].count(id) if rows[cell] is not None else -1
            if n <= 0: lost.append((id, cell, via, at, "unreadable" if n < 0 else "absent"))
            if n > 1: doubled.append((id, cell, via, n, id in self.retried))
        both = [(i, c[0], c[1]) for i, c in self.unknown.items() if rows[c[0]] and rows[c[0]].count(i) > 1]
        return dict(acked=len(self.acked), lost=len(lost), doubled=len(doubled), unknown=len(self.unknown), unknown_kinds=dict(collections.Counter(str(u[2])[:70] for u in self.unknown.values())),
                    sent_again_after_503=len(self.retried), answers={str(k): v for k, v in self.answers.items()}, no_ready_node=self.dark, longest_time_without_a_success=self.gap(),
                    lost_rows=lost[:20], doubled_rows=doubled[:20], unknown_doubled=both[:10])
def read_cells(pod, cells):
    rows = {}
    for cell in cells:
        end = time.time() + 90; rows[cell] = None
        while time.time() < end:
            try:
                status, body = get(pod.ip, f"/?cell={cell}")
                if status == 200: rows[cell] = json.loads(body); break
            except (OSError, http.client.HTTPException): pass
            time.sleep(0.3)
        if rows[cell] is None: say("UNREADABLE", cell)
    return rows

def first_version():
    return ARGS[1].split(",")[0] if SCENARIO == "rolling" else ARGS[0]
def report(name, **k):
    k = dict(run=RUN, result=name, slow_s3=SLOW, **k)
    say("RESULT", json.dumps(k))
    with open(f"{OUT}/results.jsonl", "a") as f: f.write(json.dumps(k) + "\n")
    if k.get("lost"): say("!!! LOST", k["lost"])

# ---- scenarios
def objects(pattern):
    return docker("exec", f"{P}-s3", "sh", "-c", f"find /data -name '{pattern}' | wc -l")
def rows24():
    """24 rows that only the follower has; the follower stops during its start."""
    version, leader = ARGS[0], ARGS[1]            # leader: replaced | back
    delay = float(ARGS[2]) if len(ARGS) > 2 else 2.5
    a = Pod(version); b = Pod(version); a.wait_ready(); b.wait_ready()
    end = time.time() + 60
    while "fleet acks enabled" not in a.log() or "fleet acks enabled" not in b.log():
        if time.time() > end: raise RuntimeError("no fleet")
        time.sleep(0.5)
    time.sleep(1); S3.refuse_rows = True
    acked = []
    for i in range(24):
        status, body = get(a.ip, f"/?cell=r{i}&put=row{i}")
        if status == 200: acked.append(i)
        else: say("write", i, status, body[:100])
    say("acked", len(acked), "refused uploads", S3.refused)
    docker("kill", a.name); a.ready = False
    if leader == "replaced": a.remove()
    b.ready = False; docker("restart", "-t", "0", b.name); say("follower restarted")
    S3.refuse_rows = False
    time.sleep(delay); starting = "celld listening on" not in b.log().split("celld listening on", 1)[-1]
    stop = {}
    t = threading.Thread(target=lambda: stop.update(b.stop())); t.start(); time.sleep(1)
    begun = time.time()
    c = Pod(version) if leader == "replaced" else a
    if leader == "back": a.restart()
    c.wait_ready(); ready = time.time() - begun; t.join()
    rows = read_cells(c, [f"r{i}" for i in acked])
    lost = [i for i in acked if rows[f"r{i}"] is None or f"row{i}" not in rows[f"r{i}"]]
    doubled = [i for i in acked if (rows[f"r{i}"] or []).count(f"row{i}") > 1]
    report("rows24", version=version, leader=leader, signal_before_it_served=starting, acked=len(acked), lost=len(lost), doubled=len(doubled),
           stop=stop, successor_ready_after=round(ready, 1), loss_records=objects("*.loss.json"))
def rollout(load, pair, version):
    stops = []
    for i in range(len(pair)):
        old = pair[i]; stop = {}
        t = threading.Thread(target=lambda: stop.update(old.stop())); t.start()
        pair[i] = Pod(version)             # the controller replaces it at once
        pair[i].wait_ready(); t.join(); stops.append(stop)
    return stops
def rolling():
    """Versions in turn, the whole round several times."""
    rounds, versions = int(ARGS[0]), ARGS[1].split(",")
    pair = [Pod(versions[0]), Pod(versions[0])]
    for p in pair: p.wait_ready()
    load = Load(); time.sleep(5); stops = collections.defaultdict(list); now = versions[0]
    for r in range(rounds):
        for version in versions[1:]:
            say("ROLLOUT", r + 1, now, "->", version); began = len(load.dark)
            s = rollout(load, pair, version)
            stops[f"{now}->{version}"] += [x["took"] for x in s]; say("rollout done", [(x["took"], x["code"], x["notes"]) for x in s], "dark", load.dark[began:])
            now = version; time.sleep(3)
    load.stop()
    for p in pair: p.save()
    report("rolling", versions=versions, rounds=rounds, crashes=sum(p.crashes for p in pods),
           replaced=sum(len(s) for s in stops.values()), slow_leases=SLOW_LEASES, held_lease_requests=S3.held,
           fences=dict(collections.Counter(f"{p.version}: {why}" for p in pods for why in p.fences())), stops=stops, **load.result(pair[0]), loss_records=objects("*.loss.json"))
def oom():
    """One of the pair is killed by its memory limit and comes back; then the other one is replaced."""
    version, when = ARGS[0], ARGS[1]              # when: ready | at-once
    a, b = Pod(version), Pod(version); a.wait_ready(); b.wait_ready()
    load = Load(); time.sleep(8)
    for turn in range(int(ARGS[2]) if len(ARGS) > 2 else 3):
        # A process of the same cgroup takes the memory and may not be chosen.
        docker("exec", "--privileged", "-d", a.name, "sh", "-c", "echo -1000 > /proc/self/oom_score_adj; exec tail /dev/zero")
        end = time.time() + 60
        while docker("inspect", "-f", "{{.State.Running}}", a.name) == "true" and time.time() < end: time.sleep(0.05)
        died = time.time()
        say("oom", a.name, docker("inspect", "-f", "OOMKilled={{.State.OOMKilled}} code={{.State.ExitCode}}", a.name))
        a.ready = False; time.sleep(1); a.restart()
        if when == "ready": a.wait_ready(); say("back and ready", f"{time.time()-died:.1f}s after its death")
        stop = {}; t = threading.Thread(target=lambda: stop.update(b.stop())); t.start()
        c = Pod(version); t.join(); c.wait_ready(); a.wait_ready()
        a, b = c, a; time.sleep(5)
    load.stop()
    report("oom", version=version, second_pod_goes=when, **load.result(a), loss_records=objects("*.loss.json"))
def files():
    """Idle clients take every descriptor of one of the pair."""
    version, limit, hold = ARGS[0], int(ARGS[1]), float(ARGS[2])
    a = Pod(version, ("--ulimit", f"nofile={limit}:{limit}")); b = Pod(version); a.wait_ready(); b.wait_ready(); time.sleep(5)
    kept = http.client.HTTPConnection(a.ip, 8080, timeout=5)
    def ask(path):
        try: kept.request("GET", path); r = kept.getresponse(); return r.status, r.read().decode()[:80]
        except (OSError, http.client.HTTPException) as e: kept.close(); return type(e).__name__, ""
    ask("/?cell=open&put=0"); idle = []; full = 0
    began = time.time(); stats = collections.Counter(); acked = ["0"]; peer = collections.Counter(); peer_acked = []; died = None; n = 0; stop_flood = began + hold
    def flood():
        while time.time() < stop_flood:
            s = socket.socket(); s.settimeout(0.3)
            try: s.connect((a.ip, 8080)); idle.append(s)
            except OSError: s.close(); time.sleep(0.2)
            if len(idle) > limit * 2: time.sleep(0.2)
    threading.Thread(target=flood, daemon=True).start(); time.sleep(3)
    while time.time() < stop_flood:
        n += 1; status, _ = ask(f"/?cell=open&put={n}"); stats[str(status)] += 1
        if status == 200: acked.append(str(n))
        try: st = get(b.ip, f"/?cell=peer&put={n}", 15)[0]
        except (OSError, http.client.HTTPException) as e: st = type(e).__name__
        peer[str(st)] += 1
        if st == 200: peer_acked.append(str(n))
        if died is None and docker("inspect", "-f", "{{.State.Running}}", a.name) != "true":
            died = round(time.time() - began, 1); say("DIED", a.name, died, "s", docker("inspect", "-f", "code={{.State.ExitCode}}", a.name)); break
        time.sleep(0.5)
    fds = docker("exec", a.name, "sh", "-c", "ls /proc/1/fd | wc -l", check=False)
    held = len(idle)
    for s in idle: s.close()
    freed = time.time(); healthy = None
    if died is None:
        while time.time() - freed < 40:
            try:
                if get(a.ip, "/.well-known/celld/health", 1)[0] == 200: healthy = round(time.time() - freed, 2); break
            except (OSError, http.client.HTTPException): time.sleep(0.05)
    restarts = docker("inspect", "-f", "{{.State.StartedAt}}", a.name)
    log = a.log(); stop = a.stop() if died is None else a.remove()
    r = read_cells(b, ["open", "peer"])
    report("files", version=version, limit=limit, held=held, fds_of_the_node=fds, died_after=died, writes_to_the_full_node=dict(stats), writes_to_its_neighbour=dict(peer), healthy_after_release=healthy,
           lost=sum(x not in (r["open"] or []) for x in acked) + sum(x not in (r["peer"] or []) for x in peer_acked), doubled=sum((r["open"] or []).count(x) > 1 for x in acked), acked=len(acked) + len(peer_acked),
           stop=stop, log_lines={k: log.count(k) for k in ("accept_failed", "SELF-FENCE", "Too many open files")})

def lease():
    """The store applies one renewal of a pod after its client gave up."""
    version, case = ARGS[0], ARGS[1]
    outcomes = collections.Counter(); stops = []; lost = 0
    S3.until_next = case == "stopping"
    for turn in range(int(ARGS[2]) if len(ARGS) > 2 else 5):
        a, b = Pod(version), Pod(version); a.wait_ready(); b.wait_ready()
        end = time.time() + 60
        while "fleet acks enabled" not in a.log() and time.time() < end: time.sleep(0.3)
        wrote = get(a.ip, f"/?cell=t{turn}&put=row")[0] == 200
        time.sleep(1); S3.holding.clear(); S3.victim, S3.hold = a.ip, 1
        # The first renewal of a stop says that the pod leaves. The pod closes its log
        # while that one is on its way, and the store applies it just before the
        # write that says so.
        if case == "stopping": stops.append(a.stop()["took"])
        else: S3.holding.wait(10)
        if case == "unread": S3.slow_reads_until = time.time() + 9
        if case != "stopping":
            time.sleep(12)
            alive = docker("inspect", "-f", "{{.State.Running}}", a.name) == "true"
            a.stop() if alive else a.remove()
        why = a.fences(); outcomes[why[0] if why else "went on"] += 1; say("turn", turn, why or "went on")
        S3.hold = 0; S3.slow_reads_until = 0
        rows = read_cells(b, [f"t{turn}"])[f"t{turn}"] or []
        lost += wrote and "row" not in rows
        b.stop()
    report("lease", version=version, case=case, outcomes=dict(outcomes), held=S3.held, stops=stops, lost=lost)

# ---- a network, S3 and the deployment
resource.setrlimit(resource.RLIMIT_NOFILE, (65536, 65536))
NET = f"10.{90 + sum(RUN.encode()) % 100}.{sum(b * (i + 7) for i, b in enumerate(RUN.encode())) % 250}"
def cleanup():
    for n in docker("ps", "-a", "--format", "{{.Names}}").split():
        if n.startswith(P + "-"): docker("rm", "-f", "-v", n, check=False)
    docker("network", "rm", P, check=False)
cleanup()
try:
    docker("network", "create", "--subnet", f"{NET}.0/24", "--gateway", f"{NET}.1", P)
    docker("run", "-d", "--name", f"{P}-s3", "--network", P, "--ip", f"{NET}.10", "-e", "ROOT_ACCESS_KEY=pods", "-e", "ROOT_SECRET_KEY=podspods", "--entrypoint", "sh",
           "versity/versitygw:latest", "-c", "mkdir -p /data/pods && exec versitygw --port :9000 posix /data")
    S3.backend = (f"{NET}.10", 9000)
    server = Server((f"{NET}.1", 9000), S3); threading.Thread(target=server.serve_forever, daemon=True).start()
    ENDPOINT = f"http://{NET}.1:9000"
    AWS = ["-e", "AWS_ACCESS_KEY_ID=pods", "-e", "AWS_SECRET_ACCESS_KEY=podspods", "-e", "AWS_REGION=us-east-1"]
    ENV = AWS + sum([["-e", e] for e in ("CELLD_WATCH=/data", "RUST_LOG=info", "CELLD_REBALANCE_INTERVAL_MS=0", "CELLD_LOG_EVICT_BACKSTOP_MS=10000", "CELLD_LOG_HEDGE_MS=0",
        "CELLD_LTX_PAGED_MIN_MB=16", "CELLD_LTX_COMPACTION_MIN_TXIDS=16", "CELLD_HANDLER_BUDGET_S=900", "CELLD_SHUTDOWN_TOTAL_MS=40000")], [])
    time.sleep(1)
    script = f"mkdir /w; cd /w; cat > wrangler.json <<'X'\n{CONFIG}\nX\ncat > index.js <<'X'\n{WORKER}\nX\nexec celld deploy /w --bucket s3://pods --endpoint {ENDPOINT}"
    for turn in range(5):
        r = subprocess.run(["docker", "run", "--rm", "--name", f"{P}-deploy", "--network", P, *AWS, "--entrypoint", "sh", f"{IMAGES}:{first_version()}", "-c", script], capture_output=True, text=True)
        if r.returncode == 0: break
        say("deploy", r.stdout[-300:], r.stderr[-600:]); time.sleep(2)
    else: raise RuntimeError("no deployment")
    {"rows24": rows24, "rolling": rolling, "oom": oom, "files": files, "lease": lease}[SCENARIO]()
finally:
    for p in pods:
        if not p.gone:
            try: p.remove()
            except Exception as e: say("cleanup", e)
    cleanup()
