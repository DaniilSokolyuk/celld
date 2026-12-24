#!/usr/bin/env python3
# Copyright 2026 Zed Industries, Inc. Apache-2.0 license.
"""How fast databases of a usual size are in small pods, as a user feels it.

One cell of the table is a database (kind, size, history in S3), an S3 (latency), a pod
(CPU, memory) and settings. A run starts a new pod on that history, sends each kind of
request once, then a mix of them for a minute, and in the long cells goes on: warm, beside
an import, after a sleep, after a new version of the application. The health check and another
object are asked all the time. At the end the pod is killed, and a new one has to have
each acknowledged row.

Run it on the Linux machine of the docker daemon: it reads the cgroups of the containers and
is their S3. It needs Docker, Python and celld binaries, and nothing else:

    scripts/speed.py --bin old=/path/celld --bin new=/path/celld             the whole table
    scripts/speed.py --bin old=... --bin new=... --quick                     ten minutes for each binary
    scripts/speed.py --bin new=... --cells 'fts-88-134-*' --repeat 5         some cells, also with --quick
    scripts/speed.py --list | --report [--md]                                the cells | the table once more

The first binary makes the databases, once, and all of them read the same ones: a new version meets
what an old one has written. They and the results are in $SPEED_DIR (~/celld-speed).
Containers are called $SPEED_PREFIX-* (celld-speed). $SPEED_LOG is their RUST_LOG (info).

Requests are sent at a fixed rate. A request that could not be sent because the one before it
hung counts with the time it had to wait, so a silence is in the percentiles.

Red: health silent for more than 1 s; a first answer after more than 5 s for a database up to
200 MB; a warm p99 of a read by key above 50 ms; a kill; a lost row. `~` marks a run in which
this script itself was held up for more than 100 ms: the machine was busy, so read it with care."""
import argparse, atexit, collections, fnmatch, glob, hashlib, http.client, http.server, json, os, random, re
import shutil, signal, socket, statistics, subprocess, sys, threading, time, urllib.parse, uuid
from email.utils import formatdate
from xml.sax.saxutils import escape

DIR = os.path.expanduser(os.environ.get("SPEED_DIR", "~/celld-speed"))
P = os.environ.get("SPEED_PREFIX", "celld-speed")
IMAGE = os.environ.get("SPEED_IMAGE", "debian:bookworm-slim")
PORT = int(os.environ.get("SPEED_PORT", "19711"))
MB = 1 << 20

# ---- the cells
PODS = {"s": (0.25, 256), "m": (0.25, 512), "l": (1, 1024), "x": (4, 4096), "w": (4, 512)}
OWNER = dict(CELLD_LTX_PAGED_MIN_MB=16, CELLD_IDLE_EVICT_S=10, CELLD_LOCAL_CACHE_MAX_BYTES=268435456,
             CELLD_HANDLER_BUDGET_S=900, CELLD_V8_HEAP_LIMIT_MB=128, CELLD_DURABILITY="bucket")
AUTO = {k: v for k, v in OWNER.items() if k != "CELLD_LTX_PAGED_MIN_MB"}   # each version pages from the size it thinks right
SETTINGS = {"default": {}, "owner": OWNER, "auto": AUTO, "pair": {**OWNER, "CELLD_DURABILITY": "fleet"}}
Cell = collections.namedtuple("Cell", "name kind mb history ms pod settings first long quick")
def cells():
    out = []
    def c(kind, mb, history, ms, pod="s", settings="owner", first="key", long=False, quick=False):
        name = f"{kind}-{mb}-{history}-{ms}ms-{pod}-{settings}" + ("" if first == "key" else f"-{first}1st")
        out.append(Cell(name, kind, mb, history, ms, pod, settings, first, long, quick))
    # The database that made pods hang: 88 MB of text, written by one import.
    c("fts", 88, "134", 20, long=True, quick=True); c("fts", 88, "134", 50, long=True)
    c("fts", 88, "134", 20, first="count"); c("fts", 88, "134", 50, first="count", quick=True)
    c("fts", 88, "134", 20, settings="default"); c("fts", 88, "134", 50, settings="default", quick=True)
    c("fts", 88, "134", 0)
    c("fts", 88, "134", 50, pod="m"); c("fts", 88, "134", 20, pod="l"); c("fts", 88, "134", 50, pod="l")
    c("fts", 88, "500", 20); c("fts", 88, "500", 50, first="count"); c("fts", 88, "image", 20); c("fts", 88, "image", 50, first="count")
    c("fts", 88, "epochs", 20); c("fts", 88, "epochs", 50, first="count")
    c("fts", 88, "134", 50, settings="auto"); c("fts", 88, "134", 50, settings="auto", first="count"); c("fts", 88, "134", 20, settings="pair", long=True)
    # The same text in other sizes.
    c("fts", 1, "image", 50); c("fts", 10, "134", 50); c("fts", 50, "134", 50, quick=True); c("fts", 200, "134", 50, quick=True)
    c("fts", 500, "500", 50, pod="m")
    # Rows of 1 KB.
    c("rows", 1, "image", 20, quick=True); c("rows", 10, "134", 20); c("rows", 50, "epochs", 20)
    c("rows", 88, "134", 20, long=True); c("rows", 88, "134", 20, pod="l", long=True); c("rows", 88, "134", 20, pod="x", long=True); c("rows", 88, "134", 50, first="count"); c("rows", 200, "image", 20, settings="default")
    c("rows", 200, "500", 50, quick=True); c("rows", 500, "image", 50, settings="default"); c("rows", 2000, "image", 20, first="parts")
    # Documents of 100 KB to 1 MB.
    c("blob", 10, "image", 20); c("blob", 88, "134", 20, long=True, quick=True); c("blob", 88, "134", 20, pod="w", long=True); c("blob", 200, "134", 50); c("blob", 500, "image", 20, pod="m")
    # A log.
    c("log", 10, "134", 20); c("log", 88, "500", 50, long=True); c("log", 200, "epochs", 20); c("log", 2000, "image", 50, pod="l")
    return out
OPS = {"fts": ["key", "range", "rare", "frequent", "count", "write", "import"]}
def ops(kind): return OPS.get(kind) or ["key", "range", "count", "write", "import"]
# requests in a second of the mix, and of each kind alone when the database is warm
MIX = dict(key=10, range=2, rare=1, frequent=0.5, count=0.1, write=2, **{"import": 0.2})
WARM = dict(key=20, range=10, rare=4, frequent=2, count=0.5, write=10, **{"import": 1})

T0 = time.time(); LOG = None
def say(*a):
    line = f"{time.time()-T0:8.1f} " + " ".join(str(x) for x in a); print(line, flush=True)
    if LOG: LOG.write(line + "\n")

# ---- the application
SYLLABLES = ["ka", "lo", "mi", "ran", "tes", "vo", "pel", "dur", "shi", "ne", "gor", "bal", "tin", "mur", "ze", "fal", "wor", "kin", "jas", "op"]
def word(i):
    i += 21; w = ""
    while i > 0: w += SYLLABLES[i % 20]; i //= 20
    return w
def text(size):   # few words are frequent, and many are rare
    out = []; n = 0
    while n < size: out.append(word(int(30000 ** random.random()) - 1)); n += len(out[-1]) + 1
    return " ".join(out)
APP = r'''
import { DurableObject } from "cloudflare:workers";
export default { fetch(request, env) {
  const [, name] = new URL(request.url).pathname.split("/");
  if (!name) return new Response("ok");
  return env.ROOM.get(env.ROOM.idFromName(name)).fetch(request);
} };
const syllables = SYLLABLES;
const word = (i) => { let w = ""; i += 21; while (i > 0) { w += syllables[i % 20]; i = Math.floor(i / 20); } return w; };
const text = (size) => { const all = []; let n = 0; while (n < size) { const w = word(Math.floor(Math.pow(30000, Math.random())) - 1); all.push(w); n += w.length + 1; } return all.join(" "); };
const RANDOM = "abs(random() % 1000000000)";
export class Room extends DurableObject {
  constructor(state, env) { super(state, env); this.sql = state.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, k INTEGER, tag TEXT, body)");
    this.sql.exec("CREATE INDEX IF NOT EXISTS tk ON t (k)"); }
  async fetch(request) {
    const url = new URL(request.url), q = url.searchParams, op = url.pathname.split("/")[2], n = (x) => Number(q.get(x));
    const kind = q.get("kind"), tag = q.get("tag");
    const all = (sql, ...a) => this.sql.exec(sql, ...a).toArray();
    const document = (title, body) => {
      const [{ id }] = all(`INSERT INTO t (k, tag, body) VALUES (${RANDOM}, ?, ?) RETURNING id`, title, body);
      this.sql.exec("INSERT INTO f (rowid, tag, body) VALUES (?, ?, ?)", id, title, body); };
    const rows = (count, tag) => { const [k, body] = { rows: [RANDOM, "randomblob(1000)"], small: [RANDOM, "randomblob(1000)"],
        log: ["(SELECT coalesce(max(id), 0) FROM t) + i", "hex(randomblob(100))"] }[kind];
      this.sql.exec(`WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<?1) INSERT INTO t (k, tag, body) SELECT ${k}, ?2, ${body} FROM c`, count, tag); };
    let answer = "ok";
    if (op === "id") answer = this.ctx.id.toString();
    else if (op === "schema") { if (kind === "fts") this.sql.exec("CREATE VIRTUAL TABLE IF NOT EXISTS f USING fts5(tag, body, content='t', content_rowid='id')"); }
    else if (op === "seed") {
      if (kind === "fts") for (let i = 0; i < n("n"); i++) document(text(40), text(3000));
      else if (kind === "blob") for (let i = 0; i < n("n"); i++) this.sql.exec(`INSERT INTO t (k, tag, body) VALUES (${RANDOM}, 'seed', randomblob(?))`, Math.floor(1e5 * Math.pow(10, Math.random())));
      else rows(n("n"), "seed");
    }
    else if (op === "size") answer = JSON.stringify({ bytes: this.sql.databaseSize, top: all("SELECT max(id) m FROM t")[0].m });
    else if (op === "key") { const r = all("SELECT body FROM t WHERE id=?", n("id")); return new Response(r.length ? r[0].body : "none", { status: r.length ? 200 : 404, headers: { "x-app": VERSION } }); }
    else if (op === "range") answer = JSON.stringify(all("SELECT id, k, tag FROM t WHERE k>=? ORDER BY k LIMIT 50", n("k")));
    else if (op === "part") answer = JSON.stringify(all("SELECT count(*) n, max(hex(substr(body, -8))) m FROM t WHERE id>? AND id<=?", n("after"), n("after") + n("n"))[0].n);
    else if (op === "rare" || op === "frequent") answer = JSON.stringify(all("SELECT rowid, bm25(f) r, snippet(f, 1, '[', ']', '...', 16) s FROM f WHERE f MATCH ? ORDER BY r LIMIT 20", word(n("w"))));
    else if (op === "count") answer = JSON.stringify(all(`SELECT count(*) n FROM ${kind === "fts" ? "f" : "t"}`)[0].n);
    else if (op === "write") { if (kind === "fts") document(tag, text(300)); else if (kind === "blob") this.sql.exec(`INSERT INTO t (k, tag, body) VALUES (${RANDOM}, ?, randomblob(1000))`, tag); else rows(1, tag); }
    else if (op === "import") {
      if (kind === "fts") { const all = await request.json(); all.forEach((body) => document(tag, body)); }
      else if (kind === "blob") { const body = await request.arrayBuffer(); let at = 0;
        for (const size of q.get("sizes").split(",").map(Number)) { this.sql.exec(`INSERT INTO t (k, tag, body) VALUES (${RANDOM}, ?, ?)`, tag, body.slice(at, at + size)); at += size; } }
      else rows(1000, tag);
    }
    else if (op === "tags") answer = JSON.stringify(all("SELECT tag, count(*) n FROM t WHERE id>? GROUP BY tag", n("after")).map((r) => [r.tag, r.n]));
    return new Response(answer, { headers: { "x-app": VERSION } });
  }
}'''
CONFIG = {"name": "speed", "main": "index.js", "no_bundle": True, "compatibility_date": "2026-01-01",
          "durable_objects": {"bindings": [{"name": "ROOM", "class_name": "Room"}]}, "migrations": [{"tag": "v1", "new_sqlite_classes": ["Room"]}]}

# ---- S3: a process of its own, with a latency, one line of so many MB in a second, and counters
class Store(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    keys = {}; parts = {}; lock = threading.RLock(); counts = {}; ms = 0.0; rate = 0.0; line = [0.0]; dir = None; reads = None
    def log_message(self, *a): pass
    def pace(self, size):   # the one line of the pod to S3
        if not Store.rate: return
        with Store.lock: Store.line[0] = max(Store.line[0], time.time()) + size / Store.rate; until = Store.line[0]
        if until - time.time() > 0.001: time.sleep(until - time.time())
    def count(self, what, size):
        with Store.lock: c = Store.counts.setdefault(what, [0, 0]); c[0] += 1; c[1] += size
    def out(self, status, body=b"", headers={}):
        self.send_response(status)
        for k, v in headers.items(): self.send_header(k, v)
        if status not in (204, 304): self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD": self.wfile.write(body)
    def error(self, status, code): self.out(status, f"<Error><Code>{code}</Code><Message>{code}</Message></Error>".encode(), {"Content-Type": "application/xml"})
    def body(self):
        if self.headers.get("Transfer-Encoding", "").lower() != "chunked": size = int(self.headers.get("Content-Length") or 0); data = self.rfile.read(size)
        else:
            data = b""; size = 0
            while True:
                n = int(self.rfile.readline().split(b";")[0], 16); data += self.rfile.read(n); size += n; self.rfile.readline()
                if n == 0: break
        if len(data) < size: raise ConnectionResetError("the body was cut")   # a node that was killed: nothing is stored
        return data
    def control(self, what, q):
        if what == "load":     # objects of a history are only read, new ones go to `dir`
            with Store.lock:
                Store.dir = q["dir"]; os.makedirs(Store.dir, exist_ok=True); Store.counts.clear(); Store.line[0] = 0
                Store.keys.clear(); Store.parts.clear(); Store.reads = open(q["reads"], "w", 1) if q.get("reads") else None
                if q.get("history"): Store.keys.update({k: tuple(v) for k, v in json.load(open(q["history"])).items()})
        if what == "save":
            with Store.lock: json.dump(Store.keys, open(q["to"], "w"))
        if what == "slow": Store.ms = float(q["ms"]) / 1000; Store.rate = float(q["mbs"]) * 1e6
        if what == "keys": return self.out(200, "\n".join(f"{v[1]} {k}" for k, v in sorted(Store.keys.items())).encode())
        with Store.lock: self.out(200, json.dumps(Store.counts).encode()); Store.counts.clear()
    def handle_one_request(self):
        try: super().handle_one_request()
        except (ConnectionError, TimeoutError): self.close_connection = True
    def go(self):
        data = self.body(); url = urllib.parse.urlsplit(self.path); bucket, _, key = urllib.parse.unquote(url.path).lstrip("/").partition("/")
        q = {k: v[0] for k, v in urllib.parse.parse_qs(url.query, keep_blank_values=True).items()}
        if bucket == "_": return self.control(key, q)
        came = time.time()
        if Store.ms: time.sleep(Store.ms)
        if data: self.pace(len(data))
        if self.command in ("GET", "HEAD"):
            self.sent = 0; self.listing(bucket, q) if not key else self.read(key)
            if Store.reads: Store.reads.write(f"{came:.3f} {time.time():.3f} {self.command} {self.sent} {self.headers.get('Range') or '-'} {key or 'list ' + q.get('prefix', '')}\n")
            return
        kind = "rows" if "/ltx/" in key else "other"
        if self.command == "DELETE":
            self.count("delete", 0)
            with Store.lock: Store.parts.pop(q["uploadId"], None) if "uploadId" in q else Store.keys.pop(key, None)
            return self.out(204)
        if "uploads" in q:
            id = uuid.uuid4().hex; Store.parts[id] = {}
            return self.out(200, f"<InitiateMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{escape(key)}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>".encode())
        if "delete" in q:
            gone = re.findall(r"<Key>(.*?)</Key>", data.decode()); self.count("delete", 0)
            with Store.lock:
                for k in gone: Store.keys.pop(k.replace("&amp;", "&"), None)
            return self.out(200, ("<DeleteResult>" + "".join(f"<Deleted><Key>{k}</Key></Deleted>" for k in gone) + "</DeleteResult>").encode())
        self.count(f"put {kind}", len(data))
        if "partNumber" in q: Store.parts[q["uploadId"]][int(q["partNumber"])] = data; return self.out(200, b"", {"ETag": f'"{hashlib.md5(data).hexdigest()}"'})
        if "uploadId" in q: parts = Store.parts.pop(q["uploadId"]); data = b"".join(parts[i] for i in sorted(parts))
        if "x-amz-copy-source" in self.headers:
            source = Store.keys.get(urllib.parse.unquote(self.headers["x-amz-copy-source"]).lstrip("/").partition("/")[2])
            if not source: return self.error(404, "NoSuchKey")
            data = open(source[0], "rb").read()
        path = f"{Store.dir}/{uuid.uuid4().hex}"; tag = f'"{hashlib.md5(data).hexdigest()}"'
        with open(path, "wb") as f: f.write(data)
        meta = {k: v for k, v in self.headers.items() if k.lower().startswith("x-amz-meta-") or k.lower() in ("content-type", "cache-control", "content-encoding")}
        with Store.lock:
            now = Store.keys.get(key); match = self.headers.get("If-Match")
            if self.headers.get("If-None-Match") and now or match and now and match.strip('"') != now[2].strip('"'): return self.error(412, "PreconditionFailed")
            if match and not now: return self.error(404, "NoSuchKey")
            Store.keys[key] = (path, len(data), tag, time.time(), meta)
        if "uploadId" in q: return self.out(200, f"<CompleteMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{escape(key)}</Key><ETag>{escape(tag)}</ETag></CompleteMultipartUploadResult>".encode())
        self.out(200, b"", {"ETag": tag})
    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = go
    def read(self, key):
        kind = "get rows" if "/ltx/" in key else "get other"; o = Store.keys.get(key)
        if not o: self.count(kind, 0); return self.error(404, "NoSuchKey")
        path, size, tag, at, meta = o; a, z, status = 0, size - 1, 200
        h = {"ETag": tag, "Last-Modified": formatdate(at, usegmt=True), "Accept-Ranges": "bytes", **meta}
        if (self.headers.get("If-None-Match") or "").strip('"') == tag.strip('"'): self.count(kind, 0); return self.out(304, b"", h)
        if (self.headers.get("If-Match") or tag).strip('"') != tag.strip('"'): self.count(kind, 0); return self.error(412, "PreconditionFailed")
        r = re.match(r"bytes=(\d*)-(\d*)", self.headers.get("Range") or "")
        if r:
            a, z = (max(0, size - int(r[2])), size - 1) if not r[1] else (int(r[1]), min(int(r[2] or size - 1), size - 1)); status = 206
            if a >= size: self.count(kind, 0); return self.error(416, "InvalidRange")
            h["Content-Range"] = f"bytes {a}-{z}/{size}"
        n = z - a + 1; self.count(kind, 0 if self.command == "HEAD" else n); self.send_response(status)
        for k, v in {**h, "Content-Length": str(n)}.items(): self.send_header(k, v)
        self.end_headers()
        if self.command == "HEAD": return
        with open(path, "rb") as f:
            f.seek(a)
            while n > 0: part = f.read(min(n, 1 << 18)); n -= len(part); self.pace(len(part)); self.wfile.write(part); self.sent += len(part)
    def listing(self, bucket, q):
        self.count("list", 0); prefix, delimiter, most = q.get("prefix", ""), q.get("delimiter", ""), int(q.get("max-keys", 1000))
        after = max(q.get("start-after", ""), q.get("continuation-token", "")); items, folders, last, cut = [], [], "", False
        with Store.lock: found = sorted((k, v) for k, v in Store.keys.items() if k.startswith(prefix))
        for k, v in found:
            folder = prefix + k[len(prefix):].split(delimiter)[0] + delimiter if delimiter and delimiter in k[len(prefix):] else None
            if folder and (folder <= after or folders and folders[-1] == folder) or not folder and k <= after: continue
            if len(items) + len(folders) >= most: cut = True; break
            if folder: folders.append(folder); last = folder + "\U0010ffff"
            else: items.append((k, v)); last = k
        s = f"<ListBucketResult><Name>{bucket}</Name><Prefix>{escape(prefix)}</Prefix><KeyCount>{len(items)+len(folders)}</KeyCount><MaxKeys>{most}</MaxKeys><IsTruncated>{str(cut).lower()}</IsTruncated>"
        if cut: s += f"<NextContinuationToken>{escape(last)}</NextContinuationToken>"
        for k, v in items: s += f"<Contents><Key>{escape(k)}</Key><LastModified>{time.strftime('%Y-%m-%dT%H:%M:%S.000Z', time.gmtime(v[3]))}</LastModified><ETag>{escape(v[2])}</ETag><Size>{v[1]}</Size></Contents>"
        self.out(200, (s + "".join(f"<CommonPrefixes><Prefix>{escape(f)}</Prefix></CommonPrefixes>" for f in folders) + "</ListBucketResult>").encode(), {"Content-Type": "application/xml"})
class Server(http.server.ThreadingHTTPServer): daemon_threads = True; request_queue_size = 512
def s3(what, **q):
    c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=600); c.request("GET", f"/_/{what}?" + urllib.parse.urlencode(q)); r = c.getresponse().read(); c.close()
    return r.decode() if what == "keys" else json.loads(r)

# ---- containers
def docker(*a, check=True):
    r = subprocess.run(["docker", *a], capture_output=True, text=True)
    if check and r.returncode: raise RuntimeError(f"docker {a[:3]}: {r.stderr[-600:]}")
    return r.stdout.strip()
def clean():
    left = docker("ps", "-aq", "--filter", f"name=^{P}-(n|deploy)", check=False).split()
    if left: docker("rm", "-f", "-v", *left, check=False)
def call(ip, path, timeout=20, method="GET", body=None, port=8080):
    c = http.client.HTTPConnection(ip, port, timeout=timeout)
    try: c.request(method, path, body); r = c.getresponse(); return r.status, r.read()
    except (OSError, http.client.HTTPException) as e: return 0, repr(e).encode()
    finally: c.close()
AWS = ["-e", "AWS_ACCESS_KEY_ID=id", "-e", "AWS_SECRET_ACCESS_KEY=secret", "-e", "AWS_REGION=us-east-1", "-e", "CELLD_WATCH=/data", "-e", "RUST_LOG=" + os.environ.get("SPEED_LOG", "info")]
class Node:
    count = 0
    def __init__(self, binary, cpu=None, mem=None, env={}):
        Node.count += 1; self.name = f"{P}-n{Node.count}"; self.mem = mem
        limits = (["--cpus", str(cpu)] if cpu else []) + (["--memory", f"{mem}m", "--memory-swap", f"{mem}m"] if mem else [])
        docker("run", "-d", "--name", self.name, "--network", P, *limits, "-v", f"{binary}:/celld:ro", *AWS, *(x for k, v in {**env, "CELLD_NODE": self.name}.items() for x in ("-e", f"{k}={v}")),
               IMAGE, "/celld", "--no-control-plane", "--bucket", "s3://speed", "--endpoint", ENDPOINT, "--listen", "0.0.0.0:8080", "--internal-listen", "0.0.0.0:8081", "--advertise", f"{self.name}:8081")
        self.started = time.time(); i = json.loads(docker("inspect", self.name))[0]
        self.ip = i["NetworkSettings"]["Networks"][P]["IPAddress"]; self.peak = 0; self.kills = 0
        self.cgroup = next((d for d in glob.glob(f"/sys/fs/cgroup/**/*{i['Id']}*", recursive=True) if os.path.exists(d + "/memory.stat")), None)
        threading.Thread(target=self.watch, daemon=True).start()
    def watch(self):
        while self.cgroup:
            try:
                self.peak = max(self.peak, int(re.search(r"^anon (\d+)", open(self.cgroup + "/memory.stat").read(), re.M)[1]))
                self.kills = max(self.kills, int(re.search(r"^oom_kill (\d+)", open(self.cgroup + "/memory.events").read(), re.M)[1]))
            except OSError: return
            time.sleep(0.05)
    def cpu(self):   # seconds of CPU so far
        try: return int(re.search(r"^usage_usec (\d+)", open(self.cgroup + "/cpu.stat").read(), re.M)[1]) / 1e6
        except (OSError, TypeError): return 0
    def alive(self): return docker("inspect", "-f", "{{.State.Running}}", self.name, check=False) == "true"
    def killed(self): return docker("inspect", "-f", "{{.State.OOMKilled}}", self.name, check=False) == "true"
    def log(self): r = subprocess.run(["docker", "logs", self.name], capture_output=True, text=True); return re.sub(r"\x1b\[[0-9;]*m", "", r.stdout + r.stderr)
    def ready(self, limit=120):
        while time.time() - self.started < limit:
            if call(self.ip, "/.well-known/celld/health", 2)[0] == 200: return time.time() - self.started
            time.sleep(0.05)
        raise RuntimeError("never ready: " + self.log()[-1500:])
    def end(self): docker("rm", "-f", "-v", self.name, check=False)
def deploy(binary, version):
    dir = f"{DIR}/app-{version}"; os.makedirs(dir, exist_ok=True)
    open(f"{dir}/index.js", "w").write(APP.replace("= SYLLABLES", "= " + json.dumps(SYLLABLES)).replace("VERSION", json.dumps(version))); json.dump(CONFIG, open(f"{dir}/wrangler.json", "w"))
    docker("run", "--rm", "--name", f"{P}-deploy", "--network", P, "-v", f"{binary}:/celld:ro", "-v", f"{dir}:/app", "-w", "/app", *AWS, IMAGE, "/celld", "deploy", ".", "--bucket", "s3://speed", "--endpoint", ENDPOINT)

# ---- the databases
def ok(answer, what):
    if answer[0] != 200: raise RuntimeError(f"{what}: {answer[0]} {answer[1][:300]!r}")
    return answer[1]
def sleep_now(node, scope, limit=300):   # out of memory, with everything in the bucket
    end = time.time() + limit
    while time.time() < end:
        r = call(node.ip, f"/evict/{scope}", limit, "POST", port=8081)
        if r[0] == 200 and scope not in cells_of(node): return
        time.sleep(0.5)
    raise RuntimeError(f"no sleep: {r}")
def cells_of(node):
    try: return json.loads(call(node.ip, "/state", 10, port=8081)[1])["deployment"]["cells"]
    except (ValueError, KeyError): return {}
def seed(binary, kind, mb, history):
    dir = f"{DIR}/seeds/{kind}-{mb}-{history}"
    if os.path.exists(f"{dir}/meta.json"): return json.load(open(f"{dir}/meta.json"))
    shutil.rmtree(dir, ignore_errors=True); os.makedirs(dir); say("make", kind, mb, history); s3("slow", ms=0, mbs=0); s3("load", dir=f"{dir}/objects"); deploy(binary, "one")
    many = history.isdigit()
    node = Node(binary, env={"CELLD_DURABILITY": "bucket", "CELLD_LTX_DURABILITY_TIMEOUT_SECS": 900, "CELLD_LTX_COMPACTION": 0 if many else 1, "CELLD_HANDLER_BUDGET_S": 900, "CELLD_LTX_PAGED": 0}); node.ready()
    try:
        ok(call(node.ip, "/other/seed?kind=small&n=100", 60), "the other object")
        big = lambda path: ok(call(node.ip, f"/big/{path}{'&' if '?' in path else '?'}kind={kind}", 900), path)
        big("schema"); steps = int(history) if many else max(4, mb // 4); per = {"rows": 1050, "log": 300, "blob": 4e5, "fts": 9000}[kind]; size = json.loads(big("size"))["bytes"]
        for i in range(steps):   # so many transactions, and the size at the last one
            n = max(1, round((mb * 1e6 - size) / (steps - i) / per)); big(f"seed?n={n}"); before = size; size = json.loads(big("size"))["bytes"]
            if size > before: per = 0.5 * per + 0.5 * (size - before) / n
        scope = "Room:" + big("id").decode()
        if history == "image": sleep_now(node, scope)
        if history == "epochs":
            for i in range(6): sleep_now(node, scope); big(f"seed?n={10 if kind in ('fts', 'blob') else 1000}")
        top = json.loads(big("size"))["top"]
        time.sleep(1); docker("kill", node.name)
    finally: node.end()
    objects = [x.split(" ", 1) for x in s3("keys").splitlines() if "/ltx/" in x and scope.split(":")[1] in x]
    meta = dict(bytes=size, top=top, scope=scope, objects=len(objects), stored=sum(int(x[0]) for x in objects)); s3("save", to=f"{dir}/index.json"); json.dump(meta, open(f"{dir}/meta.json", "w")); say("made", meta); return meta

# ---- requests
class User:
    """Sends requests of one kind at a fixed rate and keeps what each one took."""
    def __init__(self, ip, make, rate, record=None, timeout=300):
        self.ip, self.make, self.gap, self.record, self.timeout = ip, make, 1 / rate, record, timeout
        self.took = []; self.errors = collections.Counter(); self.answers = []; self.on = True; self.c = None
        self.thread = threading.Thread(target=self.run, daemon=True); self.thread.start()
    def one(self, planned):
        method, path, body, tag = self.make()
        try:
            if self.c is None: self.c = http.client.HTTPConnection(self.ip, 8080, timeout=self.timeout)
            self.c.request(method, path, body); r = self.c.getresponse(); data = r.read(); good = r.status == 200; app = r.getheader("x-app")
            if not good: self.errors[f"{r.status} {data[:80].decode(errors='replace')}"] += 1
        except (OSError, http.client.HTTPException) as e: good = False; app = None; self.errors[type(e).__name__] += 1; self.c = None
        end = time.time()
        if good: self.answers.append((end, app)); self.took.append((planned, end - planned))
        if tag and self.record is not None: self.record[tag] = good
        return end
    def run(self):
        next = time.time()
        while self.on:
            end = self.one(next); next += self.gap
            while next < end and self.on:   # these waited behind the one that hung
                self.took.append((next, end - next)); next += self.gap
            if not self.errors or end < next: time.sleep(max(0, next - time.time()))
    def cut(self):
        try: self.c.sock.shutdown(socket.SHUT_RDWR)
        except (AttributeError, OSError): pass   # it waits for nothing
    def stop(self): self.on = False; self.thread.join(self.timeout + 5); return self
    def silence(self, a, b):   # the longest time without a good answer
        at = [a] + [t for t, _ in self.answers if a < t < b] + [b]; return max(y - x for x, y in zip(at, at[1:]))
    def worst(self, a, b): return max([d for t, d in self.took if a - d <= t < b] or [0])
def percentiles(took):
    d = sorted(took); at = lambda p: round(d[min(len(d) - 1, int(len(d) * p))] * 1000, 1)
    return dict(n=len(d), p50=at(.5), p95=at(.95), p99=at(.99), max=at(1)) if d else dict(n=0)
class Requests:
    def __init__(self, kind, top):
        self.kind, self.top, self.sent, self.written = kind, top, 0, {}
        self.texts = [json.dumps([text(3000) for _ in range(10)]) for _ in range(20)] if kind == "fts" else None
        self.sizes = [int(1e5 * 10 ** random.random()) for _ in range(10)]; self.bytes = os.urandom(sum(self.sizes)) if kind == "blob" else None
    def make(self, op):
        k = f"kind={self.kind}"
        if op == "key": return "GET", f"/big/key?id={random.randint(1, self.top)}", None, None
        if op == "range": return "GET", f"/big/range?k={random.randrange(self.top if self.kind == 'log' else 10**9)}", None, None
        if op == "rare": return "GET", f"/big/rare?w={random.randint(8000, 10000)}", None, None
        if op == "frequent": return "GET", f"/big/frequent?w={random.randint(20, 40)}", None, None
        if op == "count": return "GET", f"/big/count?{k}", None, None
        self.sent += 1; tag = f"{op}{self.sent}"
        if op == "write": return "GET", f"/big/write?{k}&tag={tag}", None, tag
        if self.kind == "blob": return "POST", f"/big/import?{k}&tag={tag}&sizes={','.join(map(str, self.sizes))}", self.bytes, tag
        return "POST", f"/big/import?{k}&tag={tag}", random.choice(self.texts).encode() if self.texts else b"", tag
class Lateness:   # how long this machine holds up a thread that only sleeps
    def __init__(self): self.rows = []; self.on = True; threading.Thread(target=self.run, daemon=True).start()
    def run(self):
        while self.on: a = time.time(); time.sleep(0.01); self.rows.append((a, time.time() - a - 0.01))

# ---- a run
def run(label, binary, cell, times):
    meta = seed(BINS[0][1], cell.kind, cell.mb, cell.history); index = f"{DIR}/seeds/{cell.kind}-{cell.mb}-{cell.history}/index.json"
    time.sleep(max(0, os.path.getmtime(index) + 20 - time.time()))   # the lease of the node that made it is over
    tmp = f"{DIR}/tmp"; shutil.rmtree(tmp, ignore_errors=True)
    s3("slow", ms=0, mbs=0); s3("load", dir=tmp, history=index, reads=f"{DIR}/logs/{cell.name}.{label}.{times}.reads" if READS else ""); deploy(binary, "one")
    s3("slow", ms=cell.ms, mbs=50); cpu, mem = PODS[cell.pod]; env = SETTINGS[cell.settings]; req = Requests(cell.kind, meta["top"])
    r = dict(cell=cell.name, version=label, at=time.time(), load=os.getloadavg()[0], moments={}); nodes = []; users = []; late = Lateness()
    try:
        nodes = [Node(binary, cpu, mem, env) for _ in range(2 if cell.settings == "pair" else 1)]; n = nodes[0]; r["ready"] = round(max(x.ready() for x in nodes), 2)
        if len(nodes) > 1:
            end = time.time() + 60
            while time.time() < end and not all("fleet acks enabled" in x.log() for x in nodes): time.sleep(0.3)
        start = r["started"] = time.time(); s3("count")
        users = [User(n.ip, lambda: ("GET", "/.well-known/celld/health", None, None), 10), User(n.ip, lambda: ("GET", f"/other/key?id={random.randint(1, 100)}", None, None), 5)]; health, other = users
        def moment(name, a, **more):
            b = time.time(); c = s3("count"); g = lambda k: c.get(k, [0, 0])
            r["moments"][name] = dict(s=round(b - a, 1), health=round(health.silence(a, b), 2), other=round(other.worst(a, b), 2), gets=g("get rows")[0], got_mb=round(g("get rows")[1] / 1e6, 1),
                requests=sum(v[0] for v in c.values()), put_mb=round((g("put rows")[1] + g("put other")[1]) / 1e6, 1), late=round(max([d for t, d in late.rows if a <= t < b] or [0]), 3), **more)
            if not all(x.alive() for x in nodes): raise RuntimeError("the pod is gone")
        def firsts(order):   # one request of each kind, each after the answer to the one before
            out = {}
            for op in order:
                a = time.time(); tries = 0
                if op == "parts":   # all of it, in requests of 10 MB
                    step = max(1, round(1e7 * meta["top"] / meta["bytes"]))
                    for at in range(0, meta["top"], step): ok(call(n.ip, f"/big/part?after={at}&n={step}", 900), "a part")
                    out[op] = round(time.time() - a, 3); continue
                while True:
                    method, path, body, tag = req.make(op); x = call(n.ip, path, 900, method, body)
                    if tag: req.written[tag] = x[0] == 200
                    if x[0] == 200: break
                    tries += 1; r.setdefault("errors", {}); e = f"first {op}: {x[0]} {x[1][:80].decode(errors='replace')}"; r["errors"][e] = r["errors"].get(e, 0) + 1
                    if not n.alive() or time.time() - a > 900: raise RuntimeError(f"no answer to {op}: {x}")
                    time.sleep(0.1)
                out[op] = round(time.time() - a, 3)
            return out
        def alone(rates, seconds):
            us = {op: User(n.ip, (lambda op=op: req.make(op)), rate, req.written) for op, rate in rates.items()}; end = time.time() + seconds; cpu = n.cpu()
            while time.time() < end and n.alive(): time.sleep(min(0.5, max(0, end - time.time())))
            for u in us.values(): u.on = False
            if not n.alive():   # no answer comes from a pod that is gone, and nothing says so to a request that waits for one
                for u in us.values(): u.cut()
            for u in us.values(): u.stop()
            for op, u in us.items():
                for e, k in u.errors.items(): r.setdefault("errors", {}); r["errors"][f"{op}: {e}"] = r["errors"].get(f"{op}: {e}", 0) + k
            p = {op: percentiles([d for _, d in u.took]) for op, u in us.items()}
            if len(us) == 1: p[op]["cpu_ms"] = round(max(0, n.cpu() - cpu) * 1000 / max(1, len(u.took)), 2)   # with what the node does besides
            return p
        order = [cell.first] + [o for o in ops(cell.kind) if o != cell.first]
        f = firsts(order); moment("new", start, first=f); a = time.time()
        minute = max(5, (20 if QUICK else 60) - (a - start)); p = alone({o: MIX[o] for o in ops(cell.kind)}, minute); moment("minute", a, p=p)
        if cell.long and not NEW_ONLY:
            a = time.time()
            filling = lambda: re.search(r'restore_plan.*Room:' + meta["scope"][5:] + ".*paged=true", n.log()) and "paged_hydrated" not in n.log()
            while time.time() - a < 240 and filling(): call(n.ip, req.make("key")[1]); time.sleep(1)
            # Requests beside a fill that goes on are not warm, and must not stand in the columns of the warm ones.
            warm = "beside fill" if filling() else "warm"; moment("fill", a); a = time.time(); p = {}
            for o in ops(cell.kind): p.update(alone({o: WARM[o]}, 15 if o == "key" else 4 if QUICK else 6))
            moment(warm, a, p=p); a = time.time(); p = alone({"key": 10, "import": 2}, 6 if QUICK else 15); moment("beside import", a, p=p)
            a = time.time(); asleep = False
            while time.time() - a < 60 and "CELLD_IDLE_EVICT_S" in env and not asleep: time.sleep(1); asleep = not any(meta["scope"] in cells_of(x) for x in nodes)
            if not asleep:
                for x in nodes:
                    if meta["scope"] in cells_of(x): sleep_now(x, meta["scope"], 60)
            moment("asleep", a); a = time.time(); f = firsts(order); moment("after sleep", a, first=f)
            deploy_at = time.time(); key = User(n.ip, lambda: req.make("key"), 10); s3("slow", ms=0, mbs=0); deploy(binary, "two"); s3("slow", ms=cell.ms, mbs=50); a = time.time()
            for x in nodes: threading.Thread(target=call, args=(x.ip, "/reload", 120, "POST", None, 8081), daemon=True).start()
            while time.time() - a < 90 and not (key.answers and key.answers[-1][1] == "two"): time.sleep(0.1)
            seen = next((t for t, app in key.answers if app == "two"), None); time.sleep(3); key.stop(); b = time.time()
            for e, k in key.errors.items(): r.setdefault("errors", {})[f"deploy: {e}"] = k
            moment("new version", a, adopted=round(seen - a, 2) if seen else None, silence=round(key.silence(a, b), 2))
        r["plan"] = [dict(paged="paged=true" in l, objects=int(re.search(r"objects=(\d+)", l)[1])) for l in n.log().splitlines() if 'restore_plan' in l and meta["scope"][5:] in l][:3]
    except RuntimeError as e: r["failed"] = str(e)[:600]; say("!", label, cell.name, r["failed"])
    finally:
        late.on = False
        for u in users: u.on = False
        for name, u in zip(("health", "other"), users):
            for e, k in u.errors.items(): r.setdefault("errors", {})[f"{name}: {e}"] = k
        r["anon_mb"] = [round(x.peak / MB) for x in nodes]; r["kills"] = sum(max(x.kills, x.killed()) for x in nodes); os.makedirs(f"{DIR}/logs", exist_ok=True)
        for x in nodes: open(f"{DIR}/logs/{cell.name}.{label}.{times}.{x.name}.log", "w").write(x.log())
        if nodes: docker("kill", *(x.name for x in nodes), check=False)
        for x in nodes: x.end()
    # Each acknowledged row, from a new pod.
    s3("slow", ms=0, mbs=0); node = Node(binary, env={"CELLD_DURABILITY": "bucket"})
    try:
        node.ready(); end = time.time() + 120
        while time.time() < end:
            x = call(node.ip, f"/big/tags?after={meta['top']}", 120)
            if x[0] == 200: break
            time.sleep(0.5)
        have = dict(json.loads(ok(x, "rows"))); acked = [t for t, good in req.written.items() if good]; each = lambda t: 1 if t.startswith("write") else 10 if cell.kind in ("fts", "blob") else 1000
        r["acked"] = len(acked); r["lost"] = sum(have.get(t) != each(t) for t in acked)
        n0 = int(ok(call(node.ip, f"/big/count?kind={cell.kind}", 300), "count")); r["lost"] += max(0, meta["top"] + sum(have.values()) - n0)
    except (RuntimeError, ValueError) as e: r["lost"] = None; r["unread"] = str(e)[:300]
    finally: node.end()
    r["red"] = judge(r, cell)
    with open(RESULTS, "a") as f: f.write(json.dumps(r) + "\n")
    say(label, cell.name, f"#{times}", "RED " + "; ".join(r["red"]) if r["red"] else "ok", json.dumps({k: v.get("first") for k, v in r["moments"].items() if "first" in v})); return r
def judge(r, cell):
    red = []; m = r["moments"]; silent = max([x["health"] for x in m.values()] or [0])
    if silent > 1: red.append(f"health silent {silent} s")
    if cell.mb <= 200:
        for name, x in m.items():
            for op, t in x.get("first", {}).items():
                if t > 5: red.append(f"first {op} {name} {t:.1f} s")
    p = m.get("warm", {}).get("p", {}).get("key", {}).get("p99", 0)
    if p > 50: red.append(f"warm p99 {p} ms")
    if r["kills"]: red.append(f"{r['kills']} kills")
    if r.get("lost"): red.append(f"{r['lost']} lost")
    if r.get("lost") is None: red.append("rows not readable")
    if r.get("failed"): red.append("failed")
    return red

# ---- the table
def report(names=None):
    runs = collections.defaultdict(list); order = [c.name for c in cells()]
    for l in open(RESULTS): r = json.loads(l); runs[r["cell"], r["version"]].append(r)
    versions = [v for v, _ in BINS] or sorted({v for _, v in runs})
    def mid(rs, get):   # the median, and the worst when it is far from it
        v = [x for x in (get(r) for r in rs) if x is not None]
        if not v: return "–"
        m = statistics.median(v); f = lambda x: f"{x:.0f}" if x >= 100 or x == int(x) else f"{x:.1f}" if x >= 10 else f"{x:.2f}"
        return f(m) + (f" ({f(max(v))})" if max(v) > 1.5 * m + .05 else "")
    first = lambda name, op: lambda r: r["moments"].get(name, {}).get("first", {}).get(op)
    p = lambda name, op, q: lambda r: r["moments"].get(name, {}).get("p", {}).get(op, {}).get(q)
    top = lambda k, moments=None: lambda r: max([x[k] for n, x in r["moments"].items() if not moments or n in moments] or [0])
    total = lambda k, moments: lambda r: sum(r["moments"].get(n, {}).get(k, 0) for n in moments)
    tail = [("health silent s", top("health")), ("other object worst s", top("other")), ("anon MB", lambda r: max(r["anon_mb"] or [0])), ("kills", lambda r: r["kills"]), ("errors", lambda r: sum(r.get("errors", {}).values())), ("lost", lambda r: r["lost"])]
    def table(title, columns, some):
        rows = [(c, v) for c in order for v in versions if (c, v) in runs and (not names or c in names) and some(runs[c, v])]
        if not rows: return
        print(f"\n### {title}\n\n| cell | version | runs | " + " | ".join(n for n, _ in columns) + " | red |\n|" + "---|" * (len(columns) + 4))
        for c, v in rows:
            rs = runs[c, v]; bad = sum(bool(r["red"]) for r in rs); noisy = "~" if any(x["late"] > .1 for r in rs for x in r["moments"].values()) else ""
            print(f"| {c} | {v} | {len(rs)}{noisy} | " + " | ".join(mid(rs, g) for _, g in columns) + f" | {f'**{bad}/{len(rs)}**' if bad else 'no'} |")
    table("A new pod: seconds to the first answer of each kind, one after the other", [(o, first("new", o)) for o in OPS["fts"]] + [("S3 reads", total("gets", ["new"])), ("MB read", total("got_mb", ["new"]))] + tail, lambda rs: True)
    table("The first minute under a mix: ms", [(f"{o} {q}", p("minute", o, q)) for o, q in [("key", "p50"), ("key", "p95"), ("key", "p99"), ("range", "p99"), ("rare", "p99"), ("frequent", "p99"), ("count", "max"), ("write", "p50"), ("write", "p99"), ("import", "max")]] + [("S3 requests", total("requests", ["minute"])), ("MB read", total("got_mb", ["minute"])), ("MB written", total("put_mb", ["minute"]))], lambda rs: True)
    long = lambda rs: any("warm" in r["moments"] for r in rs)
    table("Warm, each kind alone: ms", [(f"{o} {q}", p("warm", o, q)) for o, q in [("key", "p50"), ("key", "p95"), ("key", "p99"), ("key", "cpu_ms"), ("range", "p99"), ("rare", "p99"), ("frequent", "p50"), ("frequent", "p99"), ("count", "p50"), ("write", "p50"), ("write", "p99"), ("write", "cpu_ms"), ("import", "p50"), ("import", "max")]], long)
    table("Beside an import, after a sleep and a new version", [("key p50 ms beside import", p("beside import", "key", "p50")), ("key p99 ms", p("beside import", "key", "p99")), ("import p50 ms", p("beside import", "import", "p50")), ("other worst s", top("other", ["beside import"]))]
          + [(f"{o} after sleep s", first("after sleep", o)) for o in OPS["fts"]] + [("MB read", total("got_mb", ["after sleep"])), ("MB written", total("put_mb", ["after sleep"])), ("new version seen s", lambda r: r["moments"].get("new version", {}).get("adopted")), ("silence s", lambda r: r["moments"].get("new version", {}).get("silence"))], long)
    if len(versions) > 1: winners(runs, versions, [c for c in order if not names or c in names], first, p, top, total)
    print("\n### Red\n")
    for (c, v), rs in runs.items():
        why = collections.Counter(re.sub(r"[\d.]+ (s|ms)$", r"\1", x) for r in rs for x in r["red"])
        if why and (not names or c in names): print(f"- {c} {v}: " + "; ".join(f"{k} ×{n}" for k, n in why.items()))

def winners(runs, versions, names, first, p, top, total):
    """A version wins a line when its worst run is better than the best run of each other, and by a tenth.
    A run that failed has no numbers to compare: what it did not do would look like a saving."""
    print("\n### Who is faster: the median of each version, the lowest is the best\n\n| cell | what | " + " | ".join(versions) + " | winner |\n|" + "---|" * (len(versions) + 3)); won = collections.Counter()
    lines = [(f"first {o} s", first("new", o)) for o in ["parts"] + OPS["fts"]] + [(f"minute {o} {q} ms", p("minute", o, q)) for o in ("key", "write", "import") for q in ("p50", "p99")]
    lines += [(f"warm {o} {q} ms", p("warm", o, q)) for o in ("key", "range", "write", "import", "frequent") for q in ("p50", "p99", "cpu_ms")] + [(f"{o} after sleep s", first("after sleep", o)) for o in ("key", "count", "write")]
    lines += [("health silent s", top("health")), ("other object worst s", top("other")), ("S3 reads, new pod", total("gets", ["new", "minute"])), ("MB read, new pod", total("got_mb", ["new", "minute"])), ("anon MB", lambda r: max(r["anon_mb"] or [0]))]
    for c in names:
        for what, get in lines:
            v = {x: [y for y in map(get, (r for r in runs.get((c, x), []) if not r.get("failed"))) if y is not None] for x in versions}; have = {x: y for x, y in v.items() if y}
            if len(have) < 2: continue
            best = min(have, key=lambda x: statistics.median(have[x]))
            near = [x for x in have if x == best or max(have[best]) >= 0.9 * min(have[x])]; clear = len(near) == 1; won[best] += clear
            word = f"**{best}**" if clear else "even" if len(near) == len(have) else "even: " + ", ".join(near)
            print(f"| {c} | {what} | " + " | ".join(f"{statistics.median(v[x]):.4g}" if v[x] else "–" for x in versions) + f" | {word} |")
    print("\nClear wins: " + (", ".join(f"{k} {n}" for k, n in won.most_common()) or "none") + ". `even`: the runs of the best overlap with those of the versions named (of all, if none is named), or it is less than a tenth better.")

if __name__ == "__main__":
    if sys.argv[1:2] == ["_s3"]:
        import ctypes; ctypes.CDLL(None).prctl(1, signal.SIGKILL)   # ends with its parent
        Server(("0.0.0.0", PORT), Store).serve_forever()
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--bin", action="append", default=[], metavar="NAME=PATH"); a.add_argument("--cells", default="*", help="patterns with commas between them"); a.add_argument("--repeat", type=int)
    a.add_argument("--quick", action="store_true"); a.add_argument("--new-only", action="store_true", help="also the long cells end after the first minute"); a.add_argument("--make", action="store_true", help="only make the databases"); a.add_argument("--list", action="store_true"); a.add_argument("--report", action="store_true"); a.add_argument("--results"); a.add_argument("--reads", action="store_true", help="write each read of S3 to logs/*.reads: came, answered, method, bytes, range, key")
    a = a.parse_args(); QUICK, NEW_ONLY, READS = a.quick, a.new_only, a.reads; BINS = [(n, os.path.abspath(os.path.expanduser(p))) for n, p in (b.split("=", 1) for b in a.bin)]
    os.makedirs(DIR, exist_ok=True); RESULTS = a.results or f"{DIR}/{'quick' if QUICK else 'results'}.jsonl"
    chosen = [c for c in cells() if any(fnmatch.fnmatch(c.name, p) for p in a.cells.split(",")) and (c.quick or not QUICK or a.cells != "*")]
    if a.list: print("\n".join(c.name + (" long" if c.long else "") + (" quick" if c.quick else "") for c in chosen)); sys.exit()
    if a.report: report({c.name for c in chosen}); sys.exit()
    if not BINS: sys.exit("--bin NAME=PATH")
    LOG = open(f"{DIR}/speed.log", "a", buffering=1); signal.signal(signal.SIGTERM, lambda *_: sys.exit(1)); clean(); docker("network", "create", P, check=False)
    ENDPOINT = f"http://{docker('network', 'inspect', '-f', '{{(index .IPAM.Config 0).Gateway}}', P)}:{PORT}"
    server = subprocess.Popen([sys.executable, os.path.abspath(__file__), "_s3"]); atexit.register(lambda: (server.kill(), clean(), docker("network", "rm", P, check=False)))
    for _ in range(100):
        try: s3("count"); break
        except OSError: time.sleep(0.05)
    say("cells", len(chosen), "binaries", BINS)
    if a.make:
        for kind, mb, history in dict.fromkeys((c.kind, c.mb, c.history) for c in chosen): seed(BINS[0][1], kind, mb, history)
        sys.exit()
    for times in range(1, (a.repeat or (1 if QUICK else 3)) + 1):
        for c in chosen:
            for label, binary in BINS:
                try: run(label, binary, c, times)
                except (RuntimeError, OSError) as e: say("!! NOT MEASURED", label, c.name, str(e)[:800]); clean()
    report({c.name for c in chosen})
