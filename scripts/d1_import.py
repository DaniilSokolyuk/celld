#!/usr/bin/env python3
# Copyright 2026 Zed Industries, Inc. Apache-2.0 license.
"""What an import of an SQL file into D1 does, seen from outside: at Cloudflare and in celld.

    scripts/d1_import.py celld target/release/celld celld.json
    scripts/d1_import.py cloudflare cloudflare.json
    scripts/d1_import.py table cloudflare.json celld.json

`cloudflare` COSTS MONEY AND CHANGES AN ACCOUNT. It runs only with CLOUDFLARE_API_TOKEN and
CLOUDFLARE_ACCOUNT_ID in the environment, and never with a stored login. It creates one
database for each case, under a name with a random part, and deletes it again. It changes
nothing else in the account. A database that it could not delete is named at the end."""
import json, os, re, secrets, socket, subprocess, sys, tempfile, threading, time, urllib.error, urllib.request

PARENT = "CREATE TABLE p (id INTEGER PRIMARY KEY, t TEXT);"
KEYS = PARENT + """CREATE TABLE cascades (p INTEGER REFERENCES p(id) ON DELETE CASCADE);
CREATE TABLE nulls (p INTEGER REFERENCES p(id) ON DELETE SET NULL);
INSERT INTO p VALUES (1, 'a'); INSERT INTO cascades VALUES (1); INSERT INTO nulls VALUES (1);"""
KEPT = "SELECT (SELECT count(*) FROM cascades) AS cascades, (SELECT count(p) FROM nulls) AS nulls, (SELECT count(*) FROM p) AS p"
TABLES = "SELECT name FROM sqlite_schema WHERE name IN ('t', 'c', 'late') ORDER BY name"
BEGINS = {"plain": "", "defer": "PRAGMA defer_foreign_keys=TRUE;\n", "off": "PRAGMA foreign_keys=OFF;\n"}
ONE = "CREATE TABLE t (x);\nINSERT INTO t VALUES (1);\n"
COUNT = "SELECT count(*) AS n FROM t"
MEANWHILE = "a query and an export meanwhile"

def cases():
    """The name, what is in the database before, the file, and the question afterwards."""
    for begin, pragma in BEGINS.items():
        yield f"table before its parent, {begin}", "", pragma + "CREATE TABLE c (p REFERENCES late(id));\nINSERT INTO c VALUES (1);\nCREATE TABLE late (id INTEGER PRIMARY KEY);\nINSERT INTO late VALUES (1);\n", TABLES
        yield f"row before its parent, {begin}", PARENT + "CREATE TABLE c (p REFERENCES p(id));", pragma + "INSERT INTO c VALUES (1);\nINSERT INTO p VALUES (1, 'a');\n", "SELECT count(*) AS n FROM c"
        yield f"row without a parent, {begin}", KEYS, pragma + "INSERT INTO nulls VALUES (9);\n", KEPT
        yield f"delete of a parent, {begin}", KEYS, pragma + "DELETE FROM p;\n", KEPT
        yield f"REPLACE of a parent, {begin}", KEYS, pragma + "INSERT OR REPLACE INTO p VALUES (1, 'new');\n", KEPT
    yield "BEGIN and COMMIT", "", "BEGIN TRANSACTION;\n" + ONE + "COMMIT;\n", TABLES
    yield "error in the last statement", ONE, "DELETE FROM t;\nINSERT INTO nowhere VALUES (1);\n", COUNT
    for kb in (99, 101):
        yield f"statement of {kb} KB", "CREATE TABLE t (x);", f"INSERT INTO t VALUES ('{'x' * kb * 1000}');\n", COUNT
    yield "100 rows and an index", "", "CREATE TABLE t (x);\nCREATE INDEX i ON t (x);\n" + "".join(f"INSERT INTO t VALUES ({n});\n" for n in range(100)), COUNT
    yield MEANWHILE, "CREATE TABLE t (x TEXT);", "".join(f"INSERT INTO t VALUES ('{n:090000}');\n" for n in range(1000)), COUNT

def short(text): return re.sub(r"\s+", " ", re.sub(r"\x1b\[[0-9;]*m", "", str(text))).strip()[:300]

class Cloudflare:
    def __init__(self):
        if not (os.environ.get("CLOUDFLARE_API_TOKEN") and os.environ.get("CLOUDFLARE_ACCOUNT_ID")):
            sys.exit("CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are needed; a stored login is not used")
        self.place = tempfile.TemporaryDirectory(); self.left = []; self.run_id = secrets.token_hex(4)
        # A home of its own, so that wrangler finds no login of this machine.
        self.env = dict({k: v for k, v in os.environ.items() if k in ("PATH", "CLOUDFLARE_API_TOKEN", "CLOUDFLARE_ACCOUNT_ID")}, HOME=self.place.name, XDG_CONFIG_HOME=self.place.name, WRANGLER_SEND_METRICS="false", CI="1")
    def wrangler(self, *a): return subprocess.run(["wrangler", "d1", *a], capture_output=True, text=True, env=self.env, cwd=self.place.name, stdin=subprocess.DEVNULL)
    def create(self, n):
        name = f"celld-import-test-{self.run_id}-{n}"; self.left.append(name)
        made = self.wrangler("create", name)
        # It stays in the list: a creation can fail after the database is there.
        if made.returncode: raise RuntimeError(short(made.stderr or made.stdout))
        return name
    def delete(self, name):
        if name not in self.left: raise RuntimeError(f"{name} is not of this run")
        if self.wrangler("delete", name, "--skip-confirmation").returncode == 0: self.left.remove(name)
    def answer(self, ran):
        try: said = json.loads(ran.stdout[ran.stdout.index(min(c for c in "[{" if c in ran.stdout)):]) if ran.stdout.strip() else {}
        except ValueError: said = {}
        if ran.returncode or (isinstance(said, dict) and said.get("error")):
            error = said.get("error") if isinstance(said, dict) else None
            return None, short(error.get("text", error) if isinstance(error, dict) else error or ran.stderr or ran.stdout)
        return said, None
    def query(self, name, sql):
        said, error = self.answer(self.wrangler("execute", name, "--remote", "--yes", "--json", "--command", sql))
        return {"error": error} if error else {"rows": said[-1]["results"]}
    def load(self, name, file):
        path = os.path.join(self.place.name, f"{name}.sql")
        with open(path, "w", newline="") as f: f.write(file)
        said, error = self.answer(self.wrangler("execute", name, "--remote", "--yes", "--json", "--file", path))
        if error: return {"error": error}
        row = said[0]["results"][0]
        return {"statements": row.get("Total queries executed"), "rows_read": row.get("Rows read"), "rows_written": row.get("Rows written")}
    def export(self, name):
        ran = self.wrangler("export", name, "--remote", "--skip-confirmation", "--output", os.path.join(self.place.name, "out.sql"))
        return "a file" if ran.returncode == 0 else short(ran.stderr or ran.stdout)
    def close(self):
        for name in list(self.left): self.delete(name)
        if self.left: print("NOT DELETED, delete them by hand:", *self.left, file=sys.stderr)

WORKER = """export default { async fetch(request, env) {
  const { name, sql } = await request.json();
  try { return Response.json({ rows: (await env[name].batch(sql.map((one) => env[name].prepare(one)))).at(-1).results }); }
  catch (error) { return Response.json({ error: error.message }); }
} };"""

class Celld:
    """`celld dev` in a temporary directory. An application asks the questions."""
    def __init__(self, binary):
        self.place = tempfile.TemporaryDirectory(); at = self.place.name; self.cells = {}
        with socket.create_server(("127.0.0.1", 0)) as free: port = free.getsockname()[1]
        names = [f"DB{n}" for n in range(len(list(cases())))]
        config = {"name": "test", "main": "index.js", "no_bundle": True, "compatibility_date": "2026-01-01", "d1_databases": [{"binding": n, "database_name": n, "database_id": n} for n in names]}
        for file, text in (("token", "token"), ("index.js", WORKER), ("wrangler.json", json.dumps(config))):
            with open(f"{at}/{file}", "w") as f: f.write(text)
        self.log = open(f"{at}/log", "w+")
        self.node = subprocess.Popen([os.path.abspath(binary), "dev", at, "--port", str(port), "--logs", "--no-watch"], env={"PATH": os.environ["PATH"], "HOME": at, "CELLD_DATA_TOKEN_FILE": f"{at}/token"}, stdout=self.log, stderr=self.log, stdin=subprocess.DEVNULL)
        self.app = f"http://127.0.0.1:{port}"; began = time.time()
        while True:
            with open(f"{at}/log") as f: text = f.read()
            found = re.search(r"celld internal listening on (\S+)", text)
            if found and "http://127.0.0.1:" in text.split(found[0])[1]: break
            if self.node.poll() is not None or time.time() - began > 60: self.close(); raise RuntimeError(text[-2000:])
            time.sleep(0.1)
        self.internal = f"http://{found[1]}"
    def http(self, url, body=None):
        request = urllib.request.Request(url, body, {"authorization": "Bearer token"})
        try:
            with urllib.request.urlopen(request) as answer: return answer.read().decode()
        except urllib.error.HTTPError as error: return error.read().decode()
    def create(self, n):
        """The first query creates the cell, and the node logs its name."""
        name = f"DB{n}"; self.query(name, "SELECT 1"); began = time.time()
        while time.time() - began < 10:
            with open(self.log.name) as f: new = set(re.findall(r"__D1Database:[0-9a-f]+", f.read())) - set(self.cells.values())
            if new: [self.cells[name]] = new; return name
            time.sleep(0.05)
        raise RuntimeError("the node does not name the cell")
    def delete(self, name): pass
    def query(self, name, sql): return json.loads(self.http(self.app, json.dumps({"name": name, "sql": [s for s in sql.split(";") if s.strip()]}).encode()))
    def load(self, name, file):
        said = json.loads(self.http(f"{self.internal}/data/{self.cells[name]}/import?id=one", file.encode()).splitlines()[-1])
        return {k: said.get(k) for k in ("statements", "rows_read", "rows_written")} if said.get("done") else {"error": short(said["error"])}
    def export(self, name):
        text = self.http(f"{self.internal}/data/{self.cells[name]}/export")
        return short(json.loads(text)["error"]) if text.startswith("{") else "a file"
    def close(self): self.node.terminate(); self.node.wait()

def run(side):
    results = {}
    try:
        for n, (case, before, file, question) in enumerate(cases()):
            name = side.create(n)
            try:
                if before and "error" in (made := side.query(name, before)): raise RuntimeError(f"{case}: {made}")
                seen = {"query": set(), "export": set()}; on = [case == MEANWHILE]
                def look():
                    while on[0]:
                        seen["query"].add(side.query(name, COUNT).get("error") or "an answer"); seen["export"].add(side.export(name))
                watch = threading.Thread(target=look); watch.start()
                try: result = side.load(name, file)
                finally: on[0] = False; watch.join()
                if case == MEANWHILE: result["meanwhile"] = {k: sorted(v) for k, v in seen.items()}
                results[case] = dict(result, after=side.query(name, question))
            finally: side.delete(name)
    finally: side.close()
    return results

def table(left, right):
    print("| Case | Cloudflare | celld | |\n|---|---|---|---|")
    for case in dict.fromkeys([*left, *right]):
        a, b = left.get(case), right.get(case); mark = ""
        if a and b and a != b: mark = "**ONE REFUSES**" if ("error" in a) != ("error" in b) else "**OTHER ROWS**" if a["after"] != b["after"] else "other words or numbers"
        print("|", " | ".join([case, *(json.dumps(x).replace("|", "\\|") if x else "not run" for x in (a, b)), mark]), "|")

if __name__ == "__main__":
    what, args = (sys.argv[1], sys.argv[2:]) if len(sys.argv) > 1 else ("", [])
    if what == "table" and len(args) == 2: table(*(json.load(open(path)) for path in args))
    elif (what, len(args)) in (("celld", 2), ("cloudflare", 1)):
        results = run(Celld(args[0]) if what == "celld" else Cloudflare())
        with open(args[-1], "w") as f: json.dump(results, f, indent=1)
    else: sys.exit(__doc__)
