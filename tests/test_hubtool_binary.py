"""HUBTOOL_BIN=/path/to/hubtool python tests/test_hubtool_binary.py

Exercise CLI and MCP through the process boundary, using the in-memory fake
hubs of tests/hubtool_fakehub.py on ephemeral loopback ports and a private HOME.
"""
import contextlib
import hashlib
import http.server
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import threading
import urllib.parse
import unittest

import hubtool_fakehub as fixture

SRC = Path(__file__).resolve().parents[1] / "hubtool" / "src"

BIN = os.environ["HUBTOOL_BIN"]
PEER = fixture.PEER
HOME = Path(os.environ["HOME"])
DIR = HOME / ".orgtree" / "hub-clients"


@contextlib.contextmanager
def server(old=False):
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            path, _, query = self.path.partition("?")
            raw = self.rfile.read(int(self.headers.get("content-length", "0")))
            body = json.loads(raw or b"{}")
            headers = {k.lower(): v for k, v in self.headers.items()}
            status = 200
            calls.append((path, body))
            try:
                if path == "/api/reactions":
                    if body["message_id"] == "missing":
                        fixture.refuse(404, "no such message")
                    reply = {"changed": True, "reactions": [] if body["op"] == "remove"
                             else [{"emoji": body["emoji"]}]}
                elif path == "/api/attachments/file":
                    reply = b"hello"
                elif path == "/api/unregister":
                    del hub.orgs[hub.authed(headers)]
                    reply = {}
                else:
                    reply = hub.route(self.command, path, dict(urllib.parse.parse_qsl(query)), headers, body)
                    if path == "/healthz" and not old:
                        reply["features"].append("reactions")
            except fixture.Refuse as e:
                status, reply = e.status, e.body
            self.send_response(status)
            if path == "/api/attachments/file":
                self.send_header("Content-Disposition", 'attachment; filename="../safe.txt"')
            self.end_headers()
            self.wfile.write(reply if isinstance(reply, bytes) else json.dumps(reply).encode())

        do_POST = do_GET

    calls = []
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as httpd:
        hub = fixture.FakeHub(f"http://127.0.0.1:{httpd.server_port}", "test", old)
        hub.add(PEER)
        t = threading.Thread(target=httpd.serve_forever, daemon=True)
        t.start()
        try:
            yield hub, calls
        finally:
            httpd.shutdown()
            t.join()


def run(*args, rc=0, data="", **env):
    result = subprocess.run([BIN, *args], env={**os.environ, **env}, input=data,
                            encoding="utf8", capture_output=True, timeout=20)
    assert result.returncode == rc, (args, result.returncode, result.stdout, result.stderr)
    return result.stdout


def cli(*args, **kwargs):
    return json.loads(run(*args, **kwargs))


def mcp(*calls, name="bot"):
    lines = [json.dumps({"id": i, "method": "tools/call", "params": {"name": tool, "arguments": args}})
             for i, (tool, args) in enumerate(calls)]
    replies = run(data="\n".join(lines)+"\n", MAILHUB_NAME=name).splitlines()
    assert len(replies) == len(lines)
    return [json.loads(json.loads(row)["result"]["content"][0]["text"]) for row in replies]


class Binary(unittest.TestCase):
    def setUp(self):
        fixture.fresh()
        os.environ.pop("MAILHUB_TOKEN", None)
        os.environ["NO_PROXY"] = "127.0.0.1"
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        self.h, self.calls = stack.enter_context(server())
        self.old, self.legacy_calls = stack.enter_context(server(True))
        os.environ["MAILHUB_URL"] = self.h.url
        self.slug = cli("register", "bot")["slug"]

    def test_schema_and_discovery(self):
        self.assertIn("hubtool 1.", run("--version"))
        self.assertIn("listen|register", run("--help"))
        replies = run(data='{"id":1,"method":"initialize"}\n{"id":2,"method":"tools/list"}\n').splitlines()
        self.assertEqual(json.loads(replies[0])["result"]["instructions"],
                         (SRC / "instructions.txt").read_text(encoding="utf8").strip())
        self.assertEqual(json.loads(replies[1])["result"]["tools"],
                         json.loads((SRC / "tools.json").read_text(encoding="utf8")))
        self.assertIn("|react|", run("--unknown", rc=2))
        self.assertIn("no identity", run("listen", "typo"))
        self.assertIn("no identity", run("send", "typo", PEER, "text", rc=1))
        self.assertFalse(fixture.store("typo"))
        self.assertEqual(cli("defaulthub", self.h.url, MAILHUB_URL="")["source"], "stored")
        self.assertTrue(cli("defaulthub", "--clear")["cleared"])
        self.assertIn(PEER, run("list", "bot"))
        self.assertEqual(cli("unregister", "bot")["unregistered_on"], [self.h.url])
        self.assertEqual(cli("register", "bot")["slug"], self.slug)

    def test_thread_guard_and_legacy(self):
        self.assertTrue(cli("thread", "bot", "create", PEER, "one")["created"])
        self.assertTrue(cli("thread", "bot", "create", PEER, "one")["exists"])
        row = cli("threads", "bot", PEER)["threads"][0]
        opts = ["--ref", row["ref"], "--rev", str(row["rev"])]
        self.assertEqual(cli("thread", "bot", "close", PEER, "one", *opts)["state"], "closed")
        self.assertIn("changed since", cli("thread", "bot", "reopen", PEER, "one", *opts, rc=1)["error"])
        self.assertEqual(cli("send", "bot", PEER, "--thread", "one", "--ref", row["ref"], "hello")["thread"], "one")
        cli("addhub", "bot", self.old.url)
        self.assertEqual(self.old.orgs[self.slug]["kind"], "chat")
        self.assertEqual(self.h.orgs[self.slug]["kind"], "agent")
        cli("send", "bot", PEER, "--thread", "one", "--ref", row["ref"], "guard", rc=1)
        cli("send", "bot", PEER, "--thread", "", "bad", rc=1)
        cli("send", "bot", PEER, "--thread", "absent", "bad", rc=1)
        self.assertFalse(any(path == "/api/send" for path, _ in self.calls+self.legacy_calls))
        self.assertEqual(cli("drophub", "bot", self.old.url)["hubs"], [self.h.url])

    def test_delivery_history_and_reactions(self):
        cli("thread", "bot", "create", PEER, "one")
        self.h.send(PEER, self.slug, "first", mid="1")
        self.h.send(PEER, self.slug, "second ✓", thread="one", mid="2")
        history, read, empty = mcp(("hub_history", {"peer": PEER, "limit": 1}),
                                   ("hub_read", {}), ("hub_wait", {"timeout": 0.1}))
        self.assertEqual(history["messages"][0]["thread"], "one")
        self.assertEqual(read["messages"][-1]["thread"], "one")
        self.assertFalse(empty["messages"])
        self.assertEqual([path for path, _ in self.calls if path in ("/api/ack", "/api/receipts")],
                         ["/api/ack", "/api/receipts"])
        self.assertEqual(fixture.store("bot")["seen"][self.h.url], ["1", "2"])
        cursor = history["next_cursor"]
        self.assertEqual(cli("history", "bot", PEER, cursor)["messages"][0]["id"], "1")
        self.assertEqual(cli("message", "bot", "2")["body"], "second ✓")
        self.assertEqual(cli("react", "bot", "1", "✅")["reactions"][0]["emoji"], "✅")
        self.assertEqual(cli("react", "bot", "1", "✅", "--remove")["reactions"], [])
        self.assertIn("no such message", cli("react", "bot", "missing", "✅", rc=1)["error"])
        for file in ("safe.txt", "safe-2.txt"):
            path = cli("fetch", "bot", "file", str(HOME))["saved"]
            self.assertEqual(Path(path), HOME / file)
            self.assertEqual(Path(path).read_bytes(), b"hello")

    def test_migration_and_conflict(self):
        path = DIR / "old.json"
        data = json.dumps({"uid": "synthetic", "seen_ids": ["past"]}).encode()
        path.write_bytes(data)
        slug = cli("register", "old")["slug"]
        self.assertTrue(slug.endswith(hashlib.sha256(b"synthetic").hexdigest()[:6]))
        self.assertEqual(path.read_bytes(), data)
        self.assertEqual(fixture.store("old")["seen"][self.h.url], ["past"])
        path.write_text('{"uid":"different"}')
        self.assertIn("migration_conflict", cli("register", "old"))
        self.assertEqual(cli("register", "old")["slug"], slug)
        with contextlib.closing(sqlite3.connect(DIR / "clients.sqlite3")) as db:
            self.assertEqual(db.execute("select state from migrations").fetchone()[0], "conflict")


if __name__ == "__main__":
    try:
        unittest.main()
    finally:
        shutil.rmtree(fixture._TMP)
