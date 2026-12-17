"""Secure hubs support in hubtool.py (Mail hub 2.10.0, feature `secure_hubs`):
  1. A9: refuses 3xx redirects without following or forwarding X-Org-Auth / X-Hub-Token.
  2. Protected per-profile `hub_tokens` SQLite storage + `set-token` / `addhub`
     with `--token-stdin`, `--invite-stdin`, `--clear`, and `MAILHUB_TOKEN` fallback
     (never accepting raw tokens in CLI argv).
  3. Actionable 403 `hub_token_*` error reporting in `register()` (never misleading
     "no hub reachable") and in `listen` `pump()` (60s backoff + stderr notice).

Hermetic: uses loopback `http.server` instances only — zero live hub access.

    python tests/test_hubtool_secure.py
"""
from __future__ import annotations

import http.server
import io
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import urllib.error
from typing import Any

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]

_HERE = os.path.dirname(os.path.abspath(__file__))
_REPO = os.path.normpath(os.path.join(_HERE, ".."))
sys.path.insert(0, _REPO)

_TMP = tempfile.mkdtemp(prefix="orgtree-hubtool-secure-")
os.environ["USERPROFILE"] = os.environ["HOME"] = os.path.join(_TMP, "home")
os.makedirs(os.environ["HOME"], exist_ok=True)
os.environ.pop("MAILHUB_NAME", None)
os.environ.pop("MAILHUB_TOKEN", None)

import hubtool  # noqa: E402

hubtool._ID_DIR = os.path.join(_TMP, "home", ".orgtree", "hub-clients")
hubtool._LEGACY_ID = os.path.join(_TMP, "home", ".orgtree", "hub-client.json")


# With HUBTOOL_BIN, run the same assertions across the actual process boundary.
_BINARY = os.getenv("HUBTOOL_BIN")
if _BINARY:
    def binary_cli(args):
        proc = subprocess.run([_BINARY, *args], input=sys.stdin.read() if isinstance(sys.stdin, io.StringIO) else "",
                              encoding="utf-8", capture_output=True, timeout=20)
        sys.stdout.write(proc.stdout)
        return proc.returncode

    def binary_register(name):
        proc = subprocess.run([_BINARY, "register", name], stdin=subprocess.DEVNULL,
                              encoding="utf-8", capture_output=True, timeout=20)
        out = json.loads(proc.stdout)
        assert proc.returncode == int("error" in out)
        return out

    hubtool.cli = binary_cli
    hubtool.register = binary_register


def _start_server(handler_cls: type[http.server.BaseHTTPRequestHandler]) -> tuple[http.server.ThreadingHTTPServer, str]:
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, f"http://127.0.0.1:{port}"


def test_redirect_refused_without_forwarding_headers() -> None:
    trap_hits: list[dict[str, str]] = []

    class TrapHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            trap_hits.append(dict(self.headers.items()))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"ok":true}')

        def do_POST(self) -> None:
            self.do_GET()

        def log_message(self, *_: Any) -> None:
            pass

    trap_srv, trap_url = _start_server(TrapHandler)

    class RedirectHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(307)
            self.send_header("Location", trap_url + "/stolen")
            self.end_headers()

        def do_POST(self) -> None:
            self.do_GET()

        def log_message(self, *_: Any) -> None:
            pass

    redir_srv, redir_url = _start_server(RedirectHandler)
    try:
        os.environ["MAILHUB_URL"] = redir_url
        hubtool.HUB = redir_url
        if _BINARY:
            os.environ["MAILHUB_TOKEN"] = "test-only"
            result = hubtool.register("redir-bot")
            os.environ.pop("MAILHUB_TOKEN")
            assert "307" in result["hubs"][redir_url]["error"]
            assert not trap_hits
            print("  ok   binary refuses redirects")
            return
        try:
            hubtool._healthz(redir_url)
            raise AssertionError("_healthz followed a 307 redirect instead of refusing it!")
        except urllib.error.HTTPError as e:
            assert e.code == 307, f"expected 307 HTTPError, got {e.code}"
        assert not trap_hits, f"redirect target received request / leaked headers: {trap_hits}"

        # Also test _call (POST with X-Org-Auth + X-Hub-Token).
        hubtool._ident("redir-bot")
        try:
            hubtool._call("/api/register", {"slug": "x"}, hub=redir_url)
            raise AssertionError("_call followed a 307 redirect instead of refusing it!")
        except urllib.error.HTTPError as e:
            assert e.code == 307, f"expected 307 HTTPError, got {e.code}"
        assert not trap_hits, f"redirect target received _call credentials: {trap_hits}"
        print("  ok   A9: 3xx redirect refused without forwarding headers")
    finally:
        redir_srv.shutdown()
        trap_srv.shutdown()


def test_secure_hub_token_storage_invite_redeem_and_register_errors() -> None:
    expected_token = "mht1_test_member_token_1234567890abcdefghijk"
    expected_invite = "mhi1_test_invite_123456"
    seen_headers: list[tuple[str, str | None]] = []

    class FakeSecureHub(http.server.BaseHTTPRequestHandler):
        def _send_json(self, code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            tok = self.headers.get("X-Hub-Token")
            seen_headers.append((self.path, tok))
            if self.path == "/healthz":
                resp: dict[str, Any] = {"ok": True, "name": "sec-hub", "version": "2.10.0", "secure": True, "features": ["secure_hubs", "client_kinds"]}
                if tok is not None:
                    resp["token"] = {"valid": tok == expected_token, "kind": "member"} if tok == expected_token else {"valid": False, "code": "hub_token_invalid"}
                self._send_json(200, resp)
                return
            if tok != expected_token:
                self._send_json(403, {"detail": "This hub requires an access token.", "code": "hub_token_required" if tok is None else "hub_token_invalid"})
                return
            if self.path.startswith("/api/roster"):
                self._send_json(200, {"roster": [{"slug": "sec-bot.test.111111", "online": True}]})
                return
            self._send_json(404, {"detail": "Not Found"})

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or "0")
            body = json.loads(self.rfile.read(length).decode("utf-8") or "{}") if length else {}
            tok = self.headers.get("X-Hub-Token")
            seen_headers.append((self.path, tok))
            if self.path == "/api/tokens/redeem":
                if body.get("invite") == expected_invite:
                    self._send_json(201, {
                        "id": "tok_0123456789abcdef",
                        "token": expected_token,
                        "token_hint": expected_token[:9],
                        "label": body.get("label") or "hubtool",
                        "kind": "member",
                        "expires_at": None,
                    })
                else:
                    self._send_json(403, {"detail": "invalid invite code", "code": "invite_invalid"})
                return
            if tok != expected_token:
                self._send_json(403, {"detail": "This hub requires an access token.", "code": "hub_token_required" if tok is None else "hub_token_invalid"})
                return
            if self.path == "/api/register":
                self._send_json(200, {"ok": True, "name": "sec-hub", "roster": []})
                return
            self._send_json(404, {"detail": "Not Found"})

        def log_message(self, *_: Any) -> None:
            pass

    srv, hub_url = _start_server(FakeSecureHub)
    try:
        os.environ["MAILHUB_URL"] = hub_url
        hubtool.HUB = hub_url

        # 1. Registering without a token must surface actionable token refusal (NOT "no hub reachable"!).
        reg_fail = hubtool.register("sec-bot")
        err_text = str(reg_fail.get("error") or "")
        assert "access token" in err_text.lower(), f"register() must report actionable token error, got: {reg_fail}"
        assert "no hub reachable" not in err_text.lower(), f"register() falsely said no hub reachable: {reg_fail}"
        print("  ok   register() surfaces actionable token refusal instead of 'no hub reachable'")

        # 2. set-token refuses raw secret on CLI argv.
        old_stdout = sys.stdout
        buf = io.StringIO()
        sys.stdout = buf
        try:
            rc = hubtool.cli(["set-token", "sec-bot", hub_url, expected_token])
        finally:
            sys.stdout = old_stdout
        assert rc == 2, f"passing raw token in argv must be refused (exit 2), got {rc}: {buf.getvalue()}"
        print("  ok   set-token refuses raw token passed in CLI argv")

        # 3. set-token --invite-stdin redeems invite, stores token in SQLite hub_tokens, does NOT print raw token.
        old_stdin, old_stdout = sys.stdin, sys.stdout
        sys.stdin = io.StringIO(expected_invite + "\n")
        buf = io.StringIO()
        sys.stdout = buf
        try:
            rc = hubtool.cli(["set-token", "sec-bot", hub_url, "--invite-stdin"])
        finally:
            sys.stdin, sys.stdout = old_stdin, old_stdout
        out_str = buf.getvalue()
        assert rc == 0, f"set-token --invite-stdin failed ({rc}): {out_str}"
        assert expected_token not in out_str, f"set-token printed raw token to stdout: {out_str}"

        # Verify SQLite hub_tokens table holds the redeemed token per (name, address).
        con = sqlite3.connect(os.path.join(hubtool._ID_DIR, "clients.sqlite3"))
        row = con.execute(
            "SELECT token FROM hub_tokens WHERE name = ? AND address = ?",
            ("sec-bot", hub_url),
        ).fetchone()
        con.close()
        assert row is not None and row[0] == expected_token, f"expected stored token in hub_tokens, got {row}"
        print("  ok   set-token --invite-stdin redeems & stores token per profile without printing it")

        # 4. Now register() succeeds using stored token!
        reg_ok = hubtool.register("sec-bot")
        assert not reg_ok.get("error"), f"register() with stored token failed: {reg_ok}"
        assert reg_ok.get("hub") == "sec-hub", reg_ok
        print("  ok   register() attaches X-Hub-Token from per-profile store")

        # 5. set-token --clear removes it; MAILHUB_TOKEN env var acts as fallback.
        old_stdout = sys.stdout
        buf = io.StringIO()
        sys.stdout = buf
        try:
            rc = hubtool.cli(["set-token", "sec-bot", hub_url, "--clear"])
        finally:
            sys.stdout = old_stdout
        assert rc == 0, f"set-token --clear failed: {buf.getvalue()}"

        os.environ["MAILHUB_TOKEN"] = expected_token
        try:
            reg_env = hubtool.register("sec-bot")
            assert not reg_env.get("error"), f"MAILHUB_TOKEN fallback failed: {reg_env}"
        finally:
            os.environ.pop("MAILHUB_TOKEN", None)
        print("  ok   set-token --clear + MAILHUB_TOKEN fallback work")
    finally:
        srv.shutdown()


def test_invite_file_addhub_and_set_token() -> None:
    expected_token = "mht1_file_member_token_1234567890abcdefghijk"
    expected_invite = "mhi1_file_invite_code_123456"
    expected_hub_id = "11111111-2222-3333-4444-555555555555"
    redeem_calls: list[dict[str, Any]] = []

    class FakeInviteHub(http.server.BaseHTTPRequestHandler):
        def _send_json(self, code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            if self.path == "/healthz":
                self._send_json(200, {
                    "ok": True,
                    "name": "file-hub",
                    "hub_id": expected_hub_id,
                    "version": "2.10.1",
                    "secure": True,
                    "features": ["secure_hubs", "client_kinds"],
                })
                return
            self._send_json(404, {"detail": "Not Found"})

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or "0")
            body = json.loads(self.rfile.read(length).decode("utf-8") or "{}") if length else {}
            if self.path == "/api/tokens/redeem":
                redeem_calls.append(body)
                if body.get("invite") == expected_invite:
                    self._send_json(201, {
                        "id": "tok_file0123456789",
                        "token": expected_token,
                        "token_hint": expected_token[:9],
                        "label": body.get("label") or "hubtool",
                        "kind": "member",
                        "expires_at": None,
                    })
                else:
                    self._send_json(403, {"detail": "invalid invite code", "code": "invite_invalid"})
                return
            if self.path == "/api/register":
                if self.headers.get("X-Hub-Token") == expected_token:
                    self._send_json(200, {"ok": True, "name": "file-hub", "roster": []})
                else:
                    self._send_json(403, {"detail": "access token required", "code": "hub_token_required"})
                return
            self._send_json(404, {"detail": "Not Found"})

        def log_message(self, *_: Any) -> None:
            pass

    srv, hub_url = _start_server(FakeInviteHub)
    try:
        hubtool._ident("file-bot")
        hubtool._ident("file-bot2")

        # 1. Canonical .mailhub-invite with hubs -> addhub <name> --invite-file <path> (no address arg needed).
        inv_path = os.path.join(_TMP, "join.mailhub-invite")
        with open(inv_path, "w", encoding="utf-8") as fh:
            json.dump({
                "format": "orgtree-mailhub-invite",
                "version": 1,
                "hubs": [hub_url],
                "invite": expected_invite,
                "hub_name": "file-hub",
                "hub_id": expected_hub_id,
                "label": "Bot",
            }, fh)

        # Unknown profile refuses BEFORE calling /api/tokens/redeem (does not spend invite).
        old_stdout = sys.stdout
        buf = io.StringIO()
        sys.stdout = buf
        try:
            rc_missing = hubtool.cli(["addhub", "no-such-bot", "--invite-file", inv_path])
        finally:
            sys.stdout = old_stdout
        assert rc_missing == 1 and len(redeem_calls) == 0, f"unknown profile must fail before redeem: {rc_missing} {redeem_calls}"

        old_stdout = sys.stdout
        buf = io.StringIO()
        sys.stdout = buf
        try:
            rc = hubtool.cli(["addhub", "file-bot", "--invite-file", inv_path])
        finally:
            sys.stdout = old_stdout
        out_str = buf.getvalue()
        assert rc == 0, f"addhub --invite-file failed ({rc}): {out_str}"
        assert expected_token not in out_str and expected_invite not in out_str, f"leaked secret: {out_str}"
        con = sqlite3.connect(os.path.join(hubtool._ID_DIR, "clients.sqlite3"))
        row = con.execute(
            "SELECT token FROM hub_tokens WHERE name = ? AND address = ?",
            ("file-bot", hub_url),
        ).fetchone()
        con.close()
        assert row is not None and row[0] == expected_token, f"expected stored token, got {row}"
        print("  ok   addhub --invite-file adds hub and stores token without typing address")

        # 2. hub_id mismatch refuses BEFORE calling POST /api/tokens/redeem.
        calls_before = len(redeem_calls)
        wrong_id_path = os.path.join(_TMP, "wrong-id.mailhub-invite")
        with open(wrong_id_path, "w", encoding="utf-8") as fh:
            json.dump({
                "format": "orgtree-mailhub-invite",
                "version": 1,
                "hubs": [hub_url],
                "invite": expected_invite,
                "hub_id": "99999999-9999-9999-9999-999999999999",
            }, fh)
        old_stdout = sys.stdout
        buf = io.StringIO()
        sys.stdout = buf
        try:
            rc = hubtool.cli(["set-token", "file-bot", hub_url, "--invite-file", wrong_id_path])
        finally:
            sys.stdout = old_stdout
        assert rc == 1, f"hub_id mismatch must fail (1), got {rc}: {buf.getvalue()}"
        assert len(redeem_calls) == calls_before, "hub_id mismatch must not call /api/tokens/redeem!"
        print("  ok   hub_id mismatch refuses before spending invite")

        # 3. Address-less file (no hubs, no hub_id) works with explicit <address>, fails cleanly without <address>.
        addrless_path = os.path.join(_TMP, "addrless.mailhub-invite")
        with open(addrless_path, "w", encoding="utf-8") as fh:
            json.dump({
                "format": "orgtree-mailhub-invite",
                "version": 1,
                "invite": expected_invite,
                "label": "No address",
            }, fh)
        old_stdout = sys.stdout
        buf = io.StringIO()
        sys.stdout = buf
        try:
            rc_no_addr = hubtool.cli(["addhub", "file-bot2", "--invite-file", addrless_path])
        finally:
            sys.stdout = old_stdout
        assert rc_no_addr == 2, f"address-less addhub without <address> must exit 2, got {rc_no_addr}: {buf.getvalue()}"

        old_stdout = sys.stdout
        buf = io.StringIO()
        sys.stdout = buf
        try:
            rc_with_addr = hubtool.cli(["addhub", "file-bot2", hub_url, "--invite-file", addrless_path])
        finally:
            sys.stdout = old_stdout
        assert rc_with_addr == 0, f"address-less addhub with explicit <address> failed ({rc_with_addr}): {buf.getvalue()}"
        print("  ok   address-less .mailhub-invite requires explicit address and redeems cleanly")

        # 4. Bad files exit 2 before any hub call, and never echo the invite code.
        def run(args: list[str]) -> tuple[int, str]:
            old_out = sys.stdout
            b = io.StringIO()
            sys.stdout = b
            try:
                return hubtool.cli(args), b.getvalue()
            finally:
                sys.stdout = old_out

        too_big = os.path.join(_TMP, "big.mailhub-invite")
        with open(too_big, "w", encoding="utf-8") as fh:
            fh.write('{"invite": "' + expected_invite + '", "pad": "' + "x" * (17 * 1024) + '"}')
        not_json = os.path.join(_TMP, "notjson.mailhub-invite")
        with open(not_json, "w", encoding="utf-8") as fh:
            fh.write("mhi1_not_a_json_file " + expected_invite)
        newer = os.path.join(_TMP, "newer.mailhub-invite")
        with open(newer, "w", encoding="utf-8") as fh:
            json.dump({"format": "orgtree-mailhub-invite", "version": 2, "hubs": [hub_url], "invite": expected_invite}, fh)
        no_code = os.path.join(_TMP, "nocode.mailhub-invite")
        with open(no_code, "w", encoding="utf-8") as fh:
            json.dump({"format": "orgtree-mailhub-invite", "version": 1, "hubs": [hub_url], "invite": "nope"}, fh)
        missing = os.path.join(_TMP, "does-not-exist.mailhub-invite")
        calls_before = len(redeem_calls)
        for path in (too_big, not_json, newer, no_code, missing):
            for args in (["addhub", "file-bot", "--invite-file", path],
                         ["set-token", "file-bot", hub_url, "--invite-file", path]):
                rc, text = run(args)
                assert rc == 2, f"{args} must exit 2, got {rc}: {text}"
                assert "invalid invite file" in text, f"{args} must name the bad file: {text}"
                assert expected_invite not in text, f"{args} leaked the invite: {text}"
        assert len(redeem_calls) == calls_before, "bad invite files must not reach /api/tokens/redeem"
        rc, text = run(["set-token", "file-bot", hub_url, "--invite-file"])
        assert rc == 2, f"--invite-file without a path must exit 2, got {rc}: {text}"
        print("  ok   bad invite files (size, JSON, version, code, missing) exit 2 before any redeem")

        # 5. A refused redeem reports the hub's code, stores nothing and leaks nothing.
        spent = os.path.join(_TMP, "spent.mailhub-invite")
        with open(spent, "w", encoding="utf-8") as fh:
            json.dump({"format": "orgtree-mailhub-invite", "version": 1, "hubs": [hub_url],
                       "invite": "mhi1_already_spent_code_9876"}, fh)
        hubtool._ident("file-bot3")
        rc, text = run(["addhub", "file-bot3", "--invite-file", spent])
        assert rc == 1 and "invite_invalid" in text, f"refused redeem must exit 1 with its code: {rc} {text}"
        assert "mhi1_already_spent_code_9876" not in text, f"leaked the invite: {text}"
        con = sqlite3.connect(os.path.join(hubtool._ID_DIR, "clients.sqlite3"))
        row = con.execute("SELECT token FROM hub_tokens WHERE name = ?", ("file-bot3",)).fetchone()
        con.close()
        assert row is None, f"refused redeem must store no token, got {row}"
        print("  ok   refused redeem exits 1 with the hub's code and stores no token")

        # 6. set-token --invite-file with an explicit address stores the token and prints only its hint.
        rc, text = run(["set-token", "file-bot2", hub_url, "--invite-file", inv_path])
        assert rc == 0, f"set-token --invite-file failed ({rc}): {text}"
        assert expected_token not in text and expected_invite not in text, f"leaked secret: {text}"
        assert json.loads(text.strip().splitlines()[-1]).get("token_hint") == expected_token[:9], text
        print("  ok   set-token --invite-file stores the token and prints only its hint")
    finally:
        srv.shutdown()


def main() -> None:
    try:
        test_redirect_refused_without_forwarding_headers()
        test_secure_hub_token_storage_invite_redeem_and_register_errors()
        test_invite_file_addhub_and_set_token()
        print("ALL HUBTOOL SECURE-HUB CHECKS PASSED")
    finally:
        shutil.rmtree(_TMP, ignore_errors=True)


if __name__ == "__main__":
    main()
