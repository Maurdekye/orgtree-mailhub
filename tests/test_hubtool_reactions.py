"""hubtool reactions (Mail hub 2.9.0, feature `reactions`) — hermetic test."""
from __future__ import annotations

import email.message
import io
import json
import os
import sys
import tempfile
import urllib.error
import urllib.request
from typing import Any

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]

_HERE = os.path.dirname(os.path.abspath(__file__))
_REPO = os.path.normpath(os.path.join(_HERE, ".."))
sys.path.insert(0, _REPO)

NEW_URL = "http://new-hub.test:7370"
OLD_URL = "http://old-hub.test:7370"

_TMP = tempfile.mkdtemp(prefix="orgtree-hubtool-reactions-")
os.environ["USERPROFILE"] = os.environ["HOME"] = os.path.join(_TMP, "home")
os.makedirs(os.environ["HOME"], exist_ok=True)
os.environ["MAILHUB_URL"] = NEW_URL
os.environ.pop("MAILHUB_NAME", None)

import hubtool  # noqa: E402

hubtool._ID_DIR = os.path.join(_TMP, "home", ".orgtree", "hub-clients")
hubtool._LEGACY_ID = os.path.join(_TMP, "home", ".orgtree", "hub-client.json")


class _FakeResp:
    def __init__(self, payload: dict[str, Any]):
        self._raw = json.dumps(payload).encode("utf-8")

    def read(self) -> bytes:
        return self._raw

    def __enter__(self) -> "_FakeResp":
        return self

    def __exit__(self, *_: Any) -> None:
        return None


def main() -> None:
    calls: list[tuple[str, str, dict[str, Any] | None]] = []
    state: dict[str, list[dict[str, str]]] = {}

    def fake_urlopen(req: urllib.request.Request, timeout: float = 30.0) -> _FakeResp:
        url = req.full_url
        body = json.loads(req.data.decode("utf-8")) if req.data else None
        calls.append((req.get_method(), url, body))
        if url == f"{NEW_URL}/healthz":
            return _FakeResp({"ok": True, "features": ["threads", "client_kinds", "reactions"]})
        if url == f"{OLD_URL}/healthz":
            return _FakeResp({"ok": True, "features": ["threads", "client_kinds"]})
        if url.endswith("/api/register"):
            return _FakeResp({"name": "fake", "roster": []})
        if url == f"{NEW_URL}/api/reactions":
            assert body is not None
            mid = body["message_id"]
            em = body["emoji"]
            op = body["op"]
            if mid == "missing":
                raise urllib.error.HTTPError(
                    url, 404, "Not Found", email.message.Message(),
                    io.BytesIO(json.dumps({"detail": "no such message"}).encode("utf-8")),
                )
            arr = state.setdefault(mid, [])
            if op == "add":
                changed = not any(r["emoji"] == em for r in arr)
                if changed:
                    arr.append({"by": "me", "emoji": em, "at": "2026-12-06T15:00:00.000Z"})
            else:
                before = len(arr)
                arr[:] = [r for r in arr if r["emoji"] != em]
                changed = len(arr) != before
            return _FakeResp({"ok": True, "message_id": mid, "changed": changed, "reactions": list(arr)})
        raise AssertionError(f"unexpected request {req.get_method()} {url}")

    orig = urllib.request.urlopen
    urllib.request.urlopen = fake_urlopen  # type: ignore[assignment]
    try:
        reg = hubtool.register("rx-tester")
        assert reg.get("slug"), reg

        # 1. MCP tool add + idempotent + remove
        r1 = json.loads(hubtool.dispatch("hub_react", {"message_id": "m1", "emoji": "\U0001F44D"}))
        assert r1["ok"] is True and r1["changed"] is True and r1["op"] == "add", r1
        assert len(r1["reactions"]) == 1 and r1["reactions"][0]["emoji"] == "\U0001F44D", r1

        r2 = json.loads(hubtool.dispatch("hub_react", {"message_id": "m1", "emoji": "\U0001F44D", "remove": True}))
        assert r2["ok"] is True and r2["changed"] is True and r2["op"] == "remove" and r2["reactions"] == [], r2

        # 2. Missing message returns refusal detail
        r_miss = json.loads(hubtool.dispatch("hub_react", {"message_id": "missing", "emoji": "\U0001F44D"}))
        assert "no such message" in r_miss.get("error", ""), r_miss

        # 3. CLI verb add + --remove + discovery usage line
        buf = io.StringIO()
        orig_out = sys.stdout
        sys.stdout = buf
        try:
            rc = hubtool.cli(["react", "rx-tester", "m1", "\u2705"])
            assert rc == 0, buf.getvalue()
            out_add = json.loads(buf.getvalue().strip())
            assert out_add["changed"] is True and out_add["reactions"][0]["emoji"] == "\u2705"

            buf.seek(0)
            buf.truncate(0)
            rc = hubtool.cli(["react", "rx-tester", "m1", "\u2705", "--remove"])
            assert rc == 0, buf.getvalue()
            out_rem = json.loads(buf.getvalue().strip())
            assert out_rem["changed"] is True and out_rem["reactions"] == []

            buf.seek(0)
            buf.truncate(0)
            rc_usage = hubtool.cli(["--unknown-verb"])
            assert rc_usage == 2
            assert "|react|" in buf.getvalue(), buf.getvalue()
        finally:
            sys.stdout = orig_out

        # 4. Older hub without `reactions` feature refuses cleanly without calling POST /api/reactions
        d = hubtool._ident("rx-tester", mint=False)
        d["hubs"] = [OLD_URL]
        calls_before = len(calls)
        r_old = hubtool.hub_react(d, "m1", "\U0001F44D")
        assert "needs an update for reactions" in r_old.get("error", ""), r_old
        assert not any(u == f"{OLD_URL}/api/reactions" for _, u, _ in calls[calls_before:])
    finally:
        urllib.request.urlopen = orig  # type: ignore[assignment]

    print("ok  hubtool reactions tests passed")


if __name__ == "__main__":
    main()
