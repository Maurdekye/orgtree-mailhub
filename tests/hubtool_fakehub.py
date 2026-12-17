"""In-memory fake mail hubs for the hubtool tests (the Rust binary, HUBTOOL_BIN).

Moved out of the retired hubtool.py thread suite (Mail hub 2.11.0) so that the
binary's tests, and the feed tests built on them, need no Python client:

    import hubtool_fakehub as fixture
    hub = fixture.FakeHub("http://127.0.0.1:<port>", "test")
    reply = hub.route(method, path, query_dict, lower_case_headers, json_body)

`route` raises `Refuse` (status, body) for a refusal; `fixture.refuse(status,
detail)` raises one from a test's own route. `fresh()` empties the private
HOME's hubtool store and resets every hub made through `track()`. Importing
this module points HOME and USERPROFILE at a throwaway folder (`_TMP`), so a
binary started with os.environ never touches the real profile.

API: FakeHub(url, name, old=False) .add(slug) .send(from, to, body, thread=,
mid=) .authed(headers) .orgs .msgs .requests .reset(); PEER, PAL; store(name)
reads one identity back from clients.sqlite3 ({"uid", "slug", "hubs",
"seen": {hub: [ids]}}). Standard library only.
"""
from __future__ import annotations

import calendar
import contextlib
import email.message
import hashlib
import io
import urllib.error
import json
import os
import re
import shutil
import sqlite3
import tempfile
import threading
import time
import urllib.parse
import uuid
from typing import Any

_TMP = tempfile.mkdtemp(prefix="orgtree-hubtool-fakehub-")
os.environ["USERPROFILE"] = os.environ["HOME"] = os.path.join(_TMP, "home")
os.makedirs(os.environ["HOME"], exist_ok=True)
os.environ.pop("MAILHUB_NAME", None)
ID_DIR = os.path.join(_TMP, "home", ".orgtree", "hub-clients")

_ISO_AT = re.compile(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})"
                     r"(?:\.(\d+))?(Z|[+-]\d{2}:?\d{2})?$")


def _at_ms(iso_text: Any) -> int:
    """A hub timestamp in unix milliseconds; 0 when unreadable (oldest)."""
    m = _ISO_AT.match(str(iso_text or "").strip())
    if not m:
        return 0
    y, mo, dd, hh, mi, ss = (int(x) for x in m.groups()[:6])
    secs = calendar.timegm((y, mo, dd, hh, mi, ss, 0, 0, 0))
    tz = m.group(8) or "Z"
    if tz != "Z":
        digits = tz[1:].replace(":", "")
        offset = int(digits[:2]) * 3600 + int(digits[2:]) * 60
        secs -= offset if tz[0] == "+" else -offset
    return secs * 1000 + int((m.group(7) or "0")[:3].ljust(3, "0"))


class CLOCK:
    """What hubtool reads as time.monotonic(). Nothing moves it but a fake
    hub that parks a poll (by the time it waited) and a test that says so."""
    now = 1000.0
    stop_listening = threading.Event()




# ──────────────────────────────────────────────────────────── the fake hubs
NAME_RULE = ("thread must be 1 to 64 characters: lowercase letters and digits "
             "in groups joined by single hyphens")
_NAME = re.compile(r"[a-z0-9]+(-[a-z0-9]+)*")
_SLUG = re.compile(r"[A-Za-z0-9._-]{1,128}")
_FEATURES_26 = ["person", "profile", "reply_to", "sync", "devices", "history",
                "delete", "long_messages", "message_limit", "directory",
                "typing", "busy", "blocking", "lockdown", "profile_at",
                "attachment-copy"]
_REASONS = {401: "Unauthorized", 403: "Forbidden", 404: "Not Found",
            409: "Conflict", 422: "Unprocessable Entity",
            429: "Too Many Requests"}


class Tick:
    """One clock for every fake hub, a second per event, so mail on two hubs
    has one order."""
    ms = calendar.timegm((2026, 12, 3, 10, 0, 0)) * 1000

    @classmethod
    def next(cls) -> int:
        cls.ms += 1000
        return cls.ms


def iso(ms: int) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(ms // 1000)) + \
        f".{ms % 1000:03d}Z"


def valid_name(s: Any) -> bool:
    return isinstance(s, str) and len(s) <= 64 and bool(_NAME.fullmatch(s))


class Refuse(Exception):
    def __init__(self, status: int, body: dict, headers: dict | None = None):
        super().__init__(f"{status} {body}")
        self.status, self.body, self.headers = status, body, headers or {}


def refuse(status: int, detail: str, **extra: Any) -> Any:
    raise Refuse(status, {"detail": detail, **extra})


class _Resp:
    def __init__(self, body: bytes):
        self._b, self.status = body, 200
        self.headers = email.message.Message()

    def read(self) -> bytes:
        return self._b

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class FakeHub:
    """Just what hubtool needs of a mail hub, from memory, answering as
    docs/v2-additions.md says the hub does (and as hub/src/api does it):
    register, healthz, roster, poll (the `threads` body, `thread` in an
    envelope for a poll that asked, the thread news), ack, receipts, send,
    the three thread routes and the thread send, history with its three
    filters, conversations, and a message's whole body.

    `old=True` is a hub from before 2.7.0: no `threads` among its features,
    404 `Not Found` on every thread route, and it reads neither a poll's
    body nor the history filters (the whole pair, no `thread`).

    Every request is kept in `requests`. A test acts as the other side
    through the same code the routes use (add, send, create, set_state)."""

    def __init__(self, url: str, name: str, old: bool = False):
        self.url, self.name, self._old = url, name, old
        self.reset()

    def reset(self) -> None:
        self.old = self._old
        self.orgs: dict[str, dict[str, Any]] = {}
        self.msgs: list[dict[str, Any]] = []
        self.threads: dict[int, dict[str, Any]] = {}
        self.next_thread = 1
        self.log: dict[str, dict[int, tuple[int, Any]]] = {}
        self.head: dict[str, int] = {}
        self.status: dict[tuple[str, str, str], dict[str, bool]] = {}
        self.blocked: set[tuple[str, str]] = set()
        self.requests: list[dict[str, Any]] = []
        self.down = False                 # refuses the connection
        self.fail: dict[str, Refuse] = {}  # path: what it answers instead
        self.script: list[Any] = []       # one step per poll, before it answers
        self.poll_override: Any = None    # (hub, me, body) -> an answer, or None
        self.park_real = 0.0              # real seconds a parked poll takes
        self.polls_left = 60              # more polls than this is a loop
        self.list_max = 500               # the most one list page holds
        self.news_batch = 500             # thread changes one answer carries
        self.new_per_minute = 30

    # ------------------------------------------------------------- the wire
    def serve(self, req: Any, timeout: Any) -> _Resp:
        rest = req.full_url[len(self.url):]
        path, _, qs = rest.partition("?")
        query = dict(urllib.parse.parse_qsl(qs, keep_blank_values=True))
        headers = {k.lower(): v for k, v in req.header_items()}
        raw = req.data or b""
        try:
            body = json.loads(raw.decode()) if raw else None
        except ValueError:
            body = None
        self.requests.append({"method": req.get_method(), "url": req.full_url,
                              "path": path, "query": query, "raw_query": qs,
                              "headers": headers, "json": body,
                              "timeout": timeout})
        if self.down:
            raise urllib.error.URLError("connection refused")
        try:
            if path in self.fail:
                raise self.fail[path]
            out = self.route(req.get_method(), path, query, headers, body)
        except Refuse as r:
            hdrs = email.message.Message()
            for k, v in r.headers.items():
                hdrs[k] = str(v)
            raise urllib.error.HTTPError(
                req.full_url, r.status, _REASONS.get(r.status, "Error"), hdrs,
                io.BytesIO(json.dumps(r.body).encode()))
        return _Resp(out if isinstance(out, bytes) else json.dumps(out).encode())

    def route(self, method: str, path: str, q: dict, headers: dict,
              body: Any) -> Any:
        if (method, path) == ("GET", "/healthz"):
            feats = list(_FEATURES_26) + ([] if self.old else ["threads", "client_kinds"])
            return {"ok": True, "name": self.name, "orgs": len(self.orgs),
                    "version": "2.6.1" if self.old else "2.8.0",
                    "features": feats, "now": Tick.ms,
                    **({} if self.old else {"max_threads_per_pair": 500})}
        if (method, path) == ("POST", "/api/register"):
            return self.r_register(headers, body or {})
        me = self.authed(headers)
        o = body if isinstance(body, dict) else {}
        routes: dict[tuple[str, str], Callable[[], Any]] = {
            ("GET", "/api/roster"): lambda: {"roster": self.roster()},
            ("POST", "/api/poll"): lambda: self.r_poll(me, q, body),
            ("POST", "/api/ack"): lambda: self.r_ack(me, o),
            ("POST", "/api/receipts"): lambda: self.r_receipts(me, o),
            ("POST", "/api/send"): lambda: self.store(me, o, named=False),
            ("GET", "/api/history"): lambda: self.r_history(me, q),
            ("GET", "/api/conversations"): lambda: self.r_conversations(me),
        }
        if not self.old:
            routes.update({
                ("POST", "/api/threads/send"):
                    lambda: self.store(me, o, named=True),
                ("POST", "/api/threads"): lambda: self.r_create(me, o),
                ("GET", "/api/threads"): lambda: self.r_list(me, q),
                ("POST", "/api/threads/state"): lambda: self.r_state(me, o),
            })
        if (method, path) in routes:
            return routes[(method, path)]()
        m = re.fullmatch(r"/api/messages/(.+)/body", path)
        if method == "GET" and m:
            mid = urllib.parse.unquote(m.group(1))
            for row in self.msgs:
                if row["id"] == mid and me in (row["from"], row["to"]):
                    return str(row["body"]).encode("utf-8")
        return refuse(404, "Not Found")

    def authed(self, headers: dict) -> str:
        slug, _, uid = str(headers.get("x-org-auth") or "").partition(":")
        org = self.orgs.get(slug)
        if not org or org["fp"] != hashlib.sha256(uid.encode()).hexdigest():
            refuse(401, "no valid org credentials")
        return slug

    # ---------------------------------------------------------- the routes
    def add(self, slug: str, kind: str = "org") -> str:
        """Another address on this hub; its secret."""
        uid = uuid.uuid4().hex
        self.orgs[slug] = {"fp": hashlib.sha256(uid.encode()).hexdigest(),
                           "org_name": slug.split(".")[0], "kind": kind,
                           "seen": Tick.next()}
        return uid

    def roster(self) -> list[dict[str, Any]]:
        return [{"slug": s, "org_name": o["org_name"], "kind": o["kind"],
                 "online": True, "last_seen": iso(o["seen"])}
                for s, o in sorted(self.orgs.items())]

    def r_register(self, headers: dict, body: dict) -> dict[str, Any]:
        slug, _, uid = str(headers.get("x-org-auth") or "").partition(":")
        if slug != body.get("slug") or not uid:
            refuse(401, "no valid org credentials")
        fp = hashlib.sha256(uid.encode()).hexdigest()
        if slug in self.orgs and self.orgs[slug]["fp"] != fp:
            refuse(409, "that address belongs to another secret")
        self.orgs[slug] = {"fp": fp, "org_name": body.get("org_name"),
                           "kind": body.get("kind") or "org",
                           "seen": Tick.next()}
        return {"ok": True, "name": self.name, "slug": slug,
                "roster": self.roster()}

    def envelope(self, m: dict[str, Any], asked: bool,
                 ladder: bool = False) -> dict[str, Any]:
        e = {k: m[k] for k in ("id", "from", "to", "body", "kind",
                               "thread_id", "sent_at", "received_at",
                               "attachments")}
        if ladder:
            e.update({k: m[k] for k in ("fetched_at", "delivered_at",
                                        "read_at")})
        if asked and m["thread_n"] in self.threads:
            e["thread"] = self.threads[m["thread_n"]]["thread"]
        return e

    def r_poll(self, me: str, q: dict, body: Any) -> dict[str, Any]:
        # nothing here waits for real, so a client that asks in a loop would
        # hang the suite: it is cut off instead, and the test's count fails
        self.polls_left -= 1
        if self.polls_left < 0:
            raise RuntimeError(f"{self.url} is being polled in a loop")
        wait = float(q.get("wait", 25.0))
        asked: dict[str, int] | None = None
        told = body.get("threads") if isinstance(body, dict) else None
        if not self.old and told is not None:   # an older hub reads no body
            bad = ("threads must be an object of this poll's own addresses "
                   "and their thread cursors")
            if not isinstance(told, dict):
                refuse(422, bad)
            asked = {}
            for slug, cur in told.items():
                if slug != me or not isinstance(cur, str):
                    refuse(422, bad)
                if cur and not (cur.isdigit() and len(cur) <= 18):
                    refuse(422, "threads is not a thread cursor from this hub")
                asked[slug] = int(cur or 0)
        if self.poll_override is not None:
            forced = self.poll_override(self, me, body)
            if forced is not None:
                return forced
        step = self.script.pop(0) if self.script else None
        if step is not None:
            step(self)
        msgs = [m for m in self.msgs if m["to"] == me and m["state"] == "queued"]
        news = {s: self.news(s, after) for s, after in (asked or {}).items()}
        if not msgs and wait > 0 and not any(
                n["changes"] or n["more"] or n.get("reset")
                for n in news.values()):
            CLOCK.now += wait             # parked until its deadline
            if self.park_real:
                time.sleep(self.park_real)
        out: dict[str, Any] = {
            "name": self.name, "version": "2.6.1" if self.old else "2.7.0",
            "messages": [self.envelope(m, asked is not None) for m in msgs],
            "receipts": [], "roster": self.roster()}
        if asked is not None:
            out["threads"] = news
            view: dict[str, dict[str, Any]] = {}
            for (who, viewer, name), said in self.status.items():
                t = self.find(viewer, who, name)
                if viewer == me and t and t["state"] == "open":
                    view.setdefault(who, {})[name] = said
            if view:
                out["thread_status"] = {me: view}
        return out

    def r_ack(self, me: str, body: dict) -> dict[str, Any]:
        n = 0
        for m in self.msgs:
            if m["to"] == me and m["state"] == "queued" and \
                    m["id"] in (body.get("ids") or []):
                m["state"], m["fetched_at"] = "fetched", iso(Tick.next())
                n += 1
        return {"acked": n}

    def r_receipts(self, me: str, body: dict) -> dict[str, Any]:
        n = 0
        for r in body.get("receipts") or []:
            for m in self.msgs:
                if m["to"] != me or m["id"] != r.get("id"):
                    continue
                key = {"delivered": "delivered_at", "read": "read_at"}.get(
                    str(r.get("state")))
                if key and not m[key]:
                    m[key] = iso(Tick.next())
                    m["delivered_at"] = m["delivered_at"] or m[key]
                    n += 1
        return {"recorded": n}

    def unknown(self, name: str, with_: str) -> Refuse:
        return Refuse(422, {"detail": f"no thread named '{name}' with "
                                      f"{with_}: create it first (POST "
                                      f"/api/threads)", "unknown_thread": name})

    def find(self, a: str, b: str, name: str) -> dict[str, Any] | None:
        lo, hi = min(a, b), max(a, b)
        return next((t for t in self.threads.values()
                     if (t["lo"], t["hi"], t["thread"]) == (lo, hi, name)), None)

    def tjson(self, t: dict[str, Any], me: str) -> dict[str, Any]:
        peer = t["hi"] if t["lo"] == me else t["lo"]
        return {"id": str(t["n"]), "with": peer,
                "peer_owner": "o-" + self.orgs.get(peer, {}).get("fp", "")[:12],
                "thread": t["thread"], "state": t["state"], "rev": t["rev"],
                "created_by": t["created_by"], "created_at": t["created_at"],
                "state_by": t["state_by"], "state_at": t["state_at"]}

    def logged(self, t: dict[str, Any]) -> None:
        """Both addresses' logs: the thread's entry moves to the end."""
        for slug in {t["lo"], t["hi"]}:
            self.head[slug] = self.head.get(slug, 0) + 1
            self.log.setdefault(slug, {})[t["n"]] = (self.head[slug], None)

    def news(self, slug: str, after: int) -> dict[str, Any]:
        reset = after > self.head.get(slug, 0)
        start = 0 if reset else after
        entries = sorted((seq, n) for n, (seq, _) in
                         self.log.get(slug, {}).items() if seq > start)
        cursor, changes = start, []
        for seq, n in entries[:self.news_batch]:
            cursor = seq
            if n in self.threads:
                changes.append(self.tjson(self.threads[n], slug))
        out: dict[str, Any] = {"cursor": str(cursor), "changes": changes,
                               "more": len(entries) > self.news_batch}
        if reset:
            out["reset"] = True
        return out

    def send(self, frm: str, to: str, body: str, thread: str | None = None,
             mid: str | None = None, **extra: Any) -> dict[str, Any]:
        """The other side sends: into `thread`, or a plain message (whose
        `thread_id`, when given in `extra`, is opaque text as in 2.6)."""
        msg = {"id": mid or uuid.uuid4().hex, "to": to, "body": body, **extra}
        if thread is not None:
            msg["thread_id"] = thread
        return self.store(frm, msg, named=thread is not None)

    def store(self, frm: str, body: dict, named: bool) -> dict[str, Any]:
        to = str(body.get("to") or "").strip()
        name = None
        if named:
            name = body.get("thread_id")
            if name is None:
                refuse(422, "thread_id is required: the thread's name")
            if not valid_name(name):
                refuse(422, "thread_id must be a thread's name: 1 to 64 "
                            "characters, lowercase letters and digits in "
                            "groups joined by single hyphens")
        if to not in self.orgs:
            refuse(422, f"no org registered as {to!r}")
        if (frm, to) in self.blocked or (to, frm) in self.blocked:
            refuse(403, f"{to} does not take mail from {frm}", blocked=True)
        t = self.find(frm, to, str(name)) if named else None
        ref = body.get("thread_ref") if named else None
        if named and (t is None or (ref is not None and ref != str(t["n"]))):
            raise self.unknown(str(name), to)
        mid = str(body.get("id") or uuid.uuid4().hex)
        was = next((m for m in self.msgs if m["id"] == mid), None)
        if was is not None:
            if (was["from"], was["to"], was["thread_n"]) != \
                    (frm, to, t["n"] if t else None):
                refuse(409, "this message id is already used by another message")
            return {"id": mid, "received_at": was["received_at"],
                    "duplicate": True}
        at = iso(Tick.next())
        self.msgs.append({
            "n": len(self.msgs) + 1, "id": mid, "from": frm, "to": to,
            "body": str(body.get("body") or ""), "kind": body.get("kind"),
            "thread_id": body.get("thread_id"), "sent_at": body.get("sent_at"),
            "received_at": at, "attachments": body.get("attachments") or [],
            "state": "queued", "fetched_at": None, "delivered_at": None,
            "read_at": None, "thread_n": t["n"] if t else None})
        if t and t["state"] == "closed":  # a new message reopens it
            t.update(state="open", rev=t["rev"] + 1, state_by=frm, state_at=at)
            self.logged(t)
        return {"id": mid, "received_at": at, "duplicate": False}

    def pair_of(self, me: str, body: dict) -> tuple[str, str]:
        with_, name = body.get("with"), body.get("thread")
        if not isinstance(with_, str) or not _SLUG.fullmatch(with_):
            refuse(422, "with must be an address on this hub")
        if not valid_name(name):
            refuse(422, NAME_RULE)
        if with_ not in self.orgs:
            refuse(422, f"no org registered as {with_!r}")
        return str(with_), str(name)

    def create(self, me: str, with_: str, name: str,
               op: str | None = None) -> dict[str, Any]:
        return self.r_create(me, {"with": with_, "thread": name, "op": op})

    def r_create(self, me: str, body: dict) -> dict[str, Any]:
        with_, name = self.pair_of(me, body)
        op = body.get("op")
        if op is not None and not (isinstance(op, str) and
                                   re.fullmatch(r"[\x21-\x7e]{1,64}", op)):
            refuse(422, "op must be 1 to 64 printable ASCII characters "
                        "without spaces")
        was = self.find(me, with_, name)
        if was is not None:
            if op and was["op"] == op and was["created_by"] == me:
                return {"thread": self.tjson(was, me), "created": True,
                        "duplicate": True}
        if (me, with_) in self.blocked or (with_, me) in self.blocked:
            refuse(403, f"{with_} does not take mail from {me}", blocked=True)
        if was is not None:
            refuse(409, f"a thread named '{name}' already exists with {with_}",
                   thread=self.tjson(was, me))
        made_by_me = sum(1 for t in self.threads.values()
                         if t["created_by"] == me)
        if made_by_me >= self.new_per_minute:
            raise Refuse(429, {"detail": f"too many new threads: an address "
                                         f"makes at most {self.new_per_minute}"
                                         f" a minute", "retry_after": 42},
                         {"Retry-After": 42})
        at = iso(Tick.next())
        t = {"n": self.next_thread, "lo": min(me, with_), "hi": max(me, with_),
             "thread": name, "state": "open", "rev": 1, "created_by": me,
             "created_at": at, "state_by": me, "state_at": at, "op": op}
        self.next_thread += 1
        self.threads[t["n"]] = t
        self.logged(t)
        return {"thread": self.tjson(t, me), "created": True}

    def set_state(self, me: str, with_: str, name: str,
                  state: str) -> dict[str, Any]:
        return self.r_state(me, {"with": with_, "thread": name, "state": state})

    def r_state(self, me: str, body: dict) -> dict[str, Any]:
        with_, name = self.pair_of(me, body)
        state, if_rev = body.get("state"), body.get("if_rev")
        if state not in ("open", "closed"):
            refuse(422, "state must be open or closed")
        if (me, with_) in self.blocked or (with_, me) in self.blocked:
            refuse(403, f"{with_} does not take mail from {me}", blocked=True)
        t = self.find(me, with_, name)
        # `thread_ref`: the thread with that id, or none (mail hub b380479)
        ref = body.get("thread_ref")
        if t is None or (ref is not None and ref != str(t["n"])):
            raise self.unknown(name, with_)
        if t["state"] != state:
            if if_rev is not None and if_rev != t["rev"]:
                refuse(409, f"the thread changed since revision {if_rev}",
                       thread=self.tjson(t, me))
            t.update(state=state, rev=t["rev"] + 1, state_by=me,
                     state_at=iso(Tick.next()))
            self.logged(t)
        return {"thread": self.tjson(t, me)}

    def report(self, who: str, viewer: str, name: str, listening: bool,
               active_now: bool) -> None:
        """`who` reports its side of its thread `name` with `viewer`."""
        self.status[(who, viewer, name)] = {"listening": listening,
                                            "active_now": active_now}

    def r_list(self, me: str, q: dict) -> dict[str, Any]:
        state = q.get("state") or "all"
        if state not in ("open", "closed", "all"):
            refuse(422, "state must be open, closed or all")
        with_ = q.get("with") or ""
        if with_ and not _SLUG.fullmatch(with_):
            refuse(422, "with must be an address on this hub")
        try:
            limit = min(max(int(q.get("limit") or 100), 1), self.list_max)
        except ValueError:
            refuse(422, "limit must be a whole number")
        after = tuple((q.get("after") or " ").split(" ", 1))
        if q.get("after") and not (len(after) == 2 and valid_name(after[1])):
            refuse(422, "after is not a thread list cursor from this hub")
        needle = (q.get("q") or "").strip().lower()
        rows = []
        for t in self.threads.values():
            if me not in (t["lo"], t["hi"]):
                continue
            peer = t["hi"] if t["lo"] == me else t["lo"]
            if (with_ and peer != with_) or needle not in t["thread"] or \
                    (state != "all" and t["state"] != state) or \
                    (peer, t["thread"]) <= after:
                continue
            rows.append((peer, t["thread"], t))
        rows.sort(key=lambda r: (r[0], r[1]))
        out = []
        for peer, name, t in rows[:limit]:
            mine = [m for m in self.msgs if m["thread_n"] == t["n"]
                    and {m["from"], m["to"]} == {me, peer}]
            row = self.tjson(t, me)
            row["unread"] = sum(1 for m in mine
                                if m["to"] == me and not m["read_at"])
            row["last"] = self.envelope(mine[-1], True, ladder=True) \
                if mine else None
            row["status"] = self.status.get((peer, me, name)) \
                if t["state"] == "open" else None
            out.append(row)
        more = len(rows) > limit
        return {"slug": me, "threads": out,
                "after": f"{rows[limit - 1][0]} {rows[limit - 1][1]}"
                if more else None}

    def r_history(self, me: str, q: dict) -> dict[str, Any]:
        with_ = q.get("with") or ""
        if not with_:
            refuse(422, "with is required")
        scope: Any = None                 # None: the pair; an int; "main"
        asked = False
        if not self.old:                  # an older hub reads none of these
            main = q.get("main")
            if main not in (None, "", "0", "false", "1", "true"):
                refuse(422, "main must be 1 (the main conversation only)")
            name = q.get("thread") or ""
            if name and main in ("1", "true"):
                refuse(422, "give thread or main, not both")
            if name:
                if not valid_name(name):
                    refuse(422, NAME_RULE)
                t = self.find(me, with_, name)
                if t is None:
                    raise self.unknown(name, with_)
                scope = t["n"]
            elif main in ("1", "true"):
                scope = "main"
            asked = scope is not None or q.get("threads") in ("1", "true")
        rows = [m for m in self.msgs if {m["from"], m["to"]} == {me, with_}
                or (me == with_ and m["from"] == m["to"] == me)]
        if scope == "main":
            rows = [m for m in rows if m["thread_n"] is None]
        elif scope is not None:
            rows = [m for m in rows if m["thread_n"] == scope]

        def key(m: dict[str, Any]) -> tuple[int, int]:
            return _at_ms(m["received_at"]), m["n"]
        rows.sort(key=key, reverse=True)
        if q.get("before"):
            ms, n = (int(x) for x in q["before"].split("-"))
            rows = [m for m in rows if key(m) < (ms, n)]
        limit = min(max(int(q.get("limit") or 50), 1), 200)
        page = rows[:limit]
        return {"messages": [self.envelope(m, asked, ladder=True)
                             for m in page],
                "before": "%d-%d" % key(page[-1])
                if len(rows) > limit else None}

    def r_conversations(self, me: str) -> dict[str, Any]:
        last: dict[str, dict[str, Any]] = {}
        for m in self.msgs:
            if me in (m["from"], m["to"]):
                last[m["to"] if m["from"] == me else m["from"]] = m
        return {"slug": me, "conversations": [
            {"with": who, "unread": sum(
                1 for x in self.msgs if x["to"] == me and x["from"] == who
                and not x["read_at"]),
             "last": self.envelope(m, False, ladder=True)}
            for who, m in sorted(last.items(), key=lambda kv: -kv[1]["n"])]}


PEER = "ops.acme.a1b2c3"            # an org on the hubs
PAL = "pal.someone.d4e5f6"          # another address
_HUBS: list[FakeHub] = []


def track(hub: FakeHub) -> FakeHub:
    """Reset `hub` with the others on fresh()."""
    _HUBS.append(hub)
    return hub


def fresh() -> None:
    """A brand-new machine and brand-new hubs."""
    shutil.rmtree(ID_DIR, ignore_errors=True)
    os.environ.pop("MAILHUB_NAME", None)
    for hub in _HUBS:
        hub.reset()
    CLOCK.now = 1000.0
    CLOCK.stop_listening.clear()


def store(name: str) -> dict[str, Any]:
    """One identity as the binary stored it, {} when there is none."""
    path = os.path.join(ID_DIR, "clients.sqlite3")
    if not os.path.exists(path):
        return {}
    with contextlib.closing(sqlite3.connect(path)) as db:
        row = db.execute("select uid, slug from identities where name = ?", (name,)).fetchone()
        if not row:
            return {}
        hubs = [a for (a,) in db.execute(
            "select address from identity_hubs where name = ? order by position", (name,))]
        seen: dict[str, list[str]] = {}
        for hub, mid in db.execute(
                "select hub, id from seen_ids where name = ? order by hub, seq", (name,)):
            seen.setdefault(hub, []).append(mid)
    return {"uid": row[0], "slug": row[1], "hubs": hubs, "seen": seen}
