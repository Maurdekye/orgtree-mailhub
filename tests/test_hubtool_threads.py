"""hubtool and threads (mail hub 2.7.0) — docs/v2-additions.md, "Threads".

A thread is a named side conversation of two addresses on one hub; mail in no
thread is the main conversation. hubtool gained the thread on send, read and
history and a tool to list, create, close and reopen threads. Each of those
can go wrong in a way that costs mail or files it in the wrong conversation,
and those are what this suite pins:

  * A MESSAGE MEANT FOR A THREAD MUST NEVER BE SENT AS A PLAIN ONE. The plain
    send files it in the main conversation whatever it says about threads, so
    a fallback would put an answer where the other side does not look for
    it. An older hub and a thread the hub does not know are both refusals.
  * A THREAD IS NEVER MADE BY ACCIDENT. A malformed name costs no request, an
    unknown one is not created by a send.
  * ASKING FOR THREAD NEWS MUST NOT COST THE WAIT. Every poll asks (that is
    what makes the hub name a message's thread), and the hub then answers at
    once when a thread is made or closed. hub_wait must not come back early
    for that, and nothing may ask in a loop.
  * AN OLDER HUB IGNORES WHAT IT DOES NOT KNOW. It reads no poll body and no
    history filter, so asking it for one thread returns the whole
    conversation. hubtool must not ask it and present the answer as a thread.

    §1  every poll asks for thread news, and what that costs
    §2  reading shows the thread (hub_read, hub_wait, the listener's line)
    §3  sending into a thread
    §4  hub_history: one thread, the main conversation, the whole pair
    §5  hub_threads: list, create, close, reopen
    §6  the CLI verbs
    §7  what worked before still works, on a 2.7 hub and on an older one

Hermetic and self-contained: no socket, no packages, no v1 reference.
`urllib.request.urlopen` is replaced by a shim that serves FAKE HUBS from
memory (a 2.7 hub, and an older one that has no thread routes and ignores the
poll body and the history filters), so hubtool's real requests are what gets
exercised, and every one is recorded: method, URL, headers, JSON body.
hubtool's clock is a fake one that a parked poll moves on by the time it
waited, so the tests of waiting take no time.

    python tests/test_hubtool_threads.py [-v]
"""

from __future__ import annotations

import ast
import calendar
import email.message
import hashlib
import io
import json
import os
import re
import shutil
import sys
import tempfile
import threading
import time
import traceback
import urllib.error
import urllib.parse
import uuid
from typing import Any, Callable

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]
_HERE = os.path.dirname(os.path.abspath(__file__))
_REPO = os.path.normpath(os.path.join(_HERE, ".."))
sys.path.insert(0, _REPO)

NEW_URL = "http://new-hub.test:7370"       # a 2.7 hub: the bootstrap hub here
LOCAL_URL = "http://127.0.0.1:7370"        # a 2.7 hub that sorts first (local)
OLD_URL = "http://old-hub.test:7370"       # a 2.6 hub: no threads

_TMP = tempfile.mkdtemp(prefix="orgtree-hubtool-threads-")
os.environ["USERPROFILE"] = os.environ["HOME"] = os.path.join(_TMP, "home")
os.makedirs(os.environ["HOME"], exist_ok=True)
os.environ["MAILHUB_URL"] = NEW_URL
os.environ.pop("MAILHUB_NAME", None)

import hubtool                                                   # noqa: E402

hubtool._ID_DIR = os.path.join(_TMP, "home", ".orgtree", "hub-clients")
hubtool._LEGACY_ID = os.path.join(_TMP, "home", ".orgtree", "hub-client.json")

PASS = 0
FAIL: list[tuple[str, str]] = []
VERBOSE = "-v" in sys.argv


def bare(rows: list) -> list:
    """List rows without what names the thread on its hub (`ref`, `rev`,
    `refs`): the checks of what a row says of the thread itself."""
    return [{k: v for k, v in r.items() if k not in ("ref", "rev", "refs")}
            for r in rows]


def check(label: str, fn: Callable[[], None]) -> None:
    global PASS
    try:
        fn()
    except Exception:                                            # noqa: BLE001
        FAIL.append((label, traceback.format_exc()))
        print(f"  FAIL     {label}")
        if VERBOSE:
            print(traceback.format_exc())
        return
    PASS += 1
    print(f"  ok {PASS:3d}  {label}")


# ─────────────────────────────────────────────────────────── hubtool's clock
class CLOCK:
    """What hubtool reads as time.monotonic(). Nothing moves it but a fake
    hub that parks a poll (by the time it waited) and a test that says so."""
    now = 1000.0
    stop_listening = threading.Event()


class StopListening(BaseException):
    """Raised out of the listener's own sleep to end it."""


class _Time:
    """hubtool's `time`: the real module, except the clock it measures a
    wait by and the sleep of the listener's main loop."""

    def __getattr__(self, name: str) -> Any:
        return getattr(time, name)

    def monotonic(self) -> float:
        return CLOCK.now

    def sleep(self, seconds: float) -> None:                     # noqa: ARG002
        if CLOCK.stop_listening.is_set():
            raise StopListening()
        time.sleep(0.01)


hubtool.time = _Time()                         # type: ignore[assignment]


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
            return hubtool._at_ms(m["received_at"]), m["n"]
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


NEW = FakeHub(NEW_URL, "new-hub")
LOCAL = FakeHub(LOCAL_URL, "local-hub")
OLD = FakeHub(OLD_URL, "old-hub", old=True)
HUBS = [NEW, LOCAL, OLD]


def _urlopen(req: Any, timeout: Any = None) -> _Resp:
    for hub in HUBS:
        if req.full_url.startswith(hub.url + "/"):
            return hub.serve(req, timeout)
    raise urllib.error.URLError(f"no hub at {req.full_url}")


hubtool.urllib.request.urlopen = _urlopen      # type: ignore[assignment]

PEER = "ops.acme.a1b2c3"            # an org on the hubs
PAL = "pal.someone.d4e5f6"          # another address


# ───────────────────────────────────────────────────────────── the harness
def fresh() -> None:
    """A brand-new machine, brand-new hubs, a process that knows nothing."""
    shutil.rmtree(hubtool._ID_DIR, ignore_errors=True)
    try:
        os.remove(hubtool._LEGACY_ID)
    except OSError:
        pass
    hubtool._CUR.clear()
    os.environ.pop("MAILHUB_NAME", None)
    hubtool._THREAD_CURSORS.clear()
    hubtool._THREAD_HUBS.clear()
    hubtool._CLIENT_KINDS_HUBS.clear()
    with hubtool._RC_LOCK:
        hubtool._RC_RETRY.clear()
    for hub in HUBS:
        hub.reset()
    CLOCK.now = 1000.0
    CLOCK.stop_listening.clear()


def identity(name: str, *hubs: FakeHub) -> str:
    """This process becomes the session `name`, registered through hubtool
    on `hubs` (none: the bootstrap hub, NEW). Its address."""
    d = hubtool._ident(name)
    if hubs:
        d["hubs"] = [h.url for h in hubs]
        hubtool._save_ident(str(d["name"]), d)
    out = hubtool.register(name)
    assert "error" not in out and all(
        "error" not in v for v in out["hubs"].values()), out
    for hub in hubs or (NEW,):
        hub.requests.clear()
    return str(d["slug"])


def uid_of(name: str) -> str:
    return str(hubtool._load_ident(name)["uid"])


def tool(name: str, **args: Any) -> Any:
    return json.loads(hubtool.dispatch(name, args))


def cli(*argv: str) -> tuple[int, str]:
    saved = sys.stdout
    sys.stdout = io.StringIO()
    try:
        rc = hubtool.cli(list(argv))
        return rc, sys.stdout.getvalue()
    finally:
        sys.stdout = saved


def calls(hub: FakeHub, path: str | None = None) -> list[dict[str, Any]]:
    return [r for r in hub.requests if path is None or r["path"] == path]


def seen(hub: FakeHub) -> list[str]:
    return [f"{r['method']} {r['path']}" for r in hub.requests]


def plain_sends() -> list[dict[str, Any]]:
    """Every request to the plain send, on any hub."""
    return [r for hub in HUBS for r in calls(hub, "/api/send")]


def ids(page: dict[str, Any]) -> list[str]:
    return [r["id"] for r in page.get("messages", [])]


def old_fmt(m: dict[str, Any], hub: str | None = None) -> str:
    """The listener's line as hubtool printed it before threads."""
    via = f" via {hub}" if hub else ""
    att = m.get("attachments") or []
    extra = ""
    if att:
        extra = ("\n  [attached: "
                 + ", ".join(f"{a.get('name')} (id {a.get('id')})" for a in att)
                 + " — download: hubtool.py fetch <your-name> <id> [dir], "
                   "or the hub_fetch tool]")
    return (f"[hub mail from {m.get('from')} at {m.get('received_at')}"
            f"{via}] " + str(m.get("body") or "").replace("\n", "\n  ") + extra)


def listen_until(name: str, done: Callable[[str], bool],
                 timeout: float = 20.0) -> str:
    """Run the real listener in this process until `done(what it printed)`,
    then stop it and wait for its threads. What it printed."""
    chunks: list[str] = []

    class Out:
        def write(self, s: str) -> int:
            chunks.append(s)
            return len(s)

        def flush(self) -> None:
            pass

    def run() -> None:
        try:
            hubtool.listen(name)
        except StopListening:
            pass

    before = set(threading.enumerate())
    saved = sys.stdout
    sys.stdout = Out()                          # type: ignore[assignment]
    t = threading.Thread(target=run, daemon=True)
    try:
        t.start()
        deadline = time.time() + timeout
        while time.time() < deadline and not done("".join(chunks)):
            time.sleep(0.01)
        CLOCK.stop_listening.set()
        t.join(10.0)
        for other in set(threading.enumerate()) - before - {t}:
            other.join(10.0)
    finally:
        sys.stdout = saved
        CLOCK.stop_listening.clear()
    return "".join(chunks)


# ══════════════════════════════════════════════════════════════════════ §1
def sec_poll() -> None:
    print("\n§1  every poll asks for thread news, and what that costs")

    def _the_body_carries_the_cursor_and_the_answer_moves_it():
        fresh()
        me = identity("poll-cursor")
        NEW.add(PEER)
        NEW.create(PEER, me, "release-notes")
        out = hubtool.poll(0.0)
        req = calls(NEW, "/api/poll")[-1]
        assert req["method"] == "POST" and req["raw_query"] == "wait=0.0", req
        assert req["json"] == {"threads": {me: ""}}, req["json"]
        assert req["headers"]["x-org-auth"] == f"{me}:{uid_of('poll-cursor')}"
        assert req["headers"]["content-type"] == "application/json", req
        news = out["threads"][me]
        assert [c["thread"] for c in news["changes"]] == ["release-notes"]
        assert hubtool._THREAD_CURSORS == {(NEW_URL, me): news["cursor"]}, \
            hubtool._THREAD_CURSORS
        hubtool.poll(0.0)
        assert calls(NEW, "/api/poll")[-1]["json"] == \
            {"threads": {me: news["cursor"]}}, "the next poll sends the cursor"
        NEW.set_state(PEER, me, "release-notes", "closed")
        out = hubtool.poll(0.0)
        closed = out["threads"][me]
        assert [c["state"] for c in closed["changes"]] == ["closed"], closed
        assert closed["cursor"] != news["cursor"]
        hubtool.poll(0.0)
        assert calls(NEW, "/api/poll")[-1]["json"] == \
            {"threads": {me: closed["cursor"]}}
    check("poll · the JSON body is {\"threads\": {<own address>: <cursor>}}, "
          "\"\" at first, and each answer's cursor is what the next poll sends",
          _the_body_carries_the_cursor_and_the_answer_moves_it)

    def _a_cursor_is_one_address_on_one_hub():
        fresh()
        me = identity("two-hubs", LOCAL, NEW)
        NEW.add(PEER)
        NEW.create(PEER, me, "only-on-new")
        hubtool.poll(0.0, hub=LOCAL_URL)
        hubtool.poll(0.0, hub=NEW_URL)
        assert hubtool._THREAD_CURSORS == {(LOCAL_URL, me): "0",
                                           (NEW_URL, me): "1"}, \
            hubtool._THREAD_CURSORS
        other = identity("someone-else")       # the same process, another name
        hubtool.poll(0.0)
        assert calls(NEW, "/api/poll")[-1]["json"] == {"threads": {other: ""}}, \
            "another identity must start from the beginning, not from the " \
            "first one's cursor"
        assert hubtool._THREAD_CURSORS[(NEW_URL, me)] == "1"
    check("poll · a cursor is kept per hub and per address",
          _a_cursor_is_one_address_on_one_hub)

    def _thread_news_does_not_end_hub_wait():
        fresh()
        me = identity("waiter")
        NEW.add(PEER)
        NEW.create(PEER, me, "ops")             # news for the first poll

        def mail_after_seven_seconds(hub: FakeHub) -> None:
            CLOCK.now += 7
            hub.send(PEER, me, "into the thread", thread="ops", mid="t1")
        NEW.script = [None, mail_after_seven_seconds]
        out = tool("hub_wait", timeout=30)
        polls = calls(NEW, "/api/poll")
        assert len(polls) == 2, seen(NEW)
        assert [p["raw_query"] for p in polls] == ["wait=30.0", "wait=30.0"], \
            polls
        assert [p["json"]["threads"][me] for p in polls] == ["", "1"], polls
        assert [p["timeout"] for p in polls] == [40.0, 40.0], polls
        assert [(m["from"], m.get("thread"), m["body"])
                for m in out["messages"]] == [(PEER, "ops", "into the thread")], (
            f"the answer that only said a thread was made ended the wait "
            f"with nothing: {out}")
        assert calls(NEW, "/api/ack")[-1]["json"] == {"ids": ["t1"]}
        assert calls(NEW, "/api/receipts")[-1]["json"] == \
            {"receipts": [{"id": "t1", "state": "read"}]}
    check("poll · an answer that carries only thread news does not end "
          "hub_wait: the hub is asked again for the rest of the wait, and the "
          "mail that comes then is returned",
          _thread_news_does_not_end_hub_wait)

    def _the_first_deadline_bounds_it():
        fresh()
        me = identity("flapping")
        NEW.add(PEER)
        NEW.create(PEER, me, "busy")

        def ten_seconds_then_a_change(hub: FakeHub) -> None:
            CLOCK.now += 10
            now = hub.find(PEER, me, "busy")["state"]
            hub.set_state(PEER, me, "busy",
                          "closed" if now == "open" else "open")
        NEW.script = [ten_seconds_then_a_change] * 10
        out = tool("hub_wait", timeout=30)
        polls = calls(NEW, "/api/poll")
        assert [p["raw_query"] for p in polls] == \
            ["wait=30.0", "wait=20.0", "wait=10.0"], (
            f"each new poll asks for what is left of the first 30 seconds "
            f"and the last one ends at the deadline: {polls}")
        assert [p["timeout"] for p in polls] == [40.0, 30.0, 20.0], polls
        assert out == {"messages": []}, out
        assert len(NEW.script) == 7, "no poll after the deadline"
    check("poll · thread news keeps coming: the polls together never wait "
          "longer than the caller asked, and then the wait ends empty",
          _the_first_deadline_bounds_it)

    def _hub_read_asks_once():
        fresh()
        me = identity("reader-once")
        NEW.add(PEER)
        NEW.create(PEER, me, "ops")
        out = tool("hub_read")
        assert out == {"messages": []}, out
        assert len(calls(NEW, "/api/poll")) == 1, seen(NEW)
        assert calls(NEW, "/api/poll")[0]["raw_query"] == "wait=0.0"
    check("poll · hub_read does not wait: one poll, even when it brings only "
          "thread news", _hub_read_asks_once)

    def _more_is_asked_again_at_once():
        fresh()
        me = identity("backlog")
        NEW.add(PEER)
        for i in range(5):
            NEW.create(PEER, me, f"topic-{i}")
        NEW.news_batch = 2
        out = tool("hub_wait", timeout=5)
        polls = calls(NEW, "/api/poll")
        assert [p["json"]["threads"][me] for p in polls] == \
            ["", "2", "4", "5"], polls
        assert out == {"messages": []} and CLOCK.now == 1005.0, (out, CLOCK.now)
        # `more` alone is news too: a batch whose threads were all removed
        # between the hub's two reads carries no change and still continues
        fresh()
        me = identity("backlog-of-nothing")

        def empty_batch(hub: FakeHub, who: str, body: Any) -> Any:
            if body["threads"][who] != "":
                return None
            return {"name": hub.name, "messages": [], "receipts": [],
                    "roster": hub.roster(),
                    "threads": {who: {"cursor": "500", "changes": [],
                                      "more": True}}}
        NEW.poll_override = empty_batch
        NEW.head[me] = 500
        out = tool("hub_wait", timeout=5)
        assert [p["json"]["threads"][me] for p in calls(NEW, "/api/poll")] == \
            ["", "500"], seen(NEW)
        assert out == {"messages": []} and CLOCK.now == 1005.0, (out, CLOCK.now)
    check("poll · a backlog of thread news (more: true) is read through, "
          "then the hub is waited on", _more_is_asked_again_at_once)

    def _mail_with_thread_news_is_returned_at_once():
        fresh()
        me = identity("both-at-once")
        NEW.add(PEER)
        NEW.create(PEER, me, "ops")
        NEW.send(PEER, me, "made and written in one go", thread="ops", mid="b1")
        out = tool("hub_wait", timeout=30)
        assert [(m.get("thread"), m["body"]) for m in out["messages"]] == \
            [("ops", "made and written in one go")], out
        assert len(calls(NEW, "/api/poll")) == 1 and CLOCK.now == 1000.0, (
            f"an answer that carries mail is the answer, thread news or "
            f"not: {seen(NEW)}")
        assert hubtool._THREAD_CURSORS[(NEW_URL, me)] == "1"
    check("poll · an answer with mail AND thread news is returned at once, "
          "its cursor kept", _mail_with_thread_news_is_returned_at_once)

    def _a_restored_hub_resets_the_cursor():
        fresh()
        me = identity("restored")
        NEW.add(PEER)
        NEW.create(PEER, me, "ops")
        hubtool._THREAD_CURSORS[(NEW_URL, me)] = "999"   # from another history
        out = hubtool.poll(0.0)
        assert out["threads"][me].get("reset") is True, out["threads"]
        assert hubtool._THREAD_CURSORS[(NEW_URL, me)] == "1"
    check("poll · a cursor from another history (reset: true) is replaced by "
          "the hub's", _a_restored_hub_resets_the_cursor)

    def _a_refused_cursor_is_not_sent_for_ever():
        fresh()
        me = identity("bad-cursor")
        NEW.add(PEER)
        NEW.send(PEER, me, "must still arrive")
        hubtool._THREAD_CURSORS[(NEW_URL, me)] = "not-a-cursor"
        try:
            hubtool.poll(0.0)
            raise AssertionError("the fake hub accepted a malformed cursor")
        except urllib.error.HTTPError as e:
            assert e.code == 422, e
        assert (NEW_URL, me) not in hubtool._THREAD_CURSORS, \
            "a cursor the hub refuses would be refused on every later poll " \
            "too: the listener would never hear mail again"
        out = tool("hub_read")
        assert [m["body"] for m in out["messages"]] == ["must still arrive"]
        assert calls(NEW, "/api/poll")[-1]["json"] == {"threads": {me: ""}}
    check("poll · a cursor the hub refuses (422) is dropped, so the next "
          "poll starts over and mail keeps arriving",
          _a_refused_cursor_is_not_sent_for_ever)

    def _news_without_a_new_cursor_is_not_asked_in_a_loop():
        fresh()
        me = identity("stuck")
        NEW.add(PEER)

        def stuck(hub: FakeHub, who: str, body: Any) -> Any:
            if not (isinstance(body, dict) and body.get("threads")):
                return None               # a plain poll: the hub's own answer
            return {"name": hub.name, "messages": [], "receipts": [],
                    "roster": hub.roster(),
                    "threads": {who: {"cursor": body["threads"][who],
                                      "changes": [{"thread": "x"}],
                                      "more": False}}}
        NEW.poll_override = stuck
        hubtool._THREAD_CURSORS[(NEW_URL, me)] = "7"
        out = tool("hub_wait", timeout=20)
        polls = calls(NEW, "/api/poll")
        assert [p["json"] for p in polls] == [{"threads": {me: "7"}}, {}], (
            f"a hub that tells news without moving its cursor tells the same "
            f"at once, every time: the rest of the wait asks for mail only: "
            f"{polls}")
        assert out == {"messages": []} and CLOCK.now == 1020.0, (out, CLOCK.now)
    check("poll · a hub that tells thread news without moving its cursor is "
          "not asked in a loop", _news_without_a_new_cursor_is_not_asked_in_a_loop)

    def _an_older_hub_is_polled_as_always():
        fresh()
        me = identity("on-old", OLD)
        OLD.add(PEER)
        out = tool("hub_wait", timeout=10)
        polls = calls(OLD, "/api/poll")
        assert len(polls) == 1 and polls[0]["raw_query"] == "wait=10.0", polls
        assert polls[0]["json"] == {"threads": {me: ""}}, \
            "the body is sent to every hub: an older one never reads it"
        assert out == {"messages": []} and CLOCK.now == 1010.0, (out, CLOCK.now)
        assert hubtool._THREAD_CURSORS == {}, hubtool._THREAD_CURSORS
        OLD.send(PEER, me, "plain as ever")
        out = tool("hub_read")
        assert out == {"messages": [{"from": PEER, "body": "plain as ever",
                                     "received_at": OLD.msgs[-1]["received_at"]}]}
        assert "threads" not in hubtool.poll(0.0)
    check("poll · an older hub answers without `threads`: one poll for the "
          "whole wait, no cursor kept, mail as before",
          _an_older_hub_is_polled_as_always)


# ══════════════════════════════════════════════════════════════════════ §2
def sec_read() -> None:
    print("\n§2  reading shows the thread")

    def setup(name: str, *hubs: FakeHub) -> str:
        fresh()
        me = identity(name, *hubs)
        for hub in hubs or (NEW,):
            hub.add(PEER)
        return me

    def _hub_read_rows_say_the_thread():
        me = setup("row-reader")
        NEW.create(me, PEER, "release-notes")
        NEW.send(PEER, me, "in the thread", thread="release-notes", mid="r1")
        NEW.send(PEER, me, "in the main conversation", mid="r2")
        # a client that knows no threads wrote the same text as `thread_id`
        # on a plain send: opaque, and the message is in the main conversation
        NEW.send(PEER, me, "not in it either", mid="r3",
                 thread_id="release-notes")
        out = tool("hub_read")
        rows = out["messages"]
        assert [r["body"] for r in rows] == ["in the thread",
                                             "in the main conversation",
                                             "not in it either"], rows
        assert rows[0] == {"from": PEER, "thread": "release-notes",
                           "body": "in the thread",
                           "received_at": NEW.msgs[0]["received_at"]}, rows[0]
        assert list(rows[0]) == ["from", "thread", "body", "received_at"]
        assert rows[1] == {"from": PEER, "body": "in the main conversation",
                           "received_at": NEW.msgs[1]["received_at"]}, rows[1]
        assert "thread" not in rows[2], (
            f"`thread_id` is the sender's own text: a message is in a thread "
            f"only when the hub says `thread`: {rows[2]}")
        assert tool("hub_read") == {"messages": []}
    check("read · hub_read rows carry `thread` for mail the hub filed in one, "
          "and only for that (never from `thread_id`)",
          _hub_read_rows_say_the_thread)

    def _fmt_prints_the_thread():
        at = "2026-12-03T10:00:01.000Z"
        m = {"id": "x", "from": PEER, "received_at": at, "thread": "ops",
             "body": "line one\nline two"}
        assert hubtool.fmt(m) == \
            f"[hub mail from {PEER} in thread ops at {at}] line one\n  line two"
        assert hubtool.fmt(m, hub=NEW_URL) == (
            f"[hub mail from {PEER} in thread ops at {at} via {NEW_URL}] "
            f"line one\n  line two")
        files = [{"id": "a1", "name": "notes.txt"}]
        for plain in ({"id": "x", "from": PEER, "received_at": at, "body": "hi"},
                      {"id": "x", "from": PEER, "received_at": at, "body": "hi",
                       "thread_id": "ops"},
                      {"id": "x", "from": PEER, "received_at": at, "body": "hi",
                       "thread": None, "thread_id": None},
                      {"id": "x", "from": PEER, "received_at": at,
                       "body": "a\nb", "attachments": files}):
            for hub in (None, NEW_URL):
                assert hubtool.fmt(plain, hub=hub) == old_fmt(plain, hub), plain
        with_file = dict(m, attachments=files)
        assert hubtool.fmt(with_file).startswith(
            f"[hub mail from {PEER} in thread ops at {at}] line one")
        assert "notes.txt (id a1)" in hubtool.fmt(with_file)
    check("read · the listener's line says `in thread <name>` for thread "
          "mail, and is byte for byte what it was for all other mail",
          _fmt_prints_the_thread)

    def _the_listener_prints_it():
        me = setup("ear")
        NEW.park_real, NEW.polls_left = 0.02, 100000
        NEW.create(PEER, me, "release-notes")
        NEW.send(PEER, me, "first\nsecond line", thread="release-notes", mid="l1")
        NEW.send(PEER, me, "outside any thread", mid="l2")
        printed = listen_until("ear", lambda text: "outside any thread" in text)
        lines = printed.splitlines()
        assert lines[0] == f"listening as {me} on {NEW_URL} …", lines[:1]
        assert (f"[hub mail from {PEER} in thread release-notes at "
                f"{NEW.msgs[0]['received_at']}] first") in lines, printed
        assert "  second line" in lines, printed
        assert (f"[hub mail from {PEER} at {NEW.msgs[1]['received_at']}] "
                f"outside any thread") in lines, printed
        assert printed.count("[hub mail from") == 2, printed
        assert all(m["state"] == "fetched" and m["delivered_at"]
                   for m in NEW.msgs), NEW.msgs
        assert not os.path.exists(hubtool._id_path("ear") + ".listening")
    check("read · the real listener prints thread mail with its thread, "
          "acks it and reports it delivered", _the_listener_prints_it)

    def _thread_news_prints_nothing():
        me = setup("quiet-ear")
        NEW.park_real, NEW.polls_left = 0.02, 100000
        NEW.create(PEER, me, "one")

        def later(hub: FakeHub) -> None:
            hub.create(PEER, me, "two")
            hub.set_state(PEER, me, "one", "closed")
        NEW.script = [None, None, later]
        printed = listen_until(
            "quiet-ear", lambda _: len(calls(NEW, "/api/poll")) >= 6)
        assert printed.splitlines() == [f"listening as {me} on {NEW_URL} …"], \
            printed
        assert hubtool._THREAD_CURSORS[(NEW_URL, me)] == "3", \
            hubtool._THREAD_CURSORS
    check("read · threads made and closed while listening print nothing "
          "and move the cursor", _thread_news_prints_nothing)

    def _several_hubs_say_thread_and_hub():
        me = setup("multi-reader", LOCAL, NEW)
        NEW.create(PEER, me, "ops")
        NEW.send(PEER, me, "via new, in ops", thread="ops")
        LOCAL.send(PEER, me, "via local, main")
        rows = tool("hub_read")["messages"]
        assert rows == [
            {"from": PEER, "body": "via local, main",
             "received_at": LOCAL.msgs[0]["received_at"], "hub": LOCAL_URL},
            {"from": PEER, "thread": "ops", "body": "via new, in ops",
             "received_at": NEW.msgs[0]["received_at"], "hub": NEW_URL}], rows
        NEW.send(PEER, me, "again", thread="ops")
        line = hubtool.fmt(hubtool.poll(0.0, hub=NEW_URL)["messages"][0],
                           hub=NEW_URL)
        assert line == (f"[hub mail from {PEER} in thread ops at "
                        f"{NEW.msgs[-1]['received_at']} via {NEW_URL}] again")
    check("read · on several hubs a row says its thread and its hub",
          _several_hubs_say_thread_and_hub)


# ══════════════════════════════════════════════════════════════════════ §3
def sec_send() -> None:
    print("\n§3  sending into a thread")

    def setup(name: str, *hubs: FakeHub) -> str:
        fresh()
        me = identity(name, *hubs)
        for hub in hubs or (NEW,):
            hub.add(PEER)
        return me

    def _the_thread_send_and_never_the_plain_one():
        me = setup("sender")
        NEW.create(PEER, me, "release-notes")
        out = tool("hub_send", to=PEER, body="in here", thread="release-notes")
        assert seen(NEW) == ["POST /api/threads/send"], seen(NEW)
        sent = calls(NEW, "/api/threads/send")[0]["json"]
        assert set(sent) == {"id", "to", "body", "thread_id", "sent_at"}, sent
        assert (sent["to"], sent["body"], sent["thread_id"]) == \
            (PEER, "in here", "release-notes"), sent
        assert re.fullmatch(r"[0-9a-f]{32}", sent["id"]), sent
        assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", sent["sent_at"])
        assert out == {"id": sent["id"], "duplicate": False,
                       "received_at": NEW.msgs[-1]["received_at"],
                       "thread": "release-notes"}, out
        assert NEW.msgs[-1]["thread_n"] == NEW.find(me, PEER, "release-notes")["n"]
        assert plain_sends() == []
    check("send · hub_send with `thread` is POST /api/threads/send with the "
          "name as `thread_id`, and no /api/send",
          _the_thread_send_and_never_the_plain_one)

    def _a_closed_thread_is_reopened_by_the_hub():
        me = setup("reopener")
        NEW.create(me, PEER, "done")
        NEW.set_state(PEER, me, "done", "closed")
        out = tool("hub_send", to=PEER, body="one more thing", thread="done")
        assert "error" not in out and out["thread"] == "done", out
        t = NEW.find(me, PEER, "done")
        assert (t["state"], t["state_by"]) == ("open", me), t
    check("send · a message into a closed thread goes through (the hub "
          "reopens it)", _a_closed_thread_is_reopened_by_the_hub)

    def _an_unknown_thread_is_refused_not_made():
        me = setup("typo")
        NEW.create(me, PEER, "release-notes")
        out = tool("hub_send", to=PEER, body="lost?", thread="release-note")
        err = out.get("error", "")
        assert set(out) == {"error"}, out
        assert "no thread named 'release-note'" in err and PEER in err, err
        assert "hub_threads" in err and "action=create" in err, err
        assert "nothing was sent" in err, err
        assert seen(NEW) == ["POST /api/threads/send"], seen(NEW)
        assert plain_sends() == [], "an unknown thread must not become a " \
                                    "plain message"
        assert NEW.msgs == [], NEW.msgs
        assert [t["thread"] for t in NEW.threads.values()] == \
            ["release-notes"], "a send must never make a thread"
    check("send · a thread the hub does not know: an error that names "
          "hub_threads action=create, nothing sent, nothing created",
          _an_unknown_thread_is_refused_not_made)

    def _an_older_hub_is_refused_not_sent_plain():
        me = setup("old-sender", OLD)
        out = tool("hub_send", to=PEER, body="for the thread",
                   thread="release-notes")
        err = out.get("error", "")
        assert set(out) == {"error"}, out
        assert "2.7.0" in err and OLD_URL in err and "no threads" in err, err
        assert "nothing was sent" in err, err
        assert seen(OLD) == ["POST /api/threads/send"], seen(OLD)
        assert plain_sends() == [], (
            "a message meant for a thread went out as a plain one on a hub "
            "without threads: the other side reads it in the main "
            "conversation")
        assert OLD.msgs == [], OLD.msgs
        # the same hub still takes plain mail
        ok = tool("hub_send", to=PEER, body="plain")
        assert ok.get("duplicate") is False and "thread" not in ok, ok
    check("send · an older hub (no thread route, 404): an error that says "
          "so, and the message is NOT sent as a plain one",
          _an_older_hub_is_refused_not_sent_plain)

    def _a_malformed_name_costs_no_request():
        setup("grammar")
        for bad in ("Release-Notes", "a--b", "-a", "a-", "a_b", "a.b",
                    "release notes", "é", "a" * 65, "a\nb", "a/b"):
            out = tool("hub_send", to=PEER, body="x", thread=bad)
            assert set(out) == {"error"} and "not a thread's name" in \
                out["error"], (bad, out)
        assert all(hub.requests == [] for hub in HUBS), \
            [seen(hub) for hub in HUBS]
        for good in ("a", "0", "v2-7-0", "a" * 64, "  padded  "):
            NEW.requests.clear()
            out = tool("hub_send", to=PEER, body="x", thread=good)
            assert seen(NEW) == ["POST /api/threads/send"], (good, seen(NEW))
            assert calls(NEW)[0]["json"]["thread_id"] == good.strip()
            assert "no thread named" in out["error"], (good, out)
        assert plain_sends() == []
    check("send · a malformed thread name is refused here, with no request "
          "at all; a well-formed one is the hub's to judge",
          _a_malformed_name_costs_no_request)

    def _without_a_thread_nothing_changed():
        me = setup("plain-sender")
        for args in ({}, {"thread": ""}, {"thread": "   "}, {"thread": None}):
            NEW.requests.clear()
            out = tool("hub_send", to=PEER, body="as before", **args)
            assert seen(NEW) == ["POST /api/send"], (args, seen(NEW))
            sent = calls(NEW)[0]["json"]
            assert set(sent) == {"id", "to", "body", "sent_at"}, sent
            assert out == {"id": sent["id"], "duplicate": False,
                           "received_at": NEW.msgs[-1]["received_at"]}, out
            assert NEW.msgs[-1]["thread_n"] is None
        assert me and len(NEW.msgs) == 4
    check("send · without `thread` (or with an empty one) it is the plain "
          "send it always was: same route, same body, same result",
          _without_a_thread_nothing_changed)

    def _other_refusals_say_what_the_hub_said():
        me = setup("refused")
        NEW.create(me, PEER, "ops")
        NEW.blocked.add((PEER, me))
        out = tool("hub_send", to=PEER, body="x", thread="ops")
        assert out == {"error": f"{PEER} does not take mail from {me}"}, out
        NEW.blocked.clear()
        out = tool("hub_send", to="nobody.x.ffffff", body="x", thread="ops")
        assert out == {"error": "no org registered as 'nobody.x.ffffff'"}, out
        NEW.down = True
        try:
            hubtool._send(hubtool._ident(mint=False), PEER, "x", "ops")
            raise AssertionError("a hub that does not answer must raise, as "
                                 "it does for a plain send")
        except urllib.error.URLError:
            pass
        assert plain_sends() == [] and NEW.msgs == []
    check("send · any other refusal is the hub's own words; a hub that does "
          "not answer raises as for a plain send",
          _other_refusals_say_what_the_hub_said)

    def _several_hubs_the_one_that_has_the_thread():
        me = setup("multi-sender", LOCAL, NEW)
        NEW.create(PEER, me, "ops")             # on NEW only
        out = tool("hub_send", to=PEER, body="where it lives", thread="ops")
        assert out.get("via") == NEW_URL and out.get("thread") == "ops", out
        assert seen(LOCAL) == ["GET /api/roster", "POST /api/threads/send"]
        assert seen(NEW) == ["GET /api/roster", "POST /api/threads/send"]
        first = calls(LOCAL, "/api/threads/send")[0]["json"]
        assert first == calls(NEW, "/api/threads/send")[0]["json"], \
            "the hub that had no such thread wrote nothing: the next one " \
            "gets the same message, id and all"
        assert LOCAL.msgs == [] and len(NEW.msgs) == 1
        assert plain_sends() == []
        # once it is on the local hub too, the local hub takes it
        LOCAL.create(me, PEER, "ops")
        for hub in HUBS:
            hub.requests.clear()
        out = tool("hub_send", to=PEER, body="local now", thread="ops")
        assert out.get("via") == LOCAL_URL, out
        assert seen(NEW) == [], seen(NEW)
    check("send · several hubs: the message goes to the first hub that "
          "reaches the address AND has the thread",
          _several_hubs_the_one_that_has_the_thread)

    def _several_hubs_none_has_it():
        me = setup("multi-typo", LOCAL, NEW)
        out = tool("hub_send", to=PEER, body="x", thread="nowhere")
        err = out.get("error", "")
        assert set(out) == {"error"} and "no thread named 'nowhere'" in err
        assert LOCAL_URL in err and NEW_URL in err, err
        assert plain_sends() == [] and LOCAL.msgs == [] and NEW.msgs == []
        # an older hub first, the thread on the 2.7 hub behind it
        LOCAL.old = True
        NEW.create(PEER, me, "ops")
        out = tool("hub_send", to=PEER, body="past the old one", thread="ops")
        assert out.get("via") == NEW_URL, out
        # an older hub and a 2.7 hub without the thread: both are named
        out = tool("hub_send", to=PEER, body="x", thread="nowhere")
        err = out.get("error", "")
        assert "no thread named 'nowhere'" in err and \
            f"{LOCAL_URL} is older than mail hub 2.7.0" in err, err
        assert plain_sends() == [] and LOCAL.msgs == []
    check("send · several hubs: when none has the thread the error names "
          "them, older hubs too, and nothing is sent anywhere",
          _several_hubs_none_has_it)

    def _several_hubs_a_refusal_is_not_walked_around():
        me = setup("multi-blocked", LOCAL, NEW)
        LOCAL.create(me, PEER, "ops")
        NEW.create(me, PEER, "ops")
        LOCAL.blocked.add((PEER, me))
        out = tool("hub_send", to=PEER, body="x", thread="ops")
        assert out == {"error": f"{PEER} does not take mail from {me}",
                       "via": LOCAL_URL}, out
        assert calls(NEW, "/api/threads/send") == [], \
            "a block on one hub must not be walked around through another"
        # only a hub whose roster holds the address is asked
        LOCAL.blocked.clear()
        del LOCAL.orgs[PEER]
        for hub in HUBS:
            hub.requests.clear()
        out = tool("hub_send", to=PEER, body="y", thread="ops")
        assert out.get("via") == NEW_URL, out
        assert seen(LOCAL) == ["GET /api/roster"], seen(LOCAL)
        out = tool("hub_send", to="ghost.x.ffffff", body="z", thread="ops")
        assert "no hub on this identity's list knows" in out.get("error", "")
        assert plain_sends() == []
    check("send · several hubs: another refusal ends it there, and a hub "
          "that does not know the address is not asked",
          _several_hubs_a_refusal_is_not_walked_around)


# ══════════════════════════════════════════════════════════════════════ §4
WHOLE = ["m1", "a1", "m2", "a2", "b1", "a3", "m3", "b2"]
ALPHA = ["a1", "a2", "a3"]
BETA = ["b1", "b2"]
MAIN = ["m1", "m2", "m3"]


def talk(hub: FakeHub, me: str, peer: str = PEER, threads: bool = True) -> None:
    """One conversation on `hub`: mail in thread alpha, in thread beta and
    in no thread, interleaved, both directions. On a hub without threads it
    is all plain mail."""
    if threads:
        hub.create(peer, me, "alpha")
        hub.create(me, peer, "beta")
    for mid in WHOLE:
        frm = me if mid in ("m2", "a2", "b2") else peer
        name = {"a": "alpha", "b": "beta"}.get(mid[0]) if threads else None
        hub.send(frm, peer if frm == me else me, f"text {mid}", thread=name,
                 mid=mid)


def sec_history() -> None:
    print("\n§4  hub_history: one thread, the main conversation, the whole pair")

    def setup(name: str, *hubs: FakeHub) -> str:
        fresh()
        me = identity(name, *hubs)
        for hub in hubs or (NEW,):
            hub.add(PEER)
        return me

    def history_queries(hub: FakeHub) -> list[dict[str, str]]:
        return [r["query"] for r in calls(hub, "/api/history")]

    def _one_thread():
        me = setup("recall-thread")
        talk(NEW, me)
        out = tool("hub_history", peer=PEER, thread="alpha")
        assert ids(out) == ALPHA, ids(out)
        assert all(r["thread"] == "alpha" for r in out["messages"]), out
        assert history_queries(NEW) == [{"with": PEER, "thread": "alpha",
                                         "limit": "21"}], history_queries(NEW)
        assert out["thread"] == "alpha" and "main" not in out, out
        assert f"3 messages with {PEER} in thread alpha" in out["note"], out
        assert f"start of your mail with {PEER} in thread alpha" in out["note"]
        assert out["has_more"] is False and "errors" not in out, out
        assert seen(NEW) == ["GET /healthz", "GET /api/history"], (
            f"read-only: nothing is polled, acked or receipted: {seen(NEW)}")
    check("history · `thread` pages that thread only (thread=<name> on the "
          "wire), and every row says it", _one_thread)

    def _the_main_conversation():
        me = setup("recall-main")
        talk(NEW, me)
        for flag in (True, "true", "1", 1, "YES"):
            NEW.requests.clear()
            out = tool("hub_history", peer=PEER, main=flag)
            assert ids(out) == MAIN, (flag, ids(out))
            assert history_queries(NEW) == [{"with": PEER, "main": "1",
                                             "limit": "21"}], flag
            assert all("thread" not in r for r in out["messages"]), out
            assert out["main"] is True and "thread" not in out, out
            assert f"with {PEER} in the main conversation" in out["note"]
        for flag in (False, "", "0", "false", None, 0):
            out = tool("hub_history", peer=PEER, main=flag)
            assert ids(out) == WHOLE, (flag, ids(out))
        out = tool("hub_history", peer=PEER, main="perhaps")
        assert out == {"error": "main must be true or false"}, out
        assert me
    check("history · `main` pages the mail in no thread (main=1 on the "
          "wire); a value that is neither yes nor no is refused",
          _the_main_conversation)

    def _the_whole_pair_names_each_thread():
        me = setup("recall-all")
        talk(NEW, me)
        out = tool("hub_history", peer=PEER)
        assert ids(out) == WHOLE, ids(out)
        assert history_queries(NEW) == [{"with": PEER, "threads": "1",
                                         "limit": "21"}], history_queries(NEW)
        assert [r.get("thread") for r in out["messages"]] == \
            [None, "alpha", None, "alpha", "beta", "alpha", None, "beta"], out
        assert "thread" not in out and "main" not in out, out
        assert out["messages"][0] == {
            "id": "m1", "at": NEW.msgs[0]["received_at"],
            "direction": "received", "from": PEER, "to": me,
            "preview": "text m1", "chars": 7, "state": "queued"}, \
            f"a row outside every thread is what it was: {out['messages'][0]}"
        assert out["messages"][1] == {
            "id": "a1", "at": NEW.msgs[1]["received_at"],
            "direction": "received", "from": PEER, "to": me,
            "thread": "alpha", "preview": "text a1", "chars": 7,
            "state": "queued"}, out["messages"][1]
        assert "hub_send with thread" in out["note"], out["note"]
        assert seen(NEW) == ["GET /api/history"], \
            f"the whole pair needs no /healthz: {seen(NEW)}"
    check("history · with neither it is the whole pair, asked with "
          "threads=1, each row in a thread naming it",
          _the_whole_pair_names_each_thread)

    def _both_or_neither_peer():
        me = setup("recall-both")
        talk(NEW, me)
        NEW.requests.clear()
        out = tool("hub_history", peer=PEER, thread="alpha", main=True)
        assert set(out) == {"error"} and "not both" in out["error"], out
        out = tool("hub_history", peer=PEER, thread="Not A Name")
        assert "not a thread's name" in out.get("error", ""), out
        for args in ({"thread": "alpha"}, {"main": True}):
            out = tool("hub_history", **args)
            assert set(out) == {"error"} and "give peer" in out["error"], out
        assert NEW.requests == [], seen(NEW)
        listing = tool("hub_history")
        assert [c["with"] for c in listing["conversations"]] == [PEER], listing
        assert [r["raw_query"] for r in calls(NEW, "/api/conversations")] == \
            [""], "the list of conversations is asked as it always was"
    check("history · `thread` and `main` together, a malformed name, or "
          "either without `peer` are errors that cost no request",
          _both_or_neither_peer)

    def _a_cursor_belongs_to_its_scope():
        me = setup("recall-cursor")
        talk(NEW, me)
        NEW.create(me, PEER, "main")            # a thread NAMED main
        NEW.send(PEER, me, "in the thread called main", thread="main", mid="x1")
        NEW.send(me, PEER, "second there", thread="main", mid="x2")
        page = tool("hub_history", peer=PEER, thread="alpha", limit=2)
        assert ids(page) == ["a2", "a3"] and page["has_more"] is True, page
        cur = page["next_cursor"]
        assert f"peer={PEER}, thread=alpha and cursor={cur}" in page["note"]
        older = tool("hub_history", peer=PEER, thread="alpha", cursor=cur,
                     limit=2)
        assert ids(older) == ["a1"] and older["has_more"] is False, older
        for other in ({"thread": "beta"}, {"main": True}, {},
                      {"thread": "main"}):
            out = tool("hub_history", peer=PEER, cursor=cur, **other)
            assert "another conversation" in out.get("error", ""), (other, out)
        whole = tool("hub_history", peer=PEER, limit=2)["next_cursor"]
        main = tool("hub_history", peer=PEER, main=True, limit=2)
        named = tool("hub_history", peer=PEER, thread="main", limit=1)
        assert ids(main) == ["m2", "m3"] and ids(named) == ["x2"], (main, named)
        assert f"peer={PEER}, main=true and cursor=" in main["note"], main
        for cursor, args in ((whole, {"thread": "alpha"}),
                             (whole, {"main": True}),
                             (main["next_cursor"], {"thread": "main"}),
                             (named["next_cursor"], {"main": True}),
                             (main["next_cursor"], {})):
            out = tool("hub_history", peer=PEER, cursor=cursor, **args)
            assert "another conversation" in out.get("error", ""), (args, out)
        assert ids(tool("hub_history", peer=PEER, main=True,
                        cursor=main["next_cursor"])) == ["m1"]
        assert ids(tool("hub_history", peer=PEER, thread="main",
                        cursor=named["next_cursor"])) == ["x1"]
        assert ids(tool("hub_history", peer=PEER, cursor=whole)) == WHOLE, \
            "the whole pair's own cursor pages the whole pair"
        # the whole pair's cursor is the one hubtool always wrote
        assert hubtool._conv_tag(PEER) == \
            hashlib.sha256(PEER.encode()).hexdigest()[:8]
        assert len({hubtool._conv_tag(PEER), hubtool._conv_tag(PEER, "main"),
                    hubtool._conv_tag(PEER, main=True),
                    hubtool._conv_tag(PEER, "alpha")}) == 4
        other_peer = tool("hub_history", peer=PAL, thread="alpha", cursor=cur)
        assert "another conversation" in other_peer.get("error", "")
    check("history · a cursor pages the conversation it came from: one "
          "thread, the main conversation or the whole pair; a thread named "
          "`main` is a thread like any other", _a_cursor_belongs_to_its_scope)

    def _an_unknown_thread():
        me = setup("recall-unknown")
        talk(NEW, me)
        NEW.requests.clear()
        out = tool("hub_history", peer=PEER, thread="gamma")
        assert set(out) == {"error"}, out
        assert "no thread named 'gamma'" in out["error"] and \
            "hub_threads" in out["error"], out
        assert history_queries(NEW) == [{"with": PEER, "thread": "gamma",
                                         "limit": "21"}]
    check("history · a thread the hub does not know is an error that points "
          "at hub_threads", _an_unknown_thread)

    def _another_refusal_keeps_the_hubs_words():
        me = setup("recall-refused", LOCAL, NEW)
        LOCAL.create(me, PEER, "alpha")
        NEW.create(me, PEER, "alpha")
        LOCAL.send(PEER, me, "one", thread="alpha", mid="l1")
        # a refusal's body can be read once only, and it is looked at twice
        # here: is it `unknown_thread`, and then what does it say
        NEW.fail["/api/history"] = Refuse(422, {"detail": "the hub's own words"})
        out = tool("hub_history", peer=PEER, thread="alpha")
        assert ids(out) == ["l1"], out
        assert out["errors"] == {NEW_URL: "the hub's own words"}, out
        assert f"{NEW_URL} did not answer (the hub's own words)" in out["note"]
        LOCAL.fail["/api/history"] = Refuse(403, {"detail": "not for you"})
        out = tool("hub_history", peer=PEER, thread="alpha")
        assert out == {"error": f"{LOCAL_URL}: not for you; "
                                f"{NEW_URL}: the hub's own words"}, out
    check("history · any other refusal of a thread's page is told in the "
          "hub's own words", _another_refusal_keeps_the_hubs_words)

    def _an_older_hub_is_not_asked_for_a_scope():
        me = setup("recall-old", OLD)
        talk(OLD, me, threads=False)
        # why: asked for one thread, an older hub answers with everything
        raw = hubtool._call("/api/history?with=" + PEER + "&thread=alpha", None,
                            method="GET", hub=OLD_URL)
        assert [m["id"] for m in raw["messages"]] == WHOLE[::-1], \
            "the fake older hub must ignore the filter, as a 2.6 hub does"
        OLD.requests.clear()
        out = tool("hub_history", peer=PEER, thread="alpha")
        assert set(out) == {"error"}, (
            f"an older hub's whole conversation was shown as one thread: {out}")
        assert OLD_URL in out["error"] and "2.7.0" in out["error"], out
        assert seen(OLD) == ["GET /healthz"], seen(OLD)
        out = tool("hub_history", peer=PEER, main=True)
        assert set(out) == {"error"} and "2.7.0" in out["error"], out
        assert "hub_history without main" in out["error"], out
        assert calls(OLD, "/api/history") == [], seen(OLD)
        # the whole pair still works there, asked as on any hub
        out = tool("hub_history", peer=PEER)
        assert ids(out) == WHOLE and "errors" not in out, out
        assert all("thread" not in r for r in out["messages"]), out
        assert history_queries(OLD) == [{"with": PEER, "threads": "1",
                                         "limit": "21"}]
    check("history · an older hub ignores the filters, so it is never asked "
          "for a thread or for main; the whole pair works there as before",
          _an_older_hub_is_not_asked_for_a_scope)

    def _an_answer_that_is_not_the_thread_is_not_shown():
        # /healthz was right when it was asked, and this process keeps a
        # yes; the hub behind the address is now one that reads no filter
        me = setup("recall-fooled", NEW, OLD)
        talk(NEW, me)
        talk(OLD, me, threads=False)
        hubtool._THREAD_HUBS[OLD_URL] = (True, CLOCK.now)
        NEW.requests.clear()
        OLD.requests.clear()
        out = tool("hub_history", peer=PEER, thread="alpha")
        assert len(calls(OLD, "/api/history")) == 1, seen(OLD)
        assert ids(out) == ALPHA and out["hubs"] == [NEW_URL], (
            f"mail that the hub did not mark as the thread's was shown as "
            f"the thread: {ids(out)}")
        assert list(out["errors"]) == [OLD_URL] and \
            "2.7.0" in out["errors"][OLD_URL], out
        assert OLD_URL not in hubtool._THREAD_HUBS, \
            "the hub is asked for its features again next time"
        out = tool("hub_history", peer=PEER, thread="alpha")
        assert ids(out) == ALPHA and seen(OLD)[-1] == "GET /healthz", seen(OLD)
        fresh()
        me = identity("recall-fooled-alone", OLD)
        OLD.add(PEER)
        talk(OLD, me, threads=False)
        hubtool._THREAD_HUBS[OLD_URL] = (True, CLOCK.now)
        out = tool("hub_history", peer=PEER, thread="alpha")
        assert set(out) == {"error"} and "2.7.0" in out["error"], out
    check("history · a page asked for one thread whose messages do not say "
          "that thread is the whole pair from a hub that read no filter: it "
          "is not shown", _an_answer_that_is_not_the_thread_is_not_shown)

    def _several_hubs_one_older():
        me = setup("recall-mixed", NEW, OLD)
        talk(NEW, me)
        OLD.send(PEER, me, "plain mail on the old hub", mid="o1")
        NEW.requests.clear()
        OLD.requests.clear()
        out = tool("hub_history", peer=PEER, thread="alpha")
        assert ids(out) == ALPHA and out["hubs"] == [NEW_URL], out
        assert list(out["errors"]) == [OLD_URL] and \
            "2.7.0" in out["errors"][OLD_URL], out
        assert f"{OLD_URL} is older than mail hub 2.7.0" in out["note"], out
        assert "This is the start of your mail" in out["note"], (
            f"an older hub holds no thread mail, so nothing is missing from "
            f"a thread: {out['note']}")
        assert calls(OLD, "/api/history") == [], seen(OLD)
        out = tool("hub_history", peer=PEER, main=True)
        assert ids(out) == MAIN and out["hubs"] == [NEW_URL], out
        assert "hub_history without main" in out["errors"][OLD_URL], out
        assert "This is the start" not in out["note"] and \
            "The hubs that answered hold no older mail" in out["note"], (
            f"the older hub's mail is main-conversation mail and is not on "
            f"this page: {out['note']}")
        assert calls(OLD, "/api/history") == [], seen(OLD)
        out = tool("hub_history", peer=PEER)
        assert ids(out) == WHOLE + ["o1"] and "errors" not in out, out
        assert out["hubs"] == [NEW_URL, OLD_URL], out
    check("history · several hubs, one older: a thread and main come from "
          "the hubs with threads, the older one is named in `errors` and the "
          "note and not asked; the whole pair merges both",
          _several_hubs_one_older)

    def _several_hubs_with_threads():
        me = setup("recall-merge", LOCAL, NEW)
        LOCAL.create(me, PEER, "alpha")
        NEW.create(me, PEER, "alpha")
        NEW.create(me, PEER, "beta")            # beta on NEW only
        LOCAL.send(PEER, me, "one", thread="alpha", mid="l1")
        NEW.send(me, PEER, "two", thread="alpha", mid="n1")
        LOCAL.send(me, PEER, "three", thread="alpha", mid="l2")
        NEW.send(PEER, me, "in beta", thread="beta", mid="n2")
        out = tool("hub_history", peer=PEER, thread="alpha")
        assert ids(out) == ["l1", "n1", "l2"], out
        assert out["hubs"] == [LOCAL_URL, NEW_URL] and "errors" not in out
        out = tool("hub_history", peer=PEER, thread="beta")
        assert ids(out) == ["n2"] and out["hubs"] == [NEW_URL], out
        assert "errors" not in out and LOCAL_URL not in out["note"], (
            f"a hub that has no thread of that name holds no such mail: it "
            f"is not a failure: {out}")
        out = tool("hub_history", peer=PEER, thread="gamma")
        assert set(out) == {"error"} and LOCAL_URL in out["error"] and \
            NEW_URL in out["error"], out
        NEW.down = True
        out = tool("hub_history", peer=PEER, thread="alpha")
        assert ids(out) == ["l1", "l2"] and list(out["errors"]) == [NEW_URL]
        assert "did not answer" in out["note"] and \
            "This is the start" not in out["note"], out["note"]
    check("history · several hubs with threads: one thread is merged across "
          "them; a hub without that thread is passed over; one that does not "
          "answer is named", _several_hubs_with_threads)

    def _the_feature_is_asked_once():
        me = setup("recall-probe", NEW, OLD)
        talk(NEW, me)
        NEW.requests.clear()
        OLD.requests.clear()
        for _ in range(3):
            tool("hub_history", peer=PEER, thread="alpha")
            tool("hub_history", peer=PEER, main=True)
        assert len(calls(NEW, "/healthz")) == 1, seen(NEW)
        assert len(calls(OLD, "/healthz")) == 1, seen(OLD)
        assert "x-org-auth" not in calls(NEW, "/healthz")[0]["headers"], \
            "/healthz needs no secret, so none is sent"
        # an older hub is asked again after a minute: it may be upgraded
        # under a session that keeps running
        CLOCK.now += 59
        tool("hub_history", peer=PEER, thread="alpha")
        assert len(calls(OLD, "/healthz")) == 1
        CLOCK.now += 2
        tool("hub_history", peer=PEER, thread="alpha")
        assert len(calls(OLD, "/healthz")) == 2, seen(OLD)
        OLD.old = False                         # upgraded to 2.7
        OLD.create(me, PEER, "alpha")
        OLD.send(PEER, me, "after the upgrade", thread="alpha", mid="u1")
        CLOCK.now += 61
        out = tool("hub_history", peer=PEER, thread="alpha")
        assert ids(out) == ALPHA + ["u1"] and "errors" not in out, out
        CLOCK.now += 100000
        tool("hub_history", peer=PEER, thread="alpha")
        assert len(calls(OLD, "/healthz")) == 3 and \
            len(calls(NEW, "/healthz")) == 1, "a yes is kept for the process"
        # a hub that did not answer is asked again the next time
        hubtool._THREAD_HUBS.clear()
        NEW.down = True
        out = tool("hub_history", peer=PEER, thread="alpha")
        assert ids(out) == ["u1"] and "did not answer" in out["note"], out
        NEW.down = False
        out = tool("hub_history", peer=PEER, thread="alpha")
        assert ids(out) == ALPHA + ["u1"], out
    check("history · a hub's features are asked once (GET /healthz, no "
          "secret) and kept; a no is asked again after a minute, a failure "
          "the next time", _the_feature_is_asked_once)


# ══════════════════════════════════════════════════════════════════════ §5
def sec_threads() -> None:
    print("\n§5  hub_threads: list, create, close, reopen")

    def setup(name: str, *hubs: FakeHub) -> str:
        fresh()
        me = identity(name, *hubs)
        for hub in hubs or (NEW,):
            hub.add(PEER)
            hub.add(PAL, kind="person")
        return me

    def _the_list_and_its_rows():
        me = setup("lister")
        for name in ("a-active", "b-active-now", "c-inactive", "d-inactive-busy",
                     "e-says-nothing", "f-closed"):
            NEW.create(me, PEER, name)
        NEW.set_state(me, PEER, "f-closed", "closed")
        NEW.create(PAL, me, "with-a-person")
        NEW.send(PEER, me, "one", thread="a-active")
        NEW.send(PEER, me, "two", thread="a-active")
        NEW.send(me, PEER, "mine does not count", thread="a-active")
        NEW.requests.clear()
        out = tool("hub_threads")
        assert bare(out["threads"]) == [
            {"with": PEER, "thread": "a-active", "state": "open", "unread": 2},
            {"with": PEER, "thread": "b-active-now", "state": "open",
             "unread": 0},
            {"with": PEER, "thread": "c-inactive", "state": "open",
             "unread": 0},
            {"with": PEER, "thread": "d-inactive-busy", "state": "open",
             "unread": 0},
            {"with": PEER, "thread": "e-says-nothing", "state": "open",
             "unread": 0},
            {"with": PEER, "thread": "f-closed", "state": "closed",
             "unread": 0},
            {"with": PAL, "thread": "with-a-person", "state": "open",
             "unread": 0}], out["threads"]
        assert seen(NEW) == ["GET /healthz", "GET /api/threads"], seen(NEW)
        assert calls(NEW, "/api/threads")[0]["query"] == {"limit": "100"}
        assert out["note"].startswith("7 threads.") and "errors" not in out \
            and "more" not in out, out
        assert tool("hub_threads", action="list") == out
        assert tool("hub_threads", action="LIST ") == out
    check("threads · list: with, thread, state and unread (retired status "
          "never emitted)", _the_list_and_its_rows)

    def _register_kind_follows_hub_features():
        fresh()
        d = hubtool._ident("feature-kind")
        d["hubs"] = [NEW.url, OLD.url]
        hubtool._save_ident(str(d["name"]), d)
        out = hubtool.register("feature-kind")
        assert "error" not in out, out
        new_reg = calls(NEW, "/api/register")[0]["json"]
        old_reg = calls(OLD, "/api/register")[0]["json"]
        assert new_reg["kind"] == "agent", new_reg
        assert old_reg["kind"] == "chat", old_reg
    check("client_kinds · hubtool registers as `agent` on client_kinds hubs "
          "and `chat` on older hubs", _register_kind_follows_hub_features)

    def _addhub_and_reconnect_reprobe_client_kinds():
        # 1. addhub uses the same capability probe as register()
        fresh()
        d = hubtool._ident("addhub-kind")
        d["hubs"] = [OLD.url]
        hubtool._save_ident(str(d["name"]), d)
        out = hubtool._hubs_edit("addhub-kind", add=NEW.url)
        assert "warning" not in out and "error" not in out, out
        new_reg = calls(NEW, "/api/register")[-1]["json"]
        assert new_reg["kind"] == "agent", f"addhub sent legacy kind to 2.8 hub: {new_reg}"
        assert new_reg.get("client_kinds") is True, f"addhub did not opt into client_kinds reads: {new_reg}"

        # 2. Listener reconnect re-probes /healthz (no carried positive capability)
        fresh()
        d2 = hubtool._ident("reprobe-kind")
        d2["hubs"] = [NEW.url]
        hubtool._save_ident(str(d2["name"]), d2)
        tripped = [False]

        def fail_and_downgrade(h: FakeHub) -> None:
            if not tripped[0]:
                tripped[0] = True
                h.old = True
                raise Refuse(503, {"detail": "hub restored to 2.6"})

        NEW.script = [fail_and_downgrade]
        listen_until(
            "reprobe-kind",
            lambda _: len(calls(NEW, "/api/register")) >= 3,
            timeout=10.0,
        )
        regs = [c["json"] for c in calls(NEW, "/api/register")]
        assert len(regs) >= 3, regs
        assert regs[0]["kind"] == "agent" and regs[1]["kind"] == "agent", regs
        assert regs[2]["kind"] == "chat", f"reconnect carried stale positive client_kinds: {regs}"
    check("client_kinds · addhub uses shared probe and listener reconnect "
          "re-probes without carrying positive capability",
          _addhub_and_reconnect_reprobe_client_kinds)

    def _the_list_narrowed():
        me = setup("narrower")
        for who, name in ((PEER, "release-notes"), (PEER, "release-plan"),
                          (PEER, "budget"), (PAL, "release-party"),
                          (PAL, "pre-release-notes-draft")):
            NEW.create(me, who, name)
        NEW.set_state(me, PEER, "budget", "closed")

        def names(**args: Any) -> list[str]:
            NEW.requests.clear()
            out = tool("hub_threads", **args)
            assert "error" not in out, out
            return [f"{r['with'].split('.')[0]}/{r['thread']}"
                    for r in out["threads"]]

        def asked() -> dict[str, str]:
            return calls(NEW, "/api/threads")[0]["query"]
        assert names(peer=PEER) == ["ops/budget", "ops/release-notes",
                                    "ops/release-plan"]
        assert asked() == {"with": PEER, "limit": "100"}, asked()
        assert names(q="release") == ["ops/release-notes", "ops/release-plan",
                                      "pal/pre-release-notes-draft",
                                      "pal/release-party"]
        assert asked() == {"q": "release", "limit": "100"}, asked()
        assert names(state="closed") == ["ops/budget"]
        assert asked() == {"state": "closed", "limit": "100"}, asked()
        assert names(state="open", peer=PAL) == ["pal/pre-release-notes-draft",
                                                 "pal/release-party"]
        assert asked() == {"with": PAL, "state": "open", "limit": "100"}
        assert names(state="all") == names()
        assert asked() == {"limit": "100"}, asked()
        assert names(thread="release-notes") == ["ops/release-notes"], \
            "list with `thread`: that one name, not every name that holds it"
        assert names(q="nothing-like-it") == []
        NEW.requests.clear()
        out = tool("hub_threads", state="sideways")
        assert out == {"error": "state must be open, closed or all"}, out
        out = tool("hub_threads", thread="Not A Name")
        assert "not a thread's name" in out.get("error", ""), out
        assert NEW.requests == [], seen(NEW)
        empty = tool("hub_threads", q="nothing-like-it")
        assert empty["threads"] == [] and "No thread matches" in empty["note"]
    check("threads · list: `peer`, `q` and `state` go to the hub as with, q "
          "and state; a bad state or name costs no request",
          _the_list_narrowed)

    def _the_list_is_read_page_by_page_and_capped():
        me = setup("pager")
        for i in range(5):
            NEW.create(me, PEER, f"topic-{i}")
        NEW.create(me, PAL, "aside")
        NEW.list_max = 2
        NEW.requests.clear()
        out = tool("hub_threads")
        assert [r["thread"] for r in out["threads"]] == \
            ["topic-0", "topic-1", "topic-2", "topic-3", "topic-4", "aside"]
        assert [r["query"].get("after") for r in calls(NEW, "/api/threads")] \
            == [None, f"{PEER} topic-1", f"{PEER} topic-3"], seen(NEW)
        assert "more" not in out, out
        saved = hubtool._THREADS_MAX
        hubtool._THREADS_MAX = 3
        try:
            NEW.requests.clear()
            out = tool("hub_threads")
        finally:
            hubtool._THREADS_MAX = saved
        assert [r["thread"] for r in out["threads"]] == \
            ["topic-0", "topic-1", "topic-2"], out["threads"]
        assert len(calls(NEW, "/api/threads")) == 2, seen(NEW)
        assert "not whole" in out.get("more", ""), out
    check("threads · list: every page is read (`after`), up to the cap, and "
          "`more` says when the list is not whole",
          _the_list_is_read_page_by_page_and_capped)

    def _one_thread_on_several_hubs_is_one_row():
        me = setup("merger", LOCAL, NEW)
        LOCAL.create(me, PEER, "shared")
        NEW.create(me, PEER, "shared")
        LOCAL.set_state(me, PEER, "shared", "closed")
        NEW.report(PEER, me, "shared", True, False)
        LOCAL.send(PEER, me, "x", thread="shared")   # reopens it on LOCAL...
        LOCAL.set_state(me, PEER, "shared", "closed")   # ...closed again
        NEW.send(PEER, me, "y", thread="shared")
        NEW.send(PEER, me, "z", thread="shared")
        LOCAL.create(me, PEER, "only-local")
        NEW.create(me, PAL, "only-new")
        for hub in (LOCAL, NEW):
            hub.create(me, PEER, "closed-everywhere")
            hub.set_state(me, PEER, "closed-everywhere", "closed")
        LOCAL.requests.clear()
        NEW.requests.clear()
        out = tool("hub_threads")
        assert bare(out["threads"]) == [
            {"with": PEER, "thread": "closed-everywhere", "state": "closed",
             "unread": 0, "hubs": [LOCAL_URL, NEW_URL]},
            {"with": PEER, "thread": "only-local", "state": "open",
             "unread": 0, "hub": LOCAL_URL},
            {"with": PEER, "thread": "shared", "state": "open", "unread": 3,
             "hubs": [LOCAL_URL, NEW_URL]},
            {"with": PAL, "thread": "only-new", "state": "open", "unread": 0,
             "hub": NEW_URL}], out["threads"]
        closed = tool("hub_threads", state="closed")
        assert [r["thread"] for r in closed["threads"]] == \
            ["closed-everywhere"], (
            f"a thread closed on one hub and open on another is open: "
            f"{closed['threads']}")
        opened = tool("hub_threads", state="open")
        assert [r["thread"] for r in opened["threads"]] == \
            ["only-local", "shared", "only-new"], opened["threads"]
        assert all("state" not in r["query"]
                   for hub in (LOCAL, NEW) for r in calls(hub, "/api/threads")), \
            "several hubs: each is asked for every state, and the merged " \
            "rows are narrowed here"
    check("threads · list on several hubs: the same name with the same "
          "address is one row, open if open on any, unread summed, its hubs "
          "named", _one_thread_on_several_hubs_is_one_row)

    def _hubs_without_threads_and_dark_hubs():
        me = setup("mixed-lister", NEW, OLD)
        NEW.create(me, PEER, "ops")
        NEW.requests.clear()
        OLD.requests.clear()
        out = tool("hub_threads")
        assert bare(out["threads"]) == [{"with": PEER, "thread": "ops",
                                   "state": "open", "unread": 0,
                                   "hub": NEW_URL}], out
        assert f"{OLD_URL} is older than mail hub 2.7.0" in out["note"], out
        assert "errors" not in out, out
        assert seen(OLD) == ["GET /healthz"], \
            f"a hub without threads is not asked for them: {seen(OLD)}"
        NEW.down = True
        hubtool._THREAD_HUBS.clear()
        out = tool("hub_threads")
        assert set(out) == {"error"} and NEW_URL in out["error"], out
        NEW.down = False
        fresh()
        identity("old-lister", OLD)
        out = tool("hub_threads")
        assert bare(out["threads"]) == [] and "error" not in out, out
        assert f"{OLD_URL} is older than mail hub 2.7.0" in out["note"], out
        fresh()
        me = identity("half-dark", LOCAL, NEW)
        LOCAL.add(PEER)
        LOCAL.create(me, PEER, "ops")
        NEW.down = True
        out = tool("hub_threads")
        assert [r["thread"] for r in out["threads"]] == ["ops"], out
        assert list(out["errors"]) == [NEW_URL] and \
            f"{NEW_URL} did not answer" in out["note"], out
    check("threads · list: a hub without threads is named in the note and "
          "not asked; one that does not answer is in `errors`; none "
          "answering is an error", _hubs_without_threads_and_dark_hubs)

    def _create():
        me = setup("maker")
        out = tool("hub_threads", action="create", peer=PEER,
                   thread="release-notes")
        assert out == {"created": True, "thread": "release-notes",
                       "with": PEER, "state": "open"}, out
        assert seen(NEW) == ["POST /api/threads"], seen(NEW)
        sent = calls(NEW, "/api/threads")[0]["json"]
        assert set(sent) == {"with", "thread", "op"}, sent
        assert (sent["with"], sent["thread"]) == (PEER, "release-notes"), sent
        assert re.fullmatch(r"[0-9a-f]{32}", sent["op"]), sent
        assert NEW.find(me, PEER, "release-notes")["created_by"] == me
        assert NEW.msgs == [], "making a thread writes no mail"
        # the same name again: not an error, and nothing is taken over
        again = tool("hub_threads", action="create", peer=PEER,
                     thread="release-notes")
        assert {k: again[k] for k in ("exists", "thread", "with", "state")} \
            == {"exists": True, "thread": "release-notes", "with": PEER,
                "state": "open"}, again
        assert "error" not in again and "hub_send" in again["note"], again
        assert calls(NEW, "/api/threads")[1]["json"]["op"] != sent["op"], \
            "each call has its own operation id"
        NEW.set_state(PEER, me, "release-notes", "closed")
        again = tool("hub_threads", action="create", peer=PEER,
                     thread="release-notes")
        assert again["exists"] is True and again["state"] == "closed", again
        assert "action=reopen" in again["note"], again
        assert NEW.find(me, PEER, "release-notes")["state"] == "closed"
        assert len(NEW.threads) == 1
    check("threads · create: POST /api/threads with a fresh `op`; a name "
          "that exists answers `exists` with its state, never an error and "
          "never a takeover", _create)

    def _create_refusals():
        me = setup("refused-maker")
        for args in ({"peer": PEER}, {"thread": "ops"}, {}):
            out = tool("hub_threads", action="create", **args)
            assert set(out) == {"error"} and "needs peer" in out["error"], out
        out = tool("hub_threads", action="create", peer=PEER, thread="Ops Room")
        assert "not a thread's name" in out.get("error", ""), out
        out = tool("hub_threads", action="tidy", peer=PEER, thread="ops")
        assert "unknown action 'tidy'" in out.get("error", ""), out
        assert NEW.requests == [], seen(NEW)
        out = tool("hub_threads", action="create", peer="ghost.x.ffffff",
                   thread="ops")
        assert out == {"error": "no org registered as 'ghost.x.ffffff'"}, out
        NEW.blocked.add((PEER, me))
        out = tool("hub_threads", action="create", peer=PEER, thread="ops")
        assert out == {"error": f"{PEER} does not take mail from {me}"}, out
        NEW.blocked.clear()
        NEW.new_per_minute = 0
        out = tool("hub_threads", action="create", peer=PEER, thread="ops")
        assert set(out) == {"error"} and "too many new threads" in \
            out["error"], out
        assert NEW.threads == {}
        NEW.down = True
        try:
            hubtool.hub_threads(hubtool._ident(mint=False), "create", PEER,
                                "ops")
            raise AssertionError("a hub that does not answer must raise")
        except urllib.error.URLError:
            pass
        fresh()
        identity("old-maker", OLD)
        OLD.add(PEER)
        out = tool("hub_threads", action="create", peer=PEER, thread="ops")
        assert set(out) == {"error"} and "2.7.0" in out["error"] and \
            OLD_URL in out["error"], out
        assert seen(OLD) == ["POST /api/threads"], seen(OLD)
    check("threads · create: a missing argument, a malformed name or an "
          "unknown action cost no request; 403, 422 and 429 are the hub's "
          "words; an older hub says it has no threads", _create_refusals)

    def _create_on_several_hubs():
        me = setup("multi-maker", LOCAL, NEW)
        out = tool("hub_threads", action="create", peer=PEER, thread="ops")
        assert out == {"created": True, "thread": "ops", "with": PEER,
                       "state": "open", "via": LOCAL_URL}, out
        assert NEW.threads == {} and len(LOCAL.threads) == 1
        del LOCAL.orgs[PAL]                     # PAL is on NEW only
        out = tool("hub_threads", action="create", peer=PAL, thread="aside")
        assert out.get("via") == NEW_URL and out.get("created") is True, out
        assert NEW.find(me, PAL, "aside") is not None
        out = tool("hub_threads", action="create", peer="ghost.x.ffffff",
                   thread="ops")
        assert "no hub on this identity's list knows" in out.get("error", "")
        # a hub too old for threads is passed over for the next that
        # reaches the address
        LOCAL.old = True
        out = tool("hub_threads", action="create", peer=PEER, thread="past-old")
        assert out == {"created": True, "thread": "past-old", "with": PEER,
                       "state": "open", "via": NEW_URL}, out
        assert seen(LOCAL)[-2:] == ["GET /api/roster", "POST /api/threads"]
        NEW.old = True
        out = tool("hub_threads", action="create", peer=PEER, thread="nowhere")
        assert set(out) == {"error"} and "nothing was made" in out["error"] \
            and f"{LOCAL_URL} is older than mail hub 2.7.0" in out["error"] \
            and f"{NEW_URL} is older than mail hub 2.7.0" in out["error"], out
    check("threads · create on several hubs: made on the hub a plain send "
          "to that address would use, or the next one when that hub has no "
          "threads", _create_on_several_hubs)

    def _close_and_reopen():
        me = setup("closer")
        NEW.create(PEER, me, "ops")
        NEW.requests.clear()
        out = tool("hub_threads", action="close", peer=PEER, thread="ops")
        assert out == {"thread": "ops", "with": PEER, "state": "closed"}, out
        assert seen(NEW) == ["POST /api/threads/state"], seen(NEW)
        assert calls(NEW)[0]["json"] == {"with": PEER, "thread": "ops",
                                         "state": "closed"}
        t = NEW.find(me, PEER, "ops")
        assert (t["state"], t["state_by"], t["rev"]) == ("closed", me, 2), t
        assert tool("hub_threads", action="close", peer=PEER, thread="ops") \
            == out, "closing a closed thread changes nothing and is no error"
        assert t["rev"] == 2
        out = tool("hub_threads", action="reopen", peer=PEER, thread="ops")
        assert out == {"thread": "ops", "with": PEER, "state": "open"}, out
        assert calls(NEW)[-1]["json"] == {"with": PEER, "thread": "ops",
                                          "state": "open"}
        assert (t["state"], t["rev"]) == ("open", 3), t
        out = tool("hub_threads", action="close", peer=PEER, thread="nope")
        assert set(out) == {"error"} and "no thread named 'nope'" in \
            out["error"] and "hub_threads" in out["error"], out
        NEW.requests.clear()
        for args in ({"peer": PEER}, {"thread": "ops"}):
            out = tool("hub_threads", action="reopen", **args)
            assert "needs peer" in out.get("error", ""), out
        assert NEW.requests == []
        fresh()
        identity("old-closer", OLD)
        OLD.add(PEER)
        out = tool("hub_threads", action="close", peer=PEER, thread="ops")
        assert set(out) == {"error"} and "2.7.0" in out["error"], out
    check("threads · close and reopen: POST /api/threads/state with closed "
          "or open; an unknown thread and an older hub are errors",
          _close_and_reopen)

    def _a_close_names_the_thread_and_the_revision_it_was_decided_on():
        # review 2026-12-04 (finding 3 and its follow-up): revisions start
        # at 1 for every thread, so a close decided on a listing names the
        # thread's id too
        me = setup("ref-rev", NEW)
        NEW.create(me, PEER, "ops")
        row = tool("hub_threads", peer=PEER, thread="ops")["threads"][0]
        t = NEW.find(me, PEER, "ops")
        assert (row["ref"], row["rev"]) == (str(t["n"]), 1), row
        # the other side reopens-and-closes meanwhile: the revision passed
        NEW.r_state(PEER, {"with": me, "thread": "ops", "state": "closed"})
        NEW.r_state(PEER, {"with": me, "thread": "ops", "state": "open"})
        out = tool("hub_threads", action="close", peer=PEER, thread="ops",
                   ref=row["ref"], rev=row["rev"])
        assert set(out) == {"error"} and "changed since the revision given" in \
            out["error"] and "open now" in out["error"], out
        assert calls(NEW)[-1]["json"] == {
            "with": PEER, "thread": "ops", "state": "closed", "if_rev": 1,
            "thread_ref": row["ref"]}, calls(NEW)[-1]
        assert t["state"] == "open", "nothing was changed"
        # another thread's id: not this thread
        out = tool("hub_threads", action="close", peer=PEER, thread="ops",
                   ref="no-such-id")
        assert set(out) == {"error"} and "no thread named" in out["error"], out
        assert t["state"] == "open"
        out = tool("hub_send", to=PEER, body="x", thread="ops",
                   thread_ref="no-such-id")
        assert set(out) == {"error"} and "no thread named" in out["error"], out
        assert not [m for m in NEW.msgs if m["body"] == "x"]
        # POSITIVE CONTROL: the thread as it is listed now
        row = tool("hub_threads", peer=PEER, thread="ops")["threads"][0]
        assert row["rev"] == 3, row
        out = tool("hub_threads", action="close", peer=PEER, thread="ops",
                   ref=row["ref"], rev=row["rev"])
        assert out == {"thread": "ops", "with": PEER, "state": "closed"}, out
        out = tool("hub_send", to=PEER, body="y", thread="ops",
                   thread_ref=row["ref"])
        assert "error" not in out, out
        assert calls(NEW)[-1]["json"]["thread_ref"] == row["ref"]
        out = tool("hub_threads", action="close", peer=PEER, thread="ops",
                   rev="3")
        assert set(out) == {"error"} and "whole number" in out["error"], out
        # a thread's id without its name never takes the plain route
        NEW.requests.clear()
        out = tool("hub_send", to=PEER, body="z", thread_ref=row["ref"])
        assert set(out) == {"error"} and "give `thread`" in out["error"], out
        assert seen(NEW) == [], seen(NEW)
    check("threads · close, reopen and send can name the thread (ref) and "
          "the revision (rev) the list gave; a passed revision changes "
          "nothing", _a_close_names_the_thread_and_the_revision_it_was_decided_on)

    def _an_id_is_one_hubs_own():
        # review 2026-12-04 (07:49Z): ids are counters of each hub, so a
        # scalar ref is never replayed across hubs
        me = setup("ref-hubs", LOCAL, NEW)
        LOCAL.create(me, PEER, "filler")          # LOCAL's ops gets id 2
        LOCAL.create(me, PEER, "ops")
        NEW.create(me, PEER, "ops")               # NEW's ops gets id 1
        NEW.create(me, PEER, "other")             # NEW's id 2 is ANOTHER thread
        row = tool("hub_threads", peer=PEER, thread="ops")["threads"][0]
        refs = row["refs"]
        assert refs[LOCAL_URL]["ref"] != refs[NEW_URL]["ref"], refs
        # a bare ref on several hubs is refused, nothing is asked
        for h in (LOCAL, NEW):
            h.requests.clear()
        out = tool("hub_threads", action="close", peer=PEER, thread="ops",
                   ref=refs[LOCAL_URL]["ref"])
        assert set(out) == {"error"} and "say which with hub" in out["error"], out
        assert seen(LOCAL) == [] and seen(NEW) == []
        # with its hub: that hub only
        out = tool("hub_threads", action="close", peer=PEER, thread="ops",
                   ref=refs[LOCAL_URL]["ref"], rev=refs[LOCAL_URL]["rev"],
                   hub=LOCAL_URL)
        assert out["state"] == "closed" and out["hubs"][LOCAL_URL] == \
            {"state": "closed"} and "skipped" in out["hubs"][NEW_URL], out
        assert LOCAL.find(me, PEER, "ops")["state"] == "closed"
        assert NEW.find(me, PEER, "ops")["state"] == "open", "not asked"
        assert seen(NEW) == []
        # the list's map, whole: each hub with its own id and revision
        row = tool("hub_threads", peer=PEER, thread="ops")["threads"][0]
        out = tool("hub_threads", action="reopen", peer=PEER, thread="ops",
                   refs=row["refs"])
        assert out["state"] == "open", out
        sent = {h: calls(hub)[-1]["json"] for h, hub in
                ((LOCAL_URL, LOCAL), (NEW_URL, NEW))}
        assert {h: (j["thread_ref"], j["if_rev"]) for h, j in sent.items()} \
            == {h: (g["ref"], g["rev"]) for h, g in row["refs"].items()}, sent
        # a send that names an id goes through the hub that gave it only
        NEW.requests.clear()
        out = tool("hub_send", to=PEER, body="via local", thread="ops",
                   thread_ref=row["refs"][LOCAL_URL]["ref"])
        assert set(out) == {"error"} and "say which with hub" in out["error"], out
        out = tool("hub_send", to=PEER, body="via local", thread="ops",
                   thread_ref=row["refs"][LOCAL_URL]["ref"], hub=LOCAL_URL)
        assert "error" not in out and out.get("via") == LOCAL_URL, out
        assert calls(NEW, "/api/threads/send") == [], "NEW was not tried"
        # one hub changes, the other's copy moved on since the revision
        # given: the answer says so, it does not read as closed everywhere
        row = tool("hub_threads", peer=PEER, thread="ops")["threads"][0]
        NEW.r_state(PEER, {"with": me, "thread": "ops", "state": "closed"})
        NEW.r_state(PEER, {"with": me, "thread": "ops", "state": "open"})
        out = tool("hub_threads", action="close", peer=PEER, thread="ops",
                   refs=row["refs"])
        assert out["state"] == "closed" and NEW_URL in out.get("note", ""), out
        assert out["hubs"][NEW_URL]["kept"] == "open", out
        assert NEW.find(me, PEER, "ops")["state"] == "open"
        out = tool("hub_threads", action="close", peer=PEER, thread="ops",
                   ref="1", rev=-1, hub=NEW_URL)
        assert set(out) == {"error"} and "whole number" in out["error"], out
        out = tool("hub_threads", action="close", peer=PEER, thread="ops",
                   refs={"http://nowhere.test:7370": {"ref": "1", "rev": 1}})
        assert set(out) == {"error"} and "not one of your hubs" in out["error"], out
    check("threads · a thread's ref and rev are one hub's own: a bare ref "
          "on several hubs is refused; hub, or the list's refs, says which",
          _an_id_is_one_hubs_own)

    def _state_reaches_every_hub_that_has_it():
        me = setup("fan-out", LOCAL, NEW, OLD)
        LOCAL.create(me, PEER, "ops")
        NEW.create(PEER, me, "ops")
        NEW.create(me, PEER, "new-only")
        out = tool("hub_threads", action="close", peer=PEER, thread="ops")
        assert {k: out[k] for k in ("thread", "with", "state")} == \
            {"thread": "ops", "with": PEER, "state": "closed"}, out
        assert out["hubs"][LOCAL_URL] == {"state": "closed"}, out
        assert out["hubs"][NEW_URL] == {"state": "closed"}, out
        assert "older than mail hub 2.7.0" in out["hubs"][OLD_URL]["skipped"]
        assert "note" not in out, out
        assert LOCAL.find(me, PEER, "ops")["state"] == "closed"
        assert NEW.find(me, PEER, "ops")["state"] == "closed"
        assert [seen(h)[-1] for h in (LOCAL, NEW, OLD)] == \
            ["POST /api/threads/state"] * 3
        out = tool("hub_threads", action="close", peer=PEER, thread="new-only")
        assert out["state"] == "closed" and \
            out["hubs"][NEW_URL] == {"state": "closed"}, out
        assert "no thread named new-only" in out["hubs"][LOCAL_URL]["skipped"]
        # an address that is not on a hub at all has no thread there either
        NEW.create(me, PAL, "aside")
        del LOCAL.orgs[PAL]
        out = tool("hub_threads", action="close", peer=PAL, thread="aside")
        assert out["state"] == "closed" and "note" not in out, out
        assert out["hubs"][LOCAL_URL] == \
            {"skipped": f"no org registered as {PAL!r}"}, out
        assert out["hubs"][NEW_URL] == {"state": "closed"}, out
        out = tool("hub_threads", action="close", peer="ghost.x.ffffff",
                   thread="aside")
        assert set(out) == {"error", "hubs"} and \
            "no org registered as 'ghost.x.ffffff'" in out["error"], out
        LOCAL.down = True
        out = tool("hub_threads", action="reopen", peer=PEER, thread="ops")
        assert out["state"] == "open" and "error" in out["hubs"][LOCAL_URL]
        assert LOCAL_URL in out["note"], out
        assert NEW.find(me, PEER, "ops")["state"] == "open"
        LOCAL.down = False
        out = tool("hub_threads", action="close", peer=PEER, thread="nowhere")
        assert "no thread named 'nowhere'" in out["error"], out
        assert set(out["hubs"]) == {LOCAL_URL, NEW_URL, OLD_URL}, out
        LOCAL.down = NEW.down = True
        out = tool("hub_threads", action="close", peer=PEER, thread="ops")
        assert LOCAL_URL in out["error"] and NEW_URL in out["error"], out
    check("threads · close and reopen reach every hub that has the thread; "
          "`hubs` says what each answered; it is an error when none has it",
          _state_reaches_every_hub_that_has_it)

    def _the_tool_is_described_and_served():
        by_name = {t["name"]: t for t in hubtool.TOOLS}
        t = by_name["hub_threads"]
        props = t["inputSchema"]["properties"]
        assert set(props) == {"action", "peer", "thread", "q", "state", "ref",
                              "rev", "hub", "refs"}, props
        assert props["action"]["enum"] == ["list", "create", "close", "reopen"]
        assert props["state"]["enum"] == ["open", "closed", "all"]
        for word in ("side conversation", "hub_send", "2.7.0", "release-notes"):
            assert word in t["description"], word
        send = by_name["hub_send"]
        assert "thread" in send["inputSchema"]["properties"]
        assert send["inputSchema"]["required"] == ["to", "body"]
        assert "never created" in send["description"], send["description"]
        hist = by_name["hub_history"]["inputSchema"]["properties"]
        assert hist["thread"]["type"] == "string" and \
            hist["main"]["type"] == "boolean", hist
        for name in ("hub_read", "hub_wait"):
            assert "`thread`" in by_name[name]["description"], name
        for word in ("in thread <name>", "hub_send's thread", "hub_threads"):
            assert word in hubtool._INSTRUCTIONS, word
        assert "Before you reply" in hubtool._INSTRUCTIONS
        # through the MCP server itself
        fresh()
        me = identity("served")
        NEW.add(PEER)
        saved = sys.stdin, sys.stdout
        sys.stdin = io.StringIO("".join(json.dumps(m) + "\n" for m in (
            {"jsonrpc": "2.0", "id": 1, "method": "initialize"},
            {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
            {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {
                "name": "hub_threads", "arguments": {
                    "action": "create", "peer": PEER, "thread": "served"}}},
            {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {
                "name": "hub_send", "arguments": {
                    "to": PEER, "body": "hello", "thread": "served"}}},
            {"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {
                "name": "hub_threads", "arguments": {}}})))
        sys.stdout = io.StringIO()
        try:
            hubtool.serve()
            answers = {a["id"]: a["result"] for a in map(
                json.loads, sys.stdout.getvalue().splitlines())}
        finally:
            sys.stdin, sys.stdout = saved
        assert "hub_threads" in answers[1]["instructions"]
        assert "hub_threads" in [t["name"] for t in answers[2]["tools"]]

        def text(i: int) -> Any:
            return json.loads(answers[i]["content"][0]["text"])
        assert text(3)["created"] is True, text(3)
        assert text(4)["thread"] == "served", text(4)
        assert bare(text(5)["threads"]) == [{"with": PEER, "thread": "served",
                                       "state": "open", "unread": 0}], text(5)
        assert NEW.msgs[-1]["thread_n"] == NEW.find(me, PEER, "served")["n"]
    check("threads · the tool, hub_send's and hub_history's new arguments "
          "and the instructions say what a session needs, and the MCP "
          "server serves them", _the_tool_is_described_and_served)


# ══════════════════════════════════════════════════════════════════════ §6
def sec_cli() -> None:
    print("\n§6  the CLI verbs")

    def setup(name: str, *hubs: FakeHub) -> str:
        fresh()
        me = identity(name, *hubs)
        for hub in hubs or (NEW,):
            hub.add(PEER)
            hub.add(PAL, kind="person")
        return me

    def _threads_and_thread():
        me = setup("cli-threads")
        rc, printed = cli("thread", "cli-threads", "create", PEER, "ops")
        assert rc == 0 and json.loads(printed) == {
            "created": True, "thread": "ops", "with": PEER, "state": "open"}
        rc, printed = cli("thread", "cli-threads", "create", PAL, "aside")
        assert rc == 0, printed
        rc, printed = cli("threads", "cli-threads")
        assert rc == 0 and printed.endswith("\n"), (rc, printed)
        assert [(r["with"], r["thread"], r["state"])
                for r in json.loads(printed)["threads"]] == \
            [(PEER, "ops", "open"), (PAL, "aside", "open")], printed
        rc, printed = cli("threads", "cli-threads", PAL)
        assert rc == 0 and [r["thread"] for r in
                            json.loads(printed)["threads"]] == ["aside"]
        rc, printed = cli("thread", "cli-threads", "close", PEER, "ops")
        assert rc == 0 and json.loads(printed)["state"] == "closed", printed
        assert NEW.find(me, PEER, "ops")["state"] == "closed"
        rc, printed = cli("thread", "cli-threads", "reopen", PEER, "ops")
        assert rc == 0 and json.loads(printed)["state"] == "open", printed
        rc, printed = cli("thread", "cli-threads", "create", PEER, "ops")
        assert rc == 0 and json.loads(printed)["exists"] is True, \
            "a name that exists is not a failure"
        rc, printed = cli("thread", "cli-threads", "close", PEER, "nope")
        assert rc == 1 and "no thread named" in json.loads(printed)["error"]
        rc, printed = cli("thread", "cli-threads", "create", PEER, "Bad Name")
        assert rc == 1 and "not a thread's name" in printed, printed
    check("cli · `threads <name> [<peer>]` lists and `thread <name> "
          "create|close|reopen <peer> <thread>` manages, as JSON, exit 1 on "
          "an error", _threads_and_thread)

    def _usage_and_unknown_identities():
        setup("cli-usage")
        NEW.requests.clear()
        for argv in (("threads",), ("thread",), ("thread", "cli-usage"),
                     ("thread", "cli-usage", "create", PEER),
                     ("thread", "cli-usage", "rename", PEER, "ops"),
                     ("thread", "cli-usage", "create", PEER, "two", "words")):
            rc, printed = cli(*argv)
            assert rc == 2 and printed.startswith("usage: hubtool.py thread"), \
                (argv, rc, printed)
        assert NEW.requests == [] and NEW.threads == {}, (
            "a thread's name typed with a space must not make a thread out "
            "of its first word")
        for argv in (("threads", "no-such-name"),
                     ("thread", "no-such-name", "create", PEER, "ops"),
                     ("send", "no-such-name", PEER, "--thread", "ops", "hi")):
            rc, printed = cli(*argv)
            assert rc == 1 and "no identity named" in printed, (argv, printed)
        assert "no-such-name" not in hubtool._known_names(), \
            "a typo must not mint an identity"
        rc, printed = cli("no-such-verb")
        assert rc == 2 and "|threads|thread|" in printed, printed
    check("cli · wrong arguments print the usage (exit 2) and send nothing; "
          "an unknown identity is an error and is not minted; the usage "
          "line lists both verbs", _usage_and_unknown_identities)

    def _send_with_a_thread():
        me = setup("cli-send")
        NEW.create(me, PEER, "ops")
        NEW.requests.clear()
        rc, printed = cli("send", "cli-send", PEER, "--thread", "ops",
                          "into", "the", "thread")
        out = json.loads(printed)
        assert rc == 0 and out["thread"] == "ops", (rc, printed)
        sent = calls(NEW, "/api/threads/send")[0]["json"]
        assert (sent["to"], sent["thread_id"], sent["body"]) == \
            (PEER, "ops", "into the thread"), sent
        assert plain_sends() == []
        rc, printed = cli("send", "cli-send", PEER, "--thread", "nope", "hi")
        assert rc == 1 and "no thread named 'nope'" in printed, (rc, printed)
        for bad in ("", "  ", "Not-Lower"):
            rc, printed = cli("send", "cli-send", PEER, "--thread", bad, "hi")
            assert rc == 1 and "not a thread's name" in printed, (bad, printed)
        assert plain_sends() == [], (
            "an empty thread name (an unset shell variable) must not turn "
            "the message into a plain one")
        for argv in (("send", "cli-send", PEER, "--thread"),
                     ("send", "cli-send", PEER, "--thread", "ops"),
                     ("send", "cli-send", PEER), ("send", "cli-send")):
            rc, printed = cli(*argv)
            assert rc == 2 and printed.startswith(
                "usage: hubtool.py send <name> <to-slug> [--thread <thread>]"), \
                (argv, printed)
        assert len(NEW.msgs) == 1
        # without the flag: the plain send, words joined as before
        NEW.requests.clear()
        rc, printed = cli("send", "cli-send", PEER, "hello", "--thread", "x")
        assert rc == 0 and "thread" not in json.loads(printed), printed
        assert calls(NEW, "/api/send")[0]["json"]["body"] == "hello --thread x"
        assert calls(NEW, "/api/threads/send") == []
    check("cli · `send <name> <to> --thread <thread> <message…>` sends into "
          "the thread; an empty name is refused, not sent plain; without "
          "the flag it is the send it was", _send_with_a_thread)


# ══════════════════════════════════════════════════════════════════════ §7
def sec_as_before() -> None:
    print("\n§7  what worked before still works")

    def round_trip(hub: FakeHub, name: str) -> None:
        fresh()
        me = identity(name, hub)
        hub.add(PEER)
        assert [r["slug"] for r in tool("hub_list")] == sorted([me, PEER])
        hub.requests.clear()
        sent = tool("hub_send", to=PEER, body="hello")
        assert set(sent) == {"id", "received_at", "duplicate"}, sent
        assert seen(hub) == ["POST /api/send"], seen(hub)
        hub.send(PEER, me, "first", mid="p1")
        hub.send(PEER, me, "second", mid="p2")
        hub.requests.clear()
        out = tool("hub_read")
        assert out == {"messages": [
            {"from": PEER, "body": "first",
             "received_at": hub.msgs[1]["received_at"]},
            {"from": PEER, "body": "second",
             "received_at": hub.msgs[2]["received_at"]}]}, out
        assert seen(hub) == ["POST /api/poll", "POST /api/ack",
                             "POST /api/receipts"], seen(hub)
        assert calls(hub, "/api/poll")[0]["raw_query"] == "wait=0.0"
        assert calls(hub, "/api/ack")[0]["json"] == {"ids": ["p1", "p2"]}
        assert calls(hub, "/api/receipts")[0]["json"] == {"receipts": [
            {"id": "p1", "state": "read"}, {"id": "p2", "state": "read"}]}
        assert tool("hub_read") == {"messages": []}
        # an ack that does not land: the ring shows the message once
        hub.send(PEER, me, "only once", mid="p3")
        hub.fail["/api/ack"] = Refuse(500, {"detail": "ack is down"})
        got = [m["body"] for _ in range(3)
               for m in tool("hub_read")["messages"]]
        assert got == ["only once"], got
        del hub.fail["/api/ack"]
        assert tool("hub_read") == {"messages": []}
        page = tool("hub_history", peer=PEER)
        assert ids(page) == [sent["id"], "p1", "p2", "p3"], page
        assert page["messages"][1] == {
            "id": "p1", "at": hub.msgs[1]["received_at"],
            "direction": "received", "from": PEER, "to": me,
            "preview": "first", "chars": 5, "state": "read"}, page["messages"][1]
        assert set(page) == {"peer", "messages", "has_more", "next_cursor",
                             "note"}, sorted(page)
        assert page["note"] == (f"4 messages with {PEER}, oldest to newest. "
                                f"This is the start of your mail with {PEER}.")
        listing = tool("hub_history")
        assert listing["conversations"] == [{
            "with": PEER, "unread": 0, "last_at": hub.msgs[3]["received_at"],
            "last_from": PEER, "last": "only once"}], listing
        whole = tool("hub_message", id="p2")
        assert whole == {"id": "p2", "chars": 6, "body": "second"}, whole
        newest = tool("hub_history", peer=PEER, limit=2)
        assert ids(newest) == ["p2", "p3"] and newest["has_more"] is True
        assert ids(tool("hub_history", peer=PEER, limit=2,
                        cursor=newest["next_cursor"])) == [sent["id"], "p1"]
        assert tool("hub_hubs") == {"hubs": [hub.url]}
        rc, printed = cli("list", name)
        assert rc == 0 and f"{PEER}  [org]  online" in printed, printed
        rc, printed = cli("send", name, PEER, "from", "the", "shell")
        assert rc == 0 and hub.msgs[-1]["body"] == "from the shell", printed
        rc, printed = cli("history", name, PEER)
        assert rc == 0 and ids(json.loads(printed))[-1] == hub.msgs[-1]["id"]

    def _on_a_hub_with_threads():
        round_trip(NEW, "as-before-new")
    check("as before · on a 2.7 hub: list, send, read (ack, receipts, the "
          "seen ring), history, conversations, a whole message, the CLI",
          _on_a_hub_with_threads)

    def _on_an_older_hub():
        round_trip(OLD, "as-before-old")
        assert not any(r["path"].startswith("/api/threads")
                       for r in OLD.requests), seen(OLD)
        assert hubtool._THREAD_CURSORS == {} and hubtool._THREAD_HUBS == {}
    check("as before · on an older hub: the same, and no thread route is "
          "ever asked", _on_an_older_hub)

    def _a_wait_is_one_poll():
        fresh()
        me = identity("as-before-wait")
        NEW.add(PEER)
        hubtool.poll(0.0)                       # the thread cursor is read
        NEW.requests.clear()
        CLOCK.now = 1000.0
        assert tool("hub_wait", timeout=25) == {"messages": []}
        polls = calls(NEW, "/api/poll")
        assert [(p["raw_query"], p["timeout"]) for p in polls] == \
            [("wait=25.0", 35.0)], polls
        assert CLOCK.now == 1025.0
        NEW.send(PEER, me, "at last")
        NEW.requests.clear()
        out = tool("hub_wait", timeout=999)     # clamped to 55
        assert [m["body"] for m in out["messages"]] == ["at last"], out
        assert calls(NEW, "/api/poll")[0]["raw_query"] == "wait=55.0"
    check("as before · hub_wait with no thread news is one long poll, as it "
          "was", _a_wait_is_one_poll)

    def _the_source_still_runs_on_python_3_8():
        with open(os.path.join(_REPO, "hubtool.py"), encoding="utf-8") as f:
            ast.parse(f.read(), feature_version=(3, 8))
    check("as before · hubtool.py still parses as Python 3.8 (the README's "
          "promise)", _the_source_still_runs_on_python_3_8)


def main() -> int:
    print("orgtree · hubtool and threads (mail hub 2.7.0)")
    sec_poll()
    sec_read()
    sec_send()
    sec_history()
    sec_threads()
    sec_cli()
    sec_as_before()
    print()
    if FAIL:
        for label, tb in FAIL:
            print(f"\n✗ {label}\n{tb}")
        print(f"hubtool threads: {PASS} passed · {len(FAIL)} FAILED")
        return 1
    print(f"hubtool threads: all {PASS} checks passed")
    return 0


if __name__ == "__main__":
    try:
        rc = main()
    finally:
        shutil.rmtree(_TMP, ignore_errors=True)
    sys.exit(rc)
