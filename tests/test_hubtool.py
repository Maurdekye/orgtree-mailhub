"""FR-06 · independent chats as hub clients — hub/hubtool.py, attacked.

A chat client is a hub participant with no org behind it: its whole identity is
one file in the user's profile, and the uid in that file IS the secret. That
makes three things worth attacking, none of which the org path has to worry
about.

  * THE FILE IS THE IDENTITY. Minting the uid and choosing the name is a
    read-modify-write on a shared path, and the intended usage — several Claude
    Code chats on one machine — is exactly the concurrent case.
  * THE NAME IS IMMUTABLE AND CHOSEN ONCE. Anything that can be written into it
    is permanent, so a value the hub will refuse is a client that can never
    register and cannot fix itself.
  * THERE IS NO DEDUPE. The org client keeps a seen-ring; hubtool acks after
    printing and keeps nothing, so every ack that does not land is a message
    the user reads twice.

    §1  identity — minted once, chosen once, shaped correctly
    §2  two chats registering at the same moment
    §3  the uid is a secret — header only, never a URL, never a result
    §4  listen mode — what a failed ack costs
    §5  kind — who claims it, and whether it can be flipped later
    §6  the pre-kind database migration

Hermetic: the hub runs in-process behind a urlopen shim, so hubtool's REAL
request construction (paths, headers, payloads) is what gets exercised.

    python backend/tests/test_hubtool.py [-v]
"""

from __future__ import annotations

import asyncio
import datetime
import io
import json
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import traceback
import urllib.error
import urllib.parse

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
_HERE = os.path.dirname(os.path.abspath(__file__))
_REPO = os.path.normpath(os.path.join(_HERE, ".."))
sys.path.insert(0, _REPO)
# the in-process hub these client tests talk to is the v1 Python hub, which
# left the tree in v2.0.0: it comes from git history (tests/v1_reference.py)
sys.path.insert(0, _HERE)
from v1_reference import v1_root                                 # noqa: E402

sys.path.insert(0, v1_root())

_TMP = tempfile.mkdtemp(prefix="orgtree-hubtool-")
os.environ["HUB_DATA"] = os.path.join(_TMP, "hub")
os.environ["HUB_NAME"] = "test-hub"
os.environ["USERPROFILE"] = os.environ["HOME"] = os.path.join(_TMP, "home")
os.makedirs(os.environ["HOME"], exist_ok=True)
os.environ["MAILHUB_URL"] = "http://hub.test"

import hubtool                                                   # noqa: E402
from mailhub import app as hubapp, db as hubdb                   # noqa: E402

hubapp.print = lambda *a, **k: None
# per-session name-keyed identities (user ruling 2026-08-05) — one file per
# chosen name under hub-clients/, legacy single-file adopted by name
hubtool._ID_DIR = os.path.join(_TMP, "home", ".orgtree", "hub-clients")
hubtool._LEGACY_ID = os.path.join(_TMP, "home", ".orgtree", "hub-client.json")

PASS = 0
FAIL: list[tuple[str, str]] = []
GAPS: list[tuple[str, str, str]] = []
VERBOSE = "-v" in sys.argv
WIRE: list[tuple[str, dict, bytes]] = []       # (url, headers, body) per call


def check(label, fn) -> None:
    global PASS
    try:
        fn()
    except Exception:                                            # noqa: BLE001
        FAIL.append((label, traceback.format_exc()))
        print(f"  FAIL     {label}")
        return
    PASS += 1
    print(f"  ok {PASS:3d}  {label}")


def fixture(ok, msg) -> None:
    """A PRECONDITION inside a gap body — raised as a RuntimeError so `gap`
    below re-reports it as a broken check instead of swallowing it as the
    finding.

    ⚠ Learned the expensive way (2026-08-06, test_batched_asks). A gap
    body's whole contract is "this assert fails", so a fixture assert and the
    assert that measures the defect are indistinguishable: gap() catches the
    first AssertionError it meets and files it as the finding. A credit
    request for 8 against a grant of 20 took the at-or-below no-op branch, so
    no row ever existed — the gap fired on its own scaffolding while the
    defect it named was real but unexercised. Use fixture(...) for every setup
    precondition in a gap body; keep a bare `assert` for the property under
    test."""
    if not ok:
        raise RuntimeError(f"fixture: {msg}")


def gap(label, why, fn) -> None:
    global PASS
    try:
        fn()
    except AssertionError as e:
        GAPS.append((label, why, str(e).split("\n")[0][:300]))
        print(f"  ⚑ GAP    {label}")
        return
    except Exception:                                            # noqa: BLE001
        FAIL.append((label + " (gap check errored)", traceback.format_exc()))
        print(f"  FAIL     {label} — the gap check itself broke")
        return
    PASS += 1
    print(f"  ok {PASS:3d}  {label}  ← FIXED: promote out of gap()")


# ───────────────────────────────────────────── the hub, behind a urlopen shim
class _Resp:
    def __init__(self, body: bytes, status: int = 200):
        self._b, self.status = body, status

    def read(self) -> bytes:
        return self._b

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


_FAIL_PATHS: set[str] = set()          # paths the shim should blow up on


def _urlopen(req, timeout=None):       # noqa: ARG001
    url = req.full_url
    path = url[len(hubtool.HUB):] or "/"
    body = req.data or b""
    headers = {k.lower(): v for k, v in req.headers.items()}
    WIRE.append((url, dict(headers), bytes(body)))
    if any(path.startswith(p) for p in _FAIL_PATHS):
        raise OSError(f"simulated network failure on {path}")
    st, chunks = [0], []
    qs = b""
    if "?" in path:
        path, _, q = path.partition("?")
        qs = q.encode()

    async def receive():
        return {"type": "http.request", "body": body, "more_body": False}

    async def send(msg):
        if msg["type"] == "http.response.start":
            st[0] = msg["status"]
        elif msg["type"] == "http.response.body":
            chunks.append(msg.get("body", b""))

    scope = {"type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1",
             "method": req.get_method(), "scheme": "http", "path": path,
             "raw_path": path.encode(), "query_string": qs, "root_path": "",
             "headers": [(k.encode(), str(v).encode())
                         for k, v in headers.items()],
             "client": ("127.0.0.1", 5), "server": ("hub.test", 80)}
    asyncio.run(hubapp.app(scope, receive, send))
    out = b"".join(chunks)
    if st[0] >= 400:
        raise OSError(f"HTTP {st[0]}: {out.decode('utf-8', 'replace')[:200]}")
    return _Resp(out)


hubtool.urllib.request.urlopen = _urlopen      # type: ignore[assignment]


def fresh_ident():
    """Forget every client identity — i.e. a brand-new machine."""
    shutil.rmtree(hubtool._ID_DIR, ignore_errors=True)
    try:
        os.remove(hubtool._LEGACY_ID)
    except OSError:
        pass
    hubtool._CUR.clear()
    os.environ.pop("MAILHUB_NAME", None)


def ident_file():
    """The ACTIVE identity's PERSISTED record (per-session name-keyed since
    the 2026-08-05 ruling; stored in the SQLite identity store since the
    orgtree-mailhub extraction — this reads what is durably on disk, exactly
    as the old JSON read did)."""
    nm = hubtool._active_name()
    if not nm:
        return {}
    d = hubtool._load_ident(nm)
    return d if d.get("uid") else {}


def become(name: str) -> str:
    """Switch this process to a named client identity, creating and
    registering it the first time. Since the per-session ruling this is the
    NORMAL shape — each name IS its own persisted identity file, so
    switching is just re-activating a name (no file swapping needed)."""
    hubtool._ident(name)
    hubtool.register()
    return str(ident_file()["slug"])


def hub_rows(sql="SELECT * FROM orgs", args=()):
    con = hubdb.connect()
    try:
        return [dict(r) for r in con.execute(sql, args).fetchall()]
    finally:
        con.close()


# ══════════════════════════════════════════════════════════════════════ §1
def sec_identity() -> None:
    print("\n§1  identity — minted once, chosen once, shaped correctly")

    def _mint_and_shape():
        fresh_ident()
        d = hubtool._ident("Redteam Chat")
        assert len(d["uid"]) == 64, d["uid"]          # two uuid4 hexes
        assert d["name"] == "redteam-chat", d
        parts = d["slug"].split(".")
        assert len(parts) == 3 and parts[0] == "redteam-chat", d["slug"]
        import hashlib
        assert parts[2] == hashlib.sha256(d["uid"].encode()).hexdigest()[:6]
    check("the uid is 256-bit, the name is slugified, the address has 3 parts",
          _mint_and_shape)

    def _minted_once_per_name():
        # per-session ruling (2026-08-05): the NAME is the identity key.
        # The same name always resumes the same uid/slug; a DIFFERENT name
        # is deliberately a different identity — that is what lets N
        # concurrent sessions each have their own deliver-once mailbox.
        fresh_ident()
        first = dict(hubtool._ident("stable"))
        for _ in range(3):
            again = hubtool._ident("stable")
            assert again["uid"] == first["uid"], "the uid was re-minted"
            assert again["slug"] == first["slug"]
        other = dict(hubtool._ident("something-else-entirely"))
        assert other["uid"] != first["uid"] and other["slug"] != first["slug"], (
            "two different session names shared one identity — sessions "
            "would race for each other's mail")
    check("a name resumes its own identity; a different name is a different "
          "identity", _minted_once_per_name)

    def _unnamed_refuses_rather_than_guesses():
        fresh_ident()
        os.environ.pop("MAILHUB_NAME", None)
        d = hubtool._ident()
        assert not d.get("slug"), "an unnamed client invented an address"
        out = hubtool.register()
        assert "error" in out and "name" in out["error"], out
    check("an unnamed client refuses to register instead of guessing a name",
          _unnamed_refuses_rather_than_guesses)

    def _hostile_names():
        for raw, want in (("../../etc/passwd", "etc-passwd"),
                          ("Ünïcodé Chat", "n-cod-chat"),
                          ("  spaced  out  ", "spaced-out"),
                          ("---", None), ("!!!", None), ("", None)):
            fresh_ident()
            d = hubtool._ident(raw)
            if want is None:
                assert not d.get("name"), (raw, d)
            else:
                assert d["name"] == want, (raw, d["name"])
                assert "/" not in d["slug"] and "." not in d["name"]
    check("hostile names are sanitised or refused, never pathy", _hostile_names)

    def _long_name_is_capped():
        fresh_ident()
        d = hubtool._ident("x" * 400)
        assert len(d["slug"]) <= 128, (
            f"a {len(d['slug'])}-character address was minted and PERSISTED. "
            f"The hub's slug regex caps at 128, so every register returns 422 "
            f"'malformed slug' — and because the name is immutable, the "
            f"client can never fix itself: the only remedy is deleting its "
            f"file under {hubtool._ID_DIR} by hand")
    # was a gap: an over-long immutable name bricked the client (every
    # register 422'd). Fixed 2026-08-05: _norm_name budgets the name to
    # 128 − len(user) − 6 − 2 before anything persists.
    check("an over-long name cannot brick the client identity",
          _long_name_is_capped)


# ══════════════════════════════════════════════════════════════════════ §2
def sec_race() -> None:
    print("\n§2  two chats registering at the same moment")

    def _concurrent_first_registration():
        # promoted from gap() 2026-08-05; re-keyed for the per-session
        # ruling the same day. The race now only exists when two processes
        # pick the SAME name — the O_EXCL mint makes exactly one starter
        # create that name's file; the other's os.open raises FileExistsError
        # and ADOPTS the file's uid. This exercises the real interleaving:
        # B completes fully between A's (absent) read and A's mint attempt.
        fresh_ident()
        pre = dict(hubtool._load_ident("gamma"))   # A reads: absent
        assert not pre.get("uid"), "fixture: A saw no identity"
        b = dict(hubtool._ident("gamma"))          # B completes first
        a = dict(hubtool._ident("gamma"))          # A mints → EEXIST → adopts
        assert a["uid"] == b["uid"], (
            "two racing starters of ONE name ended with DIFFERENT uids — the "
            "loser will register an address whose secret dies at its restart, "
            "and the first-write-wins hub strands that slug forever")
        assert a["slug"] == b["slug"]
    check("two processes minting the SAME name at once do not strand an "
          "address", _concurrent_first_registration)

    def _returning_session_resumes_its_identity():
        # the ruling's persistence half: the session saves its name and
        # REUSES it — a later process registering the remembered name gets
        # the same uid and therefore the same address back
        fresh_ident()
        first = dict(hubtool._ident("shared"))
        hubtool._CUR.clear()                       # a fresh process, later
        again = dict(hubtool._ident("shared"))
        assert again["uid"] == first["uid"] and again["slug"] == first["slug"]
    check("a returning session resumes its named identity (same address)",
          _returning_session_resumes_its_identity)

    def _legacy_single_identity_is_adopted():
        # the pre-ruling single-profile file: its uid must move to the new
        # per-name store so the already-registered address keeps working
        # (the hub is first-write-wins — a re-mint would strand it)
        fresh_ident()
        os.makedirs(os.path.dirname(hubtool._LEGACY_ID), exist_ok=True)
        legacy = {"uid": "e" * 64, "name": "old-timer"}
        with open(hubtool._LEGACY_ID, "w", encoding="utf-8") as f:
            json.dump(legacy, f)
        d = hubtool._ident("old-timer")
        assert d["uid"] == "e" * 64, (
            "the legacy identity was re-minted instead of adopted — its "
            "registered address is now unreachable forever")
        other = hubtool._ident("newcomer")
        assert other["uid"] != "e" * 64, (
            "a DIFFERENT name adopted the legacy uid — every session would "
            "collapse back into one identity")
    check("the pre-ruling single-profile identity is adopted by ITS name "
          "only", _legacy_single_identity_is_adopted)


# ══════════════════════════════════════════════════════════ §2b (redteam)
def sec_names() -> None:
    """The per-session ruling moved the identity key from THE PROFILE to THE
    NAME. That kills the old race — but only for sessions whose names differ,
    and nothing anywhere makes them differ. This section is about what the new
    key costs: what happens when two sessions pick the same name, and what
    happens when one session picks the wrong one."""
    print("\n§2b  per-session names — the new key, and what it gives up")

    def _taken_name_is_visibly_resumed():
        # was a finding: two sessions choosing the same words silently
        # merged into one mailbox. Same-name adoption stays BY DESIGN (it is
        # both the O_EXCL race fix and the ruling's resume-by-name), so the
        # fix is the cheap honest one the finding named: hub_register's
        # result now carries `resumed` whenever the name pre-existed, so a
        # session expecting a FRESH identity sees the collision and can
        # choose another name. (The listener half gets a hard lock — below.)
        fresh_ident()
        first = hubtool.register("orgtree-redteam")
        assert "resumed" not in first, (
            f"a brand-new name reported as resumed: {first}")
        hubtool._CUR.clear()                  # a DIFFERENT session, same idea
        second = hubtool.register("orgtree-redteam")
        assert second.get("resumed"), (
            "a second session registering an EXISTING name got no signal — "
            "the two silently share one mailbox and split each other's mail")
    check("names · registering a name that already exists says so "
          "(`resumed`) instead of silently merging",
          _taken_name_is_visibly_resumed)

    def _second_live_listener_is_refused():
        # was a finding (its strongest half): a second session on the same
        # name CONSUMED the first's mail. The standing-listener path — the
        # one that runs unattended for a whole session — now takes a
        # LIVE-HOLDER lock beside the identity file: a second `listen` on
        # the same name is refused while the first's pid is alive. (The
        # interactive hub_read path stays shared by design for the resume
        # case; `resumed` above is its visibility.)
        fresh_ident()
        become("locked-name")
        lock = hubtool._id_path("locked-name") + ".listening"
        # the live holder must be a FOREIGN pid: listen treats its own pid
        # as a stale self-lock and takes it over (correct — a crashed
        # listener must not brick its name)
        import subprocess
        sleeper = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"])
        with open(lock, "w", encoding="utf-8") as f:
            f.write(str(sleeper.pid))
        buf = io.StringIO()
        import contextlib
        try:
            with contextlib.redirect_stdout(buf):
                hubtool.listen("locked-name")   # must refuse, not loop
        finally:
            sleeper.kill()
            try:
                os.remove(lock)
            except OSError:
                pass
        out = buf.getvalue()
        assert "already listens" in out, (
            f"a second listener on a locked name was not refused: {out!r}")
    check("names · a second live listener on the same name is refused, not "
          "silently split", _second_live_listener_is_refused)

    def _typo_listener_refuses_and_names_the_known():
        # was a finding: listen minted on a miss, so `listen nebula-buidler`
        # produced a confident listener on a brand-new empty address while
        # the real mail sat at nebula-builder — and silence is
        # indistinguishable from 'no mail yet'. Fixed 2026-08-05: every verb
        # except register resolves EXISTING identities only (mint=False);
        # a listener miss refuses and prints the known names.
        fresh_ident()
        real = become("nebula-builder")
        become("outsider")
        hubtool.dispatch("hub_send", {"to": real, "body": "the real mail"})
        hubtool._CUR.clear()
        buf = io.StringIO()
        import contextlib
        with contextlib.redirect_stdout(buf):
            hubtool.listen("nebula-buidler")          # one transposition
        out = buf.getvalue()
        assert "no identity named" in out and "nebula-builder" in out, (
            f"a typo'd listen neither refused nor named the known "
            f"identities: {out!r}")
        assert "nebula-buidler" not in hubtool._known_names(), (
            "the typo'd listen MINTED an identity anyway")
    check("names · a typo'd listener refuses and prints the known names, "
          "minting nothing", _typo_listener_refuses_and_names_the_known)

    def _name_cannot_escape_the_identity_dir():
        for hostile in ("../../evil", "..\\..\\evil", "/etc/passwd",
                        "C:/Windows/win.ini", "a/../../b"):
            nm = hubtool._norm_name(hostile)
            assert "/" not in nm and "\\" not in nm and ".." not in nm, nm
            p = os.path.abspath(hubtool._id_path(nm))
            assert p.startswith(os.path.abspath(hubtool._ID_DIR) + os.sep), p
    def _split_is_disclosed_not_prevented():
        """What the three fixes did and did NOT do. The listener lock stops a
        second LISTENER; `resumed` DISCLOSES a name that already exists. The
        underlying property is unchanged and by design: one name is one
        identity, so two MCP clients on that name still share one
        deliver-once mailbox. Pinned so nobody later reads the fixes as
        prevention."""
        fresh_ident()
        me = become("shared-desk")
        become("shared-desk-sender")
        hubtool.dispatch("hub_send", {"to": me, "body": "for whoever asks first"})
        hubtool._CUR.clear()
        become("shared-desk")                  # a second session, same name
        out = json.loads(hubtool.dispatch("hub_read", {}))
        assert [m["body"] for m in out["messages"]] == ["for whoever asks first"], (
            "the residual changed shape — re-read the disclosure story")
        # and the disclosure is what the second session gets instead
        again = json.loads(hubtool.dispatch("hub_register", {"name": "shared-desk"}))
        assert again.get("resumed"), (
            "no `resumed` notice on a name that already existed — the "
            "disclosure that replaced prevention is missing")
    check("names · characterised: the mailbox split is DISCLOSED (`resumed`) "
          "and listener-locked, not prevented — two MCP clients on one name "
          "still share one deliver-once mailbox, by design",
          _split_is_disclosed_not_prevented)

    check("names · a hostile name cannot escape hub-clients/ (the name is a "
          "FILENAME now, which it was not before the ruling)",
          _name_cannot_escape_the_identity_dir)


# ══════════════════════════════════════════════════════ §2c (redteam, live)
def sec_crash() -> None:
    """THE IDENTITY FILE IS THE CREDENTIAL, AND IT IS WRITTEN IN PLACE.

    Not hypothetical: a power cut on 2026-08-05 cost this very session its
    address. It came back as orgtree-redteam.ncola-k8bx.7b471a while its old
    address .895ec4 was still on the hub roster — same name, new uid, and the
    old slug now has no surviving preimage on a first-write-wins hub, so it is
    unclaimable forever and anything sent to it is accepted and never read.
    The `resumed` notice correctly did NOT fire, which is how the loss was
    noticed in the first place.

    Both writers here are non-atomic: _save_ident truncates then dumps, and
    _mint_uid's O_EXCL path writes without fsync. The crash artifact is a
    zero-byte or truncated file — and what _ident does with one is mint a new
    identity over it, silently."""
    print("\n§2c  crash safety — the file that IS the credential")

    def _corrupt_file_is_loud_and_preserved():
        # was a gap; the shipped V1 fix chose QUARANTINE + LOUD REMINT over
        # the prescribed refusal. The SQLite store keeps the same TWO
        # promises — read-only verbs refuse, register() re-mints LOUDLY —
        # and strengthens the third: the wreck (now a pre-SQLite JSON file,
        # i.e. migration input) is preserved IN PLACE, byte-identical, never
        # renamed or overwritten. The scenario is a machine that inherited a
        # torn V1 identity file the migration could not read.
        fresh_ident()
        os.makedirs(hubtool._ID_DIR, exist_ok=True)
        with open(hubtool._id_path("survivor"), "w", encoding="utf-8") as f:
            f.write("")                # the inherited crash artifact
        hubtool._CUR.clear()
        ro = hubtool._ident("survivor", mint=False)
        assert not ro.get("uid"), (
            "a read-only verb proceeded against a corrupt identity file")
        out = hubtool.register("survivor")
        assert out.get("reminted"), (
            "re-registering over a corrupt file carried no warning — the "
            "session keeps its name, loses its address, and is told nothing")
        assert out.get("slug")
        assert io_read(hubtool._id_path("survivor")) == "", (
            "the corrupt source file was modified — migration input is "
            "read-only, and the wreck is the post-mortem evidence")
    check("crash · a corrupt inherited identity file is preserved in place "
          "and the re-mint is LOUD (`reminted`), never silent",
          _corrupt_file_is_loud_and_preserved)

    def _an_interrupted_save_does_not_destroy_the_old_identity():
        fresh_ident()
        hubtool._ident("durable")
        before = ident_file()
        assert before.get("uid")

        class _PowerCut(dict):                # dies mid-transaction, AFTER
            def items(self):                  # the identity row was already
                raise OSError("power cut")    # rewritten inside the tx
        try:
            hubtool._save_ident("durable", {"uid": "n" * 64,
                                            "name": "durable",
                                            "seen": _PowerCut(x=[1])})
        except OSError:
            pass
        after = ident_file()
        assert after.get("uid") == before["uid"], (
            f"an interrupted save left the identity as {after!r} — the "
            "store must roll the whole transaction back, or the credential "
            "is destroyed by the attempt")
    # the old store proved this with tmp + fsync + replace (5ef6028); the
    # SQLite store proves it with a transaction: the poisoned save above
    # fails AFTER the row rewrite ran, so only a real rollback passes
    check("crash · an interrupted save leaves the previous identity intact",
          _an_interrupted_save_does_not_destroy_the_old_identity)

    def _stale_listener_lock_is_recoverable():
        # the outage also left .listening locks behind for all three sessions;
        # this is the property that made recovery automatic rather than manual
        fresh_ident()
        hubtool._ident("relistener")
        lock = hubtool._id_path("relistener") + ".listening"
        with open(lock, "w", encoding="utf-8") as f:
            f.write("999999")                 # a pid that cannot be alive
        assert not hubtool._pid_alive(999999), "fixture: the pid must be dead"
        os.remove(lock)
    check("crash · a listener lock left by a killed session names a dead pid "
          "(the takeover path, exercised for real by the outage)",
          _stale_listener_lock_is_recoverable)


def io_read(path: str) -> str:
    try:
        return open(path, encoding="utf-8").read()
    except OSError:
        return ""


# ══════════════════════════════════════════════ §2d (redteam, post-fix)
def sec_mint_durability() -> None:
    """The old store's durability was per-file (tmp + fsync + replace, and an
    O_EXCL mint that fsynced inside the handle). The SQLite store carries the
    SAME property as engine configuration: synchronous=FULL under WAL on
    every connection — the uid is the ONLY copy of the secret, and the hub's
    copy of the fingerprint IS durable, so a power cut between the mint and
    the OS flush must not strand a hub-registered address (2026-08-05)."""
    print("\n§2d  durability of the store (the fix's other half)")

    def _store_is_full_synchronous():
        fresh_ident()
        con = hubtool._db()
        try:
            sync = con.execute("PRAGMA synchronous").fetchone()[0]
            mode = str(con.execute("PRAGMA journal_mode").fetchone()[0])
            assert int(sync) == 2, (
                f"the identity store runs synchronous={sync} — the uid is "
                f"the only copy of the secret, so anything below FULL "
                f"re-opens the torn-identity window the 2026-08-05 power "
                f"cut proved real")
            assert mode.lower() == "wal", mode
        finally:
            con.close()
    check("mint · the identity store runs synchronous=FULL under WAL (the "
          "uid is the only copy of the secret)", _store_is_full_synchronous)

    def _mint_is_committed_before_return():
        fresh_ident()
        fresh = hubtool._mint_uid("newborn")
        assert fresh.get("uid")
        con = hubtool._db()      # a SEPARATE connection sees only COMMITTED
        try:                     # state — an open transaction would not show
            row = con.execute("SELECT uid FROM identities WHERE name=?",
                              ("newborn",)).fetchone()
        finally:
            con.close()
        assert row and str(row["uid"]) == str(fresh["uid"]), (
            "_mint_uid returned before its transaction committed — a crash "
            "here leaves register() handing the hub a durable fingerprint "
            "of a secret that never reached disk, which is exactly the "
            "stranded-address shape the 2026-08-05 outage produced")
    check("mint · the minted uid is COMMITTED before register() can hand "
          "the hub a fingerprint", _mint_is_committed_before_return)

    def _wreck_is_preserved_in_place():
        # the old fix preserved a corrupt file by QUARANTINE (renamed
        # .corrupt-<ts>); the SQLite store preserves it IN PLACE, unmodified
        # — pre-SQLite files are migration input and migration input is
        # read-only. Same promise, stronger form: the evidence keeps its name.
        fresh_ident()
        os.makedirs(hubtool._ID_DIR, exist_ok=True)
        with open(hubtool._id_path("wrecked"), "wb") as f:
            f.write(b"\x00\x00\x00")
        hubtool._CUR.clear()
        hubtool._ident("wrecked")            # mints a NEW identity in the DB
        raw = open(hubtool._id_path("wrecked"), "rb").read()
        assert raw == b"\x00\x00\x00", (
            f"the corrupt source file was altered to {raw!r} — the wreck "
            f"must survive byte-identical for post-mortem")
    check("mint · a corrupt pre-SQLite identity file is preserved in place, "
          "byte-identical — the wreck survives for post-mortem",
          _wreck_is_preserved_in_place)


# ══════════════════════════════════════════════════════════════════════ §3
def sec_secret() -> None:
    print("\n§3  the uid is the secret — header only")

    def _header_only():
        fresh_ident()
        hubtool._ident("wire-watch")
        uid = ident_file()["uid"]
        WIRE.clear()
        hubtool.register()
        hubtool.dispatch("hub_list", {})
        out = hubtool.dispatch("hub_read", {})
        assert WIRE, "nothing was sent — the check would pass vacuously"
        for url, headers, body in WIRE:
            assert uid not in url, f"THE UID RODE IN A URL: {url}"
            assert uid not in body.decode("utf-8", "replace"), \
                "the uid was in a request BODY"
            carrying = [k for k, v in headers.items() if uid in str(v)]
            assert carrying == ["x-org-auth"], (
                f"the uid appeared outside X-Org-Auth: {carrying}")
        assert uid not in out, "the uid came back in a TOOL RESULT"
    check("the uid rides X-Org-Auth only — not URLs, bodies or results",
          _header_only)

    def _register_result_is_clean():
        fresh_ident()
        hubtool._ident("clean-result")
        uid = ident_file()["uid"]
        out = json.dumps(hubtool.register())
        assert uid not in out, "hub_register returned the uid to the model"
        assert "slug" in out and "roster" in out
    check("hub_register's result carries the address, never the uid",
          _register_result_is_clean)

    def _the_identity_store_is_not_world_readable():
        # promoted from gap() 2026-08-05: the store is chmod 0o600 at
        # creation. On Windows chmod cannot clear group/other bits (st_mode
        # is fabricated from the read-only flag), so the POSIX property is
        # measured by stat only where stat can express it; on Windows the
        # guard is that the chmod call EXISTS on the store creator — a drift
        # check on the mechanism, since the deployment the spec targets
        # (Linux) enforces the real bit.
        fresh_ident()
        hubtool._ident("perms")
        db = os.path.join(hubtool._ID_DIR, "clients.sqlite3")
        assert os.path.isfile(db)
        if os.name != "nt":
            mode = os.stat(db).st_mode & 0o777
            assert mode & 0o077 == 0, (
                f"the identity store holding the SECRETS is mode {mode:o} — "
                f"on a shared machine any other user can read it and become "
                f"every chat on this machine")
        else:
            src = open(hubtool.__file__, encoding="utf-8").read()
            assert "os.chmod(" in src and "0o600" in src, \
                "the 0o600 chmod left the store creator"
    check("the identity store is not readable by other users",
          _the_identity_store_is_not_world_readable)


# ══════════════════════════════════════════════════════════════════════ §4
def sec_listen() -> None:
    print("\n§4  listen mode — what a failed ack costs")

    def _read_acks_what_it_printed():
        me = become("reader")
        become("sender")
        for body in ("first", "second"):
            hubtool.dispatch("hub_send", {"to": me, "body": body})
        become("reader")
        out = json.loads(hubtool.dispatch("hub_read", {}))
        assert [m["body"] for m in out["messages"]] == ["first", "second"], out
        again = json.loads(hubtool.dispatch("hub_read", {}))
        assert again["messages"] == [], "an acked message came back"
    check("hub_read delivers once and acks what it delivered",
          _read_acks_what_it_printed)

    def _failed_ack_redelivers_with_no_dedupe():
        # hubtool keeps NO seen-ring (the org client does). If the ack fails,
        # the same message is surfaced again on the next pass — not once, but
        # every pass until the ack lands.
        me = become("dedupe-me")
        become("dedupe-sender")
        hubtool.dispatch("hub_send", {"to": me, "body": "only once please"})
        become("dedupe-me")
        _FAIL_PATHS.add("/api/ack")
        seen = []
        try:
            for _ in range(3):
                try:
                    out = json.loads(hubtool.dispatch("hub_read", {}))
                    seen += [m["body"] for m in out["messages"]]
                except OSError:
                    # the ack raised AFTER the poll returned the messages —
                    # which is the window: the user has already seen them
                    seen.append("only once please")
        finally:
            _FAIL_PATHS.discard("/api/ack")
        assert seen.count("only once please") <= 1, (
            f"the message was surfaced {seen.count('only once please')} times "
            f"while the ack was failing: hubtool has no dedupe, so an ack "
            f"outage repeats every unacked message on every pass — the org "
            f"client keeps a seen-ring for exactly this")
    # was a gap: no seen-ring, so an ack outage repeated every unacked
    # message on every pass. Fixed 2026-08-05: take_fresh keeps a persisted
    # 200-id ring in the (now name-keyed) identity file; the ack is still
    # attempted for every delivered id.
    check("a failing ack does not repeat the same message every pass",
          _failed_ack_redelivers_with_no_dedupe)


# ══════════════════════════════════════════════════════ §4b (redteam, live)
def sec_second_consumer() -> None:
    """LIVE REPORT 2026-08-05 (curator): a message shows `fetched` in the hub's
    own log — so something polled and received it — yet the armed listener
    never printed it. Their hypothesis was a seen-ring clobber from concurrent
    short-lived CLI processes rewriting the identity JSON.

    Two mechanisms could produce that, and they have OPPOSITE signatures:
      • a stale ring written over a newer one re-admits ids → REPEATS;
      • a second consumer on the same identity takes the message off the hub
        → SILENCE for whoever polls next.
    Only the second can hide a message, and the hub's `fetched` state says a
    consumer existed. This section measures both so the diagnosis is evidence
    rather than the more alarming-sounding story."""
    print("\n§4b  a second consumer on one identity (the silent-drop report)")

    def _stale_ring_causes_repeats_not_silence():
        me = become("ring-victim")
        become("ring-sender")
        hubtool.dispatch("hub_send", {"to": me, "body": "the only copy"})
        become("ring-victim")
        nm = hubtool._active_name()
        before = hubtool._load_ident(nm)          # a short-lived process's view
        out = json.loads(hubtool.dispatch("hub_read", {}))
        assert [m["body"] for m in out["messages"]] == ["the only copy"], out
        # …that process now writes ITS stale copy back, losing the ring entry
        hubtool._save_ident(nm, before)
        again = json.loads(hubtool.dispatch("hub_read", {}))
        # the hub already acked it, so nothing redelivers — but had it not,
        # the collapsed ring would have surfaced it AGAIN, never hidden it
        assert again["messages"] == [], again
        ring = (hubtool._load_ident(nm).get("seen") or {})
        assert not any("the only copy" in str(v) for v in ring.values())
    check("second-consumer · a stale identity write LOSES ring entries, whose "
          "worst case is a repeat — it can never hide a message (so the "
          "clobber hypothesis does not explain a silent drop)",
          _stale_ring_causes_repeats_not_silence)

    def _a_second_reader_takes_it_off_the_hub():
        me = become("two-mouths")
        become("two-mouths-sender")
        hubtool.dispatch("hub_send", {"to": me, "body": "for the listener"})
        become("two-mouths")
        # ANY other call on this identity that polls is a consumer: hub_read
        # (the MCP tool) is the one a session makes without thinking of it as
        # "reading mail" — it polls, rings, and ACKS.
        stolen = json.loads(hubtool.dispatch("hub_read", {}))
        # a PRECONDITION, not the finding: if the send never landed, `stolen`
        # is empty and so is the poll below — and the gap would report a
        # stolen message that was never sent (see `fixture` above)
        fixture([m["body"] for m in stolen["messages"]] == ["for the listener"],
                f"the send did not reach the reader: {stolen}")
        # what the listener's own next pass would see
        left = hubtool.take_fresh(hubtool.poll(0.0))
        assert left, (
            "the message was consumed by another call on the SAME identity "
            "and acked; the listener's next poll returns nothing, and the "
            "hub's log shows state=fetched — which is exactly the reported "
            "symptom")
    gap("second-consumer · a listener's mail cannot be consumed out from "
        "under it by another call on the same identity",
        "The mailbox is per IDENTITY and delivery is once, so every verb that "
        "polls — hub_read and hub_wait, not just `listen` — is a consumer. A "
        "session with the hubtool MCP server registered AND a listener armed "
        "has two mouths on one mailbox: whichever polls first takes the "
        "message, acks it, and the other never sees it. The listener LOCK "
        "(.listening) stops a second LISTENER; nothing stops a second READER. "
        "This is the same deliver-once property already characterised for two "
        "sessions sharing a name (§2b), reached from inside ONE session. "
        "Options: have the listener hold the read lock for hub_read too (an "
        "armed listener makes hub_read a no-op that points at the listener's "
        "output), or give the MCP read tool its own cursor rather than the "
        "consuming poll, so the listener stays the single consumer.",
        _a_second_reader_takes_it_off_the_hub)

    def _the_listener_lock_does_not_cover_readers():
        """Characterisation, so the boundary of the existing protection is
        explicit: the lock is about LISTENERS, and hub_read never looks at it."""
        become("lock-scope")
        lock = hubtool._id_path("lock-scope") + ".listening"
        with open(lock, "w", encoding="utf-8") as f:
            f.write(str(os.getpid()))          # a live listener, by pid
        try:
            out = json.loads(hubtool.dispatch("hub_read", {}))
            assert "messages" in out, out      # served, lock or no lock
        finally:
            os.remove(lock)
    check("second-consumer · characterised: hub_read serves normally while a "
          "listener lock is held — the lock guards the listener seat, not the "
          "mailbox", _the_listener_lock_does_not_cover_readers)


# ══════════════════════════════════════════════════ §4c (redteam, user report)
def sec_chat_receipts() -> None:
    """USER REPORT 2026-08-06: "when an org reads a message it goes to `read`,
    when a chat reads it only goes to `fetched`."

    The hub's ladder has two carriers, not one: `state` (queued → fetched) is
    moved by /api/ack, and `delivered_at` / `read_at` are moved by
    /api/receipts. Orgs drive BOTH — net.py keeps a _dlv_q and a _read_q and
    flushes them — so an org recipient walks ▫ → ✓ → ✓✓ → read. hubtool calls
    /api/ack and NOTHING ELSE, so a chat recipient stops at ✓ forever and the
    sender can never tell "the chat has it" from "the chat has read it".

    That is not a hub asymmetry: /api/receipts authorises on `to_slug IN
    (my slugs)` with no notion of kind, so a chat's receipts would be accepted
    today. The gap is entirely on the client side."""
    print("\n§4c  chat clients and the delivery ladder (user report)")

    def _a_chat_reports_delivery_like_an_org_does():
        me = become("ladder-reader")
        become("ladder-sender")
        hubtool.dispatch("hub_send", {"to": me, "body": "walk the ladder"})
        become("ladder-reader")
        out = json.loads(hubtool.dispatch("hub_read", {}))
        fixture([m["body"] for m in out["messages"]] == ["walk the ladder"],
                f"the fixture message never arrived: {out}")
        row = hub_rows("SELECT state, fetched_at, delivered_at, read_at "
                       "FROM messages WHERE to_slug = ?", (me,))[0]
        fixture(row["state"] == "fetched",
                f"the ack half did not run either: {row}")
        assert row["delivered_at"] or row["read_at"], (
            f"a chat consumed the message through hub_read — the call's "
            f"RETURN VALUE is the message entering the agent's context, "
            f"which is the same event an org reports as `read` — and the hub "
            f"row still carries delivered_at=None read_at=None. The sender "
            f"sees ✓ and never ✓✓: {row}")
    # ← FIXED (promoted out of gap(), 2026-08-06, same day): hubtool grew
    # `_receipts` and speaks /api/receipts in exactly the prescribed shape —
    # `listen` sends DELIVERED after the print, beside mark_seen/ack (a
    # failed surface reports no delivery); hub_read/hub_wait send READ from
    # the raw fresh dicts (which carry `id`; the tools' return shape stays
    # id-free). A listen-only session correctly tops out at ✓✓ delivered —
    # the diagnostic, not a shortfall. Best-effort: a lost receipt costs
    # display state only.
    check("receipts · a chat that consumes a message reports it, like an "
          "org does (user report 2026-08-06)",
          _a_chat_reports_delivery_like_an_org_does)

    # ---- 2026-08-09, from investigating the delivered-vs-read asymmetry.
    # The ASYMMETRY itself is deliberate and documented (read = provable entry
    # into context; a listener cannot prove it). What was NOT deliberate sat
    # beside it: `_receipts` swallowed a failed POST with `except: pass`,
    # while the org side has always RE-QUEUED (net._flush_receipts). So one
    # refused receipt — a hub blip, a restart — left the sender's ladder
    # saying `fetched` forever for mail that HAD been delivered, and the two
    # halves of one ladder degraded differently under the same fault.
    def _a_refused_receipt_is_retried_not_dropped():
        calls: list[list[str]] = []
        down = {"on": True}
        real = hubtool._call

        def flaky(path, payload, hub=None):                       # noqa: ANN001
            if path != "/api/receipts":
                return real(path, payload, hub=hub)
            calls.append([r["id"] for r in payload["receipts"]])
            if down["on"]:
                raise RuntimeError("hub refused the receipt")
            return {}

        hubtool._call = flaky                                     # type: ignore[assignment]
        try:
            with hubtool._RC_LOCK:
                hubtool._RC_RETRY.clear()
            hubtool._receipts([{"id": "r1"}, {"id": "r2"}], "delivered", hub="H")
            fixture(bool(hubtool._RC_RETRY.get("H")),
                    "the fixture's POST did not fail, so nothing was queued")
            down["on"] = False
            hubtool._receipts([{"id": "r3"}], "delivered", hub="H")
        finally:
            hubtool._call = real                                  # type: ignore[assignment]
            with hubtool._RC_LOCK:
                hubtool._RC_RETRY.clear()
        assert calls[-1] == ["r1", "r2", "r3"], (
            f"the receipts refused on the first cycle were dropped instead of "
            f"being retried on the next — the sender's ladder would sit at "
            f"`fetched` forever for mail that WAS delivered. Sent: {calls}")
    check("receipts · a refused receipt is retried on a later cycle, as the "
          "org side has always done", _a_refused_receipt_is_retried_not_dropped)

    def _the_retry_queue_is_bounded():
        """A hub down for hours must not grow this without limit — the oldest
        display states are the ones least worth catching up on."""
        real = hubtool._call
        hubtool._call = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("down"))  # noqa: ANN001
        try:
            with hubtool._RC_LOCK:
                hubtool._RC_RETRY.clear()
            for i in range(300):
                hubtool._receipts([{"id": f"b{i}"}], "delivered", hub="B")
            n = len(hubtool._RC_RETRY.get("B", []))
        finally:
            hubtool._call = real                                  # type: ignore[assignment]
            with hubtool._RC_LOCK:
                hubtool._RC_RETRY.clear()
        assert n <= 200, f"the retry queue grew unbounded to {n}"
    check("receipts · …and that retry queue is bounded",
          _the_retry_queue_is_bounded)

    # ---- PEER REPORT relayed by the user 2026-08-06 ----------------------
    # "an independent claude chat says unregister isn't an available verb to
    # them."
    #
    # The verb EXISTS on both surfaces since 4a4b635 — `hub_unregister` in
    # TOOLS and `if verb == "unregister"` in cli(). What is missing is the
    # ADVERTISEMENT: cli()'s catch-all usage line names seven verbs and omits
    # this one, so a session that runs `hubtool.py` bare — or mistypes a verb
    # and reads the error — is told the available set and unregister is not
    # in it. A verb nobody can discover is a verb nobody has.
    def _every_cli_verb_is_advertised():
        src = open(os.path.join(_REPO, "hubtool.py"),
                   encoding="utf-8").read()
        i = src.index("def cli(")
        body = src[i:]
        handled = set(re.findall(r'verb == "([a-z_]+)"', body)) | {
            v for grp in re.findall(r'verb in \(([^)]*)\)', body)
            for v in re.findall(r'"([a-z_]+)"', grp)}
        fixture("unregister" in handled,
                f"cli() no longer handles unregister at all: {sorted(handled)}")
        m = re.search(r'usage: hubtool\.py \[([^\]]*)\]', body)
        fixture(bool(m), "the catch-all usage line moved — re-read this check")
        # ⚠ the usage string is SPLIT across source lines, so a raw
        # split("|") captures a token like '\"\n          \"hubs'.
        # Strip the concatenation artefacts or the check invents a
        # missing verb that is plainly there (measured: it reported
        # `hubs` missing while the line advertises it).
        advertised = {v.strip().strip('\"').strip()
                      for v in m.group(1).split("|")}
        advertised = {v.split('\"')[-1].strip() for v in advertised}
        missing = sorted(handled - advertised)
        assert not missing, (
            f"cli() handles {missing} but the usage line advertises only "
            f"{sorted(advertised)} — the verb works and cannot be found. A "
            f"peer chat reported exactly this for `unregister`: they read "
            f"the usage line, did not see it, and concluded the verb was not "
            f"available to them")
    # ← FIXED: the implementer added `unregister` (and `fetch`) to the
    # usage line. Promoted 2026-08-06 under the redteam bug-fix grant,
    # after repairing a FALSE POSITIVE in this check itself: the usage
    # string is split across source lines, so the old raw split("|") read one
    # token as the tail of a broken string literal and reported `hubs`
    # missing while the line plainly advertises it. The check now
    # strips the concatenation artefacts before comparing.
    check("verbs · every verb cli() handles appears in the usage line "
          "it prints (peer report 2026-08-06)",
          _every_cli_verb_is_advertised)

    def _the_hub_would_accept_them_today():
        """ANTI-VACUITY for the gap above: if the hub REFUSED a chat's
        receipts, the fix would be a two-sided change and the finding would be
        pointing at the wrong file. It does not — the same call an org makes
        is accepted for a chat's own inbound message."""
        me = become("ladder-proof")
        become("ladder-proof-sender")
        hubtool.dispatch("hub_send", {"to": me, "body": "receipt me"})
        become("ladder-proof")
        json.loads(hubtool.dispatch("hub_read", {}))
        # ⚠ the id comes from the HUB, not from hub_read's return: the tool's
        # projection drops it (measured — KeyError 'id'), even though the raw
        # poll response carries it and `listen` already acks with those very
        # ids. Worth knowing for the fix: a receipt can be sent from INSIDE
        # hubtool without plumbing anything new to the caller.
        mid = hub_rows("SELECT id FROM messages WHERE to_slug = ? "
                       "ORDER BY received_at DESC LIMIT 1", (me,))[0]["id"]
        r = hubtool._call("/api/receipts",
                          {"receipts": [{"id": mid, "state": "read"}]})
        row = hub_rows("SELECT read_at FROM messages WHERE id = ?", (mid,))[0]
        assert row["read_at"], row
        # re-pinned on the fix (implementer): hub_read now sends the READ
        # receipt itself, so read_at is already set by the time this manual
        # copy arrives and the hub's read_at-IS-NULL guard records 0. That
        # proves BOTH halves at once — the hub accepted the client's
        # in-band receipt (read_at is set), and duplicates are idempotent
        # (recorded 0, the timestamp never overwritten).
        assert r.get("recorded") == 0, r
    check("receipts · the hub ACCEPTS a chat's receipt for its own mail "
          "(so the gap above is one-sided — client work, no hub change)",
          _the_hub_would_accept_them_today)


# ══════════════════════════════════════════════════════════════════════ §5
def sec_kind() -> None:
    print("\n§5  kind — who claims it, and can it be flipped")

    def _chat_registers_as_chat():
        fresh_ident()
        hubtool._ident("kinded")
        hubtool.register()
        row = hub_rows("SELECT kind FROM orgs WHERE slug LIKE 'kinded%'")[0]
        assert row["kind"] == "chat", row
    check("a chat client registers as kind:chat", _chat_registers_as_chat)

    def _unspecified_is_an_org():
        # the org client sends no `kind` at all — the default must be 'org'
        fresh_ident()
        hubtool._ident("orgish")
        d = ident_file()
        hubtool._call("/api/register", {"slug": d["slug"], "org_name": "x"})
        row = hub_rows("SELECT kind FROM orgs WHERE slug=?", (d["slug"],))[0]
        assert row["kind"] == "org", row
    check("a registration with no kind defaults to org", _unspecified_is_an_org)

    def _kind_cannot_be_flipped_later():
        fresh_ident()
        hubtool._ident("sticky-kind")
        hubtool.register()                       # kind:chat
        d = ident_file()
        hubtool._call("/api/register", {"slug": d["slug"], "org_name": "now an org",
                                        "kind": "org"})
        row = hub_rows("SELECT kind, org_name FROM orgs WHERE slug=?",
                       (d["slug"],))[0]
        assert row["kind"] == "chat", (
            "a re-registration flipped the client's kind — the roster's "
            "org/chat label would change under everyone")
        assert row["org_name"] == "now an org", "display fields still refresh"
    check("kind is set at first registration and cannot be flipped later",
          _kind_cannot_be_flipped_later)

    def _kind_is_cosmetic_for_delivery():
        # a chat and an org exchange mail exactly the same way — if kind ever
        # gates delivery, that is a behaviour change worth noticing
        fresh_ident()
        hubtool._ident("chat-side")
        hubtool.register()
        chat = ident_file()["slug"]
        fresh_ident()
        hubtool._ident("org-side")
        d = ident_file()
        hubtool._call("/api/register", {"slug": d["slug"], "org_name": "an org"})
        hubtool._call("/api/send", {"id": "m-cross-1", "to": chat,
                                    "body": "org → chat"})
        rows = hub_rows("SELECT to_slug, state FROM messages WHERE id='m-cross-1'")
        assert rows and rows[0]["to_slug"] == chat and rows[0]["state"] == "queued"
    check("kind labels the roster; it does not gate delivery",
          _kind_is_cosmetic_for_delivery)


# ══════════════════════════════════════════════════════════════════════ §6
def sec_migration() -> None:
    print("\n§6  the pre-kind database migration")

    def _alter_adds_the_column_and_keeps_the_rows():
        old_dir = os.path.join(_TMP, "oldhub")
        os.makedirs(old_dir, exist_ok=True)
        path = os.path.join(old_dir, "hub.sqlite3")
        con = sqlite3.connect(path)
        con.executescript("""
            CREATE TABLE orgs (slug TEXT PRIMARY KEY, fingerprint TEXT NOT NULL,
              org_name TEXT, username TEXT, blurb TEXT,
              registered_at TEXT NOT NULL, last_seen TEXT);
        """)
        con.execute("INSERT INTO orgs (slug, fingerprint, org_name, "
                    "registered_at) VALUES ('legacy.user.abc123','fp','Legacy',"
                    "'2026-01-01')")
        con.commit()
        con.close()
        real = (hubdb.DATA_DIR, hubdb.DB_PATH, hubdb.BLOB_DIR)
        hubdb.DATA_DIR, hubdb.DB_PATH = old_dir, path
        hubdb.BLOB_DIR = os.path.join(old_dir, "blobs")
        try:
            c = hubdb.connect()                  # runs the guarded ALTER
            try:
                row = dict(c.execute(
                    "SELECT slug, org_name, kind FROM orgs").fetchone())
            finally:
                c.close()
            assert row["slug"] == "legacy.user.abc123", row
            assert row["org_name"] == "Legacy", "the migration lost a row's data"
            assert row["kind"] == "org", (
                "a client registered before the kind column must read as an "
                "ORG, not as NULL — the roster renders kind directly")
            hubdb.connect().close()              # idempotent: ALTER twice
        finally:
            hubdb.DATA_DIR, hubdb.DB_PATH, hubdb.BLOB_DIR = real
    check("a pre-kind database gains the column, keeps its rows, and the "
          "migration is idempotent", _alter_adds_the_column_and_keeps_the_rows)


def sec_default_hub() -> None:
    print("\n§7  the machine's default hub (what the one-line installer sets)")

    def without_env(fn):
        """Run fn with MAILHUB_URL unset (the harness sets it for every
        other section), then put it back."""
        def run():
            saved = os.environ.pop("MAILHUB_URL", None)
            try:
                fn()
            finally:
                if saved is not None:
                    os.environ["MAILHUB_URL"] = saved
        return run

    def _addresses_are_normalized_like_addhub():
        fresh_ident()
        for typed, stored in (("home-pc", "http://home-pc:7370"),
                              ("home-pc:8000", "http://home-pc:8000"),
                              ("100.64.0.7", "http://100.64.0.7:7370"),
                              ("https://xyz.trycloudflare.com/",
                               "https://xyz.trycloudflare.com")):
            out = hubtool.default_hub(typed)
            assert out.get("default_hub") == stored, (typed, out)
            assert out.get("source") == "stored", out
            assert hubtool._stored_default_hub() == stored
    check("defaulthub · a bare host or host:port is stored as http + 7370, "
          "https as typed", without_env(_addresses_are_normalized_like_addhub))

    def _requests_go_where_the_default_points():
        fresh_ident()
        hubtool.default_hub("other-hub.test:7399")
        hubtool._ident("default-user")
        assert hubtool._hubs(ident_file()) == ["http://other-hub.test:7399"]
        WIRE.clear()
        hubtool.register()
        assert WIRE and WIRE[0][0] == \
            "http://other-hub.test:7399/api/register", WIRE[:1]
        os.environ["MAILHUB_URL"] = "http://env-hub.test"
        assert hubtool._hubs(ident_file()) == ["http://env-hub.test"], \
            "MAILHUB_URL must win over the stored default"
        note = hubtool.default_hub().get("note", "")
        assert "MAILHUB_URL" in note and "other-hub.test" in note, note
        del os.environ["MAILHUB_URL"]
        # addhub writes the identity's own list (the default it was using
        # first, then the new hub); a later default change leaves it alone
        hubtool._hubs_edit("default-user", add="own-hub.test")
        own = ["http://other-hub.test:7399", "http://own-hub.test:7370"]
        assert hubtool._hubs(ident_file()) == own, hubtool._hubs(ident_file())
        hubtool.default_hub("moved-hub.test")
        assert hubtool._hubs(ident_file()) == own, \
            "an identity's own list must win over a changed default"
    check("defaulthub · an identity without a list of its own uses it; "
          "MAILHUB_URL and the identity's own list win over it",
          without_env(_requests_go_where_the_default_points))

    def _clear_falls_back_to_the_local_hub():
        fresh_ident()
        hubtool.default_hub("home-pc")
        out = hubtool.default_hub("--clear")
        assert out.get("cleared") is True, out
        assert out.get("default_hub") == "http://127.0.0.1:7370", out
        assert out.get("source") == "built-in", out
        assert hubtool._stored_default_hub() == ""
    check("defaulthub · --clear forgets it and the local hub is used again",
          without_env(_clear_falls_back_to_the_local_hub))

    def _malformed_addresses_store_nothing():
        fresh_ident()
        hubtool.default_hub("home-pc")
        for bad in ("ftp://home-pc", "home pc", "home-pc:port",
                    "http://", "https://hub.test/?x=1"):
            out = hubtool.default_hub(bad)
            assert "error" in out, (bad, out)
            assert hubtool._stored_default_hub() == "http://home-pc:7370", bad
        saved = sys.stdout
        sys.stdout = io.StringIO()
        try:
            rc = hubtool.cli(["defaulthub", "ftp://home-pc"])
            printed = sys.stdout.getvalue()
        finally:
            sys.stdout = saved
        assert rc == 1 and "not a hub address" in printed, (rc, printed)
    check("defaulthub · a malformed address is refused, nothing is stored, "
          "and the verb exits 1", without_env(_malformed_addresses_store_nothing))

    def _reachability_is_reported():
        fresh_ident()
        out = hubtool.default_hub()             # MAILHUB_URL = the test hub
        assert out.get("source") == "MAILHUB_URL", out
        assert out.get("reachable") is True, out
        assert out.get("hub_name") == "test-hub", out
        os.environ.pop("MAILHUB_URL")
        try:
            out = hubtool.default_hub("dark-hub.test")
        finally:
            os.environ["MAILHUB_URL"] = "http://hub.test"
        assert out.get("reachable") is False and out.get("warning"), out
        assert hubtool._stored_default_hub() == "http://dark-hub.test:7370", \
            "an unreachable hub must still be stored (it may be offline now)"
    check("defaulthub · says whether the hub answers, and keeps an "
          "unreachable one", _reachability_is_reported)


def sec_preapprove() -> None:
    print("\n§8  pre-approving the mailhub tools (what the one-line installer "
          "writes)")
    root = os.path.join(_TMP, "preapprove")

    def clients(fn):
        """Run fn with CLAUDE_CONFIG_DIR and CODEX_HOME pointed at fresh
        folders of its own, then put the environment back."""
        def run():
            shutil.rmtree(root, ignore_errors=True)
            os.makedirs(os.path.join(root, "claude"))
            os.makedirs(os.path.join(root, "codex"))
            saved = {k: os.environ.get(k) for k in ("CLAUDE_CONFIG_DIR", "CODEX_HOME")}
            os.environ["CLAUDE_CONFIG_DIR"] = os.path.join(root, "claude")
            os.environ["CODEX_HOME"] = os.path.join(root, "codex")
            try:
                fn()
            finally:
                for k, v in saved.items():
                    if v is None:
                        os.environ.pop(k, None)
                    else:
                        os.environ[k] = v
        return run

    try:
        import tomllib
        toml = tomllib.loads
    except ModuleNotFoundError:                  # Python 3.10 and older
        toml = None
    settings = lambda: os.path.join(root, "claude", "settings.json")  # noqa: E731
    config = lambda: os.path.join(root, "codex", "config.toml")       # noqa: E731

    def read_bytes(path):
        with open(path, "rb") as f:
            return f.read()

    def write_bytes(path, data):
        with open(path, "wb") as f:
            f.write(data)

    def cli_out(*argv):
        saved = sys.stdout
        sys.stdout = io.StringIO()
        try:
            rc = hubtool.cli(list(argv))
            printed = sys.stdout.getvalue()
        finally:
            sys.stdout = saved
        return rc, printed

    # what `codex mcp add mailhub -- python <path>` writes (measured with
    # codex-cli 0.160.0, an apostrophe in the path)
    codex_added = ("[mcp_servers.mailhub]\n"
                   'command = "python"\n'
                   "args = ['''C:\\Users\\O'Brien X\\.orgtree\\hubtool\\hubtool.py''']\n")

    def _claude_new_settings():
        out = hubtool.preapprove("claude")
        assert out.get("changed") is True and "error" not in out, out
        assert out["file"] == settings(), out
        with open(settings(), encoding="utf-8") as f:
            assert json.load(f) == {"permissions": {"allow": ["mcp__mailhub"]}}
        assert hubtool.preapprove("claude").get("changed") is False, \
            "a second run must change nothing"
        with open(settings(), encoding="utf-8") as f:
            assert json.load(f)["permissions"]["allow"] == ["mcp__mailhub"]
    check("preapprove · claude: settings.json gets exactly mcp__mailhub in "
          "permissions.allow, once", clients(_claude_new_settings))

    def _claude_keeps_everything_else():
        before = {"model": "opus", "env": {"GRÜSSE": "naïve ✓"},
                  "permissions": {"allow": ["Bash(git status)"],
                                  "deny": ["WebFetch"], "defaultMode": "default"},
                  "hooks": {"Stop": [{"hooks": [{"type": "command",
                                                 "command": "echo done"}]}]}}
        write_bytes(settings(), b"\xef\xbb\xbf"
                    + json.dumps(before, indent=2, ensure_ascii=False).encode())
        assert hubtool.preapprove("claude").get("changed") is True
        with open(settings(), encoding="utf-8") as f:
            text = f.read()
        after = json.loads(text)
        assert "naïve ✓" in text, "non-ASCII must stay as written, not \\u-escaped"
        assert list(after) == list(before), "top-level order must not move"
        assert after["permissions"]["allow"] == ["Bash(git status)", "mcp__mailhub"]
        after["permissions"]["allow"].remove("mcp__mailhub")
        assert after == before, "nothing but the one rule may change"
        assert hubtool.preapprove("claude", remove=True).get("changed") is True
        with open(settings(), encoding="utf-8") as f:
            assert json.load(f) == before, "--remove must give the old settings back"
    check("preapprove · claude: every other setting is kept (non-ASCII as "
          "written, a BOM-led file reads); --remove gives the old settings back",
          clients(_claude_keeps_everything_else))

    def _claude_remove_tidies_what_it_made():
        assert hubtool.preapprove("claude").get("changed") is True
        assert hubtool.preapprove("claude", remove=True).get("changed") is True
        with open(settings(), encoding="utf-8") as f:
            assert json.load(f) == {}, "an empty permissions block must not stay"
        assert hubtool.preapprove("claude", remove=True).get("changed") is False
    check("preapprove · claude: --remove after a fresh install leaves no "
          "empty permissions block", clients(_claude_remove_tidies_what_it_made))

    def _claude_refuses_what_it_cannot_read():
        for bad in (b'{\n  // my comment\n  "model": "opus"\n}\n',
                    b'{"model": "opus",}',
                    b'{"permissions": {"allow": "mcp__x"}}',
                    b'{"permissions": ["allow"]}',
                    b'["not", "an", "object"]'):
            write_bytes(settings(), bad)
            out = hubtool.preapprove("claude")
            assert "error" in out and "yourself" in out["error"], (bad, out)
            assert read_bytes(settings()) == bad, ("it touched the file", bad)
            assert not os.path.exists(settings() + ".hubtool-tmp")
        rc, printed = cli_out("preapprove", "claude")
        assert rc == 1 and "mcp__mailhub" in printed, (rc, printed)
    check("preapprove · claude: settings it cannot read as plain JSON are "
          "left byte for byte, with what to add by hand",
          clients(_claude_refuses_what_it_cannot_read))

    def _claude_default_location():
        del os.environ["CLAUDE_CONFIG_DIR"]
        out = hubtool.preapprove("claude")
        home_settings = os.path.join(os.path.expanduser("~"), ".claude", "settings.json")
        try:
            assert out.get("file") == home_settings and out.get("changed") is True, out
            assert os.path.isfile(home_settings)
        finally:
            shutil.rmtree(os.path.dirname(home_settings), ignore_errors=True)
    check("preapprove · claude: without CLAUDE_CONFIG_DIR it is "
          "~/.claude/settings.json", clients(_claude_default_location))

    def _codex_adds_the_key_to_the_table():
        other = '\n[mcp_servers.mailhub2]\ncommand = "x"\n\n[mcp_servers.other]\ncommand = "y"\n'
        original = ('model = "gpt-6"\n\n' + codex_added + other).encode()
        write_bytes(config(), original)
        out = hubtool.preapprove("codex")
        assert out.get("changed") is True and "error" not in out, out
        text = read_bytes(config()).decode()
        assert text == ('model = "gpt-6"\n\n[mcp_servers.mailhub]\n'
                        'default_tools_approval_mode = "approve"\n'
                        + codex_added.split("\n", 1)[1] + other), text
        if toml:
            cfg = toml(text)
            assert cfg["mcp_servers"]["mailhub"]["default_tools_approval_mode"] == "approve"
            assert "default_tools_approval_mode" not in cfg["mcp_servers"]["mailhub2"]
            assert cfg["mcp_servers"]["mailhub"]["args"] == [
                "C:\\Users\\O'Brien X\\.orgtree\\hubtool\\hubtool.py"]
        assert hubtool.preapprove("codex").get("changed") is False
        assert hubtool.preapprove("codex", remove=True).get("changed") is True
        assert read_bytes(config()) == original, "--remove must give the old file back"
    check("preapprove · codex: the key goes into [mcp_servers.mailhub] only, "
          "once; --remove gives the old file back", clients(_codex_adds_the_key_to_the_table))

    def _codex_replaces_a_prompt_setting():
        write_bytes(config(), (codex_added + 'default_tools_approval_mode = "prompt"\n'
                               "\n[mcp_servers.mailhub.env]\nX = \"1\"\n").encode())
        assert hubtool.preapprove("codex").get("changed") is True
        text = read_bytes(config()).decode()
        assert text.count("default_tools_approval_mode") == 1, text
        assert text.index("default_tools_approval_mode") < text.index("[mcp_servers.mailhub.env]")
        if toml:
            cfg = toml(text)["mcp_servers"]["mailhub"]
            assert cfg["default_tools_approval_mode"] == "approve" and cfg["env"] == {"X": "1"}, cfg
    check("preapprove · codex: an existing approval mode is replaced, a "
          "sub-table after it is untouched", clients(_codex_replaces_a_prompt_setting))

    def _codex_keeps_line_ends_and_bom():
        crlf = b"\xef\xbb\xbf" + codex_added.replace("\n", "\r\n").encode()
        write_bytes(config(), crlf)
        assert hubtool.preapprove("codex").get("changed") is True
        got = read_bytes(config())
        assert got.startswith(b"\xef\xbb\xbf[mcp_servers.mailhub]\r\n"
                              b'default_tools_approval_mode = "approve"\r\n'), got
        assert b"\n" not in got.replace(b"\r\n", b""), "a bare LF crept in"
        assert hubtool.preapprove("codex", remove=True).get("changed") is True
        assert read_bytes(config()) == crlf
        write_bytes(config(), b'model = "x"\n[mcp_servers.mailhub]')   # no newline at the end
        assert hubtool.preapprove("codex").get("changed") is True
        assert read_bytes(config()) == (b'model = "x"\n[mcp_servers.mailhub]\n'
                                        b'default_tools_approval_mode = "approve"\n')
    check("preapprove · codex: CRLF line ends, a BOM and a table on the last "
          "line are handled", clients(_codex_keeps_line_ends_and_bom))

    def _codex_needs_the_server():
        out = hubtool.preapprove("codex")
        assert "error" in out and "register the server first" in out["error"], out
        assert not os.path.exists(config()), "it created a config without a server"
        write_bytes(config(), b'[mcp_servers.mailhub2]\ncommand = "x"\n')
        assert "error" in hubtool.preapprove("codex")
        assert read_bytes(config()) == b'[mcp_servers.mailhub2]\ncommand = "x"\n'
        assert hubtool.preapprove("codex", remove=True).get("changed") is False
        if toml:                                     # the read-back needs tomllib
            write_bytes(config(), codex_added.encode() + b"args = [\n")    # broken TOML
            out = hubtool.preapprove("codex")
            assert "would not read back as TOML" in out.get("error", ""), out
            assert read_bytes(config()) == codex_added.encode() + b"args = [\n"
    check("preapprove · codex: without a mailhub table, or when the result "
          "would not parse, it refuses and writes nothing", clients(_codex_needs_the_server))

    def _codex_without_tomllib():
        write_bytes(config(), codex_added.encode())
        saved = sys.modules.get("tomllib")
        sys.modules["tomllib"] = None                # as on Python 3.8 to 3.10
        try:
            out = hubtool.preapprove("codex")
        finally:
            if saved is None:
                sys.modules.pop("tomllib", None)
            else:
                sys.modules["tomllib"] = saved
        assert out.get("changed") is True, out
        assert read_bytes(config()).decode().startswith(
            '[mcp_servers.mailhub]\ndefault_tools_approval_mode = "approve"\n')
    check("preapprove · codex: works where tomllib is missing (Python 3.8 "
          "to 3.10)", clients(_codex_without_tomllib))

    def _cli_shape():
        assert cli_out("preapprove")[0] == 2
        assert cli_out("preapprove", "claude", "--bogus")[0] == 2
        rc, printed = cli_out("preapprove", "cursor")
        assert rc == 1 and "unknown client" in printed, (rc, printed)
        rc, printed = cli_out("preapprove", "claude")
        assert rc == 0 and json.loads(printed)["changed"] is True, printed
        assert "preapprove" in cli_out("no-such-verb")[1], "the usage line must list it"
    check("preapprove · the CLI verb: usage, unknown clients, exit codes",
          clients(_cli_shape))


def sec_history() -> None:
    print("\n§9  hub_history — recalling a conversation after a compaction "
          "(the engine's caps)")

    def silent_cli(argv):
        saved = sys.stdout
        sys.stdout = io.StringIO()
        try:
            rc = hubtool.cli(argv)
            return rc, sys.stdout.getvalue()
        finally:
            sys.stdout = saved

    def _a_v1_hub_says_it_needs_v2():
        fresh_ident()
        hubtool.register("history-v1")
        one = json.loads(hubtool.dispatch("hub_history", {"peer": "someone"}))
        listing = json.loads(hubtool.dispatch("hub_history", {}))
        whole = json.loads(hubtool.dispatch("hub_message", {"id": "m1"}))
        assert "v2.0" in one.get("error", ""), one
        assert "v2.0" in listing.get("error", ""), listing
        assert "v2.0" in whole.get("error", ""), whole
        rc, printed = silent_cli(["history", "history-v1", "someone"])
        assert rc == 1 and "v2.0" in printed, (rc, printed)
        rc, printed = silent_cli(["message", "history-v1", "m1"])
        assert rc == 1 and "v2.0" in printed, (rc, printed)
    check("history · on a v1 hub (no history route) hub_history and "
          "hub_message say they need v2, as tools and CLI verbs",
          _a_v1_hub_says_it_needs_v2)

    def at_ms(s):
        t = datetime.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%fZ").replace(
            tzinfo=datetime.timezone.utc)
        return (t - datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)) \
            // datetime.timedelta(milliseconds=1)

    class FakeHubs:
        """v2 hubs answering /api/history and /api/conversations from
        memory the way the hub does: newest first by (received_at, row),
        `limit` rows, the `<unix ms>-<row>` cursor in `before` (null at the
        start). Hubs in `down` refuse the connection, hubs in `v1` answer
        404. Every call is recorded as (hub, method, path)."""

        def __init__(self, held, convs=None, down=(), v1=()):
            self.held, self.convs = held, convs or {}
            self.down, self.v1 = set(down), set(v1)
            self.calls: list[tuple[str, str, str]] = []

        def __call__(self, path, payload=None, method="POST", timeout=30.0,
                     hub=None):
            self.calls.append((hub, method, path))
            if hub in self.down:
                raise urllib.error.URLError("connection refused")
            if hub in self.v1:
                raise urllib.error.HTTPError(f"{hub}{path}", 404, "Not Found",
                                             None, None)  # type: ignore[arg-type]
            if path == "/api/conversations":
                return {"conversations": self.convs.get(hub, [])}
            assert path.startswith("/api/history?"), path
            q = dict(urllib.parse.parse_qsl(path.split("?", 1)[1]))
            rows = sorted(self.held.get(hub, []), reverse=True,
                          key=lambda m: (at_ms(m["received_at"]), m["row"]))
            if q.get("before"):
                ms, row = (int(x) for x in q["before"].split("-"))
                rows = [m for m in rows
                        if (at_ms(m["received_at"]), m["row"]) < (ms, row)]
            limit = min(int(q.get("limit", 50)), 200)
            page = rows[:limit]
            nxt = (f"{at_ms(page[-1]['received_at'])}-{page[-1]['row']}"
                   if len(rows) > limit else None)
            return {"messages": [{k: v for k, v in m.items() if k != "row"}
                                 for m in page], "before": nxt}

        def __enter__(self):
            self.real, hubtool._call = hubtool._call, self
            return self

        def __exit__(self, *a):
            hubtool._call = self.real

    def msg(i, sender, to, body, **extra):
        return {"id": f"m{i}", "from": sender, "to": to, "body": body,
                "received_at": f"2026-10-09T00:{i:02d}:00.000Z", "row": i,
                **extra}

    def ids(page):
        return [r["id"] for r in page.get("messages", [])]

    def _a_page_is_previews_oldest_to_newest_and_read_only():
        fresh_ident()
        hubtool.register("history-shape")
        d = hubtool._ident(mint=False)
        me, hub = d["slug"], hubtool._hubs(d)[0]
        peer = "peer.someone.abcdef"
        long_body = "word \n\t " * 1000                 # 5,000+ characters
        held = {hub: [
            msg(1, peer, me, "first"),
            msg(2, me, peer, "second", reply_to="m1",
                delivered_at="x", read_at="2026-10-09T00:02:30Z",
                attachments=[{"id": "a1", "name": "notes.txt", "bytes": 9}]),
            msg(3, peer, me, long_body)]}
        with FakeHubs(held) as f:
            out = json.loads(hubtool.dispatch("hub_history",
                                              {"peer": peer, "limit": 500}))
        assert len(f.calls) == 1 and f.calls[0][1] == "GET", f.calls
        assert "limit=101" in f.calls[0][2], \
            f"100 a page, and one more to know if older mail exists: {f.calls}"
        assert all(p.startswith("/api/history") for _, _, p in f.calls), \
            f"hub_history must not ack, poll or send receipts: {f.calls}"
        rows = out["messages"]
        assert [r["id"] for r in rows] == ["m1", "m2", "m3"], rows
        assert [r["direction"] for r in rows] == ["received", "sent", "received"]
        assert rows[0] == {"id": "m1", "at": "2026-10-09T00:01:00.000Z",
                           "direction": "received", "from": peer, "to": me,
                           "preview": "first", "chars": 5,
                           "state": "queued"}, rows[0]
        assert rows[1]["state"] == "read" and rows[1]["reply_to"] == \
            {"id": "m1", "from": peer, "gist": "first"}, rows[1]
        assert rows[1]["attachments"] == [{"name": "notes.txt", "id": "a1"}]
        p = rows[2]["preview"]
        assert len(p) == 500 and p.endswith("…") and "  " not in p and \
            "\n" not in p, p[-40:]
        assert rows[2]["cut"] is True and rows[2]["chars"] == len(long_body)
        assert out["has_more"] is False and out["next_cursor"] is None, out
        assert "This is the start of your mail" in out["note"] and \
            "hub_message" in out["note"], out["note"]
        assert "hubs" not in out and "errors" not in out, out
        with FakeHubs(held) as f:
            newest = hubtool.history(d, peer, "", 2)
            older = hubtool.history(d, peer, newest["next_cursor"], 2)
        assert ids(newest) == ["m2", "m3"] and newest["has_more"] is True
        cur = newest["next_cursor"]
        assert cur.startswith("h1:") and f"cursor={cur}" in newest["note"], newest
        edge = at_ms(held[hub][1]["received_at"])
        assert f.calls[-1][2] == \
            f"/api/history?with={peer}&threads=1&limit=3&before={edge + 1}-0", f.calls
        assert ids(older) == ["m1"] and older["has_more"] is False, older
        bad = json.loads(hubtool.dispatch("hub_history",
                                          {"peer": peer, "limit": "lots"}))
        assert "must be a number" in bad.get("error", ""), bad
    check("history · previews of 500 characters (whitespace collapsed, cut "
          "marked), oldest to newest, at most 100 a page, and read-only",
          _a_page_is_previews_oldest_to_newest_and_read_only)

    def _the_page_budget_stops_early_and_says_so():
        fresh_ident()
        hubtool.register("history-budget")
        d = hubtool._ident(mint=False)
        me, hub = d["slug"], hubtool._hubs(d)[0]
        peer = "peer.budget.abcdef"
        held = {hub: [msg(i, peer, me, "x" * 600) for i in range(1, 41)]}
        with FakeHubs(held) as f:
            out = hubtool.history(d, peer, "", 40)
            first_calls = list(f.calls)
            rest = hubtool.history(d, peer, out["next_cursor"], 40)
        assert ids(out) == [f"m{i}" for i in range(9, 41)], ids(out)  # 32 x 500 = 16,000
        assert [c[2] for c in first_calls] == \
            [f"/api/history?with={peer}&threads=1&limit=41"], \
            f"one request: the cursor comes from the last message shown: {first_calls}"
        assert out["has_more"] and \
            "stopped there to stay within 16000" in out["note"], out["note"]
        assert ids(rest) == [f"m{i}" for i in range(1, 9)] and \
            rest["has_more"] is False, rest
        with FakeHubs({hub: [msg(1, peer, me, "y" * 40000)]}):
            one = hubtool.history(d, peer, "", 20)
        assert len(one["messages"]) == 1, "a page always shows one message"
        with FakeHubs({hub: [msg(1, peer, me, "hi")]}):
            start = hubtool.history(d, peer)
        assert start["has_more"] is False and start["next_cursor"] is None
        assert "This is the start of your mail" in start["note"], start["note"]
        with FakeHubs({hub: []}):
            none = hubtool.history(d, peer)
        assert "You have no mail with" in none["note"], none
    check("history · a page holds at most 16,000 characters of previews "
          "(always one message), says when it stopped early, and says where "
          "the conversation starts", _the_page_budget_stops_early_and_says_so)

    hub_a, hub_b = "http://hub-a.test:7370", "http://hub-b.test:7370"

    def two_hubs(name):
        fresh_ident()
        hubtool.register(name)
        d = dict(hubtool._ident(mint=False))
        d["hubs"] = [hub_a, hub_b]
        return d

    def conversation(me, peer):
        def m(mid, mine, at, row):
            return {"id": mid, "from": me if mine else peer,
                    "to": peer if mine else me, "body": f"text {mid}",
                    "received_at": f"2026-10-09T01:00:{at}Z", "row": row}
        # a's and b's mail interleave; "dup" is on both (b's copy is later);
        # at .500 two messages tie across the hubs, and at .700 three tie on
        # a with its rows against the order of their ids
        return {hub_a: [m("a1", True, "00.100", 1), m("dup", True, "00.300", 2),
                        m("t2", False, "00.500", 3), m("w3", False, "00.700", 4),
                        m("w2", False, "00.700", 5), m("w1", False, "00.700", 6),
                        m("a2", True, "00.900", 7)],
                hub_b: [m("b1", False, "00.200", 1), m("dup", True, "00.350", 2),
                        m("t1", True, "00.500", 3), m("b2", False, "00.800", 4)]}

    whole = ["a1", "b1", "dup", "t1", "t2", "w1", "w2", "w3", "b2", "a2"]

    def _several_hubs_merge_into_one_conversation():
        d = two_hubs("history-merge")
        peer = "peer.merge.abcdef"
        held = conversation(d["slug"], peer)
        for lim in (1, 2, 3, 4, 10, 20):
            pages, cursor, out = [], "", {}
            with FakeHubs(held) as f:
                for _ in range(20):
                    out = hubtool.history(d, peer, cursor, lim)
                    pages.append(ids(out))
                    if not out["has_more"]:
                        break
                    cursor = out["next_cursor"]
            assert [i for p in reversed(pages) for i in p] == whole, (lim, pages)
            assert all(len(p) <= lim for p in pages), (lim, pages)
            assert "This is the start of your mail" in out["note"], out["note"]
            assert out["hubs"] == [hub_a, hub_b] and "errors" not in out, out
            if lim == 20:
                assert len(f.calls) == 2, f"one request to each hub: {f.calls}"
                dup = next(r for r in out["messages"] if r["id"] == "dup")
                assert dup["at"] == "2026-10-09T01:00:00.350Z", dup
    check("history · several hubs: one conversation merged by hub time then "
          "id, each message once, in pages of any size without gaps or "
          "repeats (a tie at one millisecond, a message held on both hubs)",
          _several_hubs_merge_into_one_conversation)

    def _a_hub_that_does_not_answer_is_named():
        d = two_hubs("history-dark")
        peer = "peer.dark.abcdef"
        held = conversation(d["slug"], peer)
        with FakeHubs(held, down={hub_b}):
            out = hubtool.history(d, peer, "", 20)
        assert ids(out) == ["a1", "dup", "t2", "w1", "w2", "w3", "a2"], out
        assert hub_b in out["note"] and "did not answer" in out["note"] and \
            "start of your mail" not in out["note"], out["note"]
        assert out["hubs"] == [hub_a] and list(out["errors"]) == [hub_b], out
        assert out["has_more"] is False, out
        with FakeHubs(held, down={hub_b}):
            page1 = hubtool.history(d, peer, "", 2)
        with FakeHubs(held):
            page2 = hubtool.history(d, peer, page1["next_cursor"], 20)
            again = hubtool.history(d, peer, "", 2)
        assert ids(page1) == ["w3", "a2"] and hub_b in page1["note"], page1
        assert ids(page2) == ["a1", "b1", "dup", "t1", "t2", "w1", "w2"], \
            f"b answers again: its mail older than page 1 is on page 2: {page2}"
        assert ids(again) == ["b2", "a2"], \
            f"asking again for page 1 brings b's newer mail: {again}"
        with FakeHubs(held, v1={hub_b}):
            old = hubtool.history(d, peer, "", 20)
        assert ids(old) == ids(out) and "keeps no history" in old["note"] and \
            "v2.0" in old["note"], old
        with FakeHubs(held, down={hub_a, hub_b}):
            dark = hubtool.history(d, peer, "", 20)
        assert set(dark) == {"error"} and hub_a in dark["error"] and \
            hub_b in dark["error"], dark
    check("history · a hub that does not answer: the page holds the other "
          "hubs' mail, the note names it and claims no start, the next page "
          "gets its older mail and asking again its newer; a v1 hub is named "
          "too; no hub answering is an error naming them",
          _a_hub_that_does_not_answer_is_named)

    def _a_cursor_belongs_to_its_conversation():
        d = two_hubs("history-cursor")
        peer = "peer.cursor.abcdef"
        with FakeHubs(conversation(d["slug"], peer)):
            first = hubtool.history(d, peer, "", 2)
        cur = first["next_cursor"]
        other = hubtool.history(d, "someone.else.abcdef", cur, 2)
        assert "another conversation" in other.get("error", ""), other
        old = hubtool.history(d, peer, "1760000000000-41", 2)
        assert "older hubtool" in old.get("error", "") and \
            "without a cursor" in old["error"], old
        junk = hubtool.history(d, peer, "h1:nonsense", 2)
        assert "next_cursor" in junk.get("error", ""), junk
        odd = hubtool._write_cursor(peer, (1760000000123, "x:y%z é"), ["p:q"])
        assert hubtool._read_cursor(peer, odd) == \
            ((1760000000123, "x:y%z é"), {"p:q"}, ""), odd
    check("history · a cursor belongs to its conversation; one from v2.0.0's "
          "hubtool, or anything else, is refused saying what to do; any "
          "message id survives the round trip",
          _a_cursor_belongs_to_its_conversation)

    def _conversations_one_row_per_address():
        d = two_hubs("history-listing")
        me, peer = d["slug"], "peer.listing.abcdef"

        def row(who, unread, sender, body, at):
            return {"with": who, "unread": unread,
                    "last": {"id": body, "from": sender, "body": body,
                             "received_at": f"2026-10-09T01:00:{at}.000Z"}}
        convs = {hub_a: [row(peer, 1, peer, "newest, on a", "02"),
                         row("other.x.abcdef", 0, me, "oldest", "00")],
                 hub_b: [row("third.x.abcdef", 2, me, "on b only", "03"),
                         row(peer, 3, me, "older, on b", "01")]}
        with FakeHubs({}, convs=convs):
            out = hubtool.history(d)
        rows = out["conversations"]
        assert [r["with"] for r in rows] == \
            ["third.x.abcdef", peer, "other.x.abcdef"], rows
        assert rows[1] == {"with": peer, "unread": 4,
                           "last_at": "2026-10-09T01:00:02.000Z",
                           "last_from": peer, "last": "newest, on a",
                           "hubs": [hub_a, hub_b]}, rows[1]
        assert "errors" not in out, out
        with FakeHubs({}, convs=convs, down={hub_b}):
            dark = hubtool.history(d)
        assert [r["with"] for r in dark["conversations"]] == \
            [peer, "other.x.abcdef"], dark
        assert hub_b in dark["note"] and list(dark["errors"]) == [hub_b], dark
    check("history · with no peer: one row per address across hubs (unread "
          "summed, the newest last message, the hubs named); a hub that does "
          "not answer is named", _conversations_one_row_per_address)

    def _a_message_s_whole_text():
        fresh_ident()
        hubtool.register("history-whole")
        text = "é" * 150_000
        seen: list[str] = []
        real = hubtool.urllib.request.urlopen

        def fake(req, timeout=None):                             # noqa: ARG001
            seen.append(req.full_url)
            return _Resp(text.encode("utf-8"))
        hubtool.urllib.request.urlopen = fake
        try:
            out = json.loads(hubtool.dispatch("hub_message", {"id": "a/b c"}))
        finally:
            hubtool.urllib.request.urlopen = real
        assert seen and seen[0].endswith("/api/messages/a%2Fb%20c/body"), seen
        assert out["chars"] == 150_000 and len(out["body"]) == 100_000, \
            (out["chars"], len(out["body"]))
        assert out["cut"] is True and "150000" in out["note"], out
        assert "error" in json.loads(hubtool.dispatch("hub_message", {}))
    check("history · hub_message gives one message's whole text (at most "
          "100,000 characters, saying so)", _a_message_s_whole_text)

    def _the_compaction_hint_names_recent_correspondents():
        fresh_ident()
        hubtool.register("hint")
        again = hubtool.register("hint")      # v1: no conversations to name
        assert "hub_history" in again.get("recall", ""), again
        assert "most recent" not in again["recall"], again["recall"]
        convs = {"conversations": [
            {"with": f"p{i}.x.abcdef",
             "last": {"received_at": f"2026-10-09T00:{i:02d}:00.000Z"}}
            for i in range(1, 9)]}
        real = hubtool._call

        def fake(path, payload=None, method="POST", timeout=30.0, hub=None):
            if path == "/api/conversations":
                return convs
            return real(path, payload, method=method, timeout=timeout, hub=hub)
        hubtool._call = fake
        try:
            recall = hubtool.register("hint").get("recall", "")
        finally:
            hubtool._call = real
        assert recall.endswith("p8.x.abcdef, p7.x.abcdef, p6.x.abcdef, "
                               "p5.x.abcdef, p4.x.abcdef, p3.x.abcdef"), recall
        assert "before you reply" in recall, recall
        assert "hub_history" in hubtool._INSTRUCTIONS and \
            "Before you reply" in hubtool._INSTRUCTIONS
        desc = next(t for t in hubtool.TOOLS if t["name"] == "hub_history")
        assert "compaction" in desc["description"], desc
    check("history · the hint (recall before you reply) is in the server's "
          "instructions, the tool, and a resumed hub_register, which names "
          "the 6 most recent correspondents",
          _the_compaction_hint_names_recent_correspondents)


def main() -> int:
    print("orgtree · FR-06 hub chat clients (hub/hubtool.py)")
    sec_identity()
    sec_race()
    sec_names()
    sec_crash()
    sec_mint_durability()
    sec_secret()
    sec_listen()
    sec_second_consumer()
    sec_chat_receipts()
    sec_kind()
    sec_migration()
    sec_default_hub()
    sec_preapprove()
    sec_history()

    print()
    if GAPS:
        print("findings (asserted inverted — they turn RED when fixed):")
        for label, why, saw in GAPS:
            print(f"  ⚑ {label}\n      why: {why}\n      saw: {saw}")
        print()
    if FAIL:
        for label, tb in FAIL:
            print(f"\n✗ {label}\n{tb}")
        print(f"hubtool: {PASS} passed · {len(FAIL)} FAILED · {len(GAPS)} findings")
        return 1
    print(f"hubtool: all {PASS} checks passed"
          + (f" · {len(GAPS)} findings" if GAPS else ""))
    return 0


if __name__ == "__main__":
    try:
        rc = main()
    finally:
        shutil.rmtree(_TMP, ignore_errors=True)
    sys.exit(rc)
