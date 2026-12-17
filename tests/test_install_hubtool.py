"""The hubtool installers after hubtool.py (Mail hub 2.11.0): only the Rust
binary is installed, on every platform that has a release build.

    * THERE IS NO PYTHON CLIENT. hubtool.py, its SessionStart hook
      (session-start.sh, install-hook.py) are gone, and nothing released
      installs or names them.
    * THE HUBTOOL RELEASE INSTALLER PICKS THE BINARY BY PLATFORM. Windows x64,
      Linux x86-64, macOS arm64 and macOS x86-64 each get their own verified
      executable; any other system gets build-from-source instructions and
      downloads nothing. It needs no Python.
    * THE MAIL HUB'S OWN INSTALLERS ARE THIN WRAPPERS. The README's
      releases/latest/download/install-hubtool.{sh,ps1} fetch the installer of
      one pinned hubtool release and hand it their arguments. The pin is the
      version in hubtool/Cargo.toml, so a hubtool version bump that forgets
      the wrappers is red here.
    * THE RELEASE WORKFLOWS SHIP EXACTLY THAT: the four binaries, the two
      stamped installers and SHA256SUMS from hubtool-release.yml; the two
      wrappers (no hubtool.py) from release.yml.

Hermetic: scripts run in a throwaway HOME with a PATH of stand-ins (fake
uname, recording claude/codex, a fake hubtool binary) and file:// or
loopback downloads only. Never the real profile, a real hub or the network.

    python tests/test_install_hubtool.py
"""

from __future__ import annotations

import functools
import hashlib
import http.server
import importlib.util
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import traceback
from pathlib import Path

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]
REPO = Path(__file__).resolve().parents[1]
RELEASE = "https://github.com/Maurdekye/orgtree-mailhub/releases"
WRAPPERS = ("install-hubtool.sh", "install-hubtool.ps1")
PY_CLIENT = re.compile(r"(?<![\w.-])hubtool\.py")  # not stage-hubtool.py, test_install_hubtool.py
BINARIES = {  # uname -sm -> release asset
    "Linux x86_64": "hubtool-linux-x64",
    "Darwin arm64": "hubtool-macos-arm64",
    "Darwin x86_64": "hubtool-macos-x64",
}

PASS = 0
FAIL: list[tuple[str, str]] = []
SKIP: list[str] = []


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


def read(name: str) -> str:
    return (REPO / name).read_text(encoding="utf-8")


def version() -> str:
    return re.search(r'^version = "([^"]+)"$', read("hubtool/Cargo.toml"), re.M)[1]


def posix_sh() -> str | None:
    """A POSIX sh that runs scripts from a native path: /bin/sh, or Git's sh
    on Windows."""
    if os.name != "nt":
        return "/bin/sh"
    git = shutil.which("git")
    if git:
        for up in (Path(git).parent.parent, Path(git).parent.parent.parent):
            sh = up / "usr" / "bin" / "sh.exe"  # not bin/sh.exe: that one puts /usr/bin first on PATH
            if sh.exists():
                return str(sh)
    return None


def load_stage():
    spec = importlib.util.spec_from_file_location("stage_hubtool", REPO / "tools" / "stage-hubtool.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# A stand-in for the hubtool binary: the four calls the installer makes.
FAKE_HUBTOOL = r'''#!/bin/sh
case "$1" in
  --installer-default) echo http://127.0.0.1:1 ;;
  --installer-field) sed -n "s/.*\"$2\": *\"\([^\"]*\)\".*/\1/p" ;;
  defaulthub) printf '{"default_hub":"%s","reachable":false}\n' "$2" ;;
  preapprove) printf '{"client":"%s","changed":true,"file":"x"}\n' "$2" ;;
esac
echo "$*" >> "$HOME/hubtool-calls"
'''


def toolbox(root: Path, uname_sm: str, shasum_only: bool = False) -> Path:
    """A PATH holding only what the installer may use: wrappers around the
    real tools, a uname that reports `uname_sm`, recording claude/codex."""
    bin_dir = root / "bin"
    bin_dir.mkdir()
    real = {}
    for tool in ("mkdir", "curl", "mktemp", "chmod", "mv", "rm", "sed", "cat", "sha256sum"):
        found = shutil.which(tool, path=os.environ.get("PATH"))
        if not found and os.name == "nt":
            sh = posix_sh()
            cand = Path(sh).parent / (tool + ".exe") if sh else None  # Git's usr/bin
            found = str(cand) if cand and cand.exists() else None
        assert found, f"{tool} is needed to run this test"
        real[tool] = Path(found).as_posix()

    def script(name: str, body: str) -> None:
        p = bin_dir / name
        p.write_text("#!/bin/sh\n" + body + "\n", encoding="utf-8", newline="\n")
        p.chmod(0o755)

    for tool, path in real.items():
        if tool == "sha256sum" and shasum_only:
            continue
        script(tool, f'exec "{path}" "$@"')
    if shasum_only:  # macOS before 15 has shasum, not sha256sum
        script("shasum", f'[ "$1" = -a ] && [ "$2" = 256 ] || exit 2\nshift 2\nexec "{real["sha256sum"]}" "$@"')
    script("sh", f'exec "{Path(posix_sh()).as_posix()}" "$@"')
    system, machine = uname_sm.split()
    script("uname", f'case "$1" in -s) echo {system} ;; -m) echo {machine} ;; '
                    f'-sm|"") echo {system} {machine} ;; esac')
    for name in ("claude", "codex"):
        script(name, 'printf "%s\\n" "$*" >> "$HOME/' + name + '-calls"')
    return bin_dir


def staged(root: Path) -> Path:
    """tools/stage-hubtool.py run on stand-in binaries (all four)."""
    binaries = root / "binaries"
    binaries.mkdir()
    stage = load_stage()
    for name in stage.ASSETS:
        data = FAKE_HUBTOOL if not name.endswith(".exe") else "MZ fake windows binary " + name
        (binaries / name).write_bytes(data.encode())
    dist = root / "dist"
    stage.stage(binaries, dist, f"hubtool-v{version()}")
    return dist


def run_sh(script: Path, args: list[str], home: Path, bin_dir: Path, base: str) -> subprocess.CompletedProcess:
    sh = posix_sh()
    env = {"HOME": str(home), "PATH": bin_dir.as_posix() if os.name != "nt" else str(bin_dir),
           "HUBTOOL_BASE_URL": base, "SYSTEMROOT": os.environ.get("SYSTEMROOT", "")}
    if os.name == "nt":  # Git's sh maps a Windows PATH; give it the POSIX form
        drive, rest = os.path.splitdrive(str(bin_dir))
        env["PATH"] = "/" + drive.rstrip(":").lower() + rest.replace("\\", "/")
    return subprocess.run([sh, str(script), *args], env=env, capture_output=True,
                          text=True, encoding="utf-8", timeout=60)


def file_url(path: Path) -> str:
    return path.resolve().as_uri()


# ─────────────────────────────────────────────────────────────── the checks
def _no_python_client():
    for name in ("hubtool.py", "session-start.sh", "install-hook.py"):
        assert not (REPO / name).exists(), f"{name} is still in the repository"
    installers = ("hubtool/install-hubtool.sh", "hubtool/install-hubtool.ps1", *WRAPPERS)
    for name in installers + ("tools/stage-hubtool.py", "tools/hubtool-assets.py",
                              ".github/workflows/hubtool-release.yml", ".github/workflows/release.yml"):
        assert not PY_CLIENT.search(read(name)), f"{name} still names hubtool.py"
    for name in installers:
        assert "python" not in read(name).lower(), f"{name} still uses Python"


def _wrappers_pin_the_cargo_version():
    tag = f"hubtool-v{version()}"
    sh = read("install-hubtool.sh")
    ps = read("install-hubtool.ps1")
    assert re.search(rf"^HUBTOOL_TAG={re.escape(tag)}$", sh, re.M), f"install-hubtool.sh must pin HUBTOOL_TAG={tag}"
    assert re.search(rf"^\s*\$HubtoolTag = '{re.escape(tag)}'$", ps, re.M), f"install-hubtool.ps1 must pin $HubtoolTag = '{tag}'"
    for text in (sh, ps):
        assert f"{RELEASE}/download/" in text


def _stage_ships_four_binaries():
    with tempfile.TemporaryDirectory() as tmp:
        dist = staged(Path(tmp))
        stage = load_stage()
        names = sorted(p.name for p in dist.iterdir())
        assert names == sorted([*stage.ASSETS, "install-hubtool.ps1", "install-hubtool.sh", "SHA256SUMS"]), names
        assert len(names) == 7, names
        sums = (dist / "SHA256SUMS").read_text()
        for p in dist.iterdir():
            if p.name != "SHA256SUMS":
                assert f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.name}\n" in sums, p.name
        sh = (dist / "install-hubtool.sh").read_text()
        for name in ("install-hubtool.sh", "install-hubtool.ps1"):
            left = re.findall(r"@[A-Z0-9_]+@", (dist / name).read_text())
            assert not left, f"{name}: unstamped {left}"
        for asset in BINARIES.values():
            assert hashlib.sha256((dist / asset).read_bytes()).hexdigest() in sh, asset


def _release_installer_picks_the_binary(uname_sm: str, asset: str, shasum_only: bool = False):
    def go():
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            dist = staged(root)
            home = root / "home"
            home.mkdir()
            bin_dir = toolbox(root, uname_sm, shasum_only)
            r = run_sh(dist / "install-hubtool.sh", ["--hub", "127.0.0.1:1"], home, bin_dir, file_url(dist))
            assert r.returncode == 0, r.stdout + r.stderr
            dest = home / ".orgtree" / "hubtool" / "hubtool"
            assert dest.read_bytes() == (dist / asset).read_bytes(), "installed the wrong binary"
            assert "defaulthub 127.0.0.1:1" in (home / "hubtool-calls").read_text()
            assert "mcp add" in (home / "claude-calls").read_text()
            assert not (home / ".orgtree" / "hubtool" / "hubtool.py").exists()
            # a download that is not the released file is refused, nothing replaced
            other = root / "other"
            other.mkdir()
            (other / asset).write_bytes(b"#!/bin/sh\necho tampered\n")
            r = run_sh(dist / "install-hubtool.sh", ["--hub", "127.0.0.1:1"], home, bin_dir, file_url(other))
            assert r.returncode == 1, r.stdout + r.stderr
            assert dest.read_bytes() == (dist / asset).read_bytes()
    return go


def _other_unix_gets_build_instructions(uname_sm: str):
    def go():
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            dist = staged(root)
            home = root / "home"
            home.mkdir()
            bin_dir = toolbox(root, uname_sm)
            r = run_sh(dist / "install-hubtool.sh", ["--hub", "127.0.0.1:1"], home, bin_dir, file_url(dist))
            out = r.stdout + r.stderr
            assert r.returncode == 1, out
            assert "cargo install" in out and "hubtool" in out, out
            assert "python" not in out.lower(), out
            assert not (home / ".orgtree" / "hubtool").exists() or \
                not any((home / ".orgtree" / "hubtool").iterdir()), "downloaded something"
            assert not (home / "claude-calls").exists(), "registered a server"
    return go


def _sh_wrapper_hands_over():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        inner_dir = root / "release"
        inner_dir.mkdir()
        (inner_dir / "install-hubtool.sh").write_text(
            '#!/bin/sh\necho "inner installer got: $*"\nexit 3\n', encoding="utf-8", newline="\n")
        home = root / "home"
        home.mkdir()
        bin_dir = toolbox(root, "Linux x86_64")
        r = run_sh(REPO / "install-hubtool.sh", ["--hub", "home-pc:7371"], home, bin_dir, file_url(inner_dir))
        assert "inner installer got: --hub home-pc:7371" in r.stdout, r.stdout + r.stderr
        assert r.returncode == 3, "the wrapper must pass on the installer's exit code"
        r = run_sh(REPO / "install-hubtool.sh", ["--uninstall"], home, bin_dir, file_url(inner_dir))
        assert "inner installer got: --uninstall" in r.stdout, r.stdout + r.stderr
        empty = root / "empty"
        empty.mkdir()
        r = run_sh(REPO / "install-hubtool.sh", [], home, bin_dir, file_url(empty))
        assert r.returncode == 1 and "could not download" in r.stderr, r.stdout + r.stderr


class _Quiet(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


def _ps_wrapper_hands_over():
    ps = shutil.which("powershell.exe") or shutil.which("pwsh")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "install-hubtool.ps1").write_text(
            "param([string]$Hub, [switch]$Uninstall)\n"
            "Set-Content -LiteralPath (Join-Path $env:INNER_OUT 'got.txt') -Value \"hub=$Hub uninstall=$Uninstall\"\n",
            encoding="utf-8")
        handler = functools.partial(_Quiet, directory=str(root))
        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as httpd:
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            try:
                env = {**os.environ, "HUBTOOL_BASE_URL": f"http://127.0.0.1:{httpd.server_port}",
                       "INNER_OUT": str(root), "NO_PROXY": "127.0.0.1", "HUBTOOL_HUB": ""}
                wrapper = str(REPO / "install-hubtool.ps1").replace("'", "''")
                for args, want in (("-Hub home-pc:7371", "hub=home-pc:7371 uninstall=False"),
                                   ("-Uninstall", "hub= uninstall=True")):
                    cmd = f"& ([scriptblock]::Create((Get-Content -Raw -LiteralPath '{wrapper}'))) {args}"
                    r = subprocess.run([ps, "-NoProfile", "-NonInteractive", "-Command", cmd], env=env,
                                       capture_output=True, text=True, timeout=60)
                    got = (root / "got.txt").read_text(encoding="utf-8-sig").strip()
                    assert got == want, (got, r.stdout, r.stderr)
            finally:
                httpd.shutdown()
                t.join()


def _sh_parses():
    sh = posix_sh()
    for name in ("install-hubtool.sh", "hubtool/install-hubtool.sh"):
        r = subprocess.run([sh, "-n", str(REPO / name)], capture_output=True, text=True)
        assert r.returncode == 0, name + r.stderr


def _powershell_parses():
    ps = shutil.which("powershell.exe") or shutil.which("pwsh")
    for name in ("install-hubtool.ps1", "hubtool/install-hubtool.ps1"):
        path = str(REPO / name).replace("'", "''")
        script = ("$e = $null; [void][System.Management.Automation.Language.Parser]"
                  f"::ParseFile('{path}', [ref]$null, [ref]$e); "
                  "$e | ForEach-Object { $_.ToString() }")
        r = subprocess.run([ps, "-NoProfile", "-NonInteractive", "-Command", script],
                           capture_output=True, text=True)
        assert r.returncode == 0 and not r.stdout.strip(), name + r.stdout + r.stderr


def _no_exit_in_the_ps1s():
    # `irm | iex` runs in the caller's own session: `exit` would close it
    for name in ("install-hubtool.ps1", "hubtool/install-hubtool.ps1"):
        code = [ln for ln in read(name).splitlines() if not ln.lstrip().startswith("#")]
        assert not any(ln.strip().startswith("exit") for ln in code), f"{name} must return, never exit"


def _readme_names_the_released_urls():
    readme = read("README.md")
    for name in WRAPPERS:
        assert f"{RELEASE}/latest/download/{name}" in readme, f"README lacks {RELEASE}/latest/download/{name}"
    for name in WRAPPERS:
        assert f"{RELEASE}/download/@TAG@" in read("hubtool/" + name)
    # the retired client and hook may be named as removed, never as something to run
    runs = re.findall(r"(?:^|`)\s*python3?\s+\S+", readme, re.M)
    assert not runs, f"the README still tells someone to run Python: {runs}"


def _workflows_ship_the_binaries():
    wf = read(".github/workflows/hubtool-release.yml")
    for target, asset in (("aarch64-apple-darwin", "hubtool-macos-arm64"),
                          ("x86_64-apple-darwin", "hubtool-macos-x64")):
        assert f"target: {target}" in wf and f"asset: {asset}" in wf, target
    assert "'.assets | length == 7'" in wf, "the draft check must expect 7 assets"
    assert "python3 tests/test_install_hubtool.py" in wf, "CI must run this test"
    rel = read(".github/workflows/release.yml")
    assert "SHA256SUMS install-hubtool.ps1 install-hubtool.sh build-info-docker.json" in rel
    assert '"$(wc -l < SHA256SUMS)" = 5' in rel


def main() -> int:
    print("orgtree · the hubtool installers (Rust binary only)")
    check("hubtool.py and its hook are gone, and nothing released names them", _no_python_client)
    check("the Mail hub wrappers pin hubtool-v<hubtool/Cargo.toml version>", _wrappers_pin_the_cargo_version)
    check("stage-hubtool.py ships four binaries, two stamped installers and SHA256SUMS",
          _stage_ships_four_binaries)
    sh = posix_sh()
    if not sh:
        SKIP.append("the sh installer runs (no POSIX sh here)")
    else:
        for uname_sm, asset in BINARIES.items():
            check(f"{uname_sm}: the release installer installs {asset}",
                  _release_installer_picks_the_binary(uname_sm, asset))
        check("Darwin arm64 without sha256sum: the installer verifies with shasum -a 256",
              _release_installer_picks_the_binary("Darwin arm64", BINARIES["Darwin arm64"], True))
        for uname_sm in ("Linux aarch64", "FreeBSD amd64"):
            check(f"{uname_sm}: build-from-source instructions, nothing downloaded",
                  _other_unix_gets_build_instructions(uname_sm))
        check("install-hubtool.sh hands its arguments to the pinned release's installer",
              _sh_wrapper_hands_over)
        check("both sh installers parse (sh -n)", _sh_parses)
    if shutil.which("powershell.exe") or shutil.which("pwsh"):
        check("install-hubtool.ps1 hands -Hub/-Uninstall to the pinned release's installer",
              _ps_wrapper_hands_over)
        check("both PowerShell installers parse", _powershell_parses)
    else:
        SKIP.append("the PowerShell checks (no PowerShell here)")
    check("neither PowerShell installer calls exit", _no_exit_in_the_ps1s)
    check("the README names the release URLs and no Python command", _readme_names_the_released_urls)
    check("hubtool-release.yml builds macOS; release.yml ships the wrappers only",
          _workflows_ship_the_binaries)
    for s in SKIP:
        print(f"  skipped  {s}")
    if FAIL:
        for label, tb in FAIL:
            print(f"\n✗ {label}\n{tb}")
        print(f"install-hubtool: {PASS} passed · {len(FAIL)} FAILED")
        return 1
    print(f"install-hubtool: all {PASS} checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
