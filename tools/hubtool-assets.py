"""The one-line hubtool installer's Mail hub release assets.

The README's one-line commands fetch install-hubtool.ps1 / install-hubtool.sh
from the LATEST GitHub release, which is a Mail hub release. Those two files
are thin wrappers: each downloads the installer of one pinned hubtool release
(hubtool-v<version>, see hubtool-release.yml) and runs it. So every Mail hub
release carries both wrappers, and they must pin the hubtool version in
hubtool/Cargo.toml, a hubtool release that is published before this one.

    python tools/hubtool-assets.py --check
        exit 1 unless both wrappers pin hubtool/Cargo.toml's version
    python tools/hubtool-assets.py <out-dir> [<git-rev>]
        write both wrappers exactly as committed at <git-rev> (default HEAD)
        plus SHA256SUMS, after checking that they pin that revision's
        hubtool version; then upload them:
            gh release upload <tag> <out-dir>/*

Standard library only.
"""

from __future__ import annotations

import hashlib
import os
import re
import subprocess
import sys

REPO = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
CARGO = "hubtool/Cargo.toml"
INSTALLERS = ("install-hubtool.ps1", "install-hubtool.sh")
# the one line in each wrapper that names the hubtool release it installs
PATTERNS = {
    "install-hubtool.ps1": re.compile(r"^\s*\$HubtoolTag = '([^']*)'", re.M),
    "install-hubtool.sh": re.compile(r"^HUBTOOL_TAG=(\S*)", re.M),
}


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def tag_of(cargo: bytes) -> str:
    m = re.search(r'^version = "([^"]+)"', cargo.decode("utf-8"), re.M)
    if not m:
        raise SystemExit(f"{CARGO}: no version line found")
    return f"hubtool-v{m.group(1)}"


def pinned(name: str, text: str) -> str:
    m = PATTERNS[name].search(text)
    if not m:
        raise SystemExit(f"{name}: no hubtool tag line found")
    return m.group(1)


def working(name: str) -> bytes:
    with open(os.path.join(REPO, name), "rb") as f:
        return f.read()


def committed(name: str, rev: str) -> bytes:
    return subprocess.run(["git", "-C", REPO, "show", f"{rev}:{name}"],
                          check=True, capture_output=True).stdout


def problems(files: dict[str, bytes]) -> list[str]:
    want = tag_of(files[CARGO])
    out = []
    for name in INSTALLERS:
        got = pinned(name, files[name].decode("utf-8"))
        if got != want:
            out.append(f"{name} installs {got!r}, but {CARGO} is {want}")
    return out


def check() -> int:
    bad = problems({n: working(n) for n in (CARGO, *INSTALLERS)})
    for p in bad:
        print(p)
    if bad:
        print("change the tag line of both wrappers with the hubtool version")
        return 1
    print("both wrappers install the hubtool version in " + CARGO)
    return 0


def build(out_dir: str, rev: str) -> int:
    files = {n: committed(n, rev) for n in (CARGO, *INSTALLERS)}
    bad = problems(files)
    if bad:
        for p in bad:
            print(p)
        print(f"refusing: the wrappers at {rev} do not install its hubtool version")
        return 1
    os.makedirs(out_dir, exist_ok=True)
    sums = []
    for name in INSTALLERS:
        with open(os.path.join(out_dir, name), "wb") as f:
            f.write(files[name])
        sums.append(f"{sha256(files[name])}  {name}\n")
    with open(os.path.join(out_dir, "SHA256SUMS"), "w", encoding="utf-8", newline="\n") as f:
        f.writelines(sums)
    print(f"wrote {', '.join(INSTALLERS)} and SHA256SUMS from {rev} to {out_dir}")
    print(f"upload them: gh release upload <tag> {out_dir}/*")
    return 0


def main(argv: list[str]) -> int:
    if argv[:1] == ["--check"]:
        return check()
    if argv and not argv[0].startswith("-"):
        return build(argv[0], argv[1] if len(argv) > 1 else "HEAD")
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
