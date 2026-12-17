"""Stage independent hubtool release assets with the exact binaries' hashes."""
import argparse
import hashlib
from pathlib import Path
import re
import shutil

ROOT = Path(__file__).resolve().parents[1]
WINDOWS = "hubtool-windows-x64.exe"
LINUX = "hubtool-linux-x64"
MACOS_ARM64 = "hubtool-macos-arm64"
MACOS_X64 = "hubtool-macos-x64"
ASSETS = (WINDOWS, LINUX, MACOS_ARM64, MACOS_X64)
# Each installer names the SHA-256 of the binaries it may install.
MARKERS = {
    "install-hubtool.ps1": {"@WINDOWS_SHA@": WINDOWS},
    "install-hubtool.sh": {"@LINUX_SHA@": LINUX, "@MACOS_ARM64_SHA@": MACOS_ARM64,
                           "@MACOS_X64_SHA@": MACOS_X64},
}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def stage(binaries, dest, tag):
    version = re.search(r'^version = "([0-9]+\.[0-9]+\.[0-9]+)"$',
                        (ROOT / "hubtool/Cargo.toml").read_text(), re.M)[1]
    expected = f"hubtool-v{version}"
    if tag and tag != expected:
        raise SystemExit(f"Expected {expected}, got {tag}")
    notes = ROOT / f"docs/hubtool-release-notes-{version}.md"
    if not notes.is_file() or not notes.read_text(encoding="utf8").strip():
        raise SystemExit(f"Missing release notes for {expected}")
    dest.mkdir(parents=True, exist_ok=True)
    if list(dest.iterdir()):
        raise SystemExit("Stage in an empty directory")
    for name in ASSETS:
        if not (binaries / name).stat().st_size:
            raise SystemExit(f"Empty asset {name}")
        shutil.copyfile(binaries / name, dest / name)
    for name, markers in MARKERS.items():
        text = (ROOT / "hubtool" / name).read_text(encoding="utf8")
        replacements = {"@TAG@": expected, **{m: digest(dest / a) for m, a in markers.items()}}
        for key, value in replacements.items():
            if text.count(key) != 1:
                raise SystemExit(f"Expected one {key} in {name}")
            text = text.replace(key, value)
        (dest / name).write_bytes(text.encode())
    sums = "".join(f"{digest(p)}  {p.name}\n" for p in sorted(dest.iterdir()))
    (dest / "SHA256SUMS").write_bytes(sums.encode())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binaries", type=Path)
    parser.add_argument("dest", type=Path)
    parser.add_argument("--tag", default="")
    args = parser.parse_args()
    stage(args.binaries, args.dest, args.tag)
