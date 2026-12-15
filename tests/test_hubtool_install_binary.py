"""Exercise staged Linux assets in a throwaway home with synthetic clients."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def main(dist):
    with tempfile.TemporaryDirectory() as root:
        home = Path(root) / "test home"
        home.mkdir()
        tools = home / "bin"
        tools.mkdir()
        for name in ("claude", "codex"):
            fake = tools / name
            fake.write_text('#!/bin/sh\nprintf "%s\\n" "$@" >> "$HOME/calls"\n')
            fake.chmod(0o755)
        (home / ".codex").mkdir()
        (home / ".codex/config.toml").write_text("[mcp_servers.mailhub]\ncommand='test'\n")
        # Native installation must work with no Python, jq or live mailbox.
        for tool in ("mkdir", "uname", "curl", "mktemp", "sha256sum", "chmod", "mv", "rm"):
            (tools / tool).symlink_to(shutil.which(tool))
        env = dict(HOME=str(home), PATH=str(tools), HUBTOOL_BASE_URL=dist.as_uri())
        cmd = ["/bin/sh", dist / "install-hubtool.sh", "--hub", "127.0.0.1:1"]
        subprocess.run(cmd, env=env, check=True, timeout=30)
        dest = home / ".orgtree/hubtool/hubtool"
        assert dest.read_bytes() == (dist / "hubtool-linux-x64").read_bytes()
        assert (home / "calls").read_text().splitlines().count(str(dest)) == 2
        assert "mcp__mailhub" in (home / ".claude/settings.json").read_text()
        assert 'default_tools_approval_mode = "approve"' in (home / ".codex/config.toml").read_text()
        (home / "hubtool-linux-x64").write_bytes(b"wrong download")
        env["HUBTOOL_BASE_URL"] = home.as_uri()
        assert subprocess.run(cmd, env=env, timeout=30).returncode == 1
        assert dest.read_bytes() == (dist / "hubtool-linux-x64").read_bytes()
        subprocess.run(cmd[:2] + ["--uninstall"], env=env, check=True, timeout=30)
        assert not dest.exists()
        assert (home / ".orgtree/hub-clients/clients.sqlite3").exists()
        assert "mcp__mailhub" not in (home / ".claude/settings.json").read_text()


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
