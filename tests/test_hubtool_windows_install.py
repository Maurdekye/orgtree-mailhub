"""Run a staged Windows installer with isolated profiles and fake MCP clients.

python tests/test_hubtool_windows_install.py <staged-directory>
"""
import functools
import http.server
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading


class Quiet(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


def main(dist):
    powershell = shutil.which("powershell.exe")
    if not powershell:
        raise SystemExit("requires Windows PowerShell")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        home = root / "home with spaces"
        tools = root / "tools"
        tools.mkdir()
        home.mkdir()
        source = root / "source"
        source.mkdir()
        asset = source / "hubtool-windows-x64.exe"
        expected = (dist / asset.name).read_bytes()
        asset.write_bytes(expected)
        for name in ("claude", "codex"):
            (tools / f"{name}.cmd").write_text('@echo off\necho %* >> "%USERPROFILE%\\calls.txt"\n')
        codex = home / "test-codex"
        codex.mkdir()
        config = codex / "config.toml"
        config.write_text("[mcp_servers.mailhub]\ncommand='fixture'\n")
        claude = home / "test-claude"
        settings = claude / "settings.json"
        dest = home / ".orgtree/hubtool/hubtool.exe"
        handler = functools.partial(Quiet, directory=source)
        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as httpd:
            worker = threading.Thread(target=httpd.serve_forever, daemon=True)
            worker.start()
            try:
                env = {k: os.environ[k] for k in ("SystemRoot", "COMSPEC", "PATHEXT", "WINDIR")}
                env.update(HOME=str(home), USERPROFILE=str(home), TEMP=tmp, TMP=tmp, PATH=str(tools),
                           LOCALAPPDATA=tmp, APPDATA=tmp, PSModuleAnalysisCachePath=str(root / "cache"),
                           CODEX_HOME=str(codex), CLAUDE_CONFIG_DIR=str(claude),
                           HUBTOOL_BASE_URL=f"http://127.0.0.1:{httpd.server_port}")
                def invoke(*args):
                    cmd = [powershell, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
                           "-File", dist / "install-hubtool.ps1", *args]
                    return subprocess.run(cmd, env=env, cwd=root, check=True, capture_output=True,
                                          timeout=30).stdout

                for _ in range(2):
                    output = invoke("-Hub", "127.0.0.1:1")
                    assert b"hubtool is installed" in output, output
                    assert dest.read_bytes() == expected
                    assert json.loads(settings.read_text())["permissions"]["allow"] == ["mcp__mailhub"]
                    assert 'default_tools_approval_mode = "approve"' in config.read_text()
                calls = (home / "calls.txt").read_text()
                assert calls.count(str(dest)) == 4 and "python" not in calls.lower(), calls
                asset.write_bytes(b"mismatch")
                assert b"not the one this installer" in invoke("-Hub", "127.0.0.1:1")
                assert dest.read_bytes() == expected
                invoke("-Uninstall")
                assert not dest.exists() and (home / ".orgtree/hub-clients/clients.sqlite3").exists()
                assert "mcp__mailhub" not in settings.read_text()
            finally:
                httpd.shutdown()
                worker.join()
    print("Windows install, repeat install, hash mismatch and removal passed")


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
