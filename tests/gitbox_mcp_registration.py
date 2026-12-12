"""Compare project and user MCP setup with a private Codex CLI fixture."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import tomllib

CODEX = '''#!/usr/bin/python3
import json, os, sys, tomllib
from pathlib import Path
file = Path(os.environ["CODEX_HOME"]) / "config.toml"
cmd = sys.argv[1:]
raw = file.read_text() if file.exists() else ""
servers = tomllib.loads(raw).get("mcp_servers", {})
if cmd == ["mcp", "list", "--json"]:
    print(json.dumps([{"name": k, "enabled": True, "transport": {"type": "stdio", **v}} for k, v in servers.items()]))
elif cmd[:2] == ["mcp", "remove"]:
    # This test owns exactly one server at the end of the file.
    file.write_text(raw[:raw.index("[mcp_servers." + cmd[2] + "]")])
elif cmd[:2] == ["mcp", "add"] and cmd[3] == "--":
    if os.environ.get("FAIL_ADD"):
        file.write_text(raw + "other_change = true\\n")
        sys.exit(7)
    file.write_text(raw + "[mcp_servers." + cmd[2] + "]\\ncommand = " + json.dumps(cmd[4]) + "\\nargs = " + json.dumps(cmd[5:]) + "\\n")
else:
    sys.exit(2)
'''


def test(exe, repo, work):
    home = work / 'home'
    codex = home / '.codex'
    project = work / 'project'
    project_config = project / '.codex' / 'config.toml'
    user_config = codex / 'config.toml'
    codex.mkdir(parents=True)
    project_config.parent.mkdir(parents=True)
    (home / 'codex').write_text(CODEX)
    (home / 'codex').chmod(0o700)
    env = {**os.environ, 'HOME':str(home), 'CODEX_HOME':str(codex),
           'XDG_CACHE_HOME':str(home / 'cache'), 'XDG_DATA_HOME':str(home / 'data'),
           'PATH':str(home) + os.pathsep + os.defpath}
    prefix = "# user's own settings\nkeep = 'a value'  # untouched\n"
    expected_args = ['mcp', 'bridge', str(repo), '--profile', 'history']

    def invoke(*extra, success=True, fail_add=False):
        result = subprocess.run([exe, 'mcp', repo, '--profile', 'history', *extra],
                                env={**env, **({'FAIL_ADD':'1'} if fail_add else {})},
                                capture_output=True, text=True, timeout=15)
        assert (result.returncode == 0) == success, (result.stdout, result.stderr)
        assert 'MCP handshake check passed' in result.stderr, result.stderr
        return result

    configs = []
    for config, args in [(project_config, ['--project', str(project)]), (user_config, [])]:
        config.write_text(prefix)
        config.chmod(0o640)
        assert 'is registered' in invoke(*args).stdout
        original = config.read_text()
        assert original.startswith(prefix) and config.stat().st_mode & 0o777 == 0o640
        settings = tomllib.loads(original)['mcp_servers']['gitbox']
        assert settings['command'] == str(exe) and settings['args'] == expected_args
        assert settings['startup_timeout_sec'] == 20 and settings['tool_timeout_sec'] == 180
        assert settings['enabled_tools'][:3] == ['list_repositories','search_code_at_ref','git_status']
        assert 'already current' in invoke(*args).stderr
        assert config.read_text() == original
        config.write_text(original.replace(str(exe), '/random/other'))
        before = config.read_text()
        assert 'different MCP server' in invoke(*args, success=False).stderr
        assert config.read_text() == before
        invoke(*args, '--force')
        assert config.read_text() == original
        configs.append(original.replace(str(exe), '<gitbox>').replace(str(project), '<project>'))

    user_config.write_text(prefix + '[mcp_servers.gitbox]\ncommand = "/old"\nargs = ["old args"]\n')
    failed = invoke('--force', fail_add=True, success=False)
    assert 'restored the previous Codex MCP configuration' in failed.stderr, failed.stderr
    restored = tomllib.loads(user_config.read_text())
    assert restored['other_change'] and restored['mcp_servers']['gitbox']['command'] == '/old'
    assert user_config.stat().st_mode & 0o777 == 0o640
    return configs


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('candidate', type=Path)
    parser.add_argument('--reference', type=Path, default=os.environ.get("GITBOX_REFERENCE_CLI"))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        repo = root / 'repo'
        subprocess.run(['git', 'init', '-q', repo], check=True)
        candidate = test(args.candidate.resolve(), repo, root/'candidate')
        if args.reference:
            assert candidate == test(args.reference.resolve(), repo, root/'reference')
    print('Project and user scope passed the live history-profile handshake, config, conflict, force and rollback checks.')
