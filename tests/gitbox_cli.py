"""Exercise shared Gitbox argument routing without touching the user's config or services."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


binary = Path(sys.argv[1]).resolve()
reference = os.environ.get("GITBOX_REFERENCE_CLI")
if reference:
    reference = Path(reference).resolve()
help_digest = "37a889171e695f4575bb9affcd27e29c28f1b0943bdfc13f808efb4e1cf7d1bf"

with tempfile.TemporaryDirectory() as temp:
    env = {"HOME": temp, "PATH": "", "XDG_CONFIG_HOME": temp, "XDG_DATA_HOME": temp}

    def run(program, args):
        result = subprocess.run([program, *args], env=env, cwd=temp, input=b"",
                                capture_output=True, timeout=10)
        return result.returncode, result.stdout, result.stderr

    def check(args, expected):
        global comparisons
        if reference:
            assert run(reference, args) == expected, ("upstream", args)
        assert run(binary, args) == expected, ("RustV", args)
        comparisons += 1

    comparisons = 0
    status, usage, error = run(binary, ["--help"])
    assert status == 0 and error == b"" and hashlib.sha256(usage).hexdigest() == help_digest
    help_prefixes = [
        [], ["sync"], ["list"], ["doctor"], ["init"], ["donate"], ["example-directory"],
        ["config", "path"], ["config", "init"], ["service", "status"], ["service", "remove"],
        ["service", "uninstall"], ["service", "install", "example-directory"],
        ["credential", "list"], ["credential", "store", "sample"], ["credential", "get", "sample"],
        ["credential", "delete", "sample"], ["credential", "import"],
        ["sync", "gitea", "--external", "--owner", "team"],
        ["--provider", "gitlab", "--json", "list"], ["--config", "missing", "config", "init"],
    ]
    for prefix in help_prefixes:
        for flag in ["-h", "--help"]:
            check([*prefix, flag], (0, usage, b""))

    # The parser stops at the first help flag or syntax error. An argument value
    # spelling "--help" still belongs to the flag or subcommand that consumed it.
    check(["--help", "--invalid"], (0, usage, b""))
    for args in [[], ["sync"], ["--https", "--no-default-config"]]:
        check(args, (1, b"", b"gitbox: " + usage))
    usage_errors = [
        (["--unknown", "--help"], 'unknown option --unknown'),
        (["config", "--help"], 'unknown config command "--help"'),
        (["service", "--help"], 'unknown service command "--help"'),
        (["credential", "--help"], 'unknown credential command "--help"'),
        (["config"], 'config requires a value'),
        (["service", "install"], 'service install requires a value'),
        (["credential", "store"], 'credential name requires a value'),
        (["list", "--api-url"], '--api-url requires a value'),
        (["list", "--provider", "--help"], 'unknown provider "--help"'),
        (["sync", "first", "second", "-h"], 'unexpected extra argument "second"'),
        (["donate", "elsewhere"], 'Donate does not take a directory argument'),
        (["config", "init", "elsewhere"], 'ConfigInit does not take a directory argument'),
        (["sync", "gitea", "--external", "--all"], 'external sync requires a site URL and destination directory'),
    ]
    for args, message in usage_errors:
        check(args, (1, b"", b"gitbox: " + message.encode() + b"\n\n" + usage))
    for args, message in [
        (["sync", "github", "--external", "--owner", "--help"], "--owner requires an owner name"),
        (["sync", "github", "--all", "--include-repo", "--external"], "external provider syntax requires --external"),
        (["sync", "gitea", "--external", "--token-env", "unused", "--all", "site", "dir"], "external Gitea sync is public and anonymous; token options are not accepted"),
        (["list", "--fork", "maybe", "--help"], "--fork requires true or false"),
        (["list", "--fork", "yes", "--fork", "no", "-h"], "--fork may only be specified once"),
        (["list", "--min-stars", "-1", "-h"], "--min-stars requires a non-negative integer"),
        (["list", "--language", "--help"], "--language requires a non-empty value"),
        (["credential", "get", "--help"], 'credential "--help" was not found'),
    ]:
        check(args, (1, b"", b"gitbox: " + message.encode() + b"\n"))
    for args in [
        ["config", "path", "--config", "--help"],
        ["--config", "--help", "config", "path"],
        ["--config", "unused", "config", "path", "--config", "--help"],
    ]:
        check(args, (0, b"--help\n", b""))
    check(["config", "init", "--config", "--help", "-h"], (0, usage, b""))
    assert not (Path(temp) / "--help").exists()

    status, extended, error = run(binary, ["help"])
    assert status == 0 and error == b"" and extended.startswith(usage)
    for command in ["desktop", "snapshot", "dataset", "identity", "extract"]:
        assert b"gitbox " + command.encode() + b" " in extended
    assert b"--git-credential-origin" in extended

    # Close the read end before starting the writer, so this check is
    # independent of process scheduling or pipe capacity.
    reader, writer = os.pipe()
    os.close(reader)
    with os.fdopen(writer, "wb") as sink:
        for args in (["--help"], ["donate"], ["config", "path"]):
            result = subprocess.run([binary, *args], env=env, cwd=temp,
                                    input=b"", stdout=sink, stderr=subprocess.PIPE, timeout=10)
            assert result.returncode == 1, (args, result)
            assert result.stderr.startswith(b"gitbox: ") and result.stderr.count(b"\n") == 1, result
            assert b"panic" not in result.stderr, result

    if len(sys.argv) > 2:
        assert reference, "report requires GITBOX_REFERENCE_CLI"
        def measure(program):
            code, out, err = run(program, ["--help"])
            return {"exit_code": code, "stdout_sha256": hashlib.sha256(out).hexdigest(),
                    "stdout_bytes": len(out), "stderr_bytes": len(err)}
        upstream_help, port_help = measure(reference), measure(binary)
        report = {"upstream": upstream_help, "rustv": port_help,
                  "shared_invocations_matched": comparisons, "equal": upstream_help == port_help}
        Path(sys.argv[2]).write_text(json.dumps(report, indent=2) + "\n")
