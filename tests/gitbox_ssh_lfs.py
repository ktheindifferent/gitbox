"""Exercise account SSH clone, fast-forward and Git LFS hydration on loopback.

Run with --reference-only PATH or --candidate PATH --sdk SDK_DIRECTORY.
The fixture uses Paramiko, OpenSSH client tools, Git and Git LFS on the test host.
"""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import contextlib
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shlex
import socketserver
import subprocess
import sys
import tempfile
import threading
import time

import paramiko


class KeyAuth(paramiko.ServerInterface):
    def __init__(self, user_key):
        self.user_key = user_key
        self.command = None
        self.ready = threading.Event()

    def get_allowed_auths(self, username):
        return "publickey"

    def check_auth_publickey(self, username, public_key):
        if username == "git" and public_key.asbytes() == self.user_key:
            return paramiko.AUTH_SUCCESSFUL
        return paramiko.AUTH_FAILED

    def check_channel_request(self, kind, chanid):
        if kind == "session":
            return paramiko.OPEN_SUCCEEDED
        return paramiko.OPEN_FAILED_ADMINISTRATIVELY_PROHIBITED

    def check_channel_exec_request(self, channel, command):
        self.command = shlex.split(command.decode("ascii"))
        self.ready.set()
        return True


def packet(data):
    return f"{len(data) + 4:04x}".encode() + data


def pure_download(channel):
    """Serve the download subset of the Git LFS v1 SSH pkt-line protocol."""
    channel.settimeout(10)

    def read_exact(count):
        buf = bytearray()
        while len(buf) < count:
            chunk = channel.recv(count - len(buf))
            if not chunk:
                raise EOFError
            buf.extend(chunk)
        return bytes(buf)

    channel.sendall(packet(b"version=1\n") + b"0000")
    while True:
        args, rows = [], []
        section = args
        while True:
            size = int(read_exact(4), 16)
            if size == 0:
                break
            if size == 1:
                section = rows
            else:
                assert 4 <= size <= 65520
                section.append(read_exact(size - 4).rstrip(b"\n"))
        status = packet(b"status 200\n")
        if args[0] == b"batch":
            status += b"0001"
            for row in rows:
                oid, size, *_ = row.split()
                assert int(size) == len(objects[oid.decode()])
                status += packet(oid + b" " + size + b" download\n")
        elif args[0].startswith(b"get-object "):
            oid = args[0].split()[1].decode()
            data = objects[oid]
            ssh_downloads.append(oid)
            status += packet(f"size={len(data)}\n".encode()) + b"0001"
            for offset in range(0, len(data), 32000):
                status += packet(data[offset:offset + 32000])
        elif args[0] == b"quit":
            channel.sendall(status + b"0000")
            return 0
        else:
            assert args == [b"version 1"], args
        channel.sendall(status + b"0000")


def forward_input(channel, stream):
    try:
        with stream:
            while data := channel.recv(65536):
                stream.write(data)
                stream.flush()
    except (EOFError, BrokenPipeError, ConnectionResetError):
        # Either peer can finish the transfer first.
        pass


def close_channel(channel):
    # A client can disconnect as soon as it receives the exit status.
    with contextlib.suppress(EOFError, BrokenPipeError, ConnectionResetError):
        channel.close()


class SSHServer(socketserver.ThreadingTCPServer):
    """Surface errors from request threads in the test process."""
    def __init__(self, *args):
        super().__init__(*args)
        self.errors = []

    def handle_error(self, request, client_address):
        self.errors.append(sys.exception())

    def server_close(self):
        super().server_close()  # Wait for outstanding handlers.
        if self.errors:
            raise self.errors[0]


class GitSSH(socketserver.BaseRequestHandler):
    def handle(self):
        auth = KeyAuth(user_key)
        with paramiko.Transport(self.request) as connection:
            connection.add_server_key(host_key)
            try:
                connection.start_server(server=auth)
            except (EOFError, paramiko.ssh_exception.IncompatiblePeer):
                # The host-key mismatch fixture closes before user authentication.
                return
            channel = connection.accept(10)
            if channel is None or not auth.ready.wait(10):
                return
            args = auth.command
            ssh_commands.append(args)
            # Closing the channel wakes recv(). Join its input thread before
            # Popen.__exit__ can close the same stdin stream under a writer.
            with contextlib.ExitStack() as session:
                if args == ["git-upload-pack", "/team/demo.git"]:
                    pack = session.enter_context(subprocess.Popen(
                        ["git-upload-pack", bare], env=host_env,
                        stdin=subprocess.PIPE, stdout=subprocess.PIPE))
                    feeder = session.enter_context(ThreadPoolExecutor(max_workers=1))
                    pending = feeder.submit(forward_input, channel, pack.stdin)
                    session.callback(pending.result)
                    session.callback(close_channel, channel)
                    while data := os.read(pack.stdout.fileno(), 65536):
                        channel.sendall(data)
                    status = pack.wait(10)
                else:
                    session.callback(close_channel, channel)
                    if pure and args in (["git-lfs-transfer", "/team/demo.git", "download"],
                                         ["git-lfs-transfer", "team/demo.git", "download"]):
                        status = pure_download(channel)
                    elif not pure and args in (["git-lfs-authenticate", "/team/demo.git", "download"],
                                               ["git-lfs-authenticate", "team/demo.git", "download"]):
                        issued_tickets.append(True)
                        ticket = {"href": base + "/lfs", "header": {"Authorization": "Bearer fixture"}}
                        channel.sendall(json.dumps(ticket).encode())
                        status = 0
                    else:
                        # This server implements the HTTP batch transfer authenticated
                        # over SSH. git-lfs also probes for the pure SSH protocol.
                        status = 127
                channel.send_exit_status(status)
                channel.shutdown_write()
            connection.join(5)


class GitHTTP(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, status, body, content_type):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.startswith("/user/repos?"):
            repo = {"id": 1, "full_name": "team/demo", "ssh_url": ssh_url,
                    "clone_url": base + "/team/demo.git"}
            self.reply(200, json.dumps([repo]).encode(), "application/json")
        elif self.path.startswith("/media/") and self.path[7:] in objects:
            oid = self.path[7:]
            downloads.append(oid)
            self.reply(200, objects[oid], "application/octet-stream")
        else:
            self.reply(404, b"", "text/plain")

    def do_POST(self):
        if self.path != "/lfs/objects/batch" or self.headers.get("Authorization") != "Bearer fixture":
            self.reply(403, b"", "text/plain")
            return
        query = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert query["operation"] == "download"
        result = []
        for obj in query["objects"]:
            oid = obj["oid"]
            result.append({"oid": oid, "size": len(objects[oid]),
                           "actions": {"download": {"href": base + "/media/" + oid}}})
        self.reply(200, json.dumps({"transfer": "basic", "objects": result}).encode(),
                   "application/vnd.git-lfs+json")


def git(*args):
    subprocess.run(["git", "-C", source, *args], env=host_env, check=True, capture_output=True)


def serve(server):
    threading.Thread(target=server.serve_forever, daemon=True).start()
    cleanup.callback(server.shutdown)


def publish(payload):
    oid = hashlib.sha256(payload).hexdigest()
    objects[oid] = payload
    (source / "asset.bin").write_text(
        f"version https://git-lfs.github.com/spec/v1\noid sha256:{oid}\nsize {len(payload)}\n")
    git("add", ".")
    git("commit", "-qm", "change asset pointer")
    git("push", "-q", bare, "main")
    return oid


parser = argparse.ArgumentParser(description=__doc__)
mode = parser.add_mutually_exclusive_group(required=True)
mode.add_argument("--reference-only", type=Path, metavar="GITBOX")
mode.add_argument("--candidate", type=Path, metavar="GITBOX")
parser.add_argument("--sdk", type=Path)
parser.add_argument("--pure-ssh", action="store_true", help="serve LFS objects exclusively over SSH")
parser.add_argument("--identity-file", action="store_true", help="use a selected key and trust file without an SSH agent")
args = parser.parse_args()
pure = args.pure_ssh
if bool(args.candidate) != bool(args.sdk):
    parser.error("use --sdk with --candidate")
binary = (args.candidate or args.reference_only).resolve()

with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as cleanup:
    root = Path(tmp)
    source, bare, mirror = root / "source", root / "seed.git", root / "mirror"
    source.mkdir()
    host_env = dict(HOME=tmp, PATH=os.defpath, GIT_CONFIG_NOSYSTEM="1", GIT_TERMINAL_PROMPT="0",
                    GIT_LFS_SKIP_SMUDGE="1", GITHUB_TOKEN="fixture", NO_PROXY="127.0.0.1")
    ssh_dir = root / ".ssh"
    ssh_dir.mkdir(mode=0o700)
    agent_socket = root / "agent.sock"
    host_env["SSH_AUTH_SOCK"] = str(agent_socket)
    def ssh_tool(name):
        if args.reference_only:
            return [name]
        engines = args.sdk.resolve() / "engines"
        libs = engines / "usr/lib/x86_64-linux-gnu"
        return [libs / "ld-linux-x86-64.so.2", "--library-path", libs, engines / "usr/bin" / name]

    agent = subprocess.Popen([*ssh_tool("ssh-agent"), "-Da", agent_socket], env=host_env,
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    cleanup.callback(agent.wait, 5)
    cleanup.callback(agent.terminate)
    for _ in range(100):
        if agent_socket.exists():
            break
        time.sleep(0.02)
    client_key = ssh_dir / "fixture"
    subprocess.run([*ssh_tool("ssh-keygen"), "-q", "-t", "ed25519", "-N", "", "-f", client_key],
                   env=host_env, check=True)
    subprocess.run([*ssh_tool("ssh-add"), client_key], env=host_env, capture_output=True, check=True)
    public_file = client_key.with_suffix(".pub")
    user_key = base64.b64decode(public_file.read_text().split()[1])
    if args.identity_file:
        del host_env["SSH_AUTH_SOCK"]
    else:
        client_key.unlink()  # The isolated agent now holds the only client signing key.
    host_key = paramiko.RSAKey.generate(2048)
    ssh = cleanup.enter_context(SSHServer(("127.0.0.1", 0), GitSSH))
    port = ssh.server_address[1]
    ssh_url = f"ssh://git@127.0.0.1:{port}/team/demo.git"
    known = (root / "selected host keys" if args.identity_file else ssh_dir / "known_hosts")
    known.write_text(f"[127.0.0.1]:{port} {host_key.get_name()} {host_key.get_base64()}\n")
    host_env["GIT_SSH_VARIANT"] = "ssh"
    host_env["GIT_SSH_COMMAND"] = shlex.join(["ssh", "-F", "/dev/null", "-o", "BatchMode=yes",
        "-o", "StrictHostKeyChecking=yes", "-o", f'UserKnownHostsFile="{known}"',
        "-o", "GlobalKnownHostsFile=/dev/null", "-o", "IdentitiesOnly=yes",
        "-i", str(client_key if args.identity_file else public_file)])
    http = cleanup.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), GitHTTP))
    base = f"http://127.0.0.1:{http.server_port}"
    downloads, ssh_downloads, issued_tickets, ssh_commands, objects = [], [], [], [], {}
    serve(ssh)
    serve(http)

    subprocess.run(["git", "lfs", "install", "--skip-repo"], env=host_env,
                   check=True, capture_output=True)
    git("init", "-qb", "main")
    git("config", "user.email", "fixture@example.test")
    git("config", "user.name", "fixture")
    git("config", "core.hooksPath", "/dev/null")
    git("init", "--bare", "-qb", "main", bare)
    (source / ".gitattributes").write_text("asset.bin filter=lfs diff=lfs merge=lfs -text\n")
    client_env = host_env.copy()
    if args.candidate:
        client_env.update(PATH="", RUSTV_SDK=str(args.sdk.resolve()))
        del client_env["GIT_SSH_COMMAND"]
        if args.identity_file:
            client_env.update(RUSTV_SSH_IDENTITY_FILE=str(client_key), RUSTV_SSH_KNOWN_HOSTS=str(known))
    def sync():
        return subprocess.run([binary, "sync", mirror, "--no-default-config", "--api-url", base,
                               "--json", "--lfs"], env=client_env, capture_output=True,
                              text=True, timeout=40)

    def check_download(oid):
        if pure:
            assert ssh_downloads == [oid] and not downloads and not issued_tickets, (ssh_downloads, downloads, ssh_commands)
        else:
            assert issued_tickets and downloads == [oid] and not ssh_downloads, (issued_tickets, downloads)

    for payload, status in [(b"first LFS payload", "cloned"), (bytes(range(256)) * 470, "pulled")]:
        oid = publish(payload)
        downloads.clear()
        ssh_downloads.clear()
        issued_tickets.clear()
        result = sync()
        assert result.returncode == 0, (result.stdout, result.stderr)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        statuses = [row["status"] for row in rows if row["event"] == "repo"]
        assert status in statuses and statuses[-2:] == ["lfs_pulling", "lfs_pulled"], statuses
        check_download(oid)
        assert (mirror / "team/demo/asset.bin").read_bytes() == payload
    transport = "pure SSH" if pure else "SSH-authenticated HTTP"
    print(f"Git LFS clone and fast-forward hydrated the expected SHA-256 objects over {transport}.")
    if args.candidate:
        checkout = mirror / "team/demo"
        old_payload = (checkout / "asset.bin").read_bytes()
        ssh_commands.clear()
        # A different local origin must never get the account agent.
        subprocess.run(["git", "-C", checkout, "remote", "set-url", "origin",
                        ssh_url.replace("/team/demo.git", "/other/repo.git")], env=host_env, check=True)
        changed_origin = sync()
        assert changed_origin.returncode == 0 and "origin_mismatch" in changed_origin.stdout
        assert not ssh_commands and (checkout / "asset.bin").read_bytes() == old_payload
        subprocess.run(["git", "-C", checkout, "remote", "set-url", "origin", ssh_url],
                       env=host_env, check=True)

        # Only the server trusted by known_hosts can use the selected identity.
        pin = known.read_bytes()
        wrong_key = paramiko.RSAKey.generate(2048)
        wrong_trust = f"[127.0.0.1]:{port} {wrong_key.get_name()} {wrong_key.get_base64()}\n"
        known.write_text(wrong_trust)
        wrong_pin = sync()
        assert wrong_pin.returncode != 0 and not ssh_commands, wrong_pin.stdout
        assert (checkout / "asset.bin").read_bytes() == old_payload
        known.write_bytes(pin)

        # A tracked LFS URL for a different repo cannot select an agent destination.
        (source / ".lfsconfig").write_text("[lfs]\n\turl = " +
                                           ssh_url.replace("team/demo.git", "other/repo.git") + "\n")
        oid = publish(b"third scoped LFS payload")
        issued_tickets.clear()
        downloads.clear()
        ssh_downloads.clear()
        limited = sync()
        assert limited.returncode == 0, (limited.stdout, limited.stderr)
        check_download(oid)
        assert all("other/repo.git" not in str(cmd) for cmd in ssh_commands)
        assert (checkout / "asset.bin").read_bytes() == objects[oid]
        print("SDK authentication, host key pin, local origin and repository LFS URL checks passed.")
        if args.identity_file:
            known.write_text(wrong_trust)
            empty = root / "bad-pin"
            cmd = [binary, "sync", empty, "--no-default-config", "--api-url", base, "--json"]
            previous_count = len(ssh_commands)
            bad = subprocess.run(cmd, env=client_env, capture_output=True, timeout=20)
            assert bad.returncode != 0 and len(ssh_commands) == previous_count
            known.write_bytes(pin)
            subprocess.run(cmd, env=client_env, capture_output=True, check=True, timeout=20)
            previous_count = len(ssh_commands)
            subprocess.run(["git", "-C", empty/"team/demo", "remote", "set-url", "origin",
                            ssh_url.replace("/team/demo.git", "/other/repo.git")], env=host_env, check=True)
            changed = subprocess.run(cmd, env=client_env, capture_output=True, timeout=20)
            assert changed.returncode == 0 and b"origin_mismatch" in changed.stdout
            assert len(ssh_commands) == previous_count
