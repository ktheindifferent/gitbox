"""Cross-check the Gitbox Unix bridge, health probe and daemon protocol with a real peer."""
import argparse
import collections
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import tempfile
import time

def run(candidate, reference):
    with tempfile.TemporaryDirectory() as temp:
        home = Path(temp)
        repo = home / 'repo'
        subprocess.run(['git', 'init', '-q', str(repo)], check=True)
        (repo / 'main.rs').write_text('fn main() {}\n')
        subprocess.run(['git', '-C', str(repo), 'add', '.'],check=True)
        subprocess.run(['git', '-C', str(repo), '-c', 'user.name=Test','-c', 'user.email=test@localhost','commit','-qm','one'],check=True)
        env = {'HOME': str(home), 'XDG_CACHE_HOME': str(home / 'cache'), 'XDG_DATA_HOME':str(home / 'data'), 'PATH': os.environ['PATH']}
        def invoke(exe, *args, check=True):
            return subprocess.run([exe, 'mcp', *args], env=env, capture_output=True, check=check, timeout=15)
        def status():
            return json.loads(invoke(candidate, 'daemon-status', repo, '--json').stdout)
        def wait_running(process=None):
            for _ in range(100):
                state = status()
                # The listener binds before the daemon publishes its PID file.
                if state['running'] and state['pid'] is not None: return state
                if process and process.poll() is not None: raise AssertionError(process.stderr.read())
                time.sleep(.05)
            raise AssertionError('daemon failed to start')

        def rpc(peer, request):
            ready = select.select([peer.stdout],[],[],0)[0]
            assert not ready, peer.stdout.readline() if ready else None
            peer.stdin.write(json.dumps(request).encode()+b'\n')
            peer.stdin.flush()
            assert select.select([peer.stdout],[],[],10)[0], request
            line = peer.stdout.readline()
            assert line, peer.stderr.read()
            return json.loads(line)
        def run_bridge(bridge):
            stream = subprocess.Popen([bridge, 'mcp','bridge',repo,'--profile','context'],env=env,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
            try:
                init=rpc(stream, dict(jsonrpc='2.0',id=1,method='initialize',params={}))
                assert init['result']['serverInfo']['name']=='gitbox', init
                ping=rpc(stream,dict(jsonrpc='2.0',id='p',method='ping'))
                assert ping=={'jsonrpc':'2.0','id':'p','result':{}}, ping
                lst=rpc(stream,dict(jsonrpc='2.0',id=2,method='tools/list'))
                names={t['name'] for t in lst['result']['tools']}
                assert 'list_repositories' in names and 'search_code_at_ref' not in names, names
                state = wait_running()
                assert state['pid'] and Path(state['socket']).stat().st_mode & 0o777 == 0o600
                assert Path(state['socket']).parent.stat().st_mode & 0o777 == 0o700
                return state
            finally:
                stream.stdin.close()
                try: stream.wait(timeout=4)
                finally:
                    if stream.poll() is None: stream.kill(); stream.wait()
                assert stream.returncode==0, stream.stderr.read()

        pairs = [(candidate,candidate)]
        if reference:
            pairs.extend([(candidate,reference),(reference,candidate)])
        for daemon,bridge in pairs:
            proc = subprocess.Popen([daemon,'mcp','daemon',repo],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
            try:
                state=wait_running(proc)
                assert state['pid']==proc.pid
                assert run_bridge(bridge)['pid']==proc.pid
                assert invoke(candidate,'daemon-stop',repo).stdout==b'Gitbox MCP daemon stopped.\n'
                assert proc.wait(timeout=4)==0, proc.stderr.read()
                assert not Path(state['socket']).exists()
            finally:
                if proc.poll() is None: proc.kill();proc.wait()
        # Startup from an absent socket uses the tested executable and persists a private log.
        try:
            state=run_bridge(candidate)
            assert Path(state['log']).is_file() and Path(state['log']).stat().st_mode & 0o777==0o600
            assert run_bridge(candidate)['pid']==state['pid']
        finally:
            if status()['running']: invoke(candidate,'daemon-stop',repo)
    print('Unix bridge health probes, stdio, permission modes, daemon startup, reuse and shutdown passed.')

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('candidate',type=Path)
    parser.add_argument('--reference',type=Path,default=os.getenv('GITBOX_REFERENCE_CLI'))
    args=parser.parse_args()
    run(args.candidate.resolve(),args.reference.resolve() if args.reference else None)
