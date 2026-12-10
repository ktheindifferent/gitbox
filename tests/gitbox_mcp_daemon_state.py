"""Exercise cross-client session reuse, native watch invalidation, and background builds."""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time

from gitbox_mcp_ranking import fixture


class Peer:
    def __init__(self, address):
        self.sock=socket.socket(socket.AF_UNIX)
        self.sock.settimeout(15)
        self.sock.connect(address)
        self.io=self.sock.makefile('rwb',buffering=0)
        self.next=0
        self.notes=[]

    def request(self,method,**params):
        self.next+=1
        self.io.write(json.dumps(dict(jsonrpc='2.0',id=self.next,method=method,params=params)).encode()+b'\n')
        while True:
            item=json.loads(self.io.readline())
            if 'method' in item:
                self.notes.append(item['method'])
                continue
            assert item.get('id')==self.next and 'result' in item,item
            return item['result']

    def tool(self,name,**args):
        result=self.request('tools/call',name=name,arguments=args)
        assert not result['isError'],result
        return result['structuredContent']

    def close(self):
        self.io.close()
        self.sock.close()


def exercise(program):
    with tempfile.TemporaryDirectory() as temp:
        base=Path(temp)
        workspace=base/'work'
        workspace.mkdir()
        fixture(workspace,'catalog',{'lib.rs':'pub fn catalog_item() {}\n'})
        (workspace/'.gitbox-mcp.toml').write_text('version=1\nfreshness_interval_seconds=3600\n')
        env={**os.environ,'HOME':str(base/'home'),'XDG_CACHE_HOME':str(base/'cache'),'XDG_DATA_HOME':str(base/'data')}
        (base/'home').mkdir()
        def command(*args,check=True):
            return subprocess.run([program,'mcp',*args],env=env,text=True,capture_output=True,check=check,timeout=10)
        with open(base/'daemon.log','wb') as log:
            daemon=subprocess.Popen([program,'mcp','daemon',workspace],env=env,stdout=log,stderr=log)
            peers=[]
            try:
                deadline=time.monotonic()+12
                while time.monotonic()<deadline:
                    state=json.loads(command('daemon-status',workspace,'--json').stdout)
                    if state['running']:break
                    assert daemon.poll() is None, (base/'daemon.log').read_text()
                    time.sleep(.05)
                assert state['running'],state
                peers=[Peer(state['socket']),Peer(state['socket'])]
                for peer in peers:peer.request('initialize')
                query={'repository':'catalog','query':'catalog_item'}
                first=peers[0].tool('search_code',**query)
                second=peers[1].tool('search_code',**query)
                assert first['retrieval_trace']['cache_misses']==1 and second['retrieval_trace']['cache_hits']==1
                notice=peers[1].tool('lifecycle_context',event='PostToolUse',session_id='graph-test',cwd=str(workspace/'catalog'))
                assert notice['refresh_scheduled'] and notice['repository']=='catalog', notice
                deadline=time.monotonic()+12
                while time.monotonic()<deadline:
                    if 'refreshing local context after Codex PostToolUse edit' in (base/'daemon.log').read_text():break
                    time.sleep(.05)
                assert 'Codex PostToolUse edit' in (base/'daemon.log').read_text()
                fixture(workspace,'second',{'src.txt':'brand new watched repository\n'})
                deadline=time.monotonic()+15
                while time.monotonic()<deadline:
                    for peer in peers:peer.request('ping')
                    if all('notifications/resources/list_changed' in peer.notes for peer in peers):break
                    time.sleep(.1)
                assert all('notifications/resources/list_changed' in peer.notes for peer in peers),([p.notes for p in peers],(base/'daemon.log').read_text())
                catalog=peers[0].tool('list_repositories')['repositories']
                assert 'second' in {r['name'] for r in catalog},catalog
            finally:
                for peer in peers:peer.close()
                if daemon.poll() is None:
                    command('daemon-stop',workspace,check=False)
                    try:daemon.wait(timeout=6)
                    except subprocess.TimeoutExpired:daemon.kill();daemon.wait()
    print('Daemon shared retrieval, PostToolUse rebuild and live repository notifications passed.')

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('binary',type=Path)
    args=parser.parse_args()
    exercise(args.binary.resolve())
