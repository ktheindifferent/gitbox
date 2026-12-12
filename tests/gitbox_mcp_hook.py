"""Check the Codex hook client against a private daemon and pinned Gitbox."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading

parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument('candidate',type=Path)
parser.add_argument('--reference',type=Path,default=os.getenv('GITBOX_REFERENCE_CLI'))
args=parser.parse_args()
programs=[p.resolve() for p in [args.candidate,args.reference] if p]
with tempfile.TemporaryDirectory() as tmp:
    root=Path(tmp)
    target=root/'repo'
    target.mkdir()
    env={'HOME':tmp,'XDG_CACHE_HOME':str(root/'cache'),'PATH':''}
    def hook(program,raw):
        proc=subprocess.run([program,'mcp','hook',target],input=raw,env=env,capture_output=True,timeout=10)
        return proc.returncode, proc.stdout, proc.stderr
    for raw in [b'',b'[',b'"x"',b'{}',b'{"hook_event_name":"Bad"}',
                b'{"hook_event_name":"Stop","session_id":""}',b'x'*2097153]:
        results=[hook(p,raw) for p in programs]
        assert all(r==results[0] for r in results)
        rc,out,err=results[0]
        assert (rc,out)==(0,b'') and err.startswith(b'[gitbox-hook] context skipped: ')
    key=hashlib.sha1(b'gitbox-mcp-target-v1\x00'+bytes(target)).hexdigest()
    sock=root/'cache/gitbox/mcp/runtime'/f'{key}.sock'
    sock.parent.mkdir(parents=True)
    # Include an unrelated notification before the response: hooks only accept their own request ID.
    with socket.socket(socket.AF_UNIX) as server:
        server.bind(str(sock));server.listen();server.settimeout(15)
        for event,optional,sent,context in [
            ('SessionStart',{'source':'resume'},{'source':'resume'},'hello'),
            ('UserPromptSubmit',{'prompt':'how'},{'query':'how'},''),
            ('PostCompact',{'trigger':'auto'},{'source':'auto'},'one\ntwo'),
            ('PostToolUse',{'tool_name':'apply_patch','tool_input':'not forwarded'},{'tool_name':'apply_patch'},'hidden'),
            ('Stop',{}, {},'hidden'),
        ]:
            captured=[]
            def peer():
                for p in programs:
                    client,_=server.accept()
                    with client,client.makefile('rwb') as io:
                        probe=json.loads(io.readline())
                        io.write(b'{"id":"gitbox-bridge-probe","result":{"version":"0.1.0","protocol":2}}\n');io.flush()
                        query=json.loads(io.readline())
                        captured.append((probe,query))
                        result={'structuredContent':{'hookSpecificOutput':{'additionalContext':context}}}
                        io.write(b'{"jsonrpc":"2.0","method":"notifications/message"}\n')
                        io.write(json.dumps({'id':query['id'],'result':result}).encode()+b'\n'); io.flush()
            thread=threading.Thread(target=peer);thread.start()
            raw=json.dumps({'hook_event_name':event,'session_id':'sid','cwd':'/a',**optional}).encode()
            results=[hook(p,raw) for p in programs]
            thread.join(10)
            assert not thread.is_alive() and len(captured)==len(programs)
            for probe,query in captured:
                assert probe['method']=='gitbox/daemonPing'
                assert query=={'id':'gitbox-codex-hook','jsonrpc':'2.0','method':'tools/call','params':{'name':'lifecycle_context','arguments':{'event':event,'session_id':'sid','cwd':'/a',**sent}}}
            assert all(r==results[0] for r in results), (event,results)
            assert results[0][0]==0 and not results[0][2], (event,results)
            if event=='PostToolUse': assert results[0][1]==b''
            else:
                out=json.loads(results[0][1]);assert out['continue']
                if context and event!='Stop': assert out['hookSpecificOutput']=={'hookEventName':event,'additionalContext':context}
print('Codex hooks matched upstream on malformed inputs, bounded payloads and all five lifecycle events.')
