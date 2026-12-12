"""Validate the dashboard, diagnostics, and interoperable persisted metrics."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

from gitbox_mcp_protocol import Server, call as rpc_call

def call(exe, repo, env, *args):
    out = subprocess.run([exe, 'mcp', args[0], repo, *args[1:]], capture_output=True,
                         text=True, check=True, env=env, timeout=15)
    return out.stdout


def resource_views(cli, repo, env, markup, snapshot):
    peer = Server([cli, 'mcp', 'serve', repo], env)
    try:
        def resource(name):
            uri = 'gitbox://' + name
            _, reply = peer.request(rpc_call(1, 'resources/read', uri=uri))
            [item] = reply['result']['contents']
            assert item['uri'] == uri
            if name == 'dashboard':
                assert item['mimeType'] == 'text/html'
                return item['text']
            assert item['mimeType'] == 'application/json'
            return json.loads(item['text'])

        assert resource('dashboard') == markup
        assert resource('memory') == {'entries': []}
        status = resource('index-status')
        assert status['current_files'] == 1, status
        observed = resource('observability')
        assert observed['metrics']['shard_cache_hits'] == snapshot['shard_cache_hits']
        assert observed['loaded_shards'] == [] and observed['last_retrieval'] is None
        _, reply = peer.request(rpc_call(2, 'tools/call', name='observability', arguments={}))
        result = reply['result']
        view = result['structuredContent']
        assert view['metrics_path'] == snapshot['paths']['metrics']
        assert view['memory_path'] == snapshot['paths']['memory']
        assert view['daemon']['socket'] == snapshot['paths']['socket']
        assert view['metrics']['updated_unix_seconds'] >= observed['metrics']['updated_unix_seconds']
        del view['metrics']['updated_unix_seconds']
        return observed, result
    finally:
        peer.close()


def test(cli, repo, env, html):
    snapshot = json.loads(call(cli, repo, env, 'top', '--json'))
    file = Path(snapshot['paths']['metrics'])
    file.parent.mkdir(parents=True, exist_ok=True)
    tools = {'<tool&>':{'calls':2, 'errors':1, 'total_latency_ms':3, 'max_latency_ms':3},
             'écho':{'calls':5, 'errors':0, 'total_latency_ms':8, 'max_latency_ms':4}}
    file.write_text(json.dumps(dict(version=1,started_unix_seconds=10,updated_unix_seconds=16,
        tool_calls=tools,shard_cache_hits=4,shard_cache_misses=3,index_invalidations=2,
        watcher_events=9,daemon_clients=7)))
    snap=json.loads(call(cli,repo,env,'top','--json'))
    assert snap['total_calls']==7 and snap['total_errors']==1
    assert snap['tools'][0]==dict(name='<tool&>',calls=2,errors=1,average_latency_ms=1,max_latency_ms=3)
    rendered=call(cli,repo,env,'top')
    assert rendered==call(cli,repo,env,'dashboard','--once')==call(cli,repo,env,'dashboard')
    assert rendered.index('écho')<rendered.index('<tool&>'), rendered
    assert 'Wrote private local Gitbox dashboard' in call(cli,repo,env,'dashboard','--html',html)
    assert html.stat().st_mode & 0o777==0o600
    markup=html.read_text()
    assert '&lt;tool&amp;&gt;' in markup and '<tool&>' not in markup
    report = json.loads(call(cli,repo,env,'doctor','--json'))
    assert report['metrics']==snap and report['repositories']==1
    assert not report['healthy'] and not report['security']['repository_code_execution']
    assert report['git_version'].startswith('git version '), report['git_version']
    text_report=call(cli,repo,env,'doctor')
    # Native cache addresses and time-sensitive freshness fingerprints are runtime-specific.
    for key in ('global_cache','hot_index'):
        assert Path(snap['paths'].pop(key)).is_absolute()
    views=resource_views(cli,repo,env,markup,snap)
    return snap,rendered,markup,text_report,views


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('candidate',type=Path)
    parser.add_argument('--reference',type=Path, default=os.environ.get("GITBOX_REFERENCE_CLI"))
    parser.add_argument('--sdk',type=Path, default=os.environ.get("RUSTV_SDK"))
    opts=parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp); repo=root/'repo'
        subprocess.run(['git','init','-q',repo],check=True)
        (repo/'readme.md').write_text('demo\n')
        subprocess.run(['git','-C',repo,'add','.'],check=True)
        env={**os.environ, 'HOME':str(root), 'XDG_CACHE_HOME':str(root/'cache'),
             'XDG_DATA_HOME':str(root/'data'), 'PATH':os.defpath}
        if opts.sdk: env['RUSTV_SDK']=str(opts.sdk.resolve())
        output=test(opts.candidate.resolve(),repo,env,root/'index.html')
        if opts.reference: assert output==test(opts.reference.resolve(),repo,env,root/'index.html')
    print('Top, private HTML, dashboard, diagnostics and stored metrics passed.')
