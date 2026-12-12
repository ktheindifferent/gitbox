"""Exercise historical literal search against committed objects and collection policy."""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile


from gitbox_mcp_protocol import Server, call


def run(exe, checkout, env, queries):
    peer = Server([exe, 'mcp', 'serve', checkout, '--profile', 'history'], env)
    records = []
    try:
        for i, arguments in enumerate(queries):
            _, response = peer.request(call(i, 'tools/call', name='search_code_at_ref', arguments=arguments))
            records.append(response.get('result', response))
        return records
    finally:
        peer.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('candidate', type=Path)
    parser.add_argument('--reference', type=Path, default=os.environ.get("GITBOX_REFERENCE_CLI"))
    parser.add_argument('--sdk', type=Path, default=os.environ.get("RUSTV_SDK"))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        repo = root / 'repo'
        subprocess.run(['git', 'init', '-q', repo], check=True)
        def git(*args):
            return subprocess.run(['git','-C',repo,'-c','user.name=Test','-c','user.email=t@example.org',*args],check=True)
        (repo/'literal[1].txt').write_text('nEEdle first\n\nNeedle second\n')
        (repo/'literal1.txt').write_text('Needle glob neighbor\n')
        (repo/'.env').write_text('Needle private\n')
        (repo/'binary').write_bytes(b'Needle\0binary')
        git('add', '.')
        git('commit','-qm','one')
        git('tag','v1')
        (repo/'literal[1].txt').write_text('recently changed\n')
        git('commit','-qam','two')
        optional = [{}, {'revision':'v1', 'path':'literal[1].txt'}, {'revision':'v1','limit':1},
                    {'query':'absent'}, {'path':'.env'}, {'revision':'--all'},
                    {'revision':'no-such-tag'}, {'query':'multi\nline'}, {'limit':0}]
        queries = [{'query':'needle','repository':'repo', **extra} for extra in optional]
        env = {**os.environ,'HOME':str(root),'XDG_DATA_HOME':str(root/'data'),'XDG_CACHE_HOME':str(root/'cache')}
        if args.sdk:
            env['RUSTV_SDK'] = str(args.sdk.resolve())
        records = run(args.candidate.resolve(),repo,env,queries)
        assert len(records)==len(queries), records
        assert records[0]['structuredContent']['omitted_paths']==1, records[0]
        hits = records[1]['structuredContent']['matches']
        assert [(h['path'],h['line']) for h in hits]==[('literal[1].txt',1), ('literal[1].txt',3)]
        assert records[2]['structuredContent']['truncated'] and not records[3]['structuredContent']['matches']
        assert all(r['isError'] for r in records[4:])
        if args.reference:
            reference = run(args.reference.resolve(),repo,env,queries)
            for left,right in zip(records,reference,strict=True):
                assert left==right,(left,right)
    print('Historical search matched committed files and revisions, literal paths, scope, truncation and argument validation.')
