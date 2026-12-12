"""Verify cross-compiler reuse of Gitbox v10 incremental file analysis."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from gitbox_mcp_protocol import Server, call


SOURCES = {
    'Cargo.toml': '[package]\nname="example"\nversion="1.0.0"\n[dependencies]\nhelper="1"\n',
    'src/lib.rs': 'pub fn example() { helper::work(); }\n',
    'notes.md': '# Example\nOriginal facts.\n',
    'compile_commands.json': '[{"file":"src/lib.c","arguments":["cc","-c","src/lib.c"],"directory":"/tmp"}]',
    'lcov.info': 'SF:src/lib.rs\nDA:1,1\nend_of_record\n',
}
SAMPLE = Path(__file__).parent / 'fixtures/gitbox-index-v10.json.zst'


def run(binary, env, repo, command, *args):
    return subprocess.run([binary, 'mcp', command, repo, *args], env=env, capture_output=True,
                          check=True, text=True, timeout=60)


def unpack(path):
    return json.loads(subprocess.check_output(['zstd','-qdc',path]))


def pack(path, record):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(subprocess.check_output(['zstd','-qc'],input=json.dumps(record).encode()))
    path.chmod(0o600)


def stamp(path):
    s = path.stat()
    h = hashlib.sha1()
    h.update(s.st_size.to_bytes(8,'little'))
    h.update(s.st_mtime_ns.to_bytes(16,'little'))
    for part in (s.st_dev, s.st_ino, s.st_ctime_ns//10**9, s.st_ctime_ns%10**9):
        h.update(part.to_bytes(8,'little',signed=part<0))
    return int.from_bytes(h.digest()[:8],'little')


def counts(result, reused, rebuilt):
    assert f'({reused} reused, {rebuilt} rebuilt,' in result.stdout, (result.stdout,result.stderr)


def exercise(cli, reference):
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        repo = root/'example'
        data = root/'cache'
        env = {**os.environ, 'HOME':str(root), 'XDG_CACHE_HOME':str(data), 'XDG_DATA_HOME':str(root/'data')}
        subprocess.run(['git','init','-q',repo],check=True)
        for name, body in SOURCES.items():
            p = repo/name
            p.parent.mkdir(parents=True,exist_ok=True)
            p.write_text(body)
        subprocess.run(['git','-C',repo,'add','.'],check=True)
        subprocess.run(['git','-C',repo,'-c','user.name=fixture','-c','user.email=f@example.test',
                        '-c','commit.gpgsign=false','commit','-qm','fixture'],check=True)
        native = data/'gitbox/mcp/rustv'
        if reference:
            counts(run(reference,env,repo,'index'),0,len(SOURCES))
            before = json.loads(run(reference,env,repo,'status','--json').stdout)
            old = Path(before['cache_path'])
            record = unpack(old)
        else:
            # Restore a real upstream record against this run's isolated inodes.
            run(cli,env,repo,'index')
            [hot] = native.glob('*.hot.zst')
            identity = unpack(hot)['identity']
            shutil.rmtree(native)
            old = data/'gitbox/mcp'/f'{identity}.json.zst'
            record = unpack(SAMPLE)
            record['workspace_identity'] = identity
            for file in record['files']:
                file['change_stamp'] = stamp(repo/file['path'])
            pack(old,record)
        all_files = len(SOURCES)
        assert record['version']==10
        snapshot = (old.stat().st_mtime_ns,old.read_bytes())
        status = json.loads(run(cli,env,repo,'status','--json').stdout)
        assert Path(status['cache_path'])==old and status['unchanged_files']==all_files, status
        warm = run(cli,env,repo,'index')
        counts(warm,all_files,0)
        assert 'persistent index unchanged; skipped cache rewrite' in warm.stderr
        assert snapshot==(old.stat().st_mtime_ns,old.read_bytes())
        assert not list(native.glob('*.json.zst')), 'unchanged upstream cache was duplicated'
        [hot] = native.glob('*.hot.zst')
        converted = unpack(hot)['index']['entries']
        for original in record['files']:
            file = converted[json.dumps([original['repository'],original['path']],separators=(',',':'))]
            assert file['size']==original['size']
            assert file['syntax']==original['syntax'] and file['exact_facts']==original['exact_facts']
            assert file['engineering_facts']==original['engineering_facts']
            assert file['packages']==original['packages'] and file['contracts']==original['contracts']
            assert file['symbols']==[{k:v for k,v in s.items() if k not in ('repository','path')} for s in original['symbols']]
            assert file['dependencies']==[{'name':d['dependency'],'kind':d['kind'],'line':d['line']} for d in original['dependencies']]
            for c,prior in zip(file['chunks'],original['chunks'],strict=True):
                assert (c['start'],c['end'],c['kind'],c['symbol'],c['risk_rules'])==(
                    prior['start_line'],prior['end_line'],prior['kind'],prior['symbol'],prior['risk_rule_ids'])
                assert c['token_count']==prior['token_count'] and c['frequencies']==dict(prior['frequencies'])
                assert c['semantic']=={str(k):v for k,v in prior['semantic']}
        if reference:
            replies=[]
            for program in (reference,cli):
                peer=Server([program,'mcp','serve',repo],env)
                try:
                    _,reply=peer.request(call(5,'tools/call',name='find_symbol',arguments={'repository':'example','name':'example'}))
                    result=reply['result']
                    assert not result['isError'],reply
                    result['structuredContent'].get('retrieval_trace',{}).pop('elapsed_ms',None)
                    replies.append(result)
                finally:
                    peer.close()
            assert replies[0]==replies[1],replies
            [shard]=list((native/'shards').glob('*.hot.zst'))
            summary=unpack(shard)['index']['report']
            assert (summary['reused_files'],summary['rebuilt_files'])==(all_files,0),summary
        # Replacing a file with an equal-sized version must invalidate its analysis
        # even when an editor restores the modification timestamp.
        changed=repo/'src/lib.rs'
        previous=changed.stat()
        changed.write_text(changed.read_text().replace('example','revised'))
        os.utime(changed,ns=(previous.st_atime_ns,previous.st_mtime_ns))
        (repo/'notes.md').unlink()
        (repo/'new.md').write_text('A fresh file\n')
        status=json.loads(run(cli,env,repo,'status','--json').stdout)
        assert (status['unchanged_files'],status['changed_or_new_files'],status['deleted_files'])==(all_files-2,2,1),status
        counts(run(cli,env,repo,'index'),all_files-2,2)
        assert snapshot==(old.stat().st_mtime_ns,old.read_bytes()),'migration changed the Rust-owned source'
        [current]=native.glob('*.json.zst')
        prior=current.stat().st_mtime_ns
        counts(run(cli,env,repo,'index'),all_files,0)
        assert current.stat().st_mtime_ns==prior
        duplicate=json.loads(json.dumps(record['files']))
        chunk=next(chunk for file in duplicate for chunk in file['chunks'] if chunk['frequencies'])
        chunk['frequencies'].append(chunk['frequencies'][0])
        for broken in (b'invalid compressed frame', {'files':duplicate}, {'version':9}, {'workspace_identity':'another-workspace'}):
            shutil.rmtree(native)
            if isinstance(broken,bytes): old.write_bytes(broken)
            else: pack(old,dict(record,**broken))
            result=run(cli,env,repo,'index')
            counts(result,0,all_files)
            assert ('ignoring unusable index cache' in result.stderr)==(isinstance(broken,bytes) or 'files' in broken)
        if reference:
            config=root/'limited.toml'
            config.write_text('version=1\nroots=["example"]\ninclude=["src/*.rs"]\nmax_index_chunks=3\n')
            (repo/'src/early.rs').write_text('pub fn alpha() {}\n')
            changed.write_text(''.join(f'pub fn item{i}() {{}}\n' for i in range(8)))
            counts(run(reference,env,config,'index'),0,2)
            constrained=json.loads(run(reference,env,config,'status','--json').stdout)
            original=unpack(constrained['cache_path'])
            partial=next(f for f in original['files'] if f['path']=='src/lib.rs')
            assert partial['budget_limited'] and len(partial['chunks'])==2<partial['total_chunks'],partial
            counts(run(cli,env,config,'index'),2,0)
            (repo/'src/early.rs').unlink()
            counts(run(cli,env,config,'index'),0,1)
    print('Gitbox v10 migration preserved analysis, skipped unchanged writes, and rebuilt modified or invalid entries.')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('candidate',type=Path)
    parser.add_argument('--reference',type=Path,default=os.environ.get('GITBOX_REFERENCE_CLI'))
    args=parser.parse_args()
    exercise(args.candidate.resolve(),args.reference.resolve() if args.reference else None)
