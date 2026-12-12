"""Check the normal Gitbox MCP index/status commands across disk-backed workspace edits."""
import json
import os
from pathlib import Path
import re
import select
import subprocess
import sys
import tempfile
import time

def run(binary, arguments, env, check=True):
    p = subprocess.run([binary, 'mcp', *arguments], env=env, capture_output=True, text=True, timeout=45)
    if check:
        assert p.returncode == 0, (arguments,p.stdout,p.stderr)
    return p

def exercise(binary, base, host=False):
    base.mkdir()
    repo = base / 'repo'
    repo.mkdir()
    subprocess.run(['git','init','--quiet',repo],check=True)
    def git(*args):
        subprocess.run(['git','-C',repo,*args],check=True,stdout=subprocess.DEVNULL)
    (repo/'tracked.rs').write_text('pub fn tracked() {}\n')
    (repo/'.gitignore').write_text('ignored/\n*.scratch\n')
    git('add','-A')
    (repo/'working.py').write_text('def first():\n    pass\n')
    (repo/'ignored').mkdir()
    (repo/'ignored/test.rs').write_text('fn excluded() {}\n')
    (repo/'private.scratch').write_text('scratch')
    (repo/'.env').write_text('example=ignored')
    (base/'outside').write_text('outside the repository')
    (repo/'link').symlink_to(base/'outside')
    home=base/'home'
    home.mkdir()
    env={'HOME':str(home),'PATH':os.defpath if host else '', 'XDG_CACHE_HOME':str(home/'cache')}
    if not host and os.environ.get('RUSTV_SDK'):
        env['RUSTV_SDK']=os.environ['RUSTV_SDK']
    def status():
        return json.loads(run(binary,['status',repo,'--json'],env).stdout)
    result=[]
    def snapshot(expected):
        data=status()
        actual=tuple(data[k] for k in ('cached_files','current_files','unchanged_files','changed_or_new_files','deleted_files'))
        assert actual==expected, (actual,expected,data)
        result.append(actual)
        return data
    first=snapshot((0,3,0,3,0))
    assert not first['cache_exists']
    output=run(binary,['index',repo],env).stdout
    assert 'Indexed 1 repositories, 3 files,' in output and '0 reused, 3 rebuilt' in output, output
    current=snapshot((3,3,3,0,0))
    cache=Path(current['cache_path'])
    assert current['cache_exists'] and cache.is_file()
    hot=Path(current['hot_cache_path'])
    assert current['hot_cache_exists'] and hot.is_file() and current['hot_cache_bytes']==hot.stat().st_size
    assert hot.stat().st_mode & 0o777 == 0o600 and cache.stat().st_mode & 0o777 == 0o600
    prior=cache.stat().st_mtime_ns
    assert '3 reused, 0 rebuilt' in run(binary,['index',repo],env).stdout
    assert cache.stat().st_mtime_ns==prior, 'unchanged incremental index rewrote persistent cache'
    assert '0 reused, 3 rebuilt' in run(binary,['index',repo,'--force'],env).stdout
    before=(repo/'tracked.rs').stat()
    (repo/'tracked.rs').write_text('pub fn changed() {}\n')
    os.utime(repo/'tracked.rs',ns=(before.st_atime_ns,before.st_mtime_ns))
    (repo/'working.py').unlink()
    (repo/'fresh.py').write_text('def replacement(): pass\n')
    snapshot((3,3,1,2,1))
    assert '1 reused, 2 rebuilt' in run(binary,['index',repo],env).stdout
    snapshot((3,3,3,0,0))
    watcher=subprocess.Popen([binary,'mcp','watch',repo,'--interval','1'],env=env,
                             stdout=subprocess.DEVNULL,stderr=subprocess.PIPE,bufsize=0)
    try:
        def message(expected):
            record=b''
            deadline=time.monotonic()+15
            while expected not in record:
                timeout=deadline-time.monotonic()
                assert timeout>0 and select.select([watcher.stderr],[],[],timeout)[0], (expected,record)
                block=os.read(watcher.stderr.fileno(),8192)
                assert block, (expected,record)
                record+=block
        message(b'press Ctrl-C to stop')
        (repo/'fresh.py').write_text('def watch_detected(): pass\n')
        message(b'local change detected; refreshing index')
        deadline=time.monotonic()+15
        while status()['unchanged_files']!=3:
            assert time.monotonic()<deadline, 'watch did not publish refreshed index'
            time.sleep(0.05)
    finally:
        watcher.terminate()
        watcher.wait(timeout=10)
        watcher.stderr.close()
    empty=base/'empty'
    subprocess.run(['git','init','--quiet',empty],check=True)
    fail=run(binary,['index',empty],env,False)
    assert fail.returncode and 'no readable, non-sensitive UTF-8 files' in fail.stderr, (fail.stdout,fail.stderr)
    parser_repo=base/'languages'
    subprocess.run(['git','init','--quiet',parser_repo],check=True)
    (parser_repo/'lib.rs').write_text("use helper::Call;\nstruct A; impl A { fn method(&self) {} }\n")
    (parser_repo/'Cargo.toml').write_text('[package]\nname="sample"\nversion="0.1.0"\n[workspace.dependencies]\ncorelib="1"\n')
    (parser_repo/'client.ts').write_text("class Client { read() { return 1; } }\n")
    (parser_repo/'main.c').write_text("int root(void) { return 1; }\n")
    output=run(binary,['index',parser_repo],env)
    match=re.search(r'4 files, (\d+) chunks, (\d+) symbols, and (\d+) dependency edges',output.stdout)
    assert match and int(match[2])>=5 and int(match[3])==2, (output.stdout,output.stderr)
    result.append(tuple(map(int,match.groups())))
    return result

if __name__=='__main__':
    candidate=Path(sys.argv[1]).resolve()
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        results=exercise(candidate,root/'rustv')
        if ref:=os.environ.get('GITBOX_REFERENCE_CLI'):
            assert results==exercise(Path(ref).resolve(),root/'rust',True)
    print('MCP index/status, live watch, and multilingual parser counts passed.')
