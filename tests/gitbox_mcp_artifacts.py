"""Cross-check persisted semantic index and engineering artifacts against Gitbox main."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

from gitbox_mcp_protocol import Server, call


def wire(number, data):
    assert len(data)<128
    return bytes([(number<<3)|2,len(data)])+data


def fill(repo):
    (repo/'.github/workflows').mkdir(parents=True)
    scip_doc = wire(1,b'src/sample.c')+wire(2,wire(1,b'\x04\x00\x03')+wire(2,b'SampleBinary')+b'\x18\x01')+wire(4,b'c')
    (repo/'index.scip').write_bytes(wire(2,scip_doc))
    (repo/'broken.scip').write_bytes(b'\xff'*15)
    files={'compile_commands.json':[{'file':'sample.c','arguments':['cc','-c','sample.c'],'directory':'/demo'}],
           'a.lsif':'{"id":1,"label":"SampleLSIF"}\n{"id":"k","label":"SampleEdge","inVs":[1]}\n',
           'index.scip.json':{'documents':[{'relativePath':'sample.c','occurrences':[{'symbol':'SampleJson','range':[3,0,3],'symbolRoles':1}]}]},
           'rustdoc.json':{'format_version':1,'index':{'9':{'name':'SampleRust','inner':{'struct':{}}}}},
           'results.sarif':{'runs':[{'tool':{'driver':{'name':'checker'}},'results':[{'ruleId':'case-rule','message':{'text':'Case finding'},'level':'warning','locations':[{'physicalLocation':{'artifactLocation':{'uri':'sample.c'},'region':{'startLine':8}}}]}]}]},
           'junit.xml':'<testsuite>\n<testcase name="case1" classname="group">\n<failure message="lost input"/>\n<testcase name="skip"><skipped/>\n</testsuite>\n',
           'coverage.xml':'<coverage>\n<class filename="src/main.c">\n<line number="7" hits="0"/>\n<line number="8" hits="2"/>\n</coverage>\n',
           'lcov.info':'SF:sample.c\nDA:3,0\nDA:4,1\nSF:sample.h\nDA:1,1\n',
           '.github/CODEOWNERS':'# comment\n/src/ @dev\t@ops\n',
           'cyclonedx.json':{'bomFormat':'CycloneDX','components':[{'name':'demo','version':'2.0'}]},
           'spdx.json':{'spdxVersion':'2','packages':[{'name':'library','versionInfo':'3.1'}]},
           'diag.json':{'message':'missing field','file':'sample.c','line':14,'level':'error'},
           'build.jsonl':'{"reason":"compiler-message","message":{"message":"unknown type","level":"error","spans":[{"file_name":"sample.h","line_start":17}]}}\n',
           '.github/workflows/check.yml':'jobs:\n  test:\n    steps:\n      - run: true\n',
           'package-lock.json':'{}'}
    for file, value in files.items():
        (repo/file).write_text(value if isinstance(value,str) else json.dumps(value,indent=2))


def run(cli,repo,env):
    server=Server([cli,'mcp','serve',repo],env)
    cases=[('semantic_index',{'query':'sample'}),('semantic_index',{'query':'sample','source':'scip','kind':'definition'}),
           ('semantic_index',{'query':'sample','limit':1}),('semantic_index',{'query':'missing'}),
           ('engineering_artifacts',{}),('engineering_artifacts',{'category':'test','status':'failed'}),
           ('engineering_artifacts',{'severity':'error'}),('engineering_artifacts',{'repository':'repo','query':'version'}),
           ('engineering_artifacts',{'category':'coverage'}),('semantic_index',{'query':'sample','limit':0})]
    try:
        return [server.request(call(i,'tools/call',name=name,arguments=args))[1]['result']
                for i,(name,args) in enumerate(cases)]
    finally:server.close()

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('candidate',type=Path)
    parser.add_argument('--reference',type=Path, default=os.environ.get("GITBOX_REFERENCE_CLI"))
    opts=parser.parse_args()
    with tempfile.TemporaryDirectory() as temp:
        root=Path(temp);repo=root/'repo';repo.mkdir()
        subprocess.run(['git','init','-q',repo],check=True)
        fill(repo)
        subprocess.run(['git','-C',repo,'add','.'],check=True)
        subprocess.run(['git','-C',repo,'-c','user.name=Test','-c','user.email=test@localhost','commit','-qm','artifacts'],check=True)
        env={**os.environ,'HOME':str(root),'XDG_CACHE_HOME':str(root/'cache'),'XDG_DATA_HOME':str(root/'data')}
        candidate=run(opts.candidate.resolve(),repo,env)
        assert not any(row['isError'] for row in candidate[:-1]),candidate
        assert candidate[-1]['isError']
        records=candidate[0]['structuredContent']['results']
        assert {r['source'] for r in records}=={'lsif','scip','rustdoc_json','compile_commands'},records
        assert any(r['symbol']=='SampleBinary' and r['line']==5 and r['path']=='src/sample.c' for r in records)
        facts=candidate[4]['structuredContent']['results']
        assert {f['category'] for f in facts}=={'ci','compiler','coverage','dependency','ownership','sbom','security','test'}
        assert run(opts.candidate.resolve(),repo,env)==candidate
        if opts.reference:
            reference=run(opts.reference.resolve(),repo,env)
            for i,(left,right) in enumerate(zip(candidate,reference,strict=True)):
                assert left==right,(i,left,right)
    print('Native SCIP, LSIF, rustdoc, compile commands and all engineering artifact categories passed cold/warm query checks.')
