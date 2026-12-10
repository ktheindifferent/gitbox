"""Cross-check indexed symbol definitions, references and parser-backed relations."""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile

from gitbox_mcp_protocol import Server, call

CODE = """pub trait Canvas {
    fn draw(&self);
}
pub struct Surface;
impl Canvas for Surface {
    fn draw(&self) {
        render(self);
    }
}

fn render(_target: &Surface) {}
const LABEL: &str = "Canvas";
"""

CASES = [
    ('find_symbol', {'name':'canvas'}),
    ('find_symbol', {'name':'dra', 'repository':'lib','limit':1}),
    ('find_symbol', {'name':'absent'}),
    ('find_references', {'symbol':'Canvas','repository':'lib'}),
    ('find_references', {'symbol':'canvas','repository':'lib','case_sensitive':False,'limit':2}),
    ('syntax_graph', {'query':'render','repository':'lib'}),
    ('syntax_graph', {'query':'canvas','relations':['implementation'],'path':'src', 'repository':'lib'}),
    ('find_implementations', {'symbol':'Canvas','repository':'lib'}),
    ('find_implementations', {'symbol':'Surface','repository':'lib'}),
    ('find_implementations', {'symbol':'absent','limit':5}),
    ('syntax_graph', {'query':'Surface','relations':['bogus']}),
    ('syntax_graph', {'query':'Surface','relations':['','','','','']}),
    ('syntax_graph', {'query':'Surface','path':'../escape'}),
    ('find_symbol', {'name':'Canvas','limit':51}),
    ('find_references', {'symbol':'Canvas','case_sensitive':'false'}),
    ('find_implementations', {'symbol':'Canvas','repository':'absent'}),
]

def run(exe, collection, env):
    peer = Server([exe, 'mcp', 'serve', collection], env)
    results=[]
    try:
        for i, (name, params) in enumerate(CASES):
            _, reply = peer.request(call(i,'tools/call',name=name,arguments=params))
            data = reply['result']
            trace = data.get('structuredContent',{}).get('retrieval_trace',{})
            trace.pop('elapsed_ms', None)
            results.append(data)
    finally: peer.close()
    return results


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('candidate',type=Path)
    parser.add_argument('--reference',type=Path, default=os.environ.get("GITBOX_REFERENCE_CLI"))
    args=parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        work=root/'workspace'
        for label,path,source in [('lib','src/canvas.rs',CODE),('consumer','src/user.py','class CanvasView:\n    pass\n')]:
            repo=work/label
            (repo/'src').mkdir(parents=True)
            subprocess.run(['git','init','-q',repo],check=True)
            (repo/path).write_text(source)
            subprocess.run(['git','-C',repo,'add','.'],check=True)
            subprocess.run(['git','-C',repo,'-c','user.name=Fixture','-c','user.email=test@localhost','commit','-qm','fixture'],check=True)
        env={**os.environ,'HOME':str(root),'XDG_CACHE_HOME':str(root/'cache'),'XDG_DATA_HOME':str(root/'data')}
        result=run(args.candidate.resolve(),work,env)
        assert all(not x['isError'] for x in result[:10]), result[:10]
        assert all(x['isError'] for x in result[10:])
        assert [(d['name'],d['signature']) for d in result[0]['structuredContent']['definitions']]==[('Canvas','pub trait Canvas'),('Canvas','impl Canvas for Surface {'),('CanvasView','class CanvasView:')], result[0]
        assert result[3]['structuredContent']['references'][0]['line']==1
        assert result[5]['structuredContent']['facts']
        assert result[7]['structuredContent']['implementations'][0]['target']=='Canvas'
        if args.reference:
            reference=run(args.reference.resolve(),work,env)
            for case,left,right in zip(CASES,result,reference,strict=True):
                assert left==right,(case,left,right)
    print('Indexed symbol, literal reference, syntax and implementation queries matched their fixtures.')
