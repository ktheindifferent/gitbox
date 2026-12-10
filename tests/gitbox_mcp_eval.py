"""Validate offline retrieval evaluation, answer-file exclusion and adaptive scoring."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

def run(exe,repo,questions,env,limit=1):
    result = subprocess.run([exe,'mcp','eval',repo,questions,'--limit',str(limit)],capture_output=True,env=env,timeout=30,check=True)
    report=json.loads(result.stdout)
    for block in ('latency_ms','warm_latency_ms'):
        latency=report['adaptive'].pop(block)
        assert 0 <= latency['p50'] <= latency['p95'] <= latency['max']
    for case in report['results']:
        assert case.pop('adaptive_elapsed_ms') >= 0 and case.pop('warm_elapsed_ms') >= 0
        for key in ('top_results','adaptive_top_results'):
            assert 'questions.json' not in [entry['path'] for entry in case[key]]
    return report

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('candidate',type=Path);parser.add_argument('--reference',type=Path, default=os.environ.get("GITBOX_REFERENCE_CLI"))
    opts=parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);repo=root/'repo'
        subprocess.run(['git','init','-q',repo],check=True)
        (repo/'widget.rs').write_text('pub struct Widget;\nimpl Widget { fn render() {} }\n')
        (repo/'draw.py').write_text('def draw():\n    return 42\n')
        questions=repo/'questions.json'
        questions.write_text(json.dumps([{'query':'widget definition','repository':'repo','expected_tool':'find_symbol','expected':[{'path':'widget.rs','repository':'repo'}]},
                                       {'query':'draw','expected_symbols':['draw'],'expected':[{'path':'draw.py'}]}]))
        subprocess.run(['git','-C',repo,'add','.'],check=True)
        env={**os.environ,'HOME':str(root),'XDG_DATA_HOME':str(root/'data'),'XDG_CACHE_HOME':str(root/'cache')}
        report=run(opts.candidate.resolve(),repo,questions,env)
        assert report['cases']==2 and report['tool_selection']=={'accuracy':1.0,'cases':1}
        assert report['citation_validity']==1.0 and report['adaptive']['route_recall']==1.0
        if opts.reference: assert report==run(opts.reference.resolve(),repo,questions,env),report
    print('Offline evaluation matched global/adaptive rankings, recommendations, metrics and answer-file exclusion.')
