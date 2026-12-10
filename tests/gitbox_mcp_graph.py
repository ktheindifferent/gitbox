"""Exercise resolved dependencies, breadth-first traces, contracts and impact."""
import argparse
import os
from pathlib import Path
import tempfile
from gitbox_mcp_protocol import Server, call
from gitbox_mcp_ranking import fixture


def exercise(binary,reference):
    with tempfile.TemporaryDirectory() as temp:
        base=Path(temp)
        work=base/'work'
        work.mkdir()
        fixture(work,'lib',{'Cargo.toml':'[package]\nname="model-core"\nversion="1.0.0"\n',
                            'src/model.rs':'pub fn process_invoice() {}\n',
                            'api/contract.proto':'package payments;\nmessage Invoice { string id = 1; }\n'})
        fixture(work,'app',{'Cargo.toml':'[package]\nname="invoicing"\nversion="1.0.0"\n[workspace.dependencies]\nmodel_core="1"\n',
                            'src/main.rs':'use model_core::Invoice;\nfn send_invoice() { process_invoice(); }\n',
                            'tests/model_spec.rs':'fn test_invoice() {}\n'})
        env={**os.environ,'HOME':str(base/'home'),'XDG_CACHE_HOME':str(base/'cache')}
        (base/'home').mkdir()
        servers=[Server([binary,'mcp','serve',work],{**env,'PATH':''})]
        if reference:
            servers.append(Server([reference,'mcp','serve',work],env))
        try:
            request_id=1
            def invoke(name,args):
                nonlocal request_id
                request_id+=1
                frame=call(request_id,'tools/call',name=name,arguments=args)
                results=[s.request(frame)[1]['result'] for s in servers]
                if len(results)>1:
                    assert results[0]==results[1], (name,args,results)
                return results[0]
            graph=invoke('repository_graph',{})['structuredContent']
            assert graph['packages']['lib']==['lib','model-core']
            assert any(e['from_repository']=='app' and e['to_repository']=='lib' for e in graph['edges'])
            assert sorted(v['name'] for v in graph['contracts'])==['Invoice','payments']
            assert invoke('trace_dependency',{'repository':'lib','direction':'inbound','depth':1})['structuredContent']['repositories']==['app','lib']
            assert invoke('trace_dependency',{'repository':'lib','direction':'bad'})['isError']
            assert invoke('repository_graph',{'include_external':None,'limit':1})['structuredContent']['truncated']
            consumers=invoke('find_contract_consumers',{'contract':'Invoice'})['structuredContent']
            assert consumers['definitions'] and consumers['consumers']
            (work/'lib/src/model.rs').write_text('pub fn renamed_invoice() {}\n')
            impact=invoke('impact_analysis',{'repository':'lib'})['structuredContent']
            assert impact['changed_paths']==['src/model.rs'] and impact['dependent_repository_edges']
            assert any(test['repository']=='app' for test in impact['likely_tests'])
        finally:
            for s in servers:s.close()

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('binary',type=Path)
    parser.add_argument('--reference',type=Path,default=os.environ.get('GITBOX_REFERENCE_CLI'))
    args=parser.parse_args()
    exercise(args.binary.resolve(),args.reference.resolve() if args.reference else None)
    print('Graph, dependency trace, contract search and cross-repository impact passed.')
