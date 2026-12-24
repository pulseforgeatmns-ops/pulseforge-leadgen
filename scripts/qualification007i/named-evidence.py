"""Validate the unchanged F contract and the named company's real observations."""
from hashlib import sha256
import json
from pathlib import Path
import sys

from evidence import H, TREE, need, read_jsonl

VISITS = [('keyboard 1180',10),('keyboard 1024',10),('keyboard 900',10),
          ('switch',1),('response hold',1)]


def bound(rows, expected):
    declarations = [r['binding'] for r in rows if r['kind'] == 'named-invocation']
    need(declarations == [expected], 'missing, foreign or duplicate named invocation')


def validate_original(rows, expected):
    joined = [r for r in rows if r['kind']=='named-binding']
    need(len(joined) == 1 and joined[0]['binding'] == expected, 'missing or foreign company join')
    joined = joined[0]['rows']
    need([(x['tenant'],x['name']) for x in joined] == [(1,'Fiction one'),(10,'Fiction ten')],
         'blank, mutated or swapped company names')
    need(len({x['company'] for x in joined}) == 2, 'non-distinct companies')
    by_tenant = {x['tenant']:x for x in joined}
    observed = [r for r in rows if r['kind']=='named-visit']
    need([(r['step'],r['tenant']) for r in observed] == VISITS, 'incomplete or reordered company journey')
    snapshots = [r for r in rows if r['kind']=='snapshot']
    for visit in observed:
        tenant = visit['tenant']
        row = by_tenant[tenant]
        step = visit['step']
        need(visit['name'] == row['name'] and visit['prospectId'] == f"{tenant}:prospect:{row['prospect']}"
             and visit['companyId'] == f"{tenant}:company:{row['company']}"
             and visit['requests'] == 0 and visit['traceUnchanged'], 'company identity or write boundary changed')
        a = [x for x in snapshots if x['stage']=='named-before:'+step]
        b = [x for x in snapshots if x['stage']=='named-after:'+step]
        need(len(a) == len(b) == 1 and a[0]['state'] == b[0]['state'] and a[0]['sqlCount'] == b[0]['sqlCount'],
             'missing or changed named write witness')
        need(len(a[0]['state']['tables']) == 181 and len(a[0]['state']['sequences']) == 42, 'incomplete named fingerprint')


def main(output):
    sys.path.insert(0,str(output/'adapter'))
    from validate import verify

    tokens = json.loads((output/'invocations.json').read_text())
    need(set(tokens)=={'one','two'} and len(set(tokens.values()))==2, 'duplicate invocation token')
    identities = set()
    here = Path(__file__).resolve().parent
    for invocation in ('one','two'):
        path = output/invocation
        for driver in ('original','supplemental'):
            identity = verify(path,invocation,driver)
            need(identity not in identities,'database reused between drivers')
            identities.add(identity)
            digest_file = (here/'original-named.cjs' if driver=='original'
                           else output/'archive/combined-y/browser.cjs')
            expected = {'sha':H,'tree':TREE,'invocation':invocation,'token':tokens[invocation],
                        'driver':driver,'fixture':'F-positively-named',
                        'digest':sha256(digest_file.read_bytes()).hexdigest()}
            bound_source=path/(driver+'-kit')/'named-binding.json'
            need(json.loads(bound_source.read_text()) == expected, 'candidate or driver binding mismatch')
            rows = read_jsonl(path/driver/'witness.jsonl')
            bound(rows,expected)
            if driver=='original':
                validate_original(rows,expected)
        print(invocation, '11/11 each, unchanged original marker checks and five named-company visits')
    need(len(identities)==4,'incomplete distinct fixture inventory')


if __name__=='__main__':
    main(Path(sys.argv[1]))
