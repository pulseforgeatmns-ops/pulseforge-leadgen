import copy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from validate import browser, content, footprint, matrix_rows, priorities, same_keys, tag, verify


def bound(run='r1', driver='original', database='1'*64):
    return {'run':run,'driver':driver,'database':database}


def baseline():
    tables=[{'name':f'table{x}','digest':'data','physical':'first'} for x in range(181)]
    data={'tables':tables,'session':[],'users':[],'priority':[],'discovery':[],
          'sequences':[{'name':'seq','last_value':'3','is_called':False}]}
    return [{'stage':stage,'state':copy.deepcopy(data)} for stage in
            ('cold','projection','startup:1','finished')]


class AdversarialEvidence(unittest.TestCase):
    def reject(self, fn, *args):
        with self.assertRaises(ValueError):
            fn(*args)

    def test_cross_run_and_driver(self):
        self.reject(tag,[bound(),bound(run='r2')],'r1','original')
        self.reject(tag,[bound(),bound(driver='supplemental')],'r1','original')
        self.reject(tag,[bound(),bound(database='a'*64)],'r1','original')

    def test_duplicate_identity(self):
        self.reject(same_keys,[{'id':1},{'id':1}],lambda row: row['id'])

    def test_missing_original_and_supplemental_markers(self):
        self.reject(browser,[{'kind':'driver','entry':{'pass':'switch'}}],'original')
        self.reject(browser,[{'kind':'driver','entry':{'name':'login-1180'}}],'supplemental')

    def test_wrong_tenant(self):
        entries=[{'name':f'{kind}-{width}', 'ready':1,'calls':1,'renders':1,
                  'hidden':False,'disabled':False,'error':False,'ids':['10:prospect:x']}
                 for width in (1180,1024,900) for kind in ('login','reload','restart')]
        entries[0]['ids']=['1:prospect:x']
        entries.append({'regression':'complete'})
        self.reject(browser,[{'kind':'driver','entry':e} for e in entries],'supplemental')

    def test_altered_seed(self):
        fields='id version name description tenantId clientIds industryTargets geography targetCount requiredSignals preferredSignals excludedSignals rankingWeights minimumConfidence deduplicationRules reviewPolicy status parentId'.split()
        sql='id version name description tenant_id client_ids industry_targets geography target_count required_signals preferred_signals excluded_signals ranking_weights minimum_confidence deduplication_rules review_policy status parent_id'.split()
        defs=[dict.fromkeys(fields)|{'id':str(i),'version':'1.0'} for i in range(8)]
        records=[dict(zip(sql,(d[k] for k in fields)))|{'created_at':'1970-01-01T00:00:00Z',
                 'updated_at':'1970-01-01T00:00:00Z'} for d in defs]
        content(records,defs,0,1)
        records[3]['name']='tampered'
        self.reject(content,records,defs,0,1)

    def test_false_priority_history(self):
        rows=[]
        for tenant in ('1','10'):
            for domain in ('acquisition','campaigns','clients','content'):
                high=tenant=='10' and domain=='acquisition'
                rows.append(dict(tenant_id=tenant,domain_id=domain,priority_state='elevated' if high else 'normal',
                    transition_reason='Have Mike start the Manchester direct-mail route' if high else None,
                    evidence_refs=[{'id':'ao','kind':'operator_brief','label':'AO Intelligence'}] if high else [],
                    previous_state=None,reviewed_at=None,changed_at='1970-01-01T00:00:00Z',
                    updated_at='1970-01-01T00:00:00Z'))
        priorities(rows,0,1)
        rows[-1]['previous_state']='normal'
        self.reject(priorities,rows,0,1)

    def test_hidden_rewrite_and_sequence_is_called(self):
        frames=baseline()
        matrix_rows(frames)
        frames[-1]['state']['tables'][0]['physical']='rewritten'
        self.reject(matrix_rows,frames)
        frames=baseline()
        frames[-1]['state']['sequences'][0]['is_called']=True
        self.reject(matrix_rows,frames)

    def test_failed_child_cleanup_and_truncated_trace(self):
        with TemporaryDirectory() as root:
            base=Path(root)
            result=base/'original'
            result.mkdir()
            rc=base/'original.rc'
            rc.write_text('1\n')
            self.reject(verify,base,'r1','original')
            rc.write_text('0\n')
            (result/'summary').write_text(
                '# tests 11\n# pass 11\n# fail 0\n# cancelled 0\n# skipped 0\n')
            (result/'drain').write_text('cleanup failed\n')
            self.reject(verify,base,'r1','original')
            (result/'drain').write_text('Drained 5 pools 1 clients 1\n')
            (result/'witness.jsonl').write_text(json.dumps(bound()|{'kind':'begin'})+'\n')
            (result/'queries.jsonl').write_text(json.dumps(bound()|{'kind':'request'})+'\n')
            self.reject(verify,base,'r1','original')

    def test_unaccounted_effective_write(self):
        row={'kind':'sql','verb':'UPDATE','relation':'other','rows':1,
             'ddl':False,'sequenceFunction':False,'outcome':'ok'}
        self.reject(footprint,[row])


if __name__=='__main__':
    unittest.main()
