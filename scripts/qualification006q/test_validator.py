"""Generated synthetic protocol messages only. No archived cases in Git."""
import json
import unittest
from validator import validate, call, snapshots, KEYS, A, B, U, INDEX, LOOK, DISPATCH, RESULT
from validator import BUSY, OTHER, UNKNOWN, MARK, ACK, NAMES


def sample(mode='counter'):
    bad=mode=='misclassified'
    build='N' if bad else 'P'
    k1,k2=KEYS
    rows=[['◇ injected env (0) from .env // tip: fixture',
           'disposable-postgres server_version=18.7 major=18 expected=unset suite=max-p0-003-adapter-',
           'TAP version 13']]
    sessions=[]
    for j,key in enumerate(KEYS,1):
        for s in range(5):
            sessions.extend(call(s,LOOK,key,'empty'))
        sessions.extend([s,'claim',key,'enter'] for s in range(5))
        if mode and j==1:
            sessions.append([1,'23505',INDEX])
        for s in range(5):
            sessions.append([s,'claim',key,'blocked' if s else 'claimed',
                             OTHER if s==1 and j==1 and bad else BUSY if s else None])
        sessions.extend(call(0,DISPATCH,key,MARK))
        sessions.append(['stub',f'synthetic-{j}'])
        sessions.extend(call(0,RESULT,key,ACK))
    records=[[f'p-{i}','blocked' if s else 'sent',None if s else f'synthetic-{i}',
              OTHER if bad and s==1 and i==1 else BUSY if s else None,False]
             for s in range(5) for i in (1,2)]
    claims,audit=snapshots(KEYS)
    sessions.extend([['records',records],['claims',claims],['audit',audit],
                     ['restart',[[f'p-{i}','sent',f'synthetic-{i}',None,True] for i in (1,2)]]])
    for k in ('ab32addd02c673f4','03310dddd4bcb1e4'):
        sessions.extend(call('lookup',LOOK,k,ACK))
    for _ in range(2):
        sessions.append(['revision',[[f'p-{i}','blocked',None,OTHER,False] for i in (1,2)]])
    cross=[*call('B',LOOK,B,'empty'),['B','claim',B,'enter'],*call('A',LOOK,A,'empty'),
           *call('A','claim',A,'claimed'),*call('A',DISPATCH,A,MARK),['B','23505',INDEX],
           ['B','claim',B,'blocked',OTHER],*call('A',RESULT,A,ACK),
           ['cross',[['p-1','sent','barrier-1',None,False],['p-1','blocked',None,OTHER,False]]]]
    claims,audit=snapshots((*KEYS,A,U),True)
    uncertain=[*call('unknown',LOOK,U,'empty'),*call('unknown','claim',U,'claimed'),
               *call('unknown',DISPATCH,U,MARK),*call('unknown','markOutcomeUnknown',U,'outcome_unknown'),
               *call('retry',LOOK,U,'empty'),*call('retry','claim',U,'blocked',UNKNOWN),
               ['unknown',[['p-1','blocked',None,UNKNOWN,False]]],['claims',claims],['audit',audit]]
    lines=rows[0]
    seq=0
    for i,events in enumerate([sessions,cross,uncertain],1):
        for event in events:
            seq+=1
            lines.append(json.dumps([seq,*event]))
        name=NAMES[i-1]
        fail=bool(mode and i==1)
        lines.extend(['# Subtest: '+name,('not ok ' if fail else 'ok ')+str(i)+' - '+name,
                      '  ---','  duration_ms: 1.234',"  type: 'test'"])
        if fail:
            path=f'/synthetic/{build}/test/maxReliabilityOutboundAdapterPostgres.test.js'
            lines.extend([f"  location: '{path}:109:3'","  failureType: 'testCodeFailure'"])
            if bad:
                lines.append(f"  error: '{OTHER}'")
            else:
                lines.extend(['  error: |-','    Expected values to be strictly equal:','    ','    1 !== 0','    '])
            pos='163:14' if bad else '164:12'
            lines.extend(["  code: 'ERR_ASSERTION'","  name: 'AssertionError'",
                          '  expected: true' if bad else '  expected: 0',
                          '  actual: false' if bad else '  actual: 1',
                          "  operator: '=='" if bad else "  operator: 'strictEqual'",
                          '  stack: |-',f'    TestContext.<anonymous> ({path}:{pos})',
                          '    process.processTicksAndRejections (node:internal/process/task_queues:103:5)',
                          '    async Test.run (node:internal/test_runner/test:1054:7)',
                          '    async startSubtestAfterBootstrap (node:internal/test_runner/harness:296:3)'])
        lines.append('  ...')
    lines.extend(['1..3','# tests 3','# suites 0',f'# pass {2 if mode else 3}',
                  f'# fail {1 if mode else 0}','# cancelled 0','# skipped 0','# todo 0','# duration_ms 20'])
    return '\n'.join(lines)+'\n'


class Protocol(unittest.TestCase):
    def test_positive(self):
        for mode,build in [('', 'P'),('counter','P'),('misclassified','N')]:
            result=validate(sample(mode),build,int(bool(mode)))
            self.assertEqual(result['kind'],mode or 'clean')
            self.assertEqual(len(result['links']),int(bool(mode)))
            self.assertEqual(result['control'][2][5],OTHER)
        with self.assertRaises(ValueError):
            validate(sample('misclassified'),'P',1)

    def test_tap(self):
        text=sample()
        for before,after in [('actual: 1','actual: 4'),('expected: 0','expected: 1'),
                             (':164:12',':163:14'),('ok 2 -','not ok 2 -'),
                             ('# pass 2','# pass 3'),('# cancelled 0','# cancelled 1'),
                             ('# skipped 0','# skipped 1'),('1..3','1..2'),
                             ('# tests 3','# tests 3\n# tests 3')]:
            with self.subTest(before=before),self.assertRaises(ValueError):
                validate(text.replace(before,after),'P',1)
        for invalid,status in [(text,137),(text,-9),(text,0),(text[:-10],1),
                               (text+'not ok 4 - cleanup\n',1),(text+'# Error: after teardown\n',1)]:
            with self.subTest(status=status),self.assertRaises(ValueError):
                validate(invalid,'P',status)

    def test_events(self):
        def set_at(seq,field,value):
            return lambda data:data[seq].__setitem__(field,value)
        variants={
            'wrong return key':set_at(18,3,KEYS[1]),'wrong session':set_at(18,1,3),
            'orphan SQL':set_at(16,1,6),'unrelated index':set_at(16,3,'other'),
            'unrelated error':set_at(16,2,'42501'),'duplicate sequence':set_at(5,0,4),
            'wrong classification':set_at(18,5,OTHER),'additional owner':set_at(18,4,'claimed'),
            'reused decision':lambda d:d[19].__setitem__(slice(1,None),d[18][1:]),
            'reused error':lambda d:d[17].__setitem__(slice(1,None),d[16][1:]),
            'wrong scenario':set_at(71,1,1),'wrong B decision':set_at(72,5,BUSY),
            'missing transition':lambda d:d[54][2].pop(1),
            'reclaim':lambda d:d[53][2][0].__setitem__(2,2),
            'swapped receipt':lambda d:d[55][2].reverse(),
            'swapped digest':lambda d:d[54][2][0].update(subject_key_hash=KEYS[1]),
            'wrong receipt id':lambda d:d[55][2][0].__setitem__(2,'synthetic-2'),
            'missing recipient':lambda d:d[52][2].pop(),
            'missing fingerprint audit':lambda d:d[90][2].pop(6),
            'unknown retried':set_at(87,4,'claimed'),
            'missing refusal':set_at(60,2,[]),
        }
        for label,mutation in variants.items():
            lines=sample().splitlines()
            data={r[0]:r for r in map(json.loads,(l for l in lines if l.startswith('[')))}
            mutation(data)
            changed=[json.dumps(data[json.loads(l)[0]]) if l.startswith('[') else l for l in lines]
            with self.subTest(label=label),self.assertRaises(ValueError):
                validate('\n'.join(changed)+'\n','P',1)

    def test_paired_exit(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path
        from validator import review, P, TREE
        with TemporaryDirectory() as temp:
            directory=Path(temp)
            log=directory/'runner'
            lines=[f'006P {P} {TREE} {directory}']
            for i in range(1,11):
                for build in ('N','P'):
                    text=sample('')
                    (directory/f'{build}.{i}').write_text(text)
                    r=validate(text,build,0)
                    _,sql,decision=r['control']
                    lines.extend([f"durable {r['claims']} receipts {r['sent']}",
                                  f'collision {sql} decision {decision}',
                                  f'trial {i} {build} observer=0 trace=0'])
            original='\n'.join(lines)+'\n'
            log.write_text(original)
            self.assertEqual(len(review(log,0)),20)
            for status in (1,137,-9):
                with self.assertRaises(ValueError):
                    review(log,status)
            for changed in (original.replace('trial 2','trial 1'), original+'error\n',
                            original.replace('trace=0','trace=1',1),
                            original.replace('observer=0','observer=1',1)):
                log.write_text(changed)
                with self.assertRaises(ValueError):
                    review(log,0)

    def test_extra_stub(self):
        lines=sample().splitlines()
        pos=next(i for i,l in enumerate(lines) if '"stub"' in l)
        lines.insert(pos,lines[pos])
        seq=0
        for i,line in enumerate(lines):
            if line.startswith('['):
                seq+=1
                lines[i]=json.dumps([seq,*json.loads(line)[1:]])
        with self.assertRaises(ValueError):
            validate('\n'.join(lines)+'\n','P',1)


if __name__=='__main__':
    unittest.main()
