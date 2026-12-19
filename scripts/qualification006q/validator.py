"""Strict reader for the pinned Node 22 observer protocol. No test execution."""
import json
import re
import sys
from pathlib import Path

P = 'a6015b7bd7ee5ea1021d5a0e185ced867e356025'
TREE = '25db9c8a70c07b8fbfdefc71a6916455231303c4'
# Pinned fixture digests, in recipient order. Never learn identity from a winner.
KEYS = ('3576fba5575cf171', 'cd9291b3e997c295')
A, B, U = '0b7a3658aa4a126c', '5953d339e1339a89', '8c56a2957c784128'
INDEX = 'max_external_action_claims_one_outbound_per_subject'
BUSY = 'external_action_in_progress'
OTHER = 'outreach_intent_already_dispatched'
UNKNOWN = 'external_action_outcome_unknown'
ACK = 'provider_acknowledged'
MARK = 'dispatch_attempted'
LOOK = 'findBlockingForSubject'
DISPATCH = 'markDispatchAttempted'
RESULT = 'recordProviderResult'
NAMES = ('five independent sessions at both claim barriers and exact reopen replay',
         'revision crossing lookup, claim, dispatch and acknowledgement',
         'uncertain attempt stays fenced after reconnect')


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def unique(pairs):
    d = {}
    for k,v in pairs:
        check(k not in d, 'duplicate JSON field')
        d[k] = v
    return d


def same(a,b):
    # bool and integer must not alias
    return json.dumps(a,sort_keys=True,allow_nan=False)==json.dumps(b,sort_keys=True,allow_nan=False)


class Lines:
    def __init__(self,text):
        check(text.endswith('\n'), 'incomplete output')
        self.lines=text.splitlines()
        self.i=0
        self.seq=0

    def peek(self):
        check(self.i<len(self.lines),'unexpected EOF')
        return self.lines[self.i]

    def take(self):
        line=self.peek()
        self.i+=1
        return line

    def expect(self,*lines):
        for line in lines:
            check(self.take()==line,f'line {self.i}, expected {line}')

    def match(self,pattern):
        m=re.fullmatch(pattern,self.take())
        check(m,f'unexpected line {self.i}')
        return m

    def events(self):
        rows=[]
        while self.peek().startswith('['):
            row=json.loads(self.take(),object_pairs_hook=unique)
            self.seq+=1
            check(type(row) is list and len(row)>=3 and type(row[0]) is int and
                  row[0]==self.seq,'event sequence')
            rows.append(row)
        return rows

    def tap(self,num,kind,count,build):
        name=NAMES[num-1]
        self.expect('# Subtest: '+name,('not ok ' if kind else 'ok ')+str(num)+' - '+name,'  ---')
        self.match(r'  duration_ms: [0-9]+(?:\.[0-9]+)?')
        self.expect("  type: 'test'")
        if kind:
            path=self.match(r"  location: '(/[^']*/"+build+r"/test/maxReliabilityOutboundAdapterPostgres\.test\.js):109:3'")[1]
            self.expect("  failureType: 'testCodeFailure'")
            raw=kind=='counter'
            if raw:
                self.expect('  error: |-','    Expected values to be strictly equal:',
                            '    ',f'    {count} !== 0','    ')
            else:
                self.expect(f"  error: '{OTHER}'")
            pos='164:12' if raw else '163:14'
            self.expect("  code: 'ERR_ASSERTION'","  name: 'AssertionError'",
                        '  expected: 0' if raw else '  expected: true',
                        f'  actual: {count}' if raw else '  actual: false',
                        "  operator: 'strictEqual'" if raw else "  operator: '=='",
                        '  stack: |-',f'    TestContext.<anonymous> ({path}:{pos})',
                        '    process.processTicksAndRejections (node:internal/process/task_queues:103:5)',
                        '    async Test.run (node:internal/test_runner/test:1054:7)',
                        '    async startSubtestAfterBootstrap (node:internal/test_runner/harness:296:3)')
        self.expect('  ...')


def snapshots(keys,final=False):
    claims=[]
    audit=[]
    def append(key,event,old,new):
        audit.append(dict(id=str(len(audit)+1),subject_key_hash=key,event=event,from_state=old,to_state=new))
    for key in keys:
        state='outcome_unknown' if key==U else ACK
        claims.append([key,state,1])
        append(key,'claimed',None,'claimed')
        append(key,MARK,'claimed',MARK)
        append(key,state if key==U else 'provider_'+ACK,MARK,state)
        if final and key==KEYS[1]:
            append(KEYS[0],'claim_rejected_fingerprint_mismatch',ACK,ACK)
        if key==U:
            append(key,'claim_rejected_outcome_unknown',state,state)
    return claims,audit


def validate_snapshot(rows,final=False):
    claims,audit=snapshots((*KEYS,A,U) if final else KEYS,final)
    check(rows[0][1]=='claims' and len(rows[0])==3 and same(sorted(rows[0][2]),sorted(claims)),'durable claims')
    check(same(rows[1][1:],['audit',audit]),'audit chain')


def call(session,method,key,value,code=None):
    return [[session,method,key,'enter'],[session,method,key,value,code]]


def check_five(rows,build):
    # An open call and the per-session cursor are both required. The SQL
    # event itself carries a session but no key, so never scan ahead for one.
    cursor={i:0 for i in range(5)}
    opened={}
    winners={}
    errors={}
    results={}
    transitions={}
    stubs=[]
    links=[]
    looked={k:set() for k in KEYS}
    starts={k:set() for k in KEYS}
    completed={k:set() for k in KEYS}
    for row in rows:
        seq,s,*args=row
        if s=='stub':
            j=len(stubs)
            check(j<2 and args==[f'synthetic-{j+1}'] and transitions.get(KEYS[j])==MARK,'stub order')
            transitions[KEYS[j]]='stub'
            stubs.append(seq)
            continue
        check(type(s) is int and s in cursor and cursor[s]<2,'invalid session')
        key=KEYS[cursor[s]]
        if args==['23505',INDEX]:
            check(s in opened and opened[s][:2]==('claim',key) and s not in errors,'ambiguous SQL exception')
            errors[s]=row
            continue
        check(len(args) in (3,4) and args[1]==key,'session key')
        method,_,value=args[:3]
        if value=='enter':
            check(len(args)==3 and s not in opened,'overlapping calls')
            if method==LOOK:
                check(s not in looked[key],'duplicate lookup')
            elif method=='claim':
                check(len(looked[key])==5 and s not in starts[key],'claim barrier')
                starts[key].add(s)
            elif method in (DISPATCH,RESULT):
                check(winners.get(key)==s and transitions[key]==('claimed' if method==DISPATCH else 'stub'),'dispatch owner')
            else:
                raise ValueError('unknown method')
            opened[s]=(method,key,seq)
            continue
        check(len(args)==4 and s in opened and opened[s][:2]==(method,key),'unmatched return')
        _,_,begin=opened.pop(s)
        code=args[3]
        if method==LOOK:
            check(value=='empty' and code is None,'nonempty initial lookup')
            looked[key].add(s)
        elif method=='claim':
            check(len(starts[key])==5 and s not in completed[key],'claim return')
            completed[key].add(s)
            if s in errors:
                check(value=='blocked' and code==(OTHER if build=='N' else BUSY),'wrong collision classification')
                links.append((begin,errors.pop(s),row))
            if value=='claimed':
                check(key not in winners and code is None,'extra ownership')
                winners[key]=s
                transitions[key]='claimed'
            else:
                expected=OTHER if build=='N' and links and links[-1][2]==row else BUSY
                check(value=='blocked' and code==expected,'unexpected blocked result')
                results[s,key]=code
                cursor[s]+=1
        elif method==DISPATCH:
            check(len(completed[key])==5 and value==MARK and code is None,'dispatch barrier')
            transitions[key]=MARK
        else:
            check(value==ACK and code is None,'missing acknowledgement')
            transitions[key]=ACK
            results[s,key]=None
            cursor[s]+=1
    check(not opened and not errors and list(cursor.values())==[2]*5 and len(stubs)==2,'unfinished sessions')
    check(all(transitions.get(k)==ACK for k in KEYS),'missing winner')
    return results,winners,links


def validate(text,build,observer):
    check(build in ('N','P') and observer in (0,1),'abnormal observer exit')
    stream=Lines(text)
    stream.match(r'◇ injected env \(0\) from \.env // tip: .+')
    stream.match(r'disposable-postgres server_version=18\.7(?: \([^)]+\))? major=18 expected=unset suite=max-p0-003-adapter-')
    stream.expect('TAP version 13')
    first=stream.events()
    check(len(first)>10,'missing scenarios')
    results,winners,links=check_five(first[:-10],build)
    records=[]
    for s in range(5):
        for j,k in enumerate(KEYS,1):
            code=results[s,k]
            records.append([f'p-{j}','blocked' if code else 'sent',None if code else f'synthetic-{j}',code,False])
    check(same(first[-10][1:],['records',records]),'recipient results')
    validate_snapshot(first[-9:-7])
    replay=[[f'p-{i}','sent',f'synthetic-{i}',None,True] for i in (1,2)]
    refusals=['revision',[[f'p-{i}','blocked',None,OTHER,False] for i in (1,2)]]
    expected=[['restart',replay],*call('lookup',LOOK,'ab32addd02c673f4',ACK),
              *call('lookup',LOOK,'03310dddd4bcb1e4',ACK),refusals,refusals]
    check(same([r[1:] for r in first[-7:]],expected),'replay or revision')
    kind=('counter' if build=='P' else 'misclassified') if links else ''
    check(observer==int(bool(kind)),'observer status mismatch')
    stream.tap(1,kind,len(links),build)
    cross=stream.events()
    expected=[*call('B',LOOK,B,'empty'),['B','claim',B,'enter'],
              *call('A',LOOK,A,'empty'),*call('A','claim',A,'claimed'),*call('A',DISPATCH,A,MARK),
              ['B','23505',INDEX],['B','claim',B,'blocked',OTHER],*call('A',RESULT,A,ACK),
              ['cross',[['p-1','sent','barrier-1',None,False],['p-1','blocked',None,OTHER,False]]]]
    check(same([r[1:] for r in cross],expected),'B control')
    stream.tap(2,'',0,build)
    last=stream.events()
    expected=[*call('unknown',LOOK,U,'empty'),*call('unknown','claim',U,'claimed'),
              *call('unknown',DISPATCH,U,MARK),*call('unknown','markOutcomeUnknown',U,'outcome_unknown'),
              *call('retry',LOOK,U,'empty'),*call('retry','claim',U,'blocked',UNKNOWN),
              ['unknown',[['p-1','blocked',None,UNKNOWN,False]]]]
    check(same([r[1:] for r in last[:-2]],expected),'uncertain replay')
    validate_snapshot(last[-2:],True)
    stream.tap(3,'',0,build)
    stream.expect('1..3','# tests 3','# suites 0',f'# pass {3-observer}',f'# fail {observer}',
                  '# cancelled 0','# skipped 0','# todo 0')
    stream.match(r'# duration_ms [0-9]+(?:\.[0-9]+)?')
    check(stream.i==len(stream.lines),'trailing evidence')
    return dict(kind=kind or 'clean',winners=winners,links=sorted(links,key=lambda t:t[1][0]),
                control=(cross[2][0],cross[9],cross[10]),claims=first[-9][2],
                sent={p:ref for p,state,ref,_,_ in records if state=='sent'})


def review(log,exit_code):
    stream=Lines(Path(log).read_text())
    directory=Path(stream.match('006P '+P+' '+TREE+r' (/[^\n]+)')[1])
    report=[]
    for trial in range(1,11):
        for build in ('N','P'):
            # Derive the expected raw status from the exact scenario, then
            # require the captured shell status independently below.
            text=(directory/f'{build}.{trial}').read_text()
            raw=int(('not ok 1 - '+NAMES[0]) in text.splitlines())
            result=validate(text,build,raw)
            trace=int(result['kind']=='misclassified')
            stream.expect(f"durable {result['claims']} receipts {result['sent']}")
            for begin,sql,decision in result['links']+[result['control']]:
                stream.expect(f'collision {sql} decision {decision}')
                if trace:
                    stream.expect('Traceback (most recent call last):')
                    stream.match(r'  File "/[^"]+/P/scripts/qualification006p/trace\.py", line 36, in <module>')
                    stream.expect("    assert decision[5]=='external_action_in_progress',decision",
                                  '           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^',
                                  f'AssertionError: {decision}')
                    break
            stream.expect(f'trial {trial} {build} observer={raw} trace={trace}')
            report.append(dict(trial=trial,build=build,observer=raw,trace=trace,**result))
    check(stream.i==len(stream.lines),'trailing paired failure')
    check(exit_code==int(any(r['observer'] or r['trace'] for r in report)),'paired exit')
    return report


if __name__=='__main__':
    for entry in review(sys.argv[1],int(sys.argv[2])):
        print(json.dumps(entry))
