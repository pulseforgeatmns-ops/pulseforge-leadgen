"""Check observer output independently. Preserve every raw exit code upstream."""
import json
from pathlib import Path
import sys

text = Path(sys.argv[1]).read_text()
rows = [json.loads(line) for line in text.splitlines() if line.startswith('[') and line[1].isdigit()]
def first(name):
    return next(r[2] for r in rows if r[1] == name)

records = first('records')
claims = first('claims')
audit = first('audit')
sent = {p: ref for p, state, ref, _, dedup in records if state == 'sent' and not dedup}
calls = [r[2] for r in rows if r[1] == 'stub']
assert len(records) == 10 and len(sent) == len(set(calls)) == len(calls) == 2
assert sorted(sent.values()) == sorted(calls)
assert sum(state == 'sent' and not dup for _,state,_,_,dup in records) == 2
assert sorted(first('restart')) == sorted([p,'sent',ref,None,True] for p,ref in sent.items())
assert len(claims) == len({c[0] for c in claims}) == 2
for key,state,attempt in claims:
    assert (state,attempt) == ('provider_acknowledged',1)
    transitions = [a['to_state'] for a in audit if a['subject_key_hash']==key and a['from_state'] != a['to_state']]
    assert transitions == ['claimed','dispatch_attempted','provider_acknowledged']
print('durable', claims, 'receipts', sent)
for i,row in enumerate(rows):
    if row[2] != '23505':
        continue
    assert row[3] == 'max_external_action_claims_one_outbound_per_subject'
    decision = next(r for r in rows[i+1:] if r[1]==row[1] and r[2]=='claim')
    print('collision',row,'decision',decision)
    if row[1]=='B':
        assert decision[5]=='outreach_intent_already_dispatched'
    else:
        assert decision[3] in {c[0] for c in claims}
        assert decision[5]=='external_action_in_progress',decision
assert all(code in ('external_action_in_progress','external_action_outcome_unknown')
           for _,state,_,code,_ in records if state=='blocked')
assert '# pass 3' in text or ('# pass 2' in text and 'expected: 0' in text and 'not ok 1 - five independent' in text and 'ok 2 - revision' in text and 'ok 3 - uncertain' in text)
