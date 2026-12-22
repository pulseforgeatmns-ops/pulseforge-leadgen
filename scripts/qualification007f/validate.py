"""Fail closed on incomplete or cross-run browser and PostgreSQL evidence."""
from collections import Counter, defaultdict
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import sys

PHASES = [
    'ensureClientArchitecture', 'ensureEmmettAutosendSchema', 'enforceMiraClientState',
    'ensureAoFieldSchema', 'ensureAoProspectRoutingSchema', 'ensureAoCrmSchema', 'complete',
]
MARKERS = ['draft routes', 'switch', 'response hold', 'failed refresh',
           'tenant restart', 'logout', 'solo']
DOMAINS = ['acquisition', 'campaigns', 'clients', 'content']
CHANGED = {'command_deck_domain_priority', 'discovery_profiles', 'session', 'users'}
BOUNDARIES = {'BEGIN','COMMIT','ROLLBACK','SAVEPOINT','RELEASE'}
WIDTHS = (1180, 1024, 900)


def need(condition, message):
    if not condition:
        raise ValueError(message)


def tag(rows, run, driver):
    need(bool(rows), 'empty evidence')
    tags = {(x['run'], x['driver'], x['database']) for x in rows}
    need(len(tags) == 1, 'cross-run, cross-driver or cross-database evidence')
    result = tags.pop()
    need(result[:2] == (run, driver) and re.fullmatch('[a-f0-9]{64}', result[2]), 'wrong invocation identity')
    return result


def same_keys(rows, key):
    keys = [key(row) for row in rows]
    need(len(keys) == len(set(keys)), 'duplicate evidence keys')
    return set(keys)


def browser(rows, driver):
    entries = [row['entry'] for row in rows if row['kind']=='driver']
    need(entries and not any(set(entry)&{'failed','restartMissing','initialMissing','primary'}
                             for entry in entries), 'failed or incomplete browser assertion')
    if driver=='original':
        passes = [row['pass'] for row in entries if 'pass' in row]
        need([p for p in passes if p in MARKERS] == MARKERS, 'original marker order/multiplicity')
        expected = MARKERS + ['compare other'] + [
            f'{case} {width}' for width in WIDTHS for case in ('compare','keyboard')]
        need(Counter(passes) == Counter(expected), 'original assertion map incomplete')
        need([x['anonymous']['status'] for x in entries if 'anonymous' in x] == [401], 'anonymous deck refusal')
        need([x['solo'][1]['status'] for x in entries if 'solo' in x] == [403], 'unauthorized switch refusal')
        need([x['disposition'][0] for x in entries if 'disposition' in x]==['delivered'], 'stale delivery')
        views = {row['name']:row['view'] for row in rows if row['kind']=='view'}
        for name in ['heldB','releasedB','failed','recovered','restart','other','back']:
            need(name in views, f'missing original view {name}')
        need(views['heldB']==views['releasedB'] and views['heldB']['detail']=='Person 1',
             'stale delivery altered the B view')
        for width in WIDTHS:
            focus=views.get(f'focus-{width}',{})
            explore=views.get(f'explore-{width}',{})
            need(focus.get('detail')=='Goal 10' and focus.get('mode')=='focus' and
                 explore.get('mode')=='explore' and explore.get('hidden') is False and
                 (explore['width'],explore['height'])==(width,{1180:820,1024:768,900:700}[width]), 'Focus/Explore geometry')
    else:
        need([x['regression'] for x in entries if 'regression' in x]==['complete'], 'supplemental completion')
        displays = [x for x in entries if x.get('name','').split('-')[0] in ('login','reload','restart')]
        expected = [f'{kind}-{width}' for width in WIDTHS for kind in ('login','reload','restart')]
        need([x['name'] for x in displays]==expected, 'display identity/order')
        for x in displays:
            need(x['calls']==x['renders']==1 and x['ready']>=1 and not(x['hidden'] or x['disabled'] or x['error'])
                 and x['ids'] and all(k.startswith('10:') for k in x['ids']), 'automatic display or tenant mismatch')
        stale=[(x['outcome'],x['cacheUnchanged'],x['tenant']) for x in entries if 'cacheUnchanged' in x]
        need(stale==[('delivered',True,'1'),('net::ERR_FAILED',True,'1')], 'stale or cross-tenant cache')
        selections=[x for x in rows if x['kind']=='stale-selection']
        need([x['outcome'] for x in selections]==['delivered','net::ERR_FAILED'] and
             all(x['before']==x['after'] and x['after']['selected'].startswith('1:prospect:') and
                 x['after']['detail']=='Person 1' and
                 all(item.startswith('1:') for item in x['after']['ids']) for x in selections),
             'stale response changed selected object, detail or canvas')
        single=[x for x in entries if x.get('name')=='single']
        need(len(single)==1 and single[0]['calls']==single[0]['renders']==1 and
             single[0]['ids'] and all(k.startswith('10:') for k in single[0]['ids']), 'single-tenant display')


def timestamp(value):
    return datetime.fromisoformat(value.replace('Z','+00:00')).timestamp()*1000


def content(rows, definitions, start, stop):
    fields = dict(id='id',version='version',name='name',description='description',
        tenant_id='tenantId',client_ids='clientIds',industry_targets='industryTargets',
        geography='geography',target_count='targetCount',required_signals='requiredSignals',
        preferred_signals='preferredSignals',excluded_signals='excludedSignals',
        ranking_weights='rankingWeights',minimum_confidence='minimumConfidence',
        deduplication_rules='deduplicationRules',review_policy='reviewPolicy',status='status',parent_id='parentId')
    expected = {(x['id'],x['version']):x for x in definitions}
    need(len(expected)==8 and same_keys(rows,lambda x:(x['id'],x['version']))==set(expected), 'SPEC-024 keys')
    for row in rows:
        approved = expected[(row['id'],row['version'])]
        need(all(row[k]==approved[v] for k,v in fields.items()), 'SPEC-024 seed mismatch')
        need(all(start-1<=timestamp(row[k])<=stop+1 for k in ('created_at','updated_at')), 'seed timestamps')


def priorities(rows, start, stop):
    need(same_keys(rows,lambda x:(x['tenant_id'],x['domain_id'])) ==
         {(tenant,domain) for tenant in ('1','10') for domain in DOMAINS}, 'SPEC-097 keys')
    for x in rows:
        elevated = x['tenant_id']=='10' and x['domain_id']=='acquisition'
        expected=('elevated','Have Mike start the Manchester direct-mail route',
                  [{'id':'ao','kind':'operator_brief','label':'AO Intelligence'}]) if elevated else ('normal',None,[])
        need((x['priority_state'],x['transition_reason'],x['evidence_refs'])==expected, 'priority inputs or band')
        need(x['previous_state'] is None and x['reviewed_at'] is None, 'false priority history')
        need(x['changed_at']==x['updated_at'] and start-1<=timestamp(x['changed_at'])<=stop+1, 'priority timestamps')


def matrix_rows(states):
    cold=states[0]['state']
    initial={row['name']:row for row in cold['tables']}
    need(len(initial)==181 and not cold['priority'] and not cold['discovery'], 'cold fixture')
    need(states[1]['state']==cold and states[2]['state']==cold, 'projection or startup rewrites')
    versions = {}
    for frame in states:
        state=frame['state']
        current={row['name']:row for row in state['tables']}
        need(len(state['tables'])==181 and set(current)==set(initial), 'table inventory changed')
        need(state['sequences']==cold['sequences'], 'sequence drift')
        for name,row in current.items():
            if name not in CHANGED:
                need(row==initial[name], f'unaccounted table or physical rewrite {name}')
        for relation,keys in [('priority',('tenant_id','domain_id')),('discovery',('id','version'))]:
            observed={tuple(row[k] for k in keys):row for row in state[relation]}
            need(len(observed)==len(state[relation]), f'duplicate {relation}')
            prior=versions.get(relation,{})
            need(all(observed.get(key)==row for key,row in prior.items()), f'{relation} hidden rewrite or deletion')
            versions[relation]=observed
        need([(u['id'],u['other']) for u in state['users']]==[(u['id'],u['other']) for u in cold['users']], 'unexpected user change')
    for i,frame in enumerate(states[3:],3):
        if frame['stage'].startswith('startup:'):
            previous=states[i-1]['state']
            # Between checkpoints there may be a pending browser action. SQL
            # attribution rejects any startup write rather than waiving it.
            for table in ('clients','command_deck_domain_priority','discovery_profiles'):
                need(next(x for x in frame['state']['tables'] if x['name']==table)==
                     next(x for x in previous['tables'] if x['name']==table), f'restart footprint {table}')
    return cold,states[-1]['state']


def load(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def verify(directory, run, driver):
    loc=directory/driver
    need((directory/f'{driver}.rc').read_text().strip()=='0', 'failed runner child')
    summary=(loc/'summary').read_text().splitlines()
    need(all(s in summary for s in ('# tests 11','# pass 11','# fail 0','# cancelled 0','# skipped 0')), 'failed child or incomplete TAP')
    need(re.fullmatch(r'Drained \d+ pools [1-9]\d* clients [1-9]\d*\n',(loc/'drain').read_text()) is not None,
         'failed teardown or missing drain proof')
    rows=load(loc/'witness.jsonl')
    events=load(loc/'queries.jsonl')
    identity=tag(rows+events,run,driver)
    need(rows[0]['kind']=='begin' and rows[-1]['kind']=='end' and
         sum(x['kind']=='begin' for x in rows)==sum(x['kind']=='end' for x in rows)==1, 'truncated or duplicate witness')
    browser(rows,driver)
    states=[row for row in rows if row['kind']=='snapshot']
    need(len(states)>10 and [x['stage'] for x in states[:3]]==['cold','projection','startup:1'] and
         [x['stage'] for x in states[-3:]]==['browser-complete','finished','final-projection'], 'snapshot boundaries')
    need(states[-2]['state']==states[-1]['state'] and states[-1]['sqlCount']==len(events), 'truncated trace or post-journey write')
    cold,final=matrix_rows(states)
    inputs=[row for row in rows if row['kind']=='priority-inputs']
    need(len(inputs)==1 and inputs[0]['objectives']==[
        {'tenant_id':t,'status':'completed','title':'Goal '+t} for t in ('1','10')],
        'fixture priority inputs changed')
    definitions=json.loads((loc/'seeds.json').read_text())['definitions']
    content(final['discovery'],definitions,rows[0]['time'],rows[-1]['time'])
    priorities(final['priority'],rows[0]['time'],rows[-1]['time'])
    need(rows[-1]['audit']=={'matched':15,'human':1,'exact':1} and len(rows[-1]['rollback'])==4 and rows[-1]['history'], 'authority receipts')
    history=load(loc/'events.jsonl')
    need(len(next(x['denied'] for x in history if 'denied' in x))==10, 'protected denials')
    for x in final['tables']:
        if x['name'] in ('acquisition_outbound_items','acquisition_outbound_events'):
            need(x['n']==0,'outbound created')
    matrix=check_sql(events,rows,driver,cold,final)
    windows=[]
    for prior, current in zip(states, states[1:]):
        before={x['name']:x for x in prior['state']['tables']}
        after={x['name']:x for x in current['state']['tables']}
        windows.append({'stage':current['stage'],'process':current['appPid'],
            'tables':[{'name':name,'rows':[old['n'],after[name]['n']],
                       'fieldsChanged':old['digest']!=after[name]['digest'],
                       'physicalChanged':old['physical']!=after[name]['physical']}
                      for name,old in before.items() if old!=after[name]]})
    (loc/"write-matrix.json").write_text(json.dumps(
        {'requestSessionWrites':matrix,'checkpoints':windows},indent=2)+"\n")
    print(driver,identity[2],len(states),'snapshots',len(events),'events')
    return identity[2]


def session_digest(verb):
    sql = {
        'INSERT': 'INSERT INTO "session" (sess, expire, sid) SELECT $1, to_timestamp($2), $3 ON CONFLICT (sid) DO UPDATE SET sess=$1, expire=to_timestamp($2) RETURNING sid',
        'UPDATE': 'UPDATE "session" SET expire = to_timestamp($1) WHERE sid = $2 RETURNING sid',
        'DELETE': 'DELETE FROM "session" WHERE sid = $1',
    }[verb]
    return hashlib.sha256(sql.encode()).hexdigest()


def writes_for(events):
    return [x for x in events if x['kind']=='sql' and x['verb'] not in BOUNDARIES and x['verb']!='SELECT']


def footprint(statements):
    need(all(not s['ddl'] and not s['sequenceFunction'] and s['outcome']=='ok' for s in statements),
         'DDL, unexpected SQL error or sequence call')
    for sql in writes_for(statements):
        need(isinstance(sql['rows'],int) and sql['rows'] in (0,1), 'unaccounted affected rows')
        zero_updates={'acquisition_knowledge_objects','ao_max_sessions','clients','daily_anchors','prospects'}
        need(sql['relation'] in CHANGED or
             (sql['verb']=='UPDATE' and sql['relation'] in zero_updates and sql['rows']==0),
             f'unexpected write {sql["relation"]}')
        need(re.fullmatch('[a-f0-9]{64}',sql['statement']) and sql.get('backend'), 'unbound SQL or missing backend')


def check_sql(events,rows,driver,cold,final):
    index=lambda x:(x['pid'],x['request']['id'])
    attempts=[x for x in events if x['kind']=='request']
    replies=[x for x in events if x['kind']=='response']
    requests=same_keys(attempts,index)
    same_keys(replies,index)
    need({index(x) for x in replies}==requests,'unpaired request or response')
    for interrupted in [x for x in replies if x.get('completed') is False]:
        path=interrupted['request']['path']
        need(path in ('/api/v1/command-deck','/api/me') and
             any(x['kind']=='browser-failure' and x['path']==path and x['error']=='net::ERR_FAILED'
                 and abs(x['time']-interrupted['time'])<=2000 for x in rows),
             'unmatched interrupted response')
    responses={index(x):x for x in replies}
    phases=defaultdict(list)
    for e in events:
        if e['kind']=='phase':
            phases[e['pid']].append(e)
    expected_startups=2 if driver=='original' else 4
    need(len(phases)==expected_startups==rows[-1]['startups'],'startup process count')
    observed={x['appPid'] for x in rows if x['kind']=='snapshot' and x['stage'].startswith('startup:')}
    need(observed==set(phases),'snapshot process identity')
    for pid,entries in phases.items():
        need([(x['phase'],x['outcome']) for x in entries]==[(name,'succeeded') for name in PHASES],
             'startup phase sequence')
        health=[x for x in replies if x['pid']==pid and x['request']['path']=='/healthz']
        need(len(health)==1 and health[0]['status']==200,'actual health response')
        need(sum(x.get('request',{}).get('path')=='/healthz' for x in events
                 if x['kind']=='sql' and x['pid']==pid and x.get('request') and x['verb']=='SELECT')==1,
             'fresh health SELECT')
    need(not any(e['kind']=='fallback' for e in events),'mission fallback')
    statements=[x for x in events if x['kind']=='sql']
    same_keys(statements,lambda x:(x['pid'],x['query']))
    footprint(statements)
    writes=writes_for(statements)
    effective=[x for x in writes if x['rows']]
    need(sum(x['relation']=='clients' and x['verb']=='UPDATE' and not x['rows'] for x in writes)==expected_startups,
         'Mira compliant startup row count')
    for x in effective:
        need(x['request'] is not None and index(x) in responses,'write lacks an exact request')
        response=responses[index(x)]
        need(response['request']==x['request'], 'request link altered')
        if response.get('completed') is False:
            need(x['relation']=='session' and x['request']['path'] in ('/api/v1/command-deck','/api/me'),
                 'unexpected write on intentionally interrupted HTTP request')
    init=[x for x in effective if x['relation']=='discovery_profiles']
    need(len(init)==8 and {s['seed'] for s in init}=={d['id'] for d in final['discovery']} and
         all(x['verb']=='INSERT' and x['request']['path']=='/api/v1/command-deck' for x in init),
         'seed SQL rows or source')
    connections={(x['pid'],x['connection']) for x in init}
    need(len(connections)==1,'seed transaction split')
    pid,conn=next(iter(connections))
    flow=[x for x in statements if (x['pid'],x['connection'])==(pid,conn) and x.get('request')==init[0]['request']]
    start,stop=flow.index(init[0]),flow.index(init[-1])
    need(any(x['verb']=='BEGIN' for x in flow[:start]) and any(x['verb']=='COMMIT' for x in flow[stop+1:]) and
         not any(x['verb']=='ROLLBACK' for x in flow[start:stop+1]),'seed transaction incomplete')
    priority=[x for x in effective if x['relation']=='command_deck_domain_priority']
    need(len(priority)==8 and {(x['tenant'],x['domain']) for x in priority}==
         {(t,d) for t in ('1','10') for d in DOMAINS},'priority unexpected write')
    for s in priority:
        p=next(x for x in final['priority'] if (x['tenant_id'],x['domain_id'])==(s['tenant'],s['domain']))
        need(s['started']-1<=timestamp(p['changed_at'])<=s['time']+1,
             'priority timestamp outside attributed statement')
    for d in final['discovery']:
        s=next(x for x in init if x['seed']==d['id'])
        begin=next(x for x in flow[:start] if x['verb']=='BEGIN')
        commit=next(x for x in flow[stop+1:] if x['verb']=='COMMIT')
        need(begin['started']-1<=timestamp(d['created_at'])<=commit['time']+1,
             'seed timestamp outside attributed transaction')
    need(all(x['verb']=='INSERT' and x['request']['path']=='/api/v1/command-deck' and
         str(responses[index(x)]['tenant'])==x['tenant'] for x in priority),'priority cross-tenant request')
    logins=[x for x in effective if x['relation']=='users']
    expected={73:1,870:1} if driver=='original' else {73:4,870:1}
    need(Counter(x['loginUser'] for x in logins)==expected,'login request count')
    user_digest=hashlib.sha256(b'UPDATE users SET last_login_at = NOW() WHERE id = $1').hexdigest()
    for x in logins:
        response=responses[index(x)]
        need(x['statement']==user_digest and x['verb']=='UPDATE' and x['request']['method']=='POST' and
             x['request']['path']=='/login' and response['actor']==x['loginUser'] and response['status']==302,
             'login timestamp lacks an exact request/user')
    for user in final['users']:
        committed=[x for x in logins if x['loginUser']==user['id']]
        old=next(x for x in cold['users'] if x['id']==user['id'])
        if committed:
            latest=committed[-1]
            need(latest['started']-1<=timestamp(user['last_login_at'])<=latest['time']+1,
                 'login timestamp does not match its PostgreSQL write')
        else:
            need(user==old,'unexpected physical user rewrite')
    session = {x['sid']:{k:v for k,v in x.items() if k not in ('version','tuple')} for x in cold['session']}
    matrix=[]
    expiry_writes=defaultdict(list)
    for x in [x for x in effective if x['relation']=='session']:
        response=responses[index(x)]
        path=x['request']['path']
        verb=x['verb']
        sid=x.get('sid')
        old=session.get(sid)
        need(verb in {'INSERT','UPDATE','DELETE'} and x['statement']==session_digest(verb) and
             bool(re.fullmatch('[a-f0-9]{64}',sid or '')), 'unknown session SQL or key')
        if verb=='DELETE':
            need(path=='/logout' and old and response['status']==302,'unexpected session destruction')
            session.pop(sid)
            expiry_writes.pop(sid,None)
            reason='logout'
        elif verb=='INSERT':
            need(sid==response['sid'] and x['actor']==response['actor'] and
                 str(x['tenant'])==str(response['tenant']), 'session identity mismatch')
            if path=='/login':
                need(not old and response['status']==302,'login session creation')
                reason='login'
            else:
                need(old and response['status']==200 and old['actor']==x['actor'],'session write changed actor')
                delta={k for k in {*old['fields'],*x['sessionFields']} if old['fields'].get(k)!=x['sessionFields'].get(k)}
                windows={'/api/v1/command-deck':{'commandDeckLastVisit','cookie'},
                         '/api/clients/active':{'active_client_id','cookie'}}
                need(path in windows and delta<=windows[path], 'unexpected session field change')
                if path=='/api/v1/command-deck':
                    need(old['tenant']==x['tenant'],'deck GET altered tenant')
                    reason='visit'
                else:
                    need(x['request']['method']=='POST','tenant mutation without POST')
                    reason='tenant switch'
                if not delta and old['expires']==x['expires']:
                    need(False,'unexplained same-value '+reason+' rewrite')
            expiry_writes[sid]=[x]
            session[sid]={'sid':sid,'actor':x['actor'],'tenant':x['tenant'],'expires':x['expires'],
                          'fields':x['sessionFields']}
        else:
            need(old and response['sid']==sid and response['actor']==old['actor'], 'unbound session expiry touch')
            allowed = re.fullmatch(r'/(?:shared|command-deck)/[a-zA-Z0-9_-]+\.(?:js|css)',path) or path in (
                '/favicon.ico','/command-deck','/api/me','/api/clients','/api/v1/max/spreadsheet/scope')
            refused = {'/api/v1/living-workspace/drafts':404, '/api/v1/living-workspace/review':404,
                       '/api/clients/active':403}
            get_touch=allowed and x['request']['method']=='GET' and response['status'] in (200,304,404)
            refusal_touch=path in refused and x['request']['method']=='POST' and response['status']==refused[path]
            solo_scope=path=='/api/v1/max/spreadsheet/scope' and x['request']['method']=='GET' and response['status']==403 and old['actor']==870
            need(get_touch or refusal_touch or solo_scope, f'unaccounted session touch {path}')
            reason='session middleware expiry-only touch'
            if old['expires']==x['expires']:
                reason+=' (same stored second)'
            expiry_writes[sid].append(x)
            session[sid]['expires']=x['expires']
        if response.get('completed') is False:
            reason+=' before browser transport fault'
        actor=(old or session.get(sid) or {}).get('actor')
        matrix.append({'pid':x['pid'],'backend':x['backend'],'request':x['request']['id'],
          'path':path,'actor':actor,'tenant':(session.get(sid) or old or {}).get('tenant'),
          'sidDigest':sid,'statementDigest':x['statement'],'reason':reason})
    observed={x['sid']:{k:v for k,v in x.items() if k not in ('version','tuple')} for x in final['session']}
    for sid,wanted in observed.items():
        if sid in session and wanted['expires']!=session[sid]['expires']:
            # Responses from parallel static assets can complete out of
            # commit order. Admit only a witnessed expiry whose SQL interval
            # overlaps the final write window for this exact session.
            writes=expiry_writes[sid]
            latest_start=max(x['started'] for x in writes)
            candidates=[x for x in writes if x['time']>=latest_start and x['expires']==wanted['expires']]
            need(candidates,'final session expiry lacks an overlapping SQL outcome')
            session[sid]['expires']=wanted['expires']
            matrix.append({'sidDigest':sid,'reason':'overlapping expiry touches observed out of commit order',
                           'requests':[(x['pid'],x['request']['id']) for x in candidates]})
    need(session==observed,'final session state differs from attributed writes')
    return matrix


def main():
    directory=Path(sys.argv[1])
    run=sys.argv[2]
    ids=[verify(directory,run,driver) for driver in ('original','supplemental')]
    need(len(set(ids))==2,'drivers shared a database')


if __name__=='__main__':
    main()
