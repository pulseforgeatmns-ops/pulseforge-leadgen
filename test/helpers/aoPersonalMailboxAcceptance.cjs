'use strict';

// Called only by the existing disposable AO worker, after its generic sender tests.
const fs=require('node:fs');
const path=require('node:path');
const assert=require('node:assert/strict');
const {randomBytes}=require('node:crypto');

module.exports=async function check(db,prospectId){
  assert.equal(new URL(process.env.DATABASE_URL).hostname,'127.0.0.1');
  const google=require('../../services/aoPersonalGoogle');
  const {delivery}=require('../../services/aoWorkspaceEmail');
  const {replies}=require('../../services/aoPersonalMailbox');
  const {PostgresTenantMailboxStore}=require('../../services/tenantMailbox');
  await db.query(fs.readFileSync(path.join(__dirname,'../../scripts/aoPersonalMailbox.sql'),'utf8'));
  await db.query(`
    ALTER TABLE acquisition_outbound_programs ADD COLUMN policy jsonb;
    CREATE TABLE acquisition_outbound_items(tenant_id text,prospect_id text,company_id text,email text);
    CREATE TABLE acquisition_outbound_lifecycle(LIKE acquisition_outbound_items);
    CREATE TABLE acquisition_mission_outbound_executions(tenant_id text,prospect_id text,payload jsonb);
    CREATE TABLE tenant_outreach_suppressions(tenant_id text,email text,revoked_at timestamptz);
    CREATE TABLE anchor_email_quarantines(tenant_id text,item_id text);
    CREATE TABLE tenant_outreach_messages(tenant_id text,prospect_id text,direction text,status text,
      sending_identity_id text,metadata jsonb,sender jsonb,recipients jsonb,rfc_message_id text,sent_at timestamptz);
    INSERT INTO users(id,client_id,role,name,email) VALUES(24,10,'ao','Tony','ao24@example.test');
    INSERT INTO tenant_mailbox_integrations(id,tenant_id,status,mailbox_address)
      VALUES('campaign','10','active','jacob@goanchorcleaning.com');
    INSERT INTO acquisition_outbound_programs VALUES('10','active',
      '{"senderEmail":"jacob@goanchorcleaning.com","inboxIntegrationId":"campaign"}');
  `);
  await db.query(`INSERT INTO ao_communication_identities(ao_id,tenant_id,email_address,reply_to_address,mailbox_status)
    VALUES(24,10,$1,$1,'configured')`,[google.ADDRESS]);
  const contactEmail='office@northline.test';
  await db.query('UPDATE prospects SET assigned_ao_id=24,email=$2 WHERE id=$1',[prospectId,contactEmail]);
  const scope={clientId:10,aoUserId:24,acting:false,prospectId};
  Object.assign(process.env,{PF_AO_GOOGLE_MAILBOX:'10/24',PF_AO_MAILBOX_KEY:randomBytes(32).toString('hex'),
    PF_AO_GOOGLE_ORIGIN:'https://workspace.example.test',PF_AO_GOOGLE_CLIENT_ID:'test-only',
    PF_AO_GOOGLE_CLIENT_SECRET:'test-only',PF_AO_MANUAL_SEND:'10/24'});
  const fetch=global.fetch;
  global.fetch=async url=>{
    assert.ok(['https://oauth2.googleapis.com/token','https://gmail.googleapis.com/gmail/v1/users/me/profile'].includes(url));
    return {ok:true,json:async()=>url.endsWith('/profile')?{emailAddress:google.ADDRESS}:
      {access_token:'test-only',refresh_token:'simulated-refresh',scope:'https://mail.google.com/'}};
  };
  try {
    const url=new URL(await google.start(db,scope,'local'));
    const callback={state:url.searchParams.get('state'),code:'dummy'};
    await google.complete(db,scope,'local',callback);
    await assert.rejects(()=>google.complete(db,scope,'local',callback));
    assert.equal((await google.status(db,scope)).connected,true);
    assert.deepEqual(await replies(db,scope),[]);
    const session={},draft={subjectLine:'Visit',emailDraft:'Can we visit?',status:'draft_ready',approvalPath:'ao_can_send'};
    const sent=[];
    const request=(action,body={})=>delivery({db,scope,draft,action,session,body,input:{contactEmail}},{
      send:async (payload,opts)=>{
        assert.ok(opts.store instanceof PostgresTenantMailboxStore);
        assert.equal((await opts.store.getIdentity('10',payload.sendingIdentityId)).senderEmail,google.ADDRESS);
        assert.equal(await opts.store.getIdentity('11',payload.sendingIdentityId),null);
        assert.equal(await opts.store.getIntegration('10','campaign'),null);
        assert.equal(opts.secretResolver('ANCHOR_GOOGLE_REFRESH_TOKEN'),null);
        assert.equal(opts.secretResolver(google.SENDER),'simulated-refresh');
        sent.push(payload);
        return {sent:true,message:{providerMessageId:'simulated-only'}};
      }});
    const review=await request('review');
    assert.equal(review.from,google.ADDRESS);
    const body={token:review.token,confirm:true};
    await db.query("INSERT INTO acquisition_outbound_items(tenant_id,email) VALUES ('10',$1)",[contactEmail]);
    assert.equal((await request('send',body)).allowed,false);
    await db.query('DELETE FROM acquisition_outbound_items');
    await db.query("INSERT INTO tenant_outreach_suppressions VALUES('10',$1,NULL)",[contactEmail]);
    assert.equal((await request('send',body)).allowed,false);
    await db.query('DELETE FROM tenant_outreach_suppressions');
    assert.equal(sent.length,0);
    assert.equal((await request('send',body)).sent,true);
    assert.equal(sent.length,1);
    assert.equal((await db.query('SELECT sender_enabled FROM ao_communication_identities WHERE ao_id=24')).rows[0].sender_enabled,false);
    assert.equal((await db.query('SELECT count(*)::int AS n FROM tenant_sending_identities')).rows[0].n,1);
  } finally { global.fetch=fetch; }
};
