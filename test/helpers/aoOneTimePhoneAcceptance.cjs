'use strict';

// Runs last in the loopback-only AO test worker. All names, evidence and
// numbers are fixtures. The database role comes from the mailbox test.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { createHash, randomUUID } = require('node:crypto');
const { preview, redeem } = require('../../services/aoOneTimePhone');

module.exports = async function checkPhone(admin, call) {
  const url = new URL(process.env.DATABASE_URL);
  assert.equal(url.hostname, '127.0.0.1');
  const id = '414fe554-a651-42aa-a211-32b52e8989d0';
  const company = randomUUID();
  await admin.query(`
    ALTER TABLE prospects ALTER COLUMN ao_outreach_review_required DROP NOT NULL,
      ADD COLUMN IF NOT EXISTS callback_at timestamptz, ADD COLUMN IF NOT EXISTS last_reply_at timestamptz;
    ALTER TABLE anchor_email_quarantines ADD COLUMN prospect_id text, ADD COLUMN company_id text;
    ALTER TABLE tenant_outreach_suppressions ADD COLUMN contact_ref text, ADD COLUMN metadata jsonb;
    CREATE TABLE IF NOT EXISTS setter_callbacks(client_id integer,prospect_id uuid);
    CREATE TABLE IF NOT EXISTS tenant_outreach_scheduled_sends(tenant_id text,prospect_id text);
    CREATE TABLE IF NOT EXISTS acquisition_outbound_replies(tenant_id text,prospect_id text);
    CREATE TABLE IF NOT EXISTS email_events(client_id integer,prospect_id uuid);
    GRANT UPDATE(id) ON companies TO pulseforge_runtime;
    GRANT SELECT ON ao_leads,ao_prospect_activity,ao_prospect_tasks,tenant_outreach_scheduled_sends,
      acquisition_outbound_replies,email_events,setter_callbacks,touchpoints TO pulseforge_runtime;
  `);
  await admin.query(fs.readFileSync(path.join(__dirname,'../../scripts/aoOneTimePhone.sql'),'utf8'));
  await admin.query("INSERT INTO companies(id,client_id,name) VALUES($1,10,'Test Offices')",[company]);
  await admin.query(`INSERT INTO prospects(id,client_id,company_id,assigned_ao_id,phone,
    prospect_motion,ao_current_status,ao_next_action,ao_paused,help_requested,do_not_contact,
    ao_outreach_review_required,is_synthetic,ao_call_suppressed,disposition_status)
    VALUES($1,10,$2,24,'(603) 555-0184','HYBRID','call_attempted','call',false,false,false,
      NULL,false,false,'active')`,[id,company]);
  const issue = (evidence='verified test maintenance line') => admin.query(`
    INSERT INTO ao_one_time_phone (client_id,ao_id,prospect_id,company_id,prospect_version,
      company_version,phone_digest,verified_at,business_evidence,maintenance_evidence,
      approved_by,approval_ref,approved_at,expires_at)
    SELECT 10,24,p.id,c.id,p.xmin::text,c.xmin::text,$2,now(),'verified test company',$3,
      301,'test approval',now(),now()+interval '1 hour'
    FROM prospects p JOIN companies c ON c.id=p.company_id WHERE p.id=$1`,
  [id,createHash('sha256').update('6035550184').digest('hex'),evidence]);

  const scope={clientId:10,aoUserId:24,acting:false};
  url.username='pulseforge_runtime';
  const runtime=new (require('pg').Pool)({connectionString:url.href,ssl:false});
  const view=()=>preview(runtime,scope,'local');
  const submit=body=>redeem(runtime,scope,'local',body);
  try {
    process.env.PF_AO_ONE_TIME_PHONE='10/24';
    assert.equal(await view(),null);
    await assert.rejects(issue('  '),{code:'23514'});
    await issue();
    await assert.rejects(runtime.query('UPDATE ao_one_time_phone SET approved_by=24'),{code:'42501'});
    await assert.rejects(runtime.query('DELETE FROM ao_one_time_phone'),{code:'42501'});
    await assert.rejects(runtime.query('INSERT INTO ao_one_time_phone DEFAULT VALUES'),{code:'42501'});
    delete process.env.PF_AO_ONE_TIME_PHONE;
    assert.equal((await call('workspace')).phoneHandoff,undefined);
    process.env.PF_AO_ONE_TIME_PHONE='10/24';
    const card=await view();
    assert.ok(card);
    const body={confirm:true,token:card.token};
    const workspace=await call('workspace');
    assert.deepEqual(workspace.phoneHandoff,card);
    assert.ok(!workspace.accounts.some(a=>a.id===id) && !workspace.queue.includes(id));
    assert.doesNotMatch(JSON.stringify(workspace),/555.?0184/);
    assert.equal((await call('workspace/accounts/'+id+'/phone')).tel,null);
    await call('workspace/phone-handoff',{...body,confirm:false},409);
    await call('workspace/phone-handoff',{...body,number:'6035550185'},409);
    await call('crm/accounts/'+id,null,409);
    await call('workspace/accounts/'+id+'/email/review',{subject:'No',message:'No'},409);
    await admin.query("INSERT INTO acquisition_outbound_items(tenant_id,company_id) VALUES('10',$1)",[company]);
    assert.equal(await submit(body),null);
    await admin.query('DELETE FROM acquisition_outbound_items WHERE company_id=$1',[company]);
    await admin.query("UPDATE ao_one_time_phone SET revoked_at=now()");
    assert.equal(await submit(body),null);
    await admin.query(`UPDATE ao_one_time_phone SET revoked_at=NULL,verified_at=now()-interval '2 hours',
      approved_at=now()-interval '2 hours',expires_at=now()-interval '1 hour'`);
    assert.equal(await view(),null);
    await admin.query('DELETE FROM ao_one_time_phone');
    await issue();
    await admin.query('UPDATE prospects SET ao_call_suppressed=true WHERE id=$1',[id]);
    assert.equal(await view(),null);
    await admin.query('UPDATE prospects SET ao_call_suppressed=false WHERE id=$1',[id]);
    assert.equal(await view(),null,'restoring the number or its eligibility cannot revive old approval');
    await admin.query('DELETE FROM ao_one_time_phone');
    // Bind a new fixture approval to each prohibited version. This checks the
    // underlying restriction independently of the version mismatch guard.
    for (const restriction of ['ao_outreach_review_required','ao_call_suppressed','do_not_contact','ao_paused']) {
      await admin.query(`UPDATE prospects SET ${restriction}=true WHERE id=$1`,[id]);
      await issue();
      assert.equal(await view(),null,restriction);
      await admin.query('DELETE FROM ao_one_time_phone');
      await admin.query(`UPDATE prospects SET ${restriction}=$2 WHERE id=$1`,
        [id,restriction==='ao_outreach_review_required' ? null : false]);
    }
    await issue();
    const fresh={confirm:true,token:(await view()).token};
    assert.equal(await submit(body),null);
    const race=await Promise.all([submit(fresh),submit(fresh)]);
    assert.deepEqual(race.filter(Boolean),['tel:+16035550184']);
    await call('workspace/phone-handoff',fresh,409);
    assert.equal((await call('workspace')).phoneHandoff,undefined);
    await assert.rejects(runtime.query('UPDATE ao_one_time_phone SET consumed_at=NULL'),/unavailable/);
    assert.equal((await admin.query('SELECT ao_outreach_review_required AS hold FROM prospects WHERE id=$1',[id])).rows[0].hold,null);
    assert.equal((await admin.query('SELECT count(*)::int n FROM touchpoints WHERE prospect_id=$1',[id])).rows[0].n,0);
    console.log('One-time phone passed under pulseforge_runtime with one receipt and no new outreach');
  } finally {
    delete process.env.PF_AO_ONE_TIME_PHONE;
    await runtime.end();
  }
};
