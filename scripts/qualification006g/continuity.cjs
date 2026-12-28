'use strict';
const assert = require('node:assert/strict');
const { Client } = require('pg');

// Only in the harness's disposable cluster. Keep the supplemental rows
// across restarts without extending the public fixture or its runtime ACL.
const schema = `
  CREATE TABLE clients(id int, sender_email text, sending_domain text, created_at timestamptz,
    warmup_start_date date, autosend_enabled boolean);
  INSERT INTO clients(id) VALUES(10),(11);
  CREATE TABLE agent_log(client_id int, agent_name text, action text, ran_at timestamptz);
  CREATE TABLE email_events(id bigserial PRIMARY KEY, client_id int, brevo_message_id text,
    recipient_email text, event_type text, event_at timestamptz DEFAULT now(),
    sender_identity_status text DEFAULT 'match', raw_payload jsonb);
  CREATE TABLE companies(id text,client_id int,name text,website text,domain text,google_place_id text,
    industry text,size text,location text,practice_area text,firm_size text);
  CREATE TABLE prospects(id text primary key,company_id text,client_id int,is_synthetic boolean,
    first_name text,last_name text,email text,email_status text,email_verified boolean,
    email_verification_method text,do_not_contact boolean,notes text,vertical text,website_url text,
    employee_count_estimate int,practice_area text,firm_size text,enrichment_provenance jsonb,
    acquisition_metadata jsonb,icp_score int,created_at timestamptz);
  INSERT INTO prospects(id,client_id,email,email_status,email_verified,email_verification_method,do_not_contact)
    VALUES ('target',10,'a@example.test','valid',true,'bouncer',false),
           ('foreign',11,'b@example.test','valid',true,'bouncer',true);
`;
const now = Date.parse('2026-12-16T12:00:00.123Z');
const boundary = now - 30 * 86400000;
async function install(c) {
  await c.query(`BEGIN;
    CREATE ROLE signal_reader LOGIN;
    CREATE SCHEMA signals;
    SET LOCAL search_path=signals;
    ${schema}
    ALTER TABLE prospects ADD verified_at timestamptz, ADD verifier_checked_at timestamptz;
    UPDATE prospects SET verified_at='2026-11-16T12:00:00.122Z',verifier_checked_at='2026-12-16T12:00:00.123Z';
    INSERT INTO email_events(client_id,brevo_message_id,recipient_email,event_type)
      VALUES(10,'m',' A@example.test ','sent'),(10,'m','a@example.test','delivered'),
            (10,'m','a@example.test','delivered');
    GRANT USAGE ON SCHEMA signals TO signal_reader;
    GRANT SELECT ON ALL TABLES IN SCHEMA signals TO signal_reader;
    COMMIT`);
}
async function check(admin, build) {
  const url = new URL(admin.href);
  assert.equal(url.hostname,'127.0.0.1');
  url.username = 'signal_reader';
  const pool = new Client({connectionString:url.href});
  await pool.connect();
  try {
    await pool.query('SET search_path=signals');
    const root = __dirname+'/'+build;
    const {buildInboxSnapshot} = require(root+'/services/emmettOutboundSnapshot');
    const {loadBestCrmProspectForMissionBoundKey} = require(root+'/packages/max/workspace/MissionBoundCrmResolver');
    const {evaluateEmailVerificationFreshness} = require(root+'/utils/emailVerificationFreshness');
    const {lifecycle:l} = await buildInboxSnapshot(10,{pool,strictReadOnly:true,skipEnsure:true});
    assert.deepEqual([l.uniqueSends,l.providerAccepted,l.delivered],[1,1,1]);
    const crm = await loadBestCrmProspectForMissionBoundKey({pool,clientId:10,missionBoundKey:'target'});
    assert.equal(evaluateEmailVerificationFreshness(crm,{now}).code,'verification_stale');
    assert.equal(evaluateEmailVerificationFreshness(crm,{now:now-1}).eligible,true);
  } finally { await pool.end(); }
}
module.exports = {schema,now,boundary,install,check};
