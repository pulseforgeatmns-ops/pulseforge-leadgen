'use strict';
// The tenant-10 ticket projection reads all of these histories before
// admitting work. Empty tables model a new tenant in a disposable test.
module.exports = async function historySchema(db) {
  await db.query(`
    CREATE TABLE IF NOT EXISTS agent_actions(client_id int,action_type text,status text,payload jsonb);
    CREATE TABLE IF NOT EXISTS scout_research_candidates(tenant_id text,company text,domain text,website_url text,location text,notes text);
    CREATE TABLE IF NOT EXISTS acquisition_candidate_decisions(id text,tenant_id text,candidate_id text,disposition text,record jsonb);
    CREATE TABLE IF NOT EXISTS api_usage_events(id text,tenant_id int,provider text,status text,usage jsonb);
    CREATE TABLE IF NOT EXISTS anchor_trigger_event_records(tenant_id text,organization_key text,evidence jsonb,provenance jsonb);
    CREATE TABLE IF NOT EXISTS acquisition_mission_outbound_executions(tenant_id text,payload jsonb);
    CREATE TABLE IF NOT EXISTS companies(id int,client_id int,name text,domain text,website text);
    CREATE TABLE IF NOT EXISTS ao_leads(id int,client_id int,business_name text,crm_prospect_id uuid);
    CREATE TABLE IF NOT EXISTS ao_contacts(lead_id int,email text);
    CREATE TABLE IF NOT EXISTS prospects(id uuid,company_id int,client_id int,email text,do_not_contact bool,assigned_ao_id int,
      closer_id int,last_contacted_at timestamptz,last_reply_at timestamptz);
    CREATE TABLE IF NOT EXISTS ao_prospect_tasks(client_id int,prospect_id uuid);
    CREATE TABLE IF NOT EXISTS touchpoints(client_id int,prospect_id uuid,action_type text);
    CREATE TABLE IF NOT EXISTS acquisition_outbound_lifecycle(tenant_id text,company_id text,suppressed bool,state text,email text);
    CREATE TABLE IF NOT EXISTS anchor_email_quarantines(tenant_id text);
  `);
};
