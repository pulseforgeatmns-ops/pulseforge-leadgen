'use strict';
const assert = require('node:assert/strict');

// The original successor fixture mocks receipt only. Exercise the real join
// with a read-only login before letting that fixture perform the transition.
module.exports = async (pool, mission, cli, release, digest) => {
  const id = 'amo_send_2c89d45b-755a-4212-b359-45ee4365b67e';
  await pool.query(`CREATE TABLE acquisition_mission_outbound_executions(
    id text,tenant_id text,mission_id text,prospect_id text,prepared_artifact_revision text,
    provider text,provider_message_id text,execution_approval_contribution_id text,status text);
    CREATE TABLE acquisition_mission_provider_events(
    id text,execution_record_id text,tenant_id text,mission_id text,prospect_id text,
    prepared_artifact_revision text,provider text,provider_message_id text,event_type text);
    CREATE ROLE successor_reader;
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO successor_reader`);
  const plan = () => cli.main({connect:async()=>{
    const c = await pool.connect();
    await c.query('SET ROLE successor_reader');
    return {query:c.query.bind(c),release:()=>c.release(true)};
  }},['plan',release]);
  await pool.query("INSERT INTO acquisition_mission_outbound_executions VALUES($1,'10',$2,'buyer','revision','brevo','<fixture>','approval','sent')",[id,mission]);
  await assert.rejects(plan(),{code:'scout_queue_canary'});
  await pool.query("INSERT INTO acquisition_mission_provider_events VALUES('link',$1,'10',$2,'buyer','revision','brevo','<fixture>','delivered')",[id,mission]);
  assert.equal((await plan()).applied,false);
  for (const [table, fields] of [
    ['acquisition_mission_outbound_executions',['id','tenant_id','mission_id','prospect_id','prepared_artifact_revision','provider','provider_message_id','execution_approval_contribution_id','status']],
    ['acquisition_mission_provider_events',['execution_record_id','tenant_id','mission_id','prospect_id','prepared_artifact_revision','provider','provider_message_id','event_type']]
  ]) {
    for (const field of fields) {
      const {rows:[old]}=await pool.query('SELECT * FROM '+table);
      const set=v=>pool.query('UPDATE '+table+' SET '+field+'=$1',[v]);
      await set('different');
      await assert.rejects(plan(),{code:'scout_queue_canary'});
      await set(old[field]);
    }
  }
  await pool.query('INSERT INTO acquisition_mission_provider_events SELECT * FROM acquisition_mission_provider_events');
  await assert.rejects(plan(),{code:'scout_queue_canary'});
  await pool.query('DELETE FROM acquisition_mission_provider_events WHERE ctid=(SELECT ctid FROM acquisition_mission_provider_events LIMIT 1)');
  await pool.query('REVOKE SELECT ON acquisition_mission_provider_events FROM successor_reader');
  await assert.rejects(plan(),{code:'42501'});
  await pool.query(`CREATE FUNCTION invalidate_link() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN UPDATE acquisition_mission_provider_events SET provider_message_id=null; RETURN NEW; END $$;
    CREATE TRIGGER late_change AFTER UPDATE ON acquisition_outbound_programs FOR EACH ROW EXECUTE FUNCTION invalidate_link()`);
  await assert.rejects(cli.main(pool,['apply',release,digest]),{code:'scout_queue_canary'});
  await pool.query('DROP TRIGGER late_change ON acquisition_outbound_programs');
  assert.deepEqual((await pool.query('SELECT mode FROM acquisition_outbound_programs')).rows,[{mode:'paused'}]);
};
