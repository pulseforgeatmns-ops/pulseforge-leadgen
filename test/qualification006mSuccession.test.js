'use strict';
require('./helpers/denyExternalProviders.cjs');
const test = require('node:test'),
  assert = require('node:assert/strict');
const { hash } = require('../services/scoutBoundedAcquisitionBudget');
const { hash: ledger } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const budget = require('../services/anchorTriggerEventResearchBudget');
const config = require('../config/scoutQueueSuccessor');
const { actor, predecessor, retired, targetingHash } = config;
const limits = {
  contactEnrichment: { hunter: 1, prospeo: 0, bouncer: 1 },
  cycleUsd: 0.4,
  google_places: { text_search: 0, place_details: 0 },
  serpQueries: 0,
  procurementSerpQueries: 0,
};
const spec = (sourceHash, policyHash) => ({
  predecessor,
  sourceHash,
  policyHash,
  targetingHash,
  limits,
  deferContactEnrichment: true,
});

test(
  process.env.PF_006M_DETACHED === '1'
    ? '006M refuse succession without canonical delivery link'
    : '006M persisted Emmett history, retirement race and immutable Scout lineage',
  async (t) => {
    const P = require('../services/scoutQueueRecoveryPolicy');
    const prior = {
      id: predecessor,
      objective: 'Example',
      target_segment: 'managed_facilities',
      status: 'active',
      payload: {
        id: predecessor,
        tenantId: '10',
        stage: 'ready',
        priority: 'normal',
        structuredMission: {
          immutable: true,
          market: {
            segment: 'managed_facilities',
            eligibleSubsegments: ['managed_facilities', 'restaurant_foh'],
          },
          targetingStrategy:
            require('../services/anchorTriggerEventMissionRevision').buildTargetingStrategy(),
          triggerEventResearchBudget: { authorized: true, targetingHash, deferContactEnrichment: true },
        },
      },
    };
    const policy = { exactCanary: { binding: 'fixture' } };
    const digest = hash(spec(hash(prior), ledger(policy)));
    // Pin the synthetic parent once in this isolated test process. No runtime overrides.
    const file = require.resolve('../config/scoutQueueSuccessor');
    require.cache[file].exports = Object.freeze({ ...config, digest });
    t.after(() => {
      require.cache[file].exports = config;
    });
    const S = require('../services/scoutQueueSuccessor');
    const canary = require('../services/emmettExactCanary');
    const cli = require('../scripts/scoutQueueSuccessor.cjs');
    const release = 'a'.repeat(40);
    const before = { ...process.env };
    t.after(() => {
      for (const k in process.env) if (!(k in before)) delete process.env[k];
      Object.assign(process.env, before);
    });
    Object.assign(process.env, P.controls, {
      RENDER_GIT_COMMIT: release,
      RENDER_SERVICE_ID: 'srv-dbtgtp3bc2fs73f5ukr0',
      MAX_OBJECTIVE_AUTHORITY_USER_IDS: actor,
      SCOUT_P0_QUEUE_ENABLED: 'false',
    });
    delete process.env.SCOUT_P0_QUEUE_AUTHORITY;
    const migration = require('node:fs').readFileSync(
      require.resolve('../migrations/2026-08-19-acquisition-mission-orchestration.sql'),
      'utf8',
    );

    const {
      owner: pool,
      read: q,
      event,
      delivered,
      receipt,
      db,
      post,
      drain,
      effects,
      token,
      api,
    } = await require('./helpers/brevo006k.cjs').fixture(t);
    await q(migration.slice(0, migration.indexOf('CREATE TABLE IF NOT EXISTS acquisition_mission_events')));
    const execution = 'amo_send_2c89d45b-755a-4212-b359-45ee4365b67e';
    await q(`ALTER TABLE clients ADD active boolean DEFAULT true,ADD service_area text DEFAULT 'Manchester, NH';
  ALTER TABLE acquisition_outbound_items ADD company_id text,ADD reason text;
  CREATE TABLE users(id int primary key,role text,active boolean,client_id int);
  INSERT INTO users VALUES(33,'manager',true,10);
  ALTER TABLE acquisition_outbound_programs ADD PRIMARY KEY(id), ADD source_mission_id text, ADD policy_hash text, ADD scope_hash text, ADD authorized_by text, ADD authorized_at timestamptz DEFAULT now(),ALTER mode SET DEFAULT 'shadow';
  CREATE UNIQUE INDEX one_open ON acquisition_outbound_programs(tenant_id) WHERE mode<>'revoked';
  ALTER TABLE acquisition_outbound_events ADD PRIMARY KEY(id), ADD envelope_id text, ADD item_id text;
  CREATE TABLE anchor_trigger_event_records(id text PRIMARY KEY,tenant_id text,mission_id text,targeting_hash text,
      invalidated_at timestamptz,record_kind text,cycle_id text,organization_key text,provenance jsonb,evidence jsonb,created_at timestamptz DEFAULT now());
  DELETE FROM acquisition_outbound_programs WHERE id='p'`);
    await q("UPDATE acquisition_mission_outbound_executions SET id=$1,mission_id=$2 WHERE id='exec-A'", [
      execution,
      predecessor,
    ]);
    await q('UPDATE acquisition_outbound_envelopes SET program_id=$1,mission_id=$2', [retired, predecessor]);
    await q(
      "UPDATE acquisition_outbound_events SET program_id=$1,payload=CASE WHEN event_type='emmett_exact_approved' THEN jsonb_set(payload,'{scope,missionId}',to_jsonb($2::text)) ELSE payload END",
      [retired, predecessor],
    );
    await q(
      `INSERT INTO acquisition_missions(id,tenant_id,client_id,stage,status,objective,target_segment,payload)
    VALUES($1,'10',10,'ready','active','Example','managed_facilities',$2)`,
      [predecessor, prior.payload],
    );
    await q(
      `INSERT INTO acquisition_outbound_programs(id,tenant_id,source_mission_id,policy,policy_hash,scope_hash,mode)
    VALUES($1,'10',$2,$3,$4,'00ebf5464f27476e5514fdea5db23bb9a9fcf3b792544fa30ff55920d036fa97','paused')`,
      [retired, predecessor, policy, ledger(policy)],
    );
    const record = ledger(['duplicate', predecessor, 'org', 'cycle']);
    const control = ledger(['max_outbound_control', ['old', 'cycle']]);
    const old = {
      programId: 'old',
      sourceMissionId: predecessor,
      cycleId: 'cycle',
      cycleCompletedAt: '2026-12-07T12:00:00Z',
    };
    // Rehearse containment with synthetic holds and an actual restricted login.
    // Substitute only the disposable database name in the identity predicate.
    await q(`CREATE ROLE pulseforge_runtime LOGIN;
    ALTER TABLE acquisition_outbound_envelopes ADD status text,ADD manifest_hash text;
    ALTER TABLE acquisition_outbound_items ADD snapshot jsonb;
    CREATE TABLE tenant_outreach_messages(tenant_id text,id text,direction text,status text,failure_code text,provider_message_id text,sent_at timestamptz,metadata jsonb);
    INSERT INTO tenant_outreach_messages VALUES('13','tom_9c1d4737b41a4f2cd5d63860','OUTBOUND','failed','ESOCKET',null,null,'{}');
    INSERT INTO acquisition_mission_outbound_executions(id,mission_id,tenant_id,prospect_id,prepared_artifact_revision,status,execution_identity,attempted_at)
      SELECT 'hold-'||n,'hold','10','old-'||n,'old','attempted','old-'||n,'2026-11-20' FROM generate_series(1,20)n;
    CREATE TABLE anchor_email_quarantines(tenant_id text,item_id text);
    CREATE TABLE anchor_email_recovery_control(singleton boolean,maintenance_armed boolean,manifest jsonb);
    INSERT INTO anchor_email_recovery_control VALUES(true,true,null);
    CREATE TABLE anchor_email_recovery_retirements(id text,tenant_id text,approval_ref text,operator_id text,decision_hash text,evidence jsonb);
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO pulseforge_runtime;
    GRANT INSERT ON acquisition_outbound_events,acquisition_outbound_programs,acquisition_missions TO pulseforge_runtime;
    GRANT UPDATE(id,mode) ON acquisition_outbound_programs TO pulseforge_runtime;
    GRANT UPDATE(id) ON acquisition_missions TO pulseforge_runtime`);
    const retirement = {
      version: 1,
      tenantId: '10',
      approvalRef: 'test',
      operatorId: 'fixture',
      controlArmed: true,
      controlManifestNull: true,
      unresolvedBlocking: 0,
    };
    await q("INSERT INTO anchor_email_recovery_retirements VALUES ($1,'10','test','fixture',$2,$3)", [
      'retirement_' + ledger(retirement),
      ledger(retirement),
      retirement,
    ]);
    const local = new URL(pool.options.connectionString);
    assert.equal(local.hostname, '127.0.0.1');
    local.username = 'pulseforge_runtime';
    const { createTrackedPostgresPool, closePostgresPool } = require('./helpers/closePostgresPool');
    const scoped = createTrackedPostgresPool({ connectionString: local.href });
    try {
      const runtime = {
        connect: async () => {
          const c = await scoped.connect();
          return {
            release: (x) => c.release(x),
            query: (sql, args) =>
              c.query(
                sql.replace("current_database()='pulseforge_production'", "current_database()='postgres'"),
                args,
              ),
          };
        },
      };
      const run = () => cli.main(runtime, ['apply', release, digest]);
      const verify = async (mode) => {
        const r = await receipt();
        assert.deepEqual(
          [
            r.programMode,
            r.authority,
            r.retryAllowed,
            r.executionId,
            r.attempts,
            r.canonicalSends,
            r.events.accepted,
            r.events.delivered,
          ],
          [mode, 'consumed', false, execution, 1, 1, 1, 1],
        );
        assert.equal(
          (
            await q(
              "SELECT * FROM acquisition_mission_provider_events WHERE execution_record_id=$1 AND mission_id=$2 AND event_type='delivered' AND provider_message_id='<A>' AND tenant_id='10'",
              [execution, predecessor],
            )
          ).length,
          1,
        );
      };
      assert.equal((await post(event)).status, 200);
      await assert.rejects(run(), { code: 'scout_queue_canary' });
      const detached = process.env.PF_006M_DETACHED === '1';
      if (detached) {
        // Synthetic legacy mailbox observation only. Do not remove any durable link.
        await q(
          `INSERT INTO email_events(event_id,client_id,prospect_id,sending_domain,recipient_email,event_type,brevo_message_id,event_at,raw_payload)
      SELECT 'legacy-delivery',client_id,prospect_id,sending_domain,recipient_email,'delivered',brevo_message_id,now(),$1
      FROM email_events WHERE event_type='sent'`,
          [delivered],
        );
        assert.equal((await receipt()).events.delivered, 1);
        assert.equal(
          (await q("SELECT * FROM acquisition_mission_provider_events WHERE event_type='delivered'")).length,
          0,
        );
      } else {
        assert.equal((await post(delivered)).status, 200);
        await drain();
        await verify('paused');
      }
      await assert.rejects(run(), { code: 'scout_queue_cycle_evidence' });
      await q(
        `INSERT INTO anchor_trigger_event_records VALUES($1,'10',$2,$3,null,'duplicate','cycle','org',
    '{"cycleId":"cycle"}','{"observation":true}')`,
        [record, predecessor, targetingHash],
      );
      await assert.rejects(run(), { code: 'scout_queue_cycle_evidence' });
      await q(
        "INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload) VALUES($1,'10','old','max_outbound_control',$2)",
        [control, old],
      );

      const state = () =>
        Promise.all(
          [
            'acquisition_outbound_programs',
            'acquisition_missions',
            'acquisition_outbound_events',
            'acquisition_outbound_items',
            'acquisition_mission_provider_events',
          ].map((table) => q('SELECT xmin::text,* FROM ' + table + ' ORDER BY id')),
        );
      const initial = await state();
      if (detached) {
        const result = async (fn) => {
          try {
            return (await fn()).applied ? 'committed' : 'planned';
          } catch (e) {
            return e.code;
          }
        };
        const plan = await result(() => cli.main(runtime, ['plan', release]));
        const apply = await result(run);
        const mode = (await receipt()).programMode;
        const successors = (await q("SELECT id FROM acquisition_outbound_programs WHERE mode='shadow'"))
          .length;
        assert.deepEqual(
          { plan, apply, mode, successors },
          { plan: 'scout_queue_canary', apply: 'scout_queue_canary', mode: 'paused', successors: 0 },
        );
        return;
      }
      assert.equal((await cli.main(runtime, ['plan', release])).applied, false);
      assert.deepEqual(await state(), initial);
      await q(
        "INSERT INTO acquisition_outbound_items(id,envelope_id,status) VALUES('blocked','e','uncertain')",
      );
      await assert.rejects(run(), { code: 'scout_queue_transition_conflict' });
      await q("DELETE FROM acquisition_outbound_items WHERE id='blocked'");
      await q(`CREATE FUNCTION stop_retirement() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
    IF NEW.event_type='program_mode_changed' THEN RAISE EXCEPTION 'after retirement'; END IF; RETURN NEW; END $$;
    CREATE TRIGGER stop_retirement BEFORE INSERT ON acquisition_outbound_events FOR EACH ROW EXECUTE FUNCTION stop_retirement()`);
      await assert.rejects(run(), /after retirement/);
      assert.deepEqual(await state(), initial);
      await q('DROP TRIGGER stop_retirement ON acquisition_outbound_events');
      let lost = 0;
      const barrier = {
        connect: async () => {
          const c = await runtime.connect();
          return {
            release: (x) => c.release(x),
            query: async (sql, args) => {
              const result = await c.query(sql, args);
              if (sql === 'COMMIT') {
                lost++;
                throw Error('ack lost');
              }
              return result;
            },
          };
        },
      };
      const race = await Promise.allSettled([1, 2].map(() => cli.main(barrier, ['apply', release, digest])));
      assert.equal(lost, 1);
      assert.deepEqual(race.map((r) => r.reason?.code).sort(), [
        'bounded_commit_uncertain',
        'scout_queue_overlap',
      ]);
      await verify('revoked');
      assert.deepEqual(await q('SELECT mode FROM acquisition_outbound_programs ORDER BY mode'), [
        { mode: 'revoked' },
        { mode: 'shadow' },
      ]);
      assert.deepEqual(
        await q(
          "SELECT event_type FROM acquisition_outbound_events WHERE event_type IN ('scout_queue_successor','program_mode_changed','program_authorized') ORDER BY event_type",
        ),
        ['program_authorized', 'program_mode_changed', 'scout_queue_successor'].map((event_type) => ({
          event_type,
        })),
      );
      assert.equal(
        (
          await q(
            "SELECT * FROM acquisition_missions WHERE id=$1 AND payload->'structuredMission'->>'immutable'='true'",
            [S.successor],
          )
        ).length,
        1,
      );
      const settled = await state();
      const [oldProgram] = await q('SELECT * FROM acquisition_outbound_programs WHERE id=$1', [retired]);
      const [envelope] = await q('SELECT * FROM acquisition_outbound_envelopes WHERE program_id=$1', [
        retired,
      ]);
      const [item] = await q('SELECT * FROM acquisition_outbound_items WHERE envelope_id=$1', [envelope.id]);
      await assert.rejects(canary.consume(scoped, oldProgram, envelope, item, {}), {
        code: 'emmett_exact_not_available',
      });

      await assert.rejects(
        require('../scripts/reconcileEmmettBrevo.cjs').recover(db, execution, token, api, async () =>
          assert.fail('transport'),
        ),
        { stage: 'exact_receipt' },
      );
      const counts = { ...effects };
      assert.equal((await (await post(delivered)).json()).duplicate, true);
      await drain();
      assert.deepEqual(effects, counts);
      await assert.rejects(run(), { code: 'scout_queue_canary' });
      assert.deepEqual(await state(), settled);
      const ctx = await P.binding(pool);
      assert.equal(ctx.predecessorCycle, true);
      assert.equal(ctx.program.mode, 'shadow');
      assert.equal(ctx.program.policy.dailyCap, 0);
      assert.equal(ctx.mission.deferContactEnrichment, true);
      assert.deepEqual(ctx.mission.limits, limits);
      assert.equal(
        await budget.shouldDeferContactEnrichment(pool, ctx.mission),
        true,
        'general research still defers',
      );
      assert.deepEqual(await q('SELECT id,mission_id FROM anchor_trigger_event_records'), [
        { id: record, mission_id: predecessor },
      ]);
      assert.deepEqual(
        (await q('SELECT payload FROM acquisition_outbound_events WHERE id=$1', [control]))[0].payload,
        old,
      );
      await assert.rejects(ctx.store.mode(ctx.program, 'active', actor), { code: 'scout_queue_only' });
      await assert.rejects(ctx.store.migrateProgramPolicy(ctx.program, {}, actor), {
        code: 'scout_queue_only',
      });
      const invalid = async (sql) => {
        const c = await pool.connect();
        try {
          await c.query('BEGIN');
          await c.query(sql);
          await assert.rejects(P.binding(c), { code: /^scout_queue_/ });
        } finally {
          await c.query('ROLLBACK');
          c.release();
        }
      };
      for (const sql of [
        "UPDATE anchor_trigger_event_records SET tenant_id='11'",
        "UPDATE anchor_trigger_event_records SET targeting_hash='other'",
        'UPDATE anchor_trigger_event_records SET provenance=provenance||\'{"researchOnly":true}\'',
        'UPDATE anchor_trigger_event_records SET invalidated_at=now()',
        "UPDATE anchor_trigger_event_records SET id='forged'",
        "UPDATE anchor_trigger_event_records SET evidence='{}'",
        "UPDATE acquisition_outbound_events SET tenant_id='11' WHERE event_type='max_outbound_control'",
        "DELETE FROM acquisition_outbound_events WHERE event_type='scout_queue_successor'",
        "UPDATE acquisition_missions SET payload=jsonb_set(payload,'{predecessorMissionId}','\"other\"') WHERE id LIKE 'mission_anchor_scout_queue_%'",
        "UPDATE acquisition_missions SET payload=jsonb_set(payload,'{structuredMission,immutable}','false')",
        "UPDATE acquisition_missions SET payload=jsonb_set(payload,'{structuredMission,market,segment}','\"other\"')",
        "UPDATE acquisition_missions SET payload=jsonb_set(payload,'{structuredMission,triggerEventResearchBudget,deferContactEnrichment}','false')",
        "UPDATE acquisition_outbound_programs SET authorized_by='99' WHERE mode='shadow'",
      ])
        await invalid(sql);
      const service = require('../services/governedOutbound').productionService(pool, { tenantId: '10' });
      await assert.rejects(
        service.setMode(retired, 'active', oldProgram.policy_hash, { id: actor, role: 'manager' }),
        { code: 'program_not_found' },
      );
      assert.equal((await service.runPreparationRefill()).prepareSkippedReason, 'shadow_mode');
      await q(
        'ALTER TABLE acquisition_outbound_programs ADD last_tick_at timestamptz,ADD last_error text; CREATE TABLE agent_actions(created_by text,action_type text,title text,description text,payload jsonb,status text,client_id int)',
      );
      assert.deepEqual(await service.tick(), { halted: 'scout_queue_only', sent: 0 });
      await t.test('manager HTTP admission on committed successor', (sub) =>
        require('./helpers/manager006m.cjs')(sub, { q, local: new URL(pool.options.connectionString) }),
      );
      await verify('revoked');
      assert.deepEqual((await state())[3], settled[3]);
      assert.equal(require('./helpers/denyExternalProviders.cjs').attempts(), 0);
    } finally {
      await closePostgresPool(scoped);
    }
  },
);
