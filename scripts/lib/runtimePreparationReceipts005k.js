'use strict';

const crypto = require('node:crypto');

const SCHEMA_VERSION = '005k-prepared-schema-v1';
const TABLE = 'public.runtime_schema_preparation_receipts';

function sourceRevision(value) {
  if (typeof value !== 'string' || !/^[0-9a-f]{40}$/i.test(value)) {
    throw new Error('schema_preparation_source_revision_required');
  }
  return value.toLowerCase();
}

function stepDigest(revision, component) {
  return crypto.createHash('sha256')
    .update(`${SCHEMA_VERSION}\n${revision}\n${component}\n`)
    .digest('hex');
}

function errorClassification(value) {
  return typeof value === 'string' && /^[0-9A-Z]{5}$/.test(value)
    ? value : 'unknown';
}

async function createReceiptStore(pool, { role, revision, runId = crypto.randomUUID() }) {
  if (process.env.PF_SCHEMA_PREPARATION_APPROVED !== '1'
      || process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    throw new Error('explicit_schema_preparation_required');
  }
  const source = sourceRevision(revision);
  if (!/^[a-zA-Z_][a-zA-Z_0-9]*$/.test(role)) {
    throw new Error('schema_preparation_role_mismatch');
  }
  const owner = await pool.connect();
  try {
    await owner.query('BEGIN');
    await owner.query('SELECT pg_advisory_xact_lock(20261216, 5)');
    await owner.query(`CREATE TABLE IF NOT EXISTS ${TABLE} (
      receipt_id UUID PRIMARY KEY,
      run_id UUID NOT NULL,
      component TEXT NOT NULL,
      migration_owner TEXT NOT NULL,
      source_revision CHAR(40) NOT NULL,
      schema_version TEXT NOT NULL,
      step_digest CHAR(64) NOT NULL,
      retry_of UUID REFERENCES ${TABLE}(receipt_id),
      started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
      committed_at TIMESTAMPTZ,
      finished_at TIMESTAMPTZ,
      outcome TEXT NOT NULL CHECK (outcome IN
        ('started', 'committed', 'failed', 'recovery_required')),
      error_class TEXT,
      evidence_ref UUID NOT NULL,
      UNIQUE (run_id, component),
      CHECK ((outcome = 'committed') = (committed_at IS NOT NULL)),
      CHECK (outcome = 'started' OR finished_at IS NOT NULL)
    )`);
    await owner.query(`CREATE INDEX IF NOT EXISTS runtime_schema_preparation_receipts_step_idx
      ON ${TABLE}(component, started_at DESC)`);
    await owner.query(`CREATE OR REPLACE FUNCTION public.runtime_schema_preparation_receipts_guard()
      RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF TG_OP = 'DELETE' THEN
          RAISE EXCEPTION 'preparation_receipt_immutable' USING ERRCODE = '55000';
        END IF;
        IF OLD.outcome <> 'started' OR
          ROW(OLD.receipt_id, OLD.run_id, OLD.component, OLD.migration_owner,
            OLD.source_revision, OLD.schema_version, OLD.step_digest,
            OLD.retry_of, OLD.started_at, OLD.evidence_ref)
          IS DISTINCT FROM
          ROW(NEW.receipt_id, NEW.run_id, NEW.component, NEW.migration_owner,
            NEW.source_revision, NEW.schema_version, NEW.step_digest,
            NEW.retry_of, NEW.started_at, NEW.evidence_ref)
          OR NEW.outcome NOT IN ('committed', 'failed', 'recovery_required') THEN
          RAISE EXCEPTION 'preparation_receipt_immutable' USING ERRCODE = '55000';
        END IF;
        RETURN NEW;
      END $$`);
    await owner.query(`REVOKE ALL ON FUNCTION
      public.runtime_schema_preparation_receipts_guard() FROM PUBLIC`);
    await owner.query(`DO $$ BEGIN
      IF NOT EXISTS (SELECT 1 FROM pg_trigger
        WHERE tgrelid='${TABLE}'::regclass
          AND tgname='runtime_schema_preparation_receipts_guard_trg') THEN
        CREATE TRIGGER runtime_schema_preparation_receipts_guard_trg
        BEFORE UPDATE OR DELETE ON ${TABLE}
        FOR EACH ROW EXECUTE FUNCTION public.runtime_schema_preparation_receipts_guard();
      END IF;
    END $$`);
    await owner.query('COMMIT');
  } catch (error) {
    await owner.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    owner.release();
  }

  return {
    runId,
    async start(component) {
      const id = crypto.randomUUID();
      const db = await pool.connect();
      try {
        await db.query('BEGIN');
        await db.query('SELECT pg_advisory_xact_lock(20261216, 5)');
        const { rows } = await db.query(`SELECT receipt_id FROM ${TABLE}
          WHERE component=$1 ORDER BY started_at DESC, receipt_id DESC LIMIT 1`, [component]);
        await db.query(`INSERT INTO ${TABLE}
          (receipt_id, run_id, component, migration_owner, source_revision,
            schema_version, step_digest, retry_of, outcome, evidence_ref)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'started',$1)`,
        [id, runId, component, role, source, SCHEMA_VERSION,
          stepDigest(source, component), rows[0]?.receipt_id || null]);
        await db.query('COMMIT');
        return id;
      } catch (error) {
        await db.query('ROLLBACK').catch(() => {});
        throw error;
      } finally {
        db.release();
      }
    },
    async committed(id, db) {
      const result = await db.query(`UPDATE ${TABLE}
        SET outcome='committed', committed_at=clock_timestamp(),
          finished_at=clock_timestamp()
        WHERE receipt_id=$1 AND run_id=$2 AND outcome='started'`, [id, runId]);
      if (result.rowCount !== 1) throw new Error('schema_preparation_receipt_conflict');
    },
    async conclude(id, outcome, errorClass) {
      if (!['failed', 'recovery_required'].includes(outcome)) {
        throw new Error('schema_preparation_receipt_outcome');
      }
      const result = await pool.query(`UPDATE ${TABLE}
        SET outcome=$3, error_class=$4, finished_at=clock_timestamp()
        WHERE receipt_id=$1 AND run_id=$2 AND outcome='started'`,
      [id, runId, outcome, errorClass ? errorClassification(errorClass) : null]);
      if (result.rowCount !== 1) throw new Error('schema_preparation_receipt_conflict');
    },
  };
}

module.exports = { createReceiptStore, SCHEMA_VERSION, TABLE, stepDigest,
  errorClassification };
