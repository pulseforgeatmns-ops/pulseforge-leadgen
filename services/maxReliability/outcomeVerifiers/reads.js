'use strict';

/**
 * MAX-P0-005 Package D-B -- the CLOSED set of extra named reads a verifier source may use (merged into the reader catalog at module
 * load; a source never supplies SQL). Every statement is a single parameterised SELECT bound to the tenant ($1) and the root family
 * ($2) and runs on the reader's own REPEATABLE READ / READ ONLY snapshot, so `now()` is one instant for the whole run.
 * Optional columns (`website`, `company_id`) are read through to_jsonb() so a schema that predates them still answers.
 */
const FREE_MAIL = ["gmail.com", "yahoo.com", "outlook.com", "hotmail.com", "aol.com", "icloud.com", "msn.com", "comcast.net", "proton.me", "protonmail.com"];
const { canonicalDomainSql } = require('../../../packages/scout/identity/BusinessIdentity');
const { anchorOutreachReviewSql } = require('../../../utils/anchorOutreachReview');

/** Business identity of a prospect row: canonical website domain, else a business (non free-mail) email domain, else its company. */
const identSql = (a) => `COALESCE(${canonicalDomainSql(`to_jsonb(${a})->>'website'`)},
  CASE WHEN lower(split_part(${a}.email, '@', 2)) = ANY(ARRAY[${FREE_MAIL.map((d) => `'${d}'`).join(',')}]) THEN NULL ELSE NULLIF(lower(split_part(${a}.email, '@', 2)), '') END,
  CASE WHEN to_jsonb(${a})->>'company_id' IS NULL THEN NULL ELSE 'company:' || (to_jsonb(${a})->>'company_id') END)`;

const IDS = Object.freeze({ max: 1024, pattern: /^[A-Za-z0-9-]{1,40}(,[A-Za-z0-9-]{1,40}){0,49}$/ });

const READS = Object.freeze({
  /** When the objective began (root creation) and the snapshot's database instant. */
  root_window: Object.freeze({
    params: [],
    sql: `SELECT t.created_at AS started_at, now() AS db_now FROM max_durable_execution_tasks t WHERE t.tenant_id = $1 AND t.id = $2::uuid LIMIT 1`,
  }),
  /** Claimed Scout prospects, tenant-scoped, with their business identity and whether an OLDER tenant prospect already has it. */
  scout_prospects: Object.freeze({
    params: ['ids'], rules: Object.freeze({ ids: IDS }),
    sql: `WITH win AS (SELECT t.created_at AS started_at FROM max_durable_execution_tasks t WHERE t.tenant_id = $1 AND t.id = $2::uuid)
          SELECT p.id::text AS id, p.client_id::text AS tenant, p.email, p.phone, p.source, p.icp_score, p.status, p.service_area_match,
                 p.do_not_contact, p.is_synthetic, p.ao_outreach_review_required, NOT ${anchorOutreachReviewSql('p')} AS review_held, p.created_at, ${identSql('p')} AS ident,
                 EXISTS (SELECT 1 FROM prospects o, win WHERE o.client_id = p.client_id AND o.id <> p.id AND o.created_at < win.started_at
                           AND ${identSql('o')} IS NOT NULL AND ${identSql('o')} = ${identSql('p')}) AS previously_known,
                 (SELECT started_at FROM win) AS window_start, now() AS db_now
            FROM prospects p WHERE p.client_id::text = $1 AND p.id::text = ANY(string_to_array($3, ',')) ORDER BY p.id::text LIMIT 200`,
  }),
  /**
   * Research candidates retained by THIS objective's cycles (cycle_id `obj:<root>:<n>`), with whether the tenant's CRM already knew the
   * business (same canonical domain, created before it was discovered). Research-only evidence: no score, phone or email exists here.
   */
  research_candidates: Object.freeze({
    params: [],
    sql: `SELECT c.id::text AS id, c.tenant_id AS tenant, c.name_key, lower(c.domain) AS domain, c.vertical, c.location, c.discovered_at,
                 c.grant_id, c.cycle_number, y.cycle_id,
                 (EXISTS (SELECT 1 FROM companies k WHERE k.client_id::text = c.tenant_id
                            AND ${canonicalDomainSql("to_jsonb(k)->>'website'")} = lower(c.domain) AND k.created_at < c.discovered_at)
                  OR EXISTS (SELECT 1 FROM prospects o WHERE o.client_id::text = c.tenant_id
                            AND ${canonicalDomainSql("to_jsonb(o)->>'website'")} = lower(c.domain) AND o.created_at < c.discovered_at)) AS previously_known,
                 now() AS db_now
            FROM scout_research_candidates c
            JOIN scout_research_only_cycles y ON y.grant_id = c.grant_id AND y.cycle_number = c.cycle_number
           WHERE c.tenant_id = $1 AND $2::text IS NOT NULL AND y.cycle_id LIKE 'obj:' || $2 || ':%'
           ORDER BY c.id LIMIT 200`,
  }),
  /** The tenant's own configured service area. */
  client_service_area: Object.freeze({
    params: [],
    sql: `SELECT c.client_id AS tenant, c.service_area, now() AS db_now FROM (SELECT id::text AS client_id, service_area FROM clients) c
           WHERE c.client_id::text = $1 AND $2::text IS NOT NULL LIMIT 1`,
  }),
  /** The committed state of one operator objective. */
  objective_state: Object.freeze({
    params: ['objectiveId'],
    sql: `SELECT o.id::text AS id, o.tenant_id, o.status, o.current_phase, o.updated_at, now() AS db_now
            FROM operator_objectives o WHERE o.tenant_id = $1 AND $2::text IS NOT NULL AND o.id::text = $3 LIMIT 1`,
  }),
  /** External-action claims linked to one family task (more than one is ambiguity, never a pick). */
  provider_claim: Object.freeze({
    params: ['taskId'],
    sql: `SELECT c.state, c.provider, c.provider_ref, c.correlation_id, c.acknowledged_at, c.verified_at, c.tenant_id, c.task_id::text AS task_id, now() AS db_now
            FROM max_external_action_claims c JOIN max_durable_execution_tasks t ON t.tenant_id = c.tenant_id AND t.id = c.task_id
           WHERE c.tenant_id = $1 AND c.task_id = $3::uuid AND (t.id = $2::uuid OR t.parent_task_id = $2::uuid) ORDER BY c.claimed_at LIMIT 3`,
  }),
  /** Persisted inbound observations (Brevo webhook / Riley touchpoints) correlated by external reference. */
  inbound_observation: Object.freeze({
    params: ['ref'],
    sql: `SELECT tp.id::text AS id, tp.client_id::text AS tenant, tp.action_type, tp.outcome, tp.external_ref, tp.created_at, now() AS db_now
            FROM touchpoints tp WHERE tp.client_id::text = $1 AND $2::text IS NOT NULL AND tp.external_ref = $3 AND tp.action_type LIKE 'inbound\\_%' ORDER BY tp.id LIMIT 5`,
  }),
});

module.exports = { READS, FREE_MAIL };
