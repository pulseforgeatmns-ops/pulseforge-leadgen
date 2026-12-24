/**
 * Manually re-enrich an unreachable Scout company and promote to prospects.
 * Usage:
 *   node scripts/promoteUnenriched.js --domain=example.com
 *   node scripts/promoteUnenriched.js --company="Acme Cleaning"
 */
require('dotenv').config();
const pool = require('../db');
const { withResearchProviderScope, isQueuePromotion } = require('../utils/anchorResearchProviderPause');
const { companyIdentityNameKey, COMPANY_IDENTITY_NAME_SQL } = require('../utils/companyIdentityName');
const { normalizeDomain, runEnrichmentChain, resolveEmailVerification } = require('../leadgen');
const { ensureEmailVerificationColumns } = require('../utils/emailVerificationSchema');
const { ensureScoutUnenrichedTable } = require('../utils/scoutUnenrichedSchema');
const { normalizeVertical } = require('../utils/normalize');
const { deriveBusinessNameShort, ensureBusinessNameShortColumns } = require('../utils/businessNameShort');
const { getClientConfig } = require('../utils/clientContext');
const { configuredServiceAreas } = require('../utils/serviceArea');
const {
  isLocationInMissionGeography,
  matchedMissionCity,
  resolveMissionAllowedCities,
} = require('../utils/missionGeography');
const {
  resolveScoutContactResolutionIntent,
  enrichmentOptionsFromIntent,
  contactResolutionTelemetryFromEnriched,
} = require('../utils/scoutContactResolutionIntent');

function parseArg(name) {
  const prefix = `--${name}=`;
  const hit = process.argv.slice(2).find(a => a.startsWith(prefix));
  return hit ? hit.slice(prefix.length).trim() : null;
}

async function findUnenrichedRecord({ domain, company }) {
  if (domain) {
    const { rows } = await pool.query(`
      SELECT * FROM scout_unenriched
      WHERE LOWER(domain) = LOWER($1) AND COALESCE(notes,'') NOT LIKE '%| queue_terminal:%'
      ORDER BY last_attempt_at DESC
      LIMIT 1
    `, [domain]);
    if (rows.length) return rows[0];
  }
  if (company) {
    const { rows } = await pool.query(`
      SELECT * FROM scout_unenriched
      WHERE LOWER(TRIM(company)) = LOWER(TRIM($1)) AND COALESCE(notes,'') NOT LIKE '%| queue_terminal:%'
      ORDER BY last_attempt_at DESC
      LIMIT 1
    `, [company]);
    if (rows.length) return rows[0];
  }
  return null;
}

async function findOrCreateCompanyForClient(input, db = pool, inTransaction = false) {
  // Pool-level DDL must commit before checkout/BEGIN (also safe with pool max=1).
  // A caller-owned client must prepare on that same client. A rollback can
  // undo the columns, so no successful check is cached across transactions.
  await ensureBusinessNameShortColumns(db);
  // Serialize canonical company creation across concurrent replenishment runs.
  if (!inTransaction && typeof db.connect === 'function') {
    const client = await db.connect();
    try {
      await client.query('BEGIN');
      const id = await writeCompany(input, client);
      await client.query('COMMIT');
      return id;
    } catch (error) { await client.query('ROLLBACK'); throw error; }
    finally { client.release(); }
  }
  return writeCompany(input, db);
}

// Private to paths that have already performed mode-aware preparation.
async function writeCompany({ name, domain, websiteUrl, vertical, location, clientId }, db) {
  const canonicalDomain = require('../utils/marketCompanyResolve').normalizeDomain(domain || websiteUrl);
  for (const key of [`domain:${canonicalDomain}`, `name:${companyIdentityNameKey(name)}`].sort()) {
    await db.query('SELECT pg_advisory_xact_lock(hashtext($1))', [`scout-company:${clientId}:${key}`]);
  }
  const shortName = deriveBusinessNameShort(name);
  const existing = await db.query(
    `SELECT id, domain, website FROM companies
     WHERE client_id = $2 AND (LOWER(TRIM(name)) = LOWER(TRIM($1))
       OR ${COMPANY_IDENTITY_NAME_SQL} = $4
       OR LOWER(regexp_replace(regexp_replace(COALESCE(NULLIF(domain, ''), website, ''), '^https?://(www\\.)?|^www\\.', '', 'i'), '[/?:#].*$', '')) = $3)
     ORDER BY id FOR UPDATE`,
    [name, clientId, canonicalDomain, companyIdentityNameKey(name)]
  );
  if (existing.rows.length > 1) throw new Error('ambiguous_canonical_company');
  if (existing.rows.length) {
    const existingDomain = require('../utils/marketCompanyResolve').normalizeDomain(existing.rows[0].domain || existing.rows[0].website);
    if (existingDomain && canonicalDomain !== existingDomain) throw new Error('company_identity_domain_conflict');
    await db.query(`
      UPDATE companies
      SET business_name_short = COALESCE(NULLIF(business_name_short, ''), $1),
          business_name_short_confidence = COALESCE(NULLIF(business_name_short_confidence, ''), $2),
          business_name_short_flags = CASE
            WHEN COALESCE(array_length(business_name_short_flags, 1), 0) = 0 THEN $3::text[]
            ELSE business_name_short_flags
          END,
          updated_at = NOW()
      WHERE id = $4
        AND client_id = $5
    `, [
      shortName.business_name_short,
      shortName.confidence,
      shortName.flags,
      existing.rows[0].id,
      clientId,
    ]);
    return existing.rows[0].id;
  }

  const inserted = await db.query(
    `INSERT INTO companies (
       name, business_name_short, business_name_short_confidence, business_name_short_flags,
       domain, website, industry, location, client_id, created_at
     )
     VALUES ($1, $2, $3, $4::text[], $5, $6, $7, $8, $9, NOW())
     RETURNING id`,
    [
      name,
      shortName.business_name_short,
      shortName.confidence,
      shortName.flags,
      domain,
      websiteUrl,
      vertical,
      location,
      clientId,
    ]
  );
  return inserted.rows[0]?.id || null;
}

function promotionAdmissionContext(clientConfig, missionPayload) {
  const queueHygiene = require('../utils/scoutUnenrichedQueueHygiene');
  return queueHygiene.admissionContextFromConfig(clientConfig, missionPayload || {});
}

function mergeBuyerEvidenceTelemetry(left = {}, right = {}) {
  const merged = { ...left, reasonCounts: { ...(left.reasonCounts || {}) } };
  for (const key of [
    'candidatesDeferred', 'researchAttempted', 'pagesFetched', 'evidenceStatementsFound',
    'candidatesWithNewEvidence', 'qualificationReevaluated', 'qualificationPassed',
    'qualificationStillDeferred', 'qualificationRejected', 'durableEvidenceProduced',
    'durableEvidenceReused', 'proceededToVerification',
  ]) {
    merged[key] = Number(left[key] || 0) + Number(right[key] || 0);
  }
  for (const [reason, count] of Object.entries(right.reasonCounts || {})) {
    merged.reasonCounts[reason] = (merged.reasonCounts[reason] || 0) + count;
  }
  return merged;
}

function promotionServiceAreaMatch(record, clientConfig, missionPayload = null) {
  const admissionCtx = promotionAdmissionContext(clientConfig, missionPayload);
  const allowedCities = resolveMissionAllowedCities(admissionCtx);
  if (!allowedCities.length) return true;
  const inScope = isLocationInMissionGeography({
    location: record?.location,
    city: record?.city,
    allowedCities,
  });
  if (!inScope) return null;
  return matchedMissionCity({
    location: record?.location,
    city: record?.city,
    allowedCities,
  }) || true;
}

function babrunPromotionContactResolution({ enriched = {}, verification = {}, officialDomain = '' } = {}) {
  if (!enriched.email) return null;
  const { applyScoutEnrichment, babrunScoutContactEvidence } = require('../utils/babrunScoutContactEvidence');
  const sources = (Array.isArray(enriched.source) ? enriched.source : [enriched.source])
    .map(value => String(value || '').trim().toLowerCase());
  // The current waterfall returns one selected source. Mixed legacy discovery
  // provenance is not evidence that this address belongs to a named owner.
  const selectedSource = sources.length === 1 ? sources[0] : 'unattributed';
  // Retain the existing first-party website alias, still requiring exact site,
  // named ownership, selected address binding and consistent verification.
  const source = selectedSource === 'website_email' ? 'scraped' : selectedSource;
  const lead = applyScoutEnrichment({ source: [] }, enriched, source, 13, officialDomain);
  const evidence = babrunScoutContactEvidence({ lead, email: enriched.email, verification, officialDomain });
  const contactResolution = evidence.acquisitionMetadata.contactResolution;
  return {
    contactResolution: {
      ...contactResolution,
      scoutLearning: {
        pipeline: 'company_identity → official_domain → attributable_contact → verification → classification',
        outcome: contactResolution.finalState,
      },
    },
    sendableFounder: contactResolution.finalState === 'VERIFIED_FOUNDER_EMAIL',
  };
}

const refused = reason => ({promoted:false, recovered:false, reason});

async function sourceRow(db, expected, lock = false) {
  const {rows:[row]} = await db.query(`SELECT * FROM scout_unenriched
    WHERE client_id=$1 AND id=$2 ${lock ? 'FOR UPDATE' : ''}`,[expected.client_id,expected.id]);
  if (!row || String(row.notes || '').includes('| queue_terminal:')) return null;
  for (const key of ['company','domain','website_url','location','source','vertical','notes','place_id','city']) {
    if ((row[key] ?? null) !== (expected[key] ?? null)) return null;
  }
  return row;
}

// Only an exact queue reference may recover a previously committed prospect.
// A company/domain match by itself is insufficient to identify a person.
async function priorPromotion(db, record, lock = false) {
  const marker = 'from scout_unenriched (' + record.id + ')';
  const {rows} = await db.query(`SELECT p.*, c.domain AS bound_domain
    FROM prospects p JOIN companies c ON c.id=p.company_id AND c.client_id=p.client_id
    WHERE p.client_id=$1 AND strpos(lower(p.notes),lower($2))>0
    LIMIT 2 ${lock ? 'FOR UPDATE OF p, c' : ''}`,[record.client_id,marker]);
  if (!rows.length) return null;
  const row = rows[0];
  const eligibility = require('../utils/canonicalEmailEligibility');
  if (rows.length !== 1 || !eligibility.isCanonicallyOutboundEligible(row)
      || !row.enrichment_provenance?.email?.source || !row.verified_at
      || !row.email_verification_method
      || eligibility.normalizeDomain(row.bound_domain) !== eligibility.resolveOfficialEnrichmentDomain(record)
      || require('../utils/anchorOutreachReview').anchorOutreachReviewRequired(row,record.client_id)) {
    throw Error('ambiguous_prior_promotion');
  }
  return row;
}

async function promoteRecord(record, options = {}) {
  const db = options.db || pool;
  if (isQueuePromotion(record,db) &&
      Object.keys(options).some(k => !['db','loadClientConfig','enrich','verify'].includes(k))) {
    throw Error('queue_promotion_override');
  }
  // Never accept a caller-supplied pinned flag. The scheduled exception is
  // bound to both the original row and adapter in the private recovery scope.
  if (!record.id && require('../utils/canonicalEmailEligibility').resolveOfficialEnrichmentDomain(record))
    return refused('source_unavailable');
  if (typeof db.connect !== 'function' || !record.id) return withResearchProviderScope(record.client_id,
    () => promoteRecordScoped(record,{...options,pinned:false}));
  const client = await db.connect();
  // Leave capacity for the existing independent provider accounting pool
  // queries. A checked-out session must never wait on itself.
  if (db === pool && db.totalCount - db.idleCount >= db.options.max) {
    client.release();
    return refused('promotion_busy');
  }
  const key = 'scout-promotion:' + record.client_id + ':' + record.id;
  let locked = false, discard = false;
  const onError = () => { discard = true; };
  client.on('error', onError);
  try {
    // A session lock covers the provider interval without opening a transaction.
    locked = (await client.query('SELECT pg_try_advisory_lock(hashtextextended($1,0)) AS ok',[key])).rows[0].ok;
    if (!locked) return refused('promotion_busy');
    const source = await sourceRow(client,record);
    if (!source) return refused('source_unavailable');
    return await withResearchProviderScope(source.client_id, () => promoteRecordScoped(source,
      {...options,db:client, pinned:true}));
  } finally {
    if (locked) {
      try { await client.query('SELECT pg_advisory_unlock(hashtextextended($1,0))',[key]); }
      catch { discard = true; }
    }
    client.removeListener('error',onError);
    client.release(discard);
  }
}

async function loadAnchorMissionPayload(db, clientId) {
  if (Number(clientId) !== 10) return null;
  const row = (await db.query(`
    SELECT m.payload
    FROM acquisition_outbound_programs p
    JOIN acquisition_missions m ON m.id = p.source_mission_id AND m.tenant_id = p.tenant_id
    WHERE p.tenant_id = '10' AND p.mode <> 'revoked'
    ORDER BY p.authorized_at DESC NULLS LAST
    LIMIT 1
  `)).rows[0];
  return row?.payload || null;
}

async function promoteRecordScoped(record, {
  db = pool,
  pinned = false,
  enrich = runEnrichmentChain,
  verify = resolveEmailVerification,
  loadClientConfig = getClientConfig,
} = {}) {
  const queueHygiene = require('../utils/scoutUnenrichedQueueHygiene');
  const queueOnly = isQueuePromotion(record,db);
  if (record.notes?.startsWith(require('../utils/scoutEnrichmentEligibility').POLICY_INTAKE_PREFIX) && !queueOnly)
    return {promoted:false,recovered:false,emailVerified:false,reason:'autonomous_authority_required'};
  const domain = require('../utils/canonicalEmailEligibility').resolveOfficialEnrichmentDomain(record);
  if (!domain) return queueHygiene.finalizeScoutUnenrichedPromotion(db, record,
    { promoted: false, recovered: false, emailResolved: false, emailVerified: false, reason: 'official_company_domain_required' });

  const clientConfig = await loadClientConfig(record.client_id);
  if (!clientConfig) throw new Error(`Active client not found: ${record.client_id}`);
  const missionPayload = Number(record.client_id) === 10
    ? await loadAnchorMissionPayload(db, record.client_id)
    : null;
  const admissionCtx = promotionAdmissionContext(clientConfig, missionPayload);
  const contactResolutionIntent = resolveScoutContactResolutionIntent({
    clientId: record.client_id,
    admissionContext: admissionCtx,
  });
  if (Number(record.client_id) === 10) {
    const mismatch = queueHygiene.permanentMissionMismatch(record, clientConfig, missionPayload);
    if (mismatch) {
      return queueHygiene.finalizeScoutUnenrichedPromotion(db, record, {
        promoted: false, recovered: false, emailResolved: false, emailVerified: false, reason: mismatch,
      });
    }
  }
  const allowedServiceAreas = configuredServiceAreas(clientConfig);
  const serviceAreaMatch = promotionServiceAreaMatch(record, clientConfig, missionPayload);
  const missionAuthorizedCities = resolveMissionAllowedCities(admissionCtx);
  const geographyGateActive = missionAuthorizedCities.length > 0 || allowedServiceAreas.length > 0;
  if (geographyGateActive && serviceAreaMatch === null) {
    console.log(`[promoteUnenriched] Out-of-area location rejected: ${record.location || 'no location'}`);
    return queueHygiene.finalizeScoutUnenrichedPromotion(db, record, {
      promoted: false, recovered: false, emailResolved: false, emailVerified: false, reason: 'outside_geography',
    });
  }

  if (Number(record.client_id) === 10 && queueHygiene.hasGeographyReconsiderationPending(record)) {
    if (queueOnly) throw Error('queue_geography_pending');
    const consumed = await queueHygiene.consumeGeographyReconsideration(db, record);
    if (consumed) {
      record.notes = queueHygiene.appendGeographyReconsiderationConsumed(record.notes);
    }
  }

  const buyerEvidenceCompletion = require('../services/scoutFacilityBuyerEvidenceCompletion');
  // The supplement is evidence for qualification and CRM only. The source
  // lock and terminal marker must always use the unchanged admission row.
  let workingRecord = queueOnly
    ? require('../services/scoutQueueRecovery').promotionEvidence(record,db)
    : record;
  const pendingContact = buyerEvidenceCompletion.readPendingContactResolution(record.notes);
  let enriched = null;
  const prior = pinned ? await priorPromotion(db,record) : null;
  if (prior) {
    enriched = {email:prior.email,source:[prior.enrichment_provenance.email.source]};
  } else if (pendingContact?.email) {
    enriched = pendingContact;
  } else {
    if (!queueOnly)
      console.log(`[promoteUnenriched] Re-enriching ${record.company || domain} (${domain})...`);
    enriched = await enrich(
      domain,
      contactResolutionIntent.jobTitle,
      enrichmentOptionsFromIntent(contactResolutionIntent, {
        ownerEvidence: Number(record.client_id) === 13,
      }),
    );
  }
  const contactResolutionTelemetry = contactResolutionTelemetryFromEnriched(
    contactResolutionIntent,
    enriched,
    null,
  );
  if (!enriched?.email) {
    await db.query(`
      UPDATE scout_unenriched
      SET enrichment_attempts = enrichment_attempts + 1,
          last_attempt_at = NOW(),
          notes = COALESCE(notes, '') || ' | manual promote: still no email'
      WHERE id = $1 AND client_id=$2 AND COALESCE(notes,'') NOT LIKE '%| queue_terminal:%'
    `, [record.id,record.client_id]);
    console.log('[promoteUnenriched] No email found — record updated, not promoted.');
    return {
      promoted: false,
      recovered: false,
      emailResolved: false,
      emailVerified: false,
      reason: 'email_unresolved',
      contactResolutionTelemetry,
    };
  }

  const lead = {
    email: enriched.email,
    contact: enriched.contact || '',
    source: enriched.source || ['manual_promote'],
    url: record.website_url,
    client_id: record.client_id,
  };
  const paidVerificationBlock = queueHygiene.blockPaidVerificationBeforeBouncer(enriched.email);
  if (paidVerificationBlock) {
    return {
      promoted: false, recovered: false, emailResolved: true, emailVerified: false,
      reason: paidVerificationBlock.reason,
    };
  }
  let buyerEvidenceTelemetry = buyerEvidenceCompletion.emptyTelemetry();
  if (pendingContact?.email) buyerEvidenceTelemetry.durableEvidenceReused += 1;

  let verificationDeferral = queueHygiene.deferPaidVerificationBeforeBouncer(workingRecord);
  if (verificationDeferral && !verificationDeferral.terminalize
    && verificationDeferral.reason === 'qualification_evidence_deferred') {
    if (queueOnly) throw Error('queue_qualification_changed');
    const completion = await buyerEvidenceCompletion.attemptBuyerEvidenceCompletionBeforeBouncer(db, workingRecord, {
      admissionContext: promotionAdmissionContext(clientConfig, missionPayload),
      clientId: record.client_id,
    });
    buyerEvidenceTelemetry = mergeBuyerEvidenceTelemetry(buyerEvidenceTelemetry, completion.telemetry);
    if (completion.blocked) {
      return {
        promoted: false, recovered: false, emailResolved: true, emailVerified: false,
        reason: verificationDeferral.reason, buyerEvidenceCompletion: buyerEvidenceTelemetry,
      };
    }
    if (completion.notes && completion.notes !== workingRecord.notes) {
      workingRecord = { ...workingRecord, notes: completion.notes };
      await db.query(`
        UPDATE scout_unenriched SET notes = $3 WHERE id = $1 AND client_id = $2
      `, [workingRecord.id, workingRecord.client_id, workingRecord.notes]);
    }
    verificationDeferral = completion.deferral;
  }
  if (verificationDeferral?.terminalize) {
    return queueHygiene.finalizeScoutUnenrichedPromotion(db, workingRecord, {
      promoted: false, recovered: false, emailResolved: true, emailVerified: false,
      reason: verificationDeferral.reason,
      buyerEvidenceCompletion: buyerEvidenceTelemetry,
    });
  }
  if (verificationDeferral) {
    const deferNotes = buyerEvidenceCompletion.appendPendingContactResolution(workingRecord.notes, enriched);
    if (deferNotes !== workingRecord.notes) {
      await db.query(`
        UPDATE scout_unenriched SET notes = $3 WHERE id = $1 AND client_id = $2
      `, [workingRecord.id, workingRecord.client_id, deferNotes]);
    }
    return {
      promoted: false, recovered: false, emailResolved: true, emailVerified: false,
      reason: verificationDeferral.reason,
      buyerEvidenceCompletion: buyerEvidenceTelemetry,
    };
  }
  const verification = prior ? {
    emailVerified:true, emailStatus:prior.email_status, verifiedAt:prior.verified_at,
    emailVerificationMethod:prior.email_verification_method, doNotContact:false,
  } : await verify(enriched.email, { ...lead, scoutUnenrichedRecord: workingRecord, clientId: record.client_id });
  Object.assign(contactResolutionTelemetry, contactResolutionTelemetryFromEnriched(
    contactResolutionIntent,
    enriched,
    verification,
  ));
  if (enriched.contactResolutionTelemetry) {
    enriched.contactResolutionTelemetry.emailVerified = contactResolutionTelemetry.emailVerified;
  }
  if (verification.verificationBlocked) {
    return {
      promoted: false, recovered: false, emailResolved: true, emailVerified: false,
      reason: verification.reason || 'verification_blocked',
    };
  }
  if (verification.reject) {
    console.log(`[promoteUnenriched] Email rejected (${verification.rejectReason}) — not promoted.`);
    return { promoted: false, recovered: false, emailResolved: true, emailVerified: false, reason: verification.rejectReason || 'verification_rejected' };
  }

  const discoveryMethod = record.source || 'manual_promote';
  const vertical = normalizeVertical(record.vertical) || 'unknown';
  const enrichmentProvenance = require('../utils/canonicalEmailEligibility').stampEmailProvenance({},
    (enriched.source || []).join('+'), { source_url: enriched.sourceUrl || null,
      verifier: verification.emailVerificationMethod, status: verification.emailStatus,
      resolved_at: new Date().toISOString() });
  // Read the same bounded marker used by the gate. Later note markers
  // (including pending contact details) are not part of business evidence.
  const businessEvidence = queueHygiene.parseNotesPayload(workingRecord.notes, 'business_evidence');
  if (businessEvidence) enrichmentProvenance.business = businessEvidence;
  const babrunResolution = Number(record.client_id) === 13
    ? babrunPromotionContactResolution({ enriched, verification, officialDomain: domain })
    : null;
  const contactReason = Number(record.client_id) === 10 && require('../utils/governedContactEligibility').governedContactDataReason({
    client_id: record.client_id, domain, email: enriched.email,
    email_verified: verification.emailVerified, email_status: verification.emailStatus,
    do_not_contact: verification.doNotContact, enrichment_provenance: enrichmentProvenance,
  });
  if (contactReason) return { promoted: false, recovered: false, emailResolved: true,
    emailVerified: verification.emailVerified === true, reason: contactReason };
  if (!pinned && !queueOnly) throw Error('promotion_requires_pinned_pool');
  // The scheduled path already owns a fenced transaction and a prepared
  // schema. Its final authority check, decision and handoff must precede commit.
  if (queueOnly) {
    await require('../utils/preparedRuntimeSchema').requireColumns(db, 'companies', [
      'business_name_short', 'business_name_short_confidence', 'business_name_short_flags',
    ]);
  } else {
    await ensureBusinessNameShortColumns(db);
    await db.query('BEGIN');
  }
  let expectedCompany;
  try {
    const locked = await sourceRow(db,queueOnly ? record : workingRecord,true);
    if (!locked) throw Error('promotion_source_changed');
    const result = await persist();
    if (!result.promoted && !result.recovered) {
      if (!queueOnly) await db.query('ROLLBACK');
      return result;
    }
    const bound = await db.query(`SELECT p.id FROM prospects p JOIN companies c
      ON c.id=p.company_id AND c.client_id=p.client_id
      WHERE p.id=$1 AND p.client_id=$2 AND lower(p.email)=lower($3)
      AND p.company_id=$4 AND p.do_not_contact IS NOT TRUE FOR UPDATE OF p,c`,
      [result.prospectId,record.client_id,enriched.email,expectedCompany]);
    if (bound.rowCount !== 1 || !await queueHygiene.terminalizeEnrichmentQueueRow(
      db,locked,'canonical_promotion',{prospectId:result.prospectId})) throw Error('promotion_completion_failed');
    if (!queueOnly) await db.query('COMMIT');
    return result;
  } catch (err) {
    if (!queueOnly) await db.query('ROLLBACK');
    throw err;
  }

  async function persist() {
    if (Number(record.client_id) === 10) {
      const store = new (require('../services/governedOutboundStore').GovernedOutboundStore)(db, '10');
      const entry = { company: record.company, domain, email: enriched.email };
      const owned = await store.candidateOwnership(entry);
      const suppressed = !owned && await store.suppression(entry);
      if (owned || suppressed) return { promoted: false, recovered: false, emailResolved: true,
        emailVerified: verification.emailVerified === true, reason: owned || suppressed };
    }
    if (prior) {
      const current = await priorPromotion(db,record,true);
      if (current?.id !== prior.id || current.email !== prior.email || current.company_id !== prior.company_id)
        throw Error('prior_promotion_changed');
      expectedCompany = current.company_id;
      const identities = await db.query('SELECT id FROM prospects WHERE lower(email)=lower($1) LIMIT 2 FOR UPDATE',[prior.email]);
      if (identities.rowCount !== 1 || identities.rows[0].id !== prior.id) throw Error('ambiguous_email_identity');
      return {promoted:false,recovered:true,prospectId:prior.id,emailResolved:true,emailVerified:true,
        reason:'existing_canonical_recovered'};
    }
    const companyId = await writeCompany({
      name: record.company || domain,
      domain,
      websiteUrl: record.website_url,
      vertical: record.vertical,
      location: record.location,
      clientId: record.client_id,
    }, db);
    if (!companyId) throw new Error('Unable to create company row');

    expectedCompany = companyId;
    // ON CONFLICT(email) is case-sensitive. Do not create a second spelling
    // of the same canonical address, including across tenant boundaries.
    await db.query('SELECT pg_advisory_xact_lock(hashtext($1))',['scout-email:'+enriched.email.toLowerCase()]);
    const matches = await db.query(`SELECT email AS matching_email FROM prospects
      WHERE lower(email)=lower($1) LIMIT 2 FOR UPDATE`, [enriched.email]);
    if (matches.rows.length > 1) throw Error('ambiguous_email_identity');
    const insert = matches.rows.length ? {rows:[]} : await db.query(`
      INSERT INTO prospects (
        company_id, first_name, last_name, email, phone, status, source, icp_score, notes, vertical,
        client_id, service_area_match, discovery_method, website_url,
        email_verified, email_verification_method, verified_at, do_not_contact,
        email_status, verifier_response, verifier_checked_at, enrichment_provenance,
        acquisition_metadata${queueOnly ? ', ao_outreach_review_required' : ''}
      ) VALUES ($1, NULL, NULL, $2, NULL, 'cold', 'scout', 70, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14::jsonb, $15, $16::jsonb, $17::jsonb${queueOnly ? ", FALSE" : ""})
      ON CONFLICT (email) DO NOTHING
      RETURNING id
    `, [
      companyId,
      enriched.email,
      verification.note || `Promoted from scout_unenriched (${record.id})`,
      vertical,
      record.client_id,
      serviceAreaMatch,
      discoveryMethod,
      record.website_url,
      verification.emailVerified,
      verification.emailVerificationMethod,
      verification.verifiedAt,
      verification.doNotContact,
      verification.emailStatus,
      JSON.stringify(verification.verifierResponse || null),
      verification.verifierCheckedAt,
      JSON.stringify(enrichmentProvenance),
      JSON.stringify(babrunResolution ? { contactResolution: babrunResolution.contactResolution } : {}),
    ]);

    if (!insert.rows.length) {
      if (queueOnly) throw Object.assign(Error('scout_queue_conflict'), {code:'scout_queue_conflict'});
      const existing = await db.query(
        `SELECT id, company_id, client_id, do_not_contact, email_verified, email_status, enrichment_provenance,
           (to_jsonb(prospects)->>'ao_outreach_review_required')::boolean AS ao_outreach_review_required
         FROM prospects
         WHERE lower(email) = lower($1)
         LIMIT 2 FOR UPDATE`,
        [enriched.email]
      );
      if (existing.rows.length > 1) throw Error('ambiguous_email_identity');
      const row = existing.rows[0];
      if (!row || Number(row.client_id) !== Number(record.client_id)) {
        return { promoted: false, recovered: false, emailResolved: true, emailVerified: verification.emailVerified === true, reason: 'email_owned_elsewhere' };
      }
      if (String(row.company_id) !== String(companyId)) return { promoted: false, recovered: false,
        emailResolved: true, emailVerified: verification.emailVerified === true, reason: 'email_company_binding_mismatch' };
      if (require('../utils/anchorOutreachReview').anchorOutreachReviewRequired(row, record.client_id)) {
        return { promoted: false, recovered: false, emailResolved: true,
          emailVerified: verification.emailVerified === true, reason: 'outreach_review_required' };
      }
      if (row.do_not_contact === true) {
        return { promoted: false, recovered: false, emailResolved: true, emailVerified: verification.emailVerified === true, reason: 'existing_dnc' };
      }
      if (verification.emailVerified === true) {
        const updated = await db.query(`
          UPDATE prospects
          SET email_verified = $2,
              email_verification_method = $3,
              verified_at = $4,
              email_status = $5,
              verifier_response = $6::jsonb,
              verifier_checked_at = $7,
              notes = COALESCE(notes, '') || $8,
              enrichment_provenance = $10::jsonb,
              acquisition_metadata = COALESCE(acquisition_metadata, '{}'::jsonb) || $11::jsonb
          WHERE id = $1 AND client_id = $9
        `, [
          row.id,
          verification.emailVerified,
          verification.emailVerificationMethod,
          verification.verifiedAt,
          verification.emailStatus,
          JSON.stringify(verification.verifierResponse || null),
          verification.verifierCheckedAt,
          ` | recovered by Scout replenishment from scout_unenriched (${record.id})`,
          record.client_id,
          JSON.stringify(require('../utils/canonicalEmailEligibility').stampEmailProvenance(
            { ...row.enrichment_provenance, ...enrichmentProvenance }, (enriched.source || []).join('+'), enrichmentProvenance.email)),
          JSON.stringify(babrunResolution ? { contactResolution: babrunResolution.contactResolution } : {}),
        ]);
        if (updated.rowCount !== 1) throw Error('promotion_update_failed');
      }
      return {
        promoted: false,
        recovered: true,
        prospectId: row.id,
        emailResolved: true,
        emailVerified: verification.emailVerified === true || row.email_verified === true,
        reason: 'existing_canonical_recovered',
      };
    }

    return {
      promoted: true,
      recovered: false,
      prospectId: insert.rows[0].id,
      emailResolved: true,
      emailVerified: verification.emailVerified === true,
      contactResolutionTelemetry,
    };
  }
}

async function run() {
  const domain = parseArg('domain');
  const company = parseArg('company');
  if (!domain && !company) {
    console.error('Usage: node scripts/promoteUnenriched.js --domain=example.com OR --company="Business Name"');
    process.exit(1);
  }

  await ensureScoutUnenrichedTable();
  await ensureEmailVerificationColumns();

  const record = await findUnenrichedRecord({ domain, company });
  if (!record) {
    console.error('[promoteUnenriched] No matching scout_unenriched record found.');
    process.exit(1);
  }

  const result = await promoteRecord(record);
  process.exit(result.promoted || result.recovered ? 0 : 2);
}

module.exports = {
  promoteRecord,
  promotionServiceAreaMatch,
  promotionAdmissionContext,
  loadAnchorMissionPayload,
  findOrCreateCompanyForClient,
  babrunPromotionContactResolution,
};

if (require.main === module) {
  run().catch(err => {
    console.error('[promoteUnenriched] Fatal:', err.message);
    process.exit(1);
  });
}
