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
      WHERE LOWER(domain) = LOWER($1)
      ORDER BY last_attempt_at DESC
      LIMIT 1
    `, [domain]);
    if (rows.length) return rows[0];
  }
  if (company) {
    const { rows } = await pool.query(`
      SELECT * FROM scout_unenriched
      WHERE LOWER(TRIM(company)) = LOWER(TRIM($1))
      ORDER BY last_attempt_at DESC
      LIMIT 1
    `, [company]);
    if (rows.length) return rows[0];
  }
  return null;
}

async function findOrCreateCompanyForClient({ name, domain, websiteUrl, vertical, location, clientId }, db = pool, inTransaction = false) {
  // Pool-level DDL must commit before checkout/BEGIN (also safe with pool max=1).
  // The recursive transaction-client call only reads the now-visible columns.
  await ensureBusinessNameShortColumns(db);
  // Serialize canonical company creation across concurrent replenishment runs.
  if (!inTransaction && typeof db.connect === 'function') {
    const client = await db.connect();
    try {
      await client.query('BEGIN');
      const id = await findOrCreateCompanyForClient({ name, domain, websiteUrl, vertical, location, clientId }, client, true);
      await client.query('COMMIT');
      return id;
    } catch (error) { await client.query('ROLLBACK'); throw error; }
    finally { client.release(); }
  }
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
     ORDER BY id`,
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

async function promoteRecord(record, options = {}) {
  return withResearchProviderScope(record.client_id, () => promoteRecordScoped(record, options));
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
    const consumed = await queueHygiene.consumeGeographyReconsideration(db, record);
    if (consumed) {
      record.notes = queueHygiene.appendGeographyReconsiderationConsumed(record.notes);
    }
  }

  const buyerEvidenceCompletion = require('../services/scoutFacilityBuyerEvidenceCompletion');
  let workingRecord = record;
  const pendingContact = buyerEvidenceCompletion.readPendingContactResolution(record.notes);
  let enriched = null;
  if (pendingContact?.email) {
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
      WHERE id = $1
    `, [record.id]);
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
  const verification = await verify(enriched.email, { ...lead, scoutUnenrichedRecord: workingRecord, clientId: record.client_id });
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
  if (Number(record.client_id) === 10) {
    const store = new (require('../services/governedOutboundStore').GovernedOutboundStore)(db, '10');
    const entry = { company: record.company, domain, email: enriched.email };
    const owned = await store.candidateOwnership(entry);
    const suppressed = !owned && await store.suppression(entry);
    if (owned || suppressed) return { promoted: false, recovered: false, emailResolved: true,
      emailVerified: verification.emailVerified === true, reason: owned || suppressed };
  }
  const companyId = await findOrCreateCompanyForClient({
    name: record.company || domain,
    domain,
    websiteUrl: record.website_url,
    vertical: record.vertical,
    location: record.location,
    clientId: record.client_id,
  }, db);
  if (!companyId) throw new Error('Unable to create company row');

  // The site-wide review flag is also used for legacy imports. Managed
  // databases can have a nullable column with no default. Only a fresh insert
  // in the private, admitted queue transaction can state it is not an import.
  // A conflicting row and any held company peers retain their review state.
  const insert = await db.query(`
    INSERT INTO prospects (
      company_id, first_name, last_name, email, phone, status, source, icp_score, notes, vertical,
      client_id, service_area_match, discovery_method, website_url,
      email_verified, email_verification_method, verified_at, do_not_contact,
      email_status, verifier_response, verifier_checked_at, enrichment_provenance,
      acquisition_metadata${queueOnly ? ', ao_outreach_review_required' : ''}
    ) VALUES ($1, NULL, NULL, $2, NULL, 'cold', 'scout', 70, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14::jsonb, $15, $16::jsonb, $17::jsonb${queueOnly ? ', FALSE' : ''})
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
       LIMIT 1`,
      [enriched.email]
    );
    const row = existing.rows[0];
    if (!row || Number(row.client_id) !== Number(record.client_id)) {
      await db.query(`
        UPDATE scout_unenriched
        SET enrichment_attempts = enrichment_attempts + 1,
            last_attempt_at = NOW(),
            notes = COALESCE(notes, '') || ' | email already owned by another tenant'
        WHERE id = $1
      `, [record.id]);
      console.log('[promoteUnenriched] Prospect already exists for this email.');
      return { promoted: false, recovered: false, emailResolved: true, emailVerified: verification.emailVerified === true, reason: 'email_owned_elsewhere' };
    }
    if (String(row.company_id) !== String(companyId)) return { promoted: false, recovered: false,
      emailResolved: true, emailVerified: verification.emailVerified === true, reason: 'email_company_binding_mismatch' };
    if (require('../utils/anchorOutreachReview').anchorOutreachReviewRequired(row, record.client_id)) {
      return { promoted: false, recovered: false, emailResolved: true,
        emailVerified: verification.emailVerified === true, reason: 'outreach_review_required' };
    }
    if (row.do_not_contact === true) {
      await db.query(`
        UPDATE scout_unenriched
        SET enrichment_attempts = enrichment_attempts + 1,
            last_attempt_at = NOW(),
            notes = COALESCE(notes, '') || ' | existing canonical prospect is DNC'
        WHERE id = $1
      `, [record.id]);
      return { promoted: false, recovered: false, emailResolved: true, emailVerified: verification.emailVerified === true, reason: 'existing_dnc' };
    }
    if (verification.emailVerified === true) {
      await db.query(`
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
    }
    await db.query('DELETE FROM scout_unenriched WHERE id = $1', [record.id]);
    console.log(`[promoteUnenriched] Recovered existing prospect ${row.id} (${enriched.email})`);
    return {
      promoted: false,
      recovered: true,
      prospectId: row.id,
      emailResolved: true,
      emailVerified: verification.emailVerified === true || row.email_verified === true,
      reason: 'existing_canonical_recovered',
    };
  }

  if (queueOnly) {
    const marker = queueHygiene.appendQueueTerminalNote(workingRecord.notes, {
      version:'queue-terminal-v1', reason:'promoted', prospectId:insert.rows[0].id,
    });
    const result = await db.query("UPDATE scout_unenriched SET notes=$2, last_attempt_at=NOW(), enrichment_attempts=COALESCE(enrichment_attempts,0)+1 WHERE client_id=10 AND id=$1 AND source='max_buffer_replenishment'", [record.id,marker]);
    if (result.rowCount !== 1) throw Error('queue_contact_lost');
  } else await db.query('DELETE FROM scout_unenriched WHERE id = $1', [record.id]);
  if (!queueOnly) console.log(`[promoteUnenriched] Promoted prospect ${insert.rows[0].id} (${enriched.email})`);
  return {
    promoted: true,
    recovered: false,
    prospectId: insert.rows[0].id,
    emailResolved: true,
    emailVerified: verification.emailVerified === true,
    contactResolutionTelemetry,
  };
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
