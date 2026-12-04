'use strict';
// Historical recovery for a false durable page_provider_failure: reuse persisted
// raw_results and tenant place observations, detail-only when needed, current
// admission rules. Never issues Text Search; never mutates the blocked page row.

const { PLAN_VERSION } = require('./scoutQueryCheckpoints');
const { createCandidateTicketStore } = require('./scoutCandidateTickets');
const { claimedCompanies, candidateTicketDependencyKey } = require('./scoutCandidateTicketDispatch');
const { businessObservation, createTenantDiscoveryMemory } = require('./scoutTenantDiscoveryMemory');
const { normalizeDomain } = require('../packages/capabilities/discovery/providers/PlacesProvider');
const { legacyPlaceDetails } = require('../utils/placesApi');
const { withResearchProviderScope, assertResearchProviderAllowed } = require('../utils/anchorResearchProviderPause');
const { GovernedOutboundStore } = require('./governedOutboundStore');
const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { PLACES_FEATURES, withPlacesContext } = require('../utils/placesCostAttribution');

const TENANT = '10';
const EVENT_TYPE = 'scout_false_page_provider_recovery';
const PINNED_ROOT_QUERY_KEY = '7e5d0f5fa95be5be948184e0d6538d3cd9d34b1f9be4d4a0f0e1062862c0d739';
const PLACE_DETAILS_FIELDS =
  'name,formatted_address,formatted_phone_number,website,place_id,type,address_component,business_status';
const HEX64 = /^[a-f0-9]{64}$/;
const PROGRAM_AUTHORITY_COLUMNS = 'id,tenant_id,source_mission_id,policy,policy_hash,scope_hash,authorized_by,authorized_at,mode';

const fail = code => { throw Object.assign(Error(code), { code, retryAllowed: false }); };

function recoveryKey(binding) {
  return `${binding.tenantId}:${binding.searchFingerprint}:${binding.queryKey}:${binding.pageIndex}`;
}

function bindingFromInput(input = {}) {
  const tenantId = String(input.tenantId ?? TENANT);
  if (tenantId !== TENANT) fail('false_page_recovery_tenant_not_authorized');
  const rootQueryKey = String(input.rootQueryKey ?? PINNED_ROOT_QUERY_KEY);
  const queryKey = String(input.queryKey ?? rootQueryKey);
  const pageIndex = Number(input.pageIndex ?? 0);
  if (!HEX64.test(rootQueryKey) || !HEX64.test(queryKey) || !Number.isInteger(pageIndex) || pageIndex !== 0) {
    fail('false_page_recovery_binding_invalid');
  }
  if (queryKey !== rootQueryKey) fail('false_page_recovery_binding_invalid');
  return { tenantId, rootQueryKey, queryKey, pageIndex };
}

function assertSendingRemainsDisabled(program) {
  if (process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED === 'true' && program?.mode === 'active') {
    fail('false_page_recovery_sending_must_remain_disabled');
  }
}

async function transaction(pool, work) {
  const client = await pool.connect();
  let committing = false;
  let broken = false;
  try {
    await client.query('BEGIN');
    await client.query("SET LOCAL lock_timeout='2s'");
    await client.query("SET LOCAL statement_timeout='30s'");
    const result = await work(client);
    committing = true;
    await client.query('COMMIT');
    committing = false;
    return result;
  } catch (error) {
    try { await client.query('ROLLBACK'); } catch { broken = true; }
    if (committing) fail('false_page_recovery_commit_uncertain');
    throw error;
  } finally {
    client.release(broken || committing);
  }
}

function observationSufficient(candidate, { requireWebsite }) {
  const observed = businessObservation(candidate);
  if (!observed) return false;
  if (requireWebsite && !observed.website) return false;
  return true;
}

function rawHitFromObservation(observed, queryText) {
  return {
    ...observed,
    companyName: observed.companyName,
    industry: queryText,
    discoveryQuery: queryText,
    source: 'google_places',
    detailsReused: true,
  };
}

function rawHitFromDetails(details, rawRow, queryText) {
  const website = details?.website || null;
  return {
    companyName: details?.name || rawRow?.name || 'Unknown',
    website: website ? normalizeDomain(website) : null,
    phone: details?.formatted_phone_number || null,
    address: details?.formatted_address || rawRow?.formatted_address || '',
    placeId: details?.place_id || rawRow?.place_id,
    placeTypes: details?.types || rawRow?.types || [],
    googleRating: details?.rating ?? null,
    source: 'google_places',
    industry: queryText,
    discoveryQuery: queryText,
    snippet: '',
  };
}

async function loadBlockedPage(db, binding) {
  const { rows } = await db.query(`SELECT p.tenant_id,p.search_fingerprint,p.query_key,p.root_query_key,p.page_index,p.state,
    p.blocked_reason,p.raw_results,p.created_at,o.query_text
    FROM scout_query_pages p
    LEFT JOIN scout_tenant_query_owners o
      ON o.tenant_id=p.tenant_id AND o.root_query_key=p.root_query_key
    WHERE p.tenant_id=$1 AND p.root_query_key=$2 AND p.query_key=$3 AND p.page_index=$4`,
  [binding.tenantId, binding.rootQueryKey, binding.queryKey, binding.pageIndex]);
  const page = rows[0];
  if (!page) fail('false_page_recovery_page_not_found');
  if (page.state !== 'blocked' || page.blocked_reason !== 'page_provider_failure') {
    fail('false_page_recovery_page_not_eligible');
  }
  const rawResults = Array.isArray(page.raw_results) ? page.raw_results : [];
  if (!rawResults.length) fail('false_page_recovery_raw_results_missing');
  return { ...page, rawResults };
}

async function resolveProgramSource(db, fingerprint) {
  const { scoutSearchFingerprint, sourceScope } = require('./maxOutboundControlLoop');
  const programs = (await db.query(`SELECT ${PROGRAM_AUTHORITY_COLUMNS} FROM acquisition_outbound_programs
    WHERE tenant_id=$1 AND mode<>'revoked' ORDER BY authorized_at DESC`, [TENANT])).rows;
  for (const program of programs) {
    const source = (await db.query(`SELECT id,objective,target_segment,payload FROM acquisition_missions
      WHERE tenant_id=$1 AND id=$2`, [TENANT, program.source_mission_id])).rows[0];
    if (!source || program.source_mission_id !== source.id) continue;
    if (scoutSearchFingerprint(program, source) === fingerprint) {
      return { program, source, scope: sourceScope(source) };
    }
  }
  fail('false_page_recovery_source_not_resolved');
}

async function countObservedOnRaw(db, page) {
  const { rows } = await db.query(`SELECT count(*)::int AS n FROM scout_tenant_place_observations obs
    WHERE obs.tenant_id=$1 AND obs.search_fingerprint=$2 AND obs.state='observed'
      AND obs.place_id IN (
        SELECT elem->>'place_id' FROM jsonb_array_elements($3::jsonb) elem WHERE elem ? 'place_id'
      )`, [page.tenant_id, page.search_fingerprint, JSON.stringify(page.rawResults)]);
  return rows[0]?.n || 0;
}

function createObservationLoader(pool, searchFingerprint) {
  return async placeId => {
    const record = (await pool.query(`SELECT state,candidate,observed_at FROM scout_tenant_place_observations
      WHERE tenant_id=$1 AND place_id=$2 AND search_fingerprint=$3`, [TENANT, placeId, searchFingerprint])).rows[0];
    if (!record || record.state !== 'observed') return null;
    const candidate = businessObservation(record.candidate);
    if (!candidate || candidate.placeId !== placeId) return null;
    return { candidate, observedAt: record.observed_at };
  };
}

async function loadExistingRecoveryEvent(store, key) {
  return store.one(`SELECT id,event_type,payload,created_at FROM acquisition_outbound_events
    WHERE tenant_id=$1 AND event_type=$2 AND id=$3`, [TENANT, EVENT_TYPE, hash([EVENT_TYPE, key])]);
}

async function enrichRawPlaces({
  page, queryText, requireWebsite, loadKnown, memory, apiKey, fetchImpl, placesApiDeps, apply,
  missionId, onDetailAttempt,
}) {
  const counts = {
    rawPlaceIds: 0,
    observationsReused: 0,
    detailsWouldFetch: 0,
    detailsFetched: 0,
    detailFetchFailed: 0,
    candidatesBuilt: 0,
    textSearchCalls: 0,
  };
  const candidates = [];
  const unresolved = [];
  counts.rawPlaceIds = page.rawResults.length;

  for (const rawRow of page.rawResults) {
    const placeId = rawRow?.place_id;
    if (!placeId) {
      unresolved.push({ placeId: null, reason: 'missing_place_id' });
      continue;
    }

    let hit = null;
    const known = await loadKnown(placeId);
    if (known && observationSufficient(known.candidate, { requireWebsite })) {
      hit = rawHitFromObservation(known.candidate, queryText);
      counts.observationsReused += 1;
    } else if (!apply) {
      counts.detailsWouldFetch += 1;
      continue;
    } else {
      assertResearchProviderAllowed('google_places', TENANT);
      onDetailAttempt?.('place_details');
      let traced;
      try {
        traced = await withPlacesContext({
          tenantId: TENANT,
          missionId,
          executionId: recoveryKey({
            tenantId: TENANT,
            searchFingerprint: page.search_fingerprint,
            queryKey: page.query_key,
            pageIndex: page.page_index,
          }).slice(0, 120),
          triggerMode: 'operator',
          feature: 'Discovery',
          caller: 'ScoutFalsePageProviderRecovery',
        }, () => legacyPlaceDetails({
          placeId,
          fields: PLACE_DETAILS_FIELDS,
          apiKey,
          fetchImpl,
          useCache: false,
          deferRecord: true,
          record: {
            caller: 'ScoutFalsePageProviderRecovery',
            feature: PLACES_FEATURES.DISCOVERY,
            providerId: 'google_places',
          },
        }, placesApiDeps));
        counts.detailsFetched += 1;
      } catch (error) {
        counts.detailFetchFailed += 1;
        unresolved.push({ placeId, reason: error.code || 'detail_fetch_failed' });
        continue;
      }
      if (!traced?.ok) {
        counts.detailFetchFailed += 1;
        unresolved.push({ placeId, reason: traced?.googleStatus ? `google_places_status_${traced.googleStatus}` : 'detail_empty' });
        if (typeof traced?.commitRecord === 'function') await traced.commitRecord({ businessesReturned: 0, businessesAccepted: 0 });
        continue;
      }
      const details = traced.data?.result || null;
      if (!details) {
        counts.detailFetchFailed += 1;
        unresolved.push({ placeId, reason: 'detail_empty' });
        continue;
      }
      if (typeof traced.commitRecord === 'function') {
        await traced.commitRecord({
          businessesReturned: 1,
          businessesAccepted: details.website ? 1 : 0,
          candidatesCreated: details.website ? 1 : 0,
        });
      }
      hit = rawHitFromDetails(details, rawRow, queryText);
      if (memory && details.place_id === placeId) {
        const claim = await memory.claimPlace(placeId);
        if (claim.kind === 'fetch') await memory.finishPlace(claim, hit);
      }
    }

    if (!hit) continue;
    if (requireWebsite && !hit.website) {
      unresolved.push({ placeId, reason: 'website_required' });
      continue;
    }
    candidates.push(hit);
    counts.candidatesBuilt += 1;
  }

  return { candidates, counts, unresolved };
}

async function stageRecoveryCheckpoint(db, page, candidates) {
  const prior = (await db.query(`SELECT state FROM scout_query_checkpoints
    WHERE tenant_id=$1 AND search_fingerprint=$2 AND query_key=$3 FOR UPDATE`,
  [TENANT, page.search_fingerprint, page.query_key])).rows[0];
  if (prior?.state === 'handled') fail('false_page_recovery_checkpoint_already_handled');
  if (!prior) {
    const inserted = await db.query(`INSERT INTO scout_query_checkpoints
      (tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
      VALUES ($1,$2,$3,$4,'fetched',$5::jsonb) ON CONFLICT DO NOTHING RETURNING query_key`,
    [TENANT, page.search_fingerprint, page.query_key, PLAN_VERSION, JSON.stringify(candidates)]);
    if (!inserted.rows.length) fail('false_page_recovery_checkpoint_conflict');
    return;
  }
  if (prior.state !== 'fetched') fail('false_page_recovery_checkpoint_conflict');
  await db.query(`UPDATE scout_query_checkpoints SET candidates=$4::jsonb
    WHERE tenant_id=$1 AND search_fingerprint=$2 AND query_key=$3 AND state='fetched'`,
  [TENANT, page.search_fingerprint, page.query_key, JSON.stringify(candidates)]);
}

async function planRecovery(pool, options = {}) {
  const binding = bindingFromInput(options);
  const page = await loadBlockedPage(pool, binding);
  const authority = await resolveProgramSource(pool, page.search_fingerprint);
  const store = new GovernedOutboundStore(pool, TENANT);
  const key = recoveryKey({ ...binding, searchFingerprint: page.search_fingerprint });
  const prior = await loadExistingRecoveryEvent(store, key);
  const observedOnRaw = await countObservedOnRaw(pool, page);
  const loadKnown = createObservationLoader(pool, page.search_fingerprint);
  const preview = await enrichRawPlaces({
    page,
    queryText: page.query_text || 'Restaurant Manchester NH',
    requireWebsite: true,
    loadKnown,
    apply: false,
  });
  const checkpoint = (await pool.query(`SELECT state FROM scout_query_checkpoints
    WHERE tenant_id=$1 AND search_fingerprint=$2 AND query_key=$3`,
  [TENANT, page.search_fingerprint, page.query_key])).rows[0];

  return {
    mode: 'dry_run',
    binding,
    recoveryKey: key,
    page: {
      state: page.state,
      blockedReason: page.blocked_reason,
      createdAt: page.created_at,
      queryText: page.query_text,
      rawPlaceCount: page.rawResults.length,
      observedPlacesOnRaw: observedOnRaw,
    },
    authority: {
      programId: authority.program.id,
      missionId: authority.source.id,
      fingerprint: page.search_fingerprint,
    },
    checkpointState: checkpoint?.state || null,
    priorRecovery: prior ? { eventId: prior.id, createdAt: prior.created_at, payload: prior.payload } : null,
    counts: preview.counts,
    unresolved: preview.unresolved,
    wouldBuildCandidates: preview.candidates.length,
    historicalFailurePreserved: true,
  };
}

async function applyRecovery(pool, options = {}) {
  const binding = bindingFromInput(options);
  const apiKey = options.apiKey || process.env.GOOGLE_PLACES_KEY || '';
  const fetchImpl = options.fetchImpl || (typeof fetch === 'function' ? fetch.bind(globalThis) : null);
  if (!apiKey || !fetchImpl) fail('false_page_recovery_places_deps_required');
  const placesApiDeps = options.placesApiDeps || { db: pool, existingSchemaOnly: true, strictAttribution: true };

  return withResearchProviderScope(TENANT, async () => {
    const page = await loadBlockedPage(pool, binding);
    const authority = await resolveProgramSource(pool, page.search_fingerprint);
    assertSendingRemainsDisabled(authority.program);
    const store = new GovernedOutboundStore(pool, TENANT);
    const key = recoveryKey({ ...binding, searchFingerprint: page.search_fingerprint });
    const existing = await loadExistingRecoveryEvent(store, key);
    if (existing?.payload?.status === 'completed') {
      return { mode: 'apply', idempotent: true, recoveryKey: key, ...existing.payload };
    }

    const providerCalls = [];
    const memory = createTenantDiscoveryMemory({ pool, tenantId: TENANT, fingerprint: page.search_fingerprint });
    await memory.assertReady();
    const loadKnown = createObservationLoader(pool, page.search_fingerprint);

    const enriched = await enrichRawPlaces({
      page,
      queryText: page.query_text || 'Restaurant Manchester NH',
      requireWebsite: true,
      loadKnown,
      memory,
      apiKey,
      fetchImpl,
      placesApiDeps,
      apply: true,
      missionId: authority.source.id,
      onDetailAttempt: endpoint => providerCalls.push(endpoint),
    });
    if (providerCalls.some(call => call !== 'place_details')) fail('false_page_recovery_text_search_forbidden');

    const tickets = createCandidateTicketStore({ pool, tenantId: TENANT, fingerprint: page.search_fingerprint, lockTimeoutMs: 2000 });
    await tickets.assertReady();
    const loop = require('./maxOutboundControlLoop');
    const cities = loop.resolveScoutRampAllowedCities(authority.scope);
    const dependencyKey = candidateTicketDependencyKey({ tenantId: TENANT, program: authority.program, source: authority.source });
    const ownership = new GovernedOutboundStore(pool, TENANT);

    await transaction(pool, async db => {
      const locked = (await db.query(`SELECT state,blocked_reason FROM scout_query_pages
        WHERE tenant_id=$1 AND search_fingerprint=$2 AND query_key=$3 FOR SHARE`,
      [TENANT, page.search_fingerprint, page.query_key])).rows[0];
      if (locked?.state !== 'blocked' || locked?.blocked_reason !== 'page_provider_failure') {
        fail('false_page_recovery_page_changed');
      }
      await stageRecoveryCheckpoint(db, page, enriched.candidates);
    });

    await tickets.transferQuery(page.query_key);
    const claims = await tickets.claimDue({ dependencyKey, limit: 100, exclusiveQueryKey: page.query_key });
    const pass = {
      renew: refs => tickets.renew(refs).then(() => true),
      finish: (refs, outcome, write) => tickets.finish(refs, { ...outcome, dependencyKey }, write),
    };
    const admission = await loop._test.persistDiscoveredCompanies(pool, ownership, {
      tenantId: TENANT,
      companies: claimedCompanies(claims, TENANT).map(row => ({
        ...row,
        name: row.name || row.companyName,
        location: row.location || row.address,
      })),
      scoutContext: {
        scope: authority.scope,
        source: authority.source,
        allowedCities: cities,
        serviceAreas: cities,
        clientId: 10,
        authorizedTenantId: TENANT,
        program: authority.program,
        investigateBusinessEvidence: false,
        ticketPass: pass,
      },
    });

    const afterPage = await loadBlockedPage(pool, binding);
    const payload = {
      status: 'completed',
      recoveryKey: key,
      binding,
      historicalFailurePreserved: afterPage.state === 'blocked' && afterPage.blocked_reason === 'page_provider_failure',
      providerCalls,
      counts: {
        ...enriched.counts,
        claimed: claims.length,
        admissionEvaluated: admission.admission?.evaluated ?? null,
        admittedToEnrichment: admission.admission?.admittedToEnrichment ?? null,
        alreadyQueued: admission.admission?.alreadyQueued ?? null,
        previouslyKnown: admission.admission?.previouslyKnown ?? null,
        netNewQualified: admission.admission?.netNewQualified ?? null,
        inserted: admission.inserted ?? null,
        unresolved: enriched.unresolved.length,
      },
      admission: admission.admission,
      unresolved: enriched.unresolved,
    };
    await store.event(EVENT_TYPE, key, { ...payload, programId: authority.program.id, missionId: authority.source.id });
    return { mode: 'apply', idempotent: false, ...payload };
  });
}

module.exports = {
  TENANT,
  EVENT_TYPE,
  PINNED_ROOT_QUERY_KEY,
  bindingFromInput,
  recoveryKey,
  planRecovery,
  applyRecovery,
  enrichRawPlaces,
  observationSufficient,
  loadBlockedPage,
  _test: { rawHitFromObservation, rawHitFromDetails, stageRecoveryCheckpoint },
};