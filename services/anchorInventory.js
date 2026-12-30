'use strict';
// Deterministic planning for Anchor. This path has no sending or paid-provider
// authority. Every automatic lookup still goes through runGovernedCandidate.
const { readPendingContactResolution } = require('./scoutFacilityBuyerEvidenceCompletion');
const { resolveOfficialEnrichmentDomain, isPersonalEmailProviderDomain, isHostedBuilderDomain } = require('../utils/canonicalEmailEligibility');
const { buildEnrichmentEligibilitySql } = require('../utils/scoutEnrichmentEligibility');
const { deferPaidVerificationBeforeBouncer } = require('../utils/scoutUnenrichedQueueHygiene');
const { invalidOutreachEmailReason } = require('../utils/emailGuard');
const { GovernedOutboundStore } = require('./governedOutboundStore');
const { classifyInventoryOwnership } = require('./outboundInventory');
const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');

const M = require('./scoutCandidateMaturity');
const R = require('./scoutCandidateRouting');
const H = require('./scoutCandidateEnrichmentHandoff');

const RELATIONSHIP = Object.freeze({
  school:'school', campus:'campus', early_learning:'childcare', daycare:'childcare',
  childcare:'childcare', property_manager:'property', str_manager:'property', multi_site:'multi_site',
  warehouse:'distribution', manufacturer:'manufacturing', dealership:'dealership',
  medical:'medical', dental:'dental', law_firm:'office', commercial_office:'office',
  cpa:'office', professional_office:'office', executive_office:'office', restaurant:'restaurant',
});
const CITY = /\b(?:Manchester|Bedford|Londonderry|Hooksett|Auburn|Goffstown|Nashua|Merrimack),?\s+(?:NH|New Hampshire)\b/i;
const SHARED = /^(?:info|contact|admin|team|service|sales|office|director|hello|help|jobs|events|billing|support|customersupport|frontdesk|hr|reception|manager|operations|admissions|leasing|facilities|webmaster|staff|mail|communications|general|no-?reply)(?:[+._-].*)?@/i;
function seriesFor(vertical, event, now = Date.now()) {
  if (!Object.hasOwn(RELATIONSHIP,vertical)) return null;
  if (!event) return RELATIONSHIP[vertical];
  if (!['renewal','opening','records','turnover','hiring'].includes(event.series)
    || !event.eventId || !event.verified || event.status !== 'active'
    || !(Date.parse(event.verifiedAt) <= now && Date.parse(event.verifiedAt) >= now - 30*86400000)
    || !(Date.parse(event.endsAt) > now)) return null;
  return event.series;
}
function routeAddress(email,domain) {
  if (!email) return 'missing';
  const address = String(email).trim().toLowerCase();
  if (!domain || !/^[^@\s]+@[^@\s]+$/.test(address) || address.split('@')[1] !== domain
    || isHostedBuilderDomain(domain) || isPersonalEmailProviderDomain(domain)
    || invalidOutreachEmailReason(address)) return 'mismatch';
  return SHARED.test(address) ? 'shared' : 'needs_identity_review';
}
function disposition(row, domain, prior, blocked) {
  if (Number(row.client_id)!==10 || !row.id) return 'invalid_scope';
  if (blocked) return 'ownership_or_suppression';
  if (!['max_buffer_replenishment','google_places','governed_research_reconciliation'].includes(row.source))
    return 'source_review';
  if (row.eligibility !== 'eligible_now') return row.eligibility || 'policy_review';
  if (!CITY.test(row.location || '')) return 'geography_review';
  if (!domain || isHostedBuilderDomain(domain) || isPersonalEmailProviderDomain(domain)) return 'domain_review';
  if (!seriesFor(row.vertical)) return 'vertical_review';
  // Existing reconciliations use the authoritative maturity assessment,
  // not the raw queue's abbreviated facility evidence in notes.
  if (row.source==='governed_research_reconciliation' && !prior?.email)
    return row.prior_attempt ? 'prior_lookup' : 'assess_monid';
  const evidence = deferPaidVerificationBeforeBouncer(row);
  if (evidence) return evidence.reason;
  if (prior?.email) return 'retained_contact_review';
  // Raw inventory is never relabelled as an assessed Scout candidate.
  return 'reconciliation_required';
}
async function inventory(db) {
  const condition = buildEnrichmentEligibilitySql({alias:'u.',verticals:'$1::text[]',retryInterval:"INTERVAL '168 hours'"});
  const {rows} = await db.query('SELECT u.*, ('+condition+') eligibility FROM scout_unenriched u WHERE u.client_id=10 ORDER BY u.id',[Object.keys(RELATIONSHIP)]);
  const used = await db.query(`SELECT DISTINCT c.reconciled_queue_id FROM scout_research_candidates c
    JOIN scout_candidate_execution_receipts r ON r.tenant_id=c.tenant_id AND c.id=ANY(r.candidate_ids)
    WHERE c.tenant_id='10' AND r.kind='enrichment' AND c.reconciled_queue_id IS NOT NULL`);
  const consumed=new Set(used.rows.map(c=>String(c.reconciled_queue_id)));
  const store = new GovernedOutboundStore(db,'10');
  const results = [];
  for (const row of rows) {
    const domain = resolveOfficialEnrichmentDomain(row);
    const prior = readPendingContactResolution(row.notes);
    const item = {candidateId:String(row.id),queueId:String(row.id),domain,website:row.website_url,
      company:row.company,location:row.location};
    let blocked = false;
    if (prior?.email || row.eligibility === 'eligible_now') {
      const ownership = await classifyInventoryOwnership(store,item,{pool:db,clientId:10});
      blocked = ownership.kind !== 'clear';
      if (!blocked && row.source === 'max_buffer_replenishment')
        blocked = !!await store.preContactSuppression(item,{unenrichedQueue:true});
      if (!blocked && prior?.email) {
        const email = prior.email.trim().toLowerCase();
        blocked = !!(await db.query('SELECT 1 FROM prospects WHERE lower(email)=$1 LIMIT 1',[email])).rowCount
          || !!await store.suppression({...item,email,companyId:''});
      }
    }
    const state = disposition({...row,prior_attempt:consumed.has(String(row.id))},domain,prior,blocked);
    const address = blocked ? 'hold' : routeAddress(prior?.email,domain);
    results.push({id:String(row.id),state,series:seriesFor(row.vertical),
      scope:row.vertical==='restaurant'?'front_of_house_only':null,
      retained:!!prior?.email,address,source:row.source});
  }
  return results.sort((a,b)=>Number(b.retained)-Number(a.retained));
}
async function nextLookup(db,grant,plan) {
  const {rows} = await db.query(`SELECT c.* FROM scout_research_candidates c
    JOIN scout_unenriched u ON u.client_id=10 AND c.reconciled_queue_id::text=u.id::text
    WHERE c.tenant_id='10' AND c.reconciled_at IS NOT NULL AND u.source='governed_research_reconciliation'
    AND NOT EXISTS (SELECT 1 FROM scout_candidate_execution_receipts r WHERE r.tenant_id='10'
      AND r.kind='enrichment' AND c.id=ANY(r.candidate_ids))
    ORDER BY c.id`);
  plan = plan || await inventory(db);
  const eligible = new Set(plan.filter(i=>i.state==='assess_monid').map(i=>i.id));
  for(const c of rows) {
    if (!eligible.has(String(c.reconciled_queue_id))) continue;
    const records=(await db.query("SELECT * FROM scout_candidate_maturity_records WHERE tenant_id='10' AND research_candidate_id=$1 ORDER BY created_at,id",[c.id])).rows;
    const route=R.routeCandidate(c,records);
    if (!route.maturityAssessmentCurrent || route.conflictingEvidence.length ||
      !['both','relationship_only','trigger_only'].includes(route.pathway)) continue;
    const premisesKey=M.premisesKey(c);
    const authority={id:'anchor-inventory-'+hash([c.research_mission_id,String(c.id),premisesKey]),
      kind:'enrichment',tenantId:'10',missionId:c.research_mission_id,queueId:c.reconciled_queue_id,
      candidateId:Number(c.id),premisesKey,routingPolicyVersion:R.POLICY_VERSION,maturityVersion:M.VERSION,
      routingAssessmentRef:H.routeRef(c,route),maturityAssessmentRef:route.maturityAssessmentRef,
      executionRef:grant.id,expiresAt:grant.expiresAt,providers:['monid'],sourceTypes:['provider_api'],
      objectives:['professional_role','business_contact_route'],providerCostUsd:{monid:0},maxSpendUsd:0,maxRequests:2};
    // Run exactly the same read-only checks as the executor. A held row
    // must neither consume provider quota nor starve later candidates.
    try {
      await require('../scoutUnenrichedEnrichmentAgent').previewGovernedMonidCandidate(db,authority);
    } catch(error) {
      if(['governed_eligibility_blocked','governed_queue_policy_or_identity',
        'governed_candidate_not_reconciled'].includes(error.code)) continue;
      throw error;
    }
    return authority;
  }
  return null;
}
function summarize(items) {
  const counts={};
  for(const i of items) counts[i.state]=(counts[i.state]||0)+1;
  return {total:items.length,retained:items.filter(i=>i.retained).length,counts};
}
module.exports={inventory,summarize,disposition,routeAddress,seriesFor,nextLookup};
