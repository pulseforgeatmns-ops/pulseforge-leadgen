// Fictional, deliberately disjoint records. No production IDs or data providers.
// Domain records (kind 'domain') come first; business objects (kind 'object')
// orbit their domain and are addressable by the same shared-selection commands.
const domains = ['content', 'acquisition', 'clients', 'campaigns'];
const objectType = { content: 'Draft', acquisition: 'Prospect', clients: 'Client', campaigns: 'Campaign' };
const objectPlural = { content: 'drafts', acquisition: 'prospects', clients: 'clients', campaigns: 'campaigns' };
// [name, stage, summary, facts, evidence] — all invented for the prototype.
const businessObjects = {
  harbor: {
    content: [
      ['Storm-season checklist', 'Outline', 'A practical checklist post for waterfront property owners.', [['Channel', 'Blog'], ['Length', '≈ 800 words']], ['Fixture note: outline awaiting operator review.', 'Fixture note: nothing scheduled or published.']],
      ['Dockside customer story', 'Draft', 'A short customer story built from a fictional interview.', [['Channel', 'Newsletter'], ['Length', '≈ 450 words']], ['Fixture note: quotes are placeholders.', 'Fixture note: no approval requested.']],
    ],
    acquisition: [
      ['Northgate Bakery', 'Research', 'Neighbourhood bakery with two fictional storefronts.', [['Vertical', 'Food service'], ['Town', 'Fictional Bay'], ['Fit signal', 'Recently expanded hours']], ['Fixture note: website mentions a second location.', 'Fixture note: no contact attempted.', 'Fixture note: no execution has been authorized.']],
      ['Tidewater Dental Studio', 'Qualified', 'Two-chair dental practice in an invented harbour town.', [['Vertical', 'Dental'], ['Town', 'Port Ashby'], ['Fit signal', 'New patient promotion']], ['Fixture note: listing shows a recent renovation.', 'Fixture note: no contact attempted.']],
      ['Lantern Hill Fitness', 'New', 'Independent fitness studio with evening classes.', [['Vertical', 'Fitness'], ['Town', 'Lantern Hill'], ['Fit signal', 'Class schedule expanded']], ['Fixture note: discovered in a fictional directory.', 'Fixture note: research not started.']],
    ],
    clients: [
      ['Bayline Property Group', 'Quarterly review', 'Long-standing fictional client with three managed sites.', [['Since', '2024'], ['Sites', '3']], ['Fixture note: review deck not yet drafted.', 'Fixture note: no renewal discussed.']],
      ['Marlow Café', 'Onboarding', 'New fictional client finishing onboarding.', [['Since', '2026'], ['Sites', '1']], ['Fixture note: onboarding checklist 4 of 6.', 'Fixture note: no outreach scheduled.']],
    ],
    campaigns: [
      ['Autumn reactivation', 'Planning', 'Re-engagement series for dormant fictional customers.', [['Audience', '≈ 120 fictional contacts'], ['Steps', '3']], ['Fixture note: copy not written.', 'Fixture note: sending is not enabled.']],
      ['Referral partner series', 'Idea', 'A short partner-introduction sequence.', [['Audience', 'Partners'], ['Steps', '2']], ['Fixture note: idea captured only.', 'Fixture note: sending is not enabled.']],
    ],
  },
  cedar: {
    content: [
      ['Studio lighting guide', 'Outline', 'An explainer on natural light for small studios.', [['Channel', 'Blog'], ['Length', '≈ 1,000 words']], ['Fixture note: outline only.', 'Fixture note: nothing published.']],
      ['Behind-the-bench reel', 'Idea', 'A short video concept for a fictional workshop.', [['Channel', 'Social'], ['Length', '30 s']], ['Fixture note: concept only.', 'Fixture note: no approval requested.']],
    ],
    acquisition: [
      ['Willowmere Florist', 'Research', 'Boutique florist with a fictional wedding focus.', [['Vertical', 'Retail'], ['Town', 'Willowmere'], ['Fit signal', 'Seasonal demand']], ['Fixture note: portfolio page found.', 'Fixture note: no contact attempted.']],
      ['Copperfield Joinery', 'New', 'Small custom joinery shop.', [['Vertical', 'Trades'], ['Town', 'Copperfield'], ['Fit signal', 'Hiring an apprentice']], ['Fixture note: research not started.', 'Fixture note: no execution has been authorized.']],
    ],
    clients: [
      ['Fernleaf Gallery', 'Active', 'Fictional gallery client with monthly exhibitions.', [['Since', '2025'], ['Sites', '1']], ['Fixture note: next exhibition in planning.', 'Fixture note: no outreach scheduled.']],
    ],
    campaigns: [
      ['Winter open studio', 'Planning', 'Invitation series for a fictional open-studio weekend.', [['Audience', '≈ 60 fictional contacts'], ['Steps', '2']], ['Fixture note: dates not confirmed.', 'Fixture note: sending is not enabled.']],
    ],
  },
};

// Stage pipelines per object type (presentation only).
export const pipelines = {
  Prospect: ['New', 'Research', 'Qualified', 'Engaged', 'Won'],
  Draft: ['Idea', 'Outline', 'Draft', 'Review', 'Published'],
  Client: ['Onboarding', 'Active', 'Quarterly review', 'Renewal'],
  Campaign: ['Idea', 'Planning', 'Ready', 'Running', 'Complete'],
};
// Rich, invented detail for selected objects; everything else gets honest defaults below.
const detail = {
  'harbor-acquisition-1': {
    status: 'attention',
    businessProfile: {
      identity: { tradingName: 'Northgate Bakery', legalName: 'Not established', location: 'Fictional Bay · Northgate district', industry: 'Independent bakery and food service', footprint: 'Two storefronts referenced; second opening not independently confirmed', context: 'Neighbourhood bakery showing expansion and digital-ordering signals.' },
      contacts: [{ id: 'decision-maker', name: null, role: 'Marketing decision-maker', status: 'missing', email: null, phone: null, note: 'No confirmed person or direct contact channel in the baseline fixture.' }],
      relationship: { status: 'Uncontacted research prospect', owner: 'Acquisition owner · fixture', lastTouch: null, outreachHistory: [] },
      notes: ['Expansion indicators make this worth qualifying.', 'Do not prepare outreach until the decision path is supported and reviewed.'],
      observations: ['Hours recently extended to 9pm.', 'A second address appears in the fictional website footer.', 'Two fictional reviews mention online-ordering friction.'],
      relatedObjectives: ['harbor-objective-1'], opportunities: ['Local growth and ordering-experience support'],
      recommendation: 'Verify who owns marketing decisions, then complete an operator qualification review before considering any outreach.',
      scoreEvidence: [
        { id: 'ng-local', text: 'Located in the Harbor Works local service area.', source: 'Workspace fixture', observed: '2026-11-19', confidence: 'high', verification: 'verified' },
        { id: 'ng-independent', text: 'Presented as an independently operated neighbourhood bakery.', source: 'Business profile fixture', observed: '2026-11-19', confidence: 'medium', verification: 'verified' },
        { id: 'ng-expansion', text: 'Website footer references a second storefront.', source: 'Website (fixture)', observed: '2026-11-18', confidence: 'high', verification: 'verified' },
        { id: 'ng-hours', text: 'Opening hours extended to 9pm.', source: 'Listing (fixture)', observed: '2026-11-12', confidence: 'high', verification: 'verified' },
        { id: 'ng-friction', text: 'Fictional reviews describe online-ordering friction.', source: 'Review site (fixture)', observed: '2026-10-30', confidence: 'medium', verification: 'assumption' },
        { id: 'ng-no-partner', text: 'No marketing partner is named in available fixture material.', source: 'Fixture research note', observed: '2026-11-21', confidence: 'low', verification: 'unverified' },
        { id: 'ng-generic-contact', text: 'A generic website contact route exists; no direct decision-maker channel is confirmed.', source: 'Website contact page (fixture)', observed: '2026-11-20', confidence: 'medium', verification: 'verified' },
      ],
      scorecard: { version: 'northgate-v1', weights: { businessFit: .28, buyingUrgency: .22, outsourcingLikelihood: .18, contactReadiness: .12, evidenceStrength: .20 }, factors: [
        { id: 'businessFit', label: 'Business fit', explanation: 'How closely the business matches the fictional local-service profile.', criteria: [
          { id: 'local', label: 'Inside the local service area', points: 20, met: true, evidenceIds: ['ng-local'], explanation: 'Local proximity supports a relevant operating relationship.' },
          { id: 'independent', label: 'Independently operated', points: 15, met: true, evidenceIds: ['ng-independent'], explanation: 'The fixture suggests local ownership and a short decision path.' },
          { id: 'multi-site', label: 'More than one storefront indicated', points: 25, met: true, evidenceIds: ['ng-expansion'], explanation: 'A second location increases operational complexity and potential value.' },
          { id: 'service-need', label: 'Visible digital-ordering need', points: 25, met: true, evidenceIds: ['ng-friction'], explanation: 'Ordering friction indicates a problem worth understanding.' },
          { id: 'active-business', label: 'Active customer demand signals', points: 15, met: true, evidenceIds: ['ng-hours'], explanation: 'Extended hours suggest an active operating business.' },
        ] },
        { id: 'buyingUrgency', label: 'Buying urgency', explanation: 'How strongly current change signals suggest a near-term need.', criteria: [
          { id: 'expanding', label: 'Expansion signal', points: 35, met: true, evidenceIds: ['ng-expansion'], explanation: 'Expansion can create immediate coordination and acquisition needs.' },
          { id: 'hours-change', label: 'Recent operating-hours change', points: 25, met: true, evidenceIds: ['ng-hours'], explanation: 'A recent operating change makes the signal timely.' },
          { id: 'ordering-friction', label: 'Customer ordering friction', points: 25, met: true, evidenceIds: ['ng-friction'], explanation: 'Repeated friction may carry revenue impact, but remains fixture evidence.' },
          { id: 'recent', label: 'Evidence observed recently', points: 15, met: true, evidenceIds: ['ng-expansion', 'ng-hours'], explanation: 'Recent observations are more actionable than stale ones.' },
        ] },
        { id: 'outsourcingLikelihood', label: 'Likelihood of outsourcing', explanation: 'Signals that outside help may be useful; this is attractiveness, not contact permission.', criteria: [
          { id: 'no-partner', label: 'No partner visible', points: 35, met: true, evidenceIds: ['ng-no-partner'], explanation: 'No partner is named, but absence is not proof and confidence is low.' },
          { id: 'complexity', label: 'Multi-location complexity', points: 25, met: true, evidenceIds: ['ng-expansion'], explanation: 'Multiple locations can increase the value of specialist support.' },
          { id: 'digital-gap', label: 'Digital experience gap', points: 25, met: true, evidenceIds: ['ng-friction'], explanation: 'Ordering friction suggests a capability gap worth investigating.' },
          { id: 'capacity', label: 'Owner capacity pressure', points: 15, met: false, evidenceIds: [], explanation: 'The fixture does not establish that owners lack internal capacity.' },
        ] },
        { id: 'contactReadiness', label: 'Contact intelligence', explanation: 'How much is known about the decision path; this is not outreach eligibility or permission.', criteria: [
          { id: 'generic-route', label: 'Generic contact route exists', points: 15, met: true, evidenceIds: ['ng-generic-contact'], explanation: 'A generic route exists, but it does not identify the responsible person.' },
          { id: 'named-owner', label: 'Decision owner identified', points: 35, condition: 'decisionMakerNamed', evidenceIds: [], explanation: 'A named decision owner is required before readiness improves.' },
          { id: 'role-evidence', label: 'Decision role supported by evidence', points: 35, condition: 'decisionMakerEvidenceVerified', evidenceIds: [], explanation: 'The role must pass the objective evidence evaluation.' },
          { id: 'direct-channel', label: 'Direct contact details confirmed', points: 15, condition: 'directChannelVerified', evidenceIds: [], explanation: 'A canonical verified direct channel is required.' },
        ] },
        { id: 'evidenceStrength', label: 'Evidence strength', explanation: 'Coverage, independence and confidence of the fixture evidence.', criteria: [
          { id: 'strong-signals', label: 'Two high-confidence operating signals', points: 40, met: true, evidenceIds: ['ng-expansion', 'ng-hours'], explanation: 'Expansion and hours are separate high-confidence fixture observations.' },
          { id: 'timely', label: 'Evidence is timely', points: 20, met: true, evidenceIds: ['ng-expansion', 'ng-hours'], explanation: 'The core observations are recent within the fixture timeline.' },
          { id: 'cross-source', label: 'Multiple source types', points: 20, met: true, evidenceIds: ['ng-expansion', 'ng-hours', 'ng-friction'], explanation: 'Website, listing and review fixtures reduce reliance on one source.' },
          { id: 'decision-evidence', label: 'Decision-maker evidence verified', points: 20, condition: 'decisionMakerEvidenceVerified', evidenceIds: [], explanation: 'This remains zero until the related objective evaluation passes.' },
        ] },
      ] },
    },
    signals: [['Expanded opening hours', 'strong', 'Listing changed in the last month (fixture).'], ['Second storefront', 'moderate', 'Mentioned on the website footer (fixture).'], ['Reviews mention slow online ordering', 'weak', 'Two fictional reviews.']],
    related: [['harbor-campaigns-1', 'Candidate audience for'], ['harbor-acquisition-2', 'Same neighbourhood as']],
    nextActions: [['Review the second-location evidence', 'workspace'], ['Ask Max what is still outstanding', 'max'], ['Draft an introduction', 'proposal']],
    findings: [['Likely owner-operated, two locations.', 'medium'], ['No current marketing partner identified.', 'low']],
    evidence: [['Website footer lists a second address.', 'Website (fixture)', '2026-11-18', 'high'], ['Opening hours extended to 9pm.', 'Listing (fixture)', '2026-11-12', 'high'], ['Reviews mention ordering friction.', 'Review site (fixture)', '2026-10-30', 'medium']],
    activity: [['2026-11-19', 'Scout · fixture', 'Discovered in a fictional local directory'], ['2026-11-20', 'Operator', 'Moved to Research'], ['2026-11-21', 'Max · simulated', 'Linked to Autumn reactivation as a candidate audience']],
    questions: ['Is the second storefront open yet?', 'Who makes marketing decisions?'],
  },
  'harbor-acquisition-2': {
    status: 'steady',
    signals: [['New-patient promotion', 'strong', 'Running on the fictional website.'], ['Recent renovation', 'moderate', 'Listing photos updated.']],
    related: [['harbor-content-2', 'Possible story for'], ['harbor-acquisition-1', 'Same neighbourhood as']],
    nextActions: [['Compare with Northgate Bakery', 'workspace'], ['Draft a qualification note', 'proposal']],
    findings: [['Qualified on size and intent signals.', 'medium']],
    evidence: [['Promotion page published.', 'Website (fixture)', '2026-11-10', 'high'], ['Listing shows renovated reception.', 'Listing (fixture)', '2026-11-02', 'medium']],
    activity: [['2026-11-08', 'Scout · fixture', 'Discovered'], ['2026-11-15', 'Operator', 'Marked Qualified']],
    questions: [],
  },
  'harbor-acquisition-3': {
    status: 'new',
    signals: [['Evening class schedule expanded', 'moderate', 'Fictional timetable.']],
    related: [['harbor-campaigns-2', 'Possible partner for']],
    nextActions: [['Start research', 'workspace']],
    findings: [],
    evidence: [['Discovered in a fictional directory.', 'Directory (fixture)', '2026-11-22', 'medium']],
    activity: [['2026-11-22', 'Scout · fixture', 'Discovered']],
    questions: ['Is the studio independent or part of a chain?'],
  },
  'harbor-clients-1': { status: 'attention', related: [['harbor-content-1', 'Featured in']], questions: ['Has the review date been agreed?'] },
  'harbor-campaigns-1': { status: 'steady', related: [['harbor-acquisition-1', 'May include']] },
  'harbor-content-2': { related: [['harbor-acquisition-2', 'Could feature']] },
};
const domainMeta = {
  content: { status: 'steady', note: 'Two drafts awaiting review' },
  acquisition: { status: 'attention', note: '1 prospect needs a decision' },
  clients: { status: 'attention', note: 'Quarterly review approaching' },
  campaigns: { status: 'steady', note: 'One campaign in planning' },
};
// Meaningful cross-domain relationships for the field (from → to, label).
const domainLinks = [['acquisition', 'campaigns', 'Prospects become campaign audiences'], ['clients', 'content', 'Client stories feed content'], ['campaigns', 'clients', 'Campaigns reactivate clients']];
// Fictional goal cards for the prototype Objectives lens. These are presentation
// fixtures, not a proposed persistence schema.
const objectives = {
  harbor: [
    { title: 'Qualify the next local opportunity', description: 'Identify one fictional local prospect that meets the agreed qualification threshold and document the basis for the decision.', owner: 'Acquisition owner · fixture', status: 'attention', progress: 62,
      domains: ['acquisition'], related: ['harbor-acquisition-1', 'harbor-acquisition-2'],
      criteria: ['Business fit is supported by two verified signals', 'Decision-maker or decision path is identified', 'Qualification rationale is reviewed by the operator'],
      milestones: [['Working set identified', 'complete'], ['Evidence reviewed', 'complete'], ['Decision path confirmed', 'blocked'], ['Qualification decision recorded', 'pending']],
      blockers: ['Decision-maker for Northgate Bakery is still unknown'], dependencies: ['Northgate second-location evidence', 'Operator qualification review'],
      evidence: [['Website footer lists a second address.', 'Website (fixture)', '2026-11-18', 'high', 'verified'], ['Opening hours extended to 9pm.', 'Listing (fixture)', '2026-11-12', 'high', 'verified'], ['Decision-maker identity has not been found.', 'Fixture assumption', '2026-11-22', 'low', 'missing']],
      questions: ['Who makes marketing decisions at Northgate Bakery?', 'Is the second storefront now operating?'],
      nextAction: { id: 'confirm-decision-path', title: 'Research the Northgate Bakery decision path', rationale: 'The missing decision path is the only unfulfilled qualification requirement.', authorization: 'Approval authorizes one bounded fixture-only research attempt. It does not authorize contact, messaging, qualification, or objective completion.',
        specialist: { id: 'fixture-local-research', name: 'Local Research Specialist · simulated', input: { prospectId: 'harbor-acquisition-1', question: 'Who makes marketing decisions at Northgate Bakery?' },
          acceptanceCriteria: ['A named decision-maker or decision owner is identified', 'The role is supported by two independent fixture evidence references', 'Every supporting reference has medium or high confidence'],
          scenarios: {
            sufficient: { outcome: 'completed', summary: 'Mara Venn is identified as the fictional co-owner responsible for local marketing decisions.', uncertainty: 'No direct confirmation exists; the role is inferred from two independent fictional records.', gaps: ['Direct confirmation from the fictional business is unavailable and was not requested.'], evidence: [['Northgate community-awards page names Mara Venn as co-owner and marketing lead.', 'Community awards page (fixture)', 'high'], ['Fictional Bay registry profile lists Mara Venn as co-owner responsible for promotions.', 'Local registry profile (fixture)', 'medium']] },
            insufficient: { outcome: 'completed', summary: 'A generic bakery inbox was found, but no named decision-maker could be established.', uncertainty: 'The available fixture evidence does not identify a person or decision owner.', gaps: ['Named decision-maker remains unknown.', 'No second independent source exists.'], evidence: [['A generic contact address appears on the fictional website.', 'Website contact page (fixture)', 'medium']] },
            failure: { outcome: 'failed', summary: 'The simulated specialist could not read its fixture research packet.', uncertainty: 'No conclusion can be drawn from a failed attempt.', gaps: ['No evidence was retrieved.'], evidence: [] },
          } } },
      activity: [['2026-11-22', 'Max · simulated', 'Marked decision path as the active blocker'], ['2026-11-21', 'Operator', 'Reviewed two qualification signals'], ['2026-11-19', 'Scout · fixture', 'Added Northgate Bakery to the working set']], checkpoint: 'Two signals verified; decision path remains unverified.' },
    { title: 'Prepare the autumn reactivation brief', description: 'Assemble a reviewable fictional campaign brief without scheduling or sending anything.', owner: 'Campaigns owner · fixture', status: 'attention', progress: 38,
      domains: ['campaigns', 'acquisition'], related: ['harbor-campaigns-1', 'harbor-acquisition-1'], criteria: ['Audience rationale documented', 'Draft sequence reviewed', 'Operator approval recorded'],
      milestones: [['Campaign intent captured', 'complete'], ['Audience defined', 'blocked'], ['Copy reviewed', 'pending']], blockers: ['Audience and copy are not approved'], dependencies: ['Qualified audience decision'],
      evidence: [['Campaign idea captured in the fixture.', 'Workspace fixture', '2026-11-20', 'high', 'verified'], ['Audience size is an estimate only.', 'Fixture assumption', '2026-11-20', 'low', 'unverified']], questions: ['Which prospects meet the reactivation criteria?'],
      nextAction: { id: 'draft-audience-rationale', title: 'Prepare an audience rationale', rationale: 'The brief cannot advance until the fictional audience basis is reviewable.', authorization: 'Operator approval required; no campaign execution is available.' },
      activity: [['2026-11-20', 'Operator', 'Captured campaign intent']], checkpoint: 'Intent recorded; audience and copy remain unverified.' },
    { title: 'Complete the quarterly client review', description: 'Prepare the fictional Bayline review around current evidence and unresolved questions.', owner: 'Clients owner · fixture', status: 'steady', progress: 76,
      domains: ['clients', 'content'], related: ['harbor-clients-1', 'harbor-content-1'], criteria: ['Review evidence assembled', 'Review date agreed', 'Open questions assigned'],
      milestones: [['Evidence assembled', 'complete'], ['Review outline drafted', 'complete'], ['Review date agreed', 'blocked']], blockers: ['Review date has not been agreed'], dependencies: ['Bayline review availability'],
      evidence: [['Three managed sites are recorded.', 'Client fixture', '2026-11-15', 'medium', 'verified'], ['Review date is absent.', 'Workspace fixture', '2026-11-22', 'high', 'missing']], questions: ['Has the review date been agreed?'],
      nextAction: { id: 'prepare-review-agenda', title: 'Prepare a review agenda proposal', rationale: 'The agenda can be reviewed while the date remains unresolved.', authorization: 'Operator approval required; nothing will be sent.' },
      activity: [['2026-11-22', 'Operator', 'Confirmed the review date is still missing']], checkpoint: 'Review evidence assembled; scheduling remains pending.' },
  ],
  cedar: [
    { title: 'Confirm the open-studio invitation plan', description: 'Prepare a fictional invitation plan for review.', owner: 'Campaigns owner · fixture', status: 'attention', progress: 44, domains: ['campaigns'], related: ['cedar-campaigns-1', 'cedar-content-2'], criteria: ['Dates confirmed', 'Audience rationale reviewed'], milestones: [['Intent captured', 'complete'], ['Dates confirmed', 'blocked']], blockers: ['Event dates are placeholders'], dependencies: ['Operator date decision'], evidence: [['Dates are not confirmed.', 'Fixture note', '2026-11-20', 'high', 'missing']], questions: ['Which weekend is approved?'], nextAction: { id: 'prepare-date-options', title: 'Prepare fictional date options', rationale: 'A date decision is required first.', authorization: 'Operator approval required.' }, activity: [['2026-11-20', 'Operator', 'Captured the idea']], checkpoint: 'Intent captured; dates missing.' },
    { title: 'Advance one researched local prospect', description: 'Review the fictional Cedar prospect set and record a qualification direction.', owner: 'Acquisition owner · fixture', status: 'steady', progress: 55, domains: ['acquisition'], related: ['cedar-acquisition-1', 'cedar-acquisition-2'], criteria: ['Evidence reviewed', 'Qualification direction recorded'], milestones: [['Working set identified', 'complete'], ['Evidence reviewed', 'pending']], blockers: ['Research notes need review'], dependencies: ['Operator review'], evidence: [['Portfolio page found.', 'Website (fixture)', '2026-11-15', 'medium', 'verified']], questions: ['Which prospect best fits the fixture criteria?'], nextAction: { id: 'prepare-comparison', title: 'Prepare a prospect comparison', rationale: 'The operator needs a bounded comparison.', authorization: 'Operator approval required.' }, activity: [['2026-11-18', 'Scout · fixture', 'Added two fictional prospects']], checkpoint: 'Working set ready; comparison pending.' },
  ],
};

const cap = s => s[0].toUpperCase() + s.slice(1);
function enrich(obj) {
  const d = detail[obj.id] || {};
  const tuple = (rows, keys) => (rows || []).map(r => Object.fromEntries(keys.map((k, i) => [k, r[i]])));
  return {
    ...obj,
    businessProfile: d.businessProfile || null,
    status: d.status || 'steady',
    signals: tuple(d.signals || [[obj.facts.at(-1)?.[1] || obj.summary, 'moderate', 'Fixture signal.']], ['label', 'strength', 'note']),
    related: tuple(d.related, ['recordId', 'relation']),
    nextActions: tuple(d.nextActions || [['Review the evidence', 'workspace']], ['label', 'kind']),
    findings: tuple(d.findings, ['text', 'confidence']),
    evidence: d.evidence ? tuple(d.evidence, ['text', 'source', 'observed', 'confidence']) : obj.evidence.map(text => ({ text: cap(text.replace(/^Fixture note: /, '')), source: 'Fixture note', observed: '2026-11-15', confidence: 'medium' })),
    activity: tuple(d.activity || [['2026-11-14', 'Operator', `Created as ${obj.stage}`]], ['at', 'actor', 'text']),
    questions: d.questions || [],
  };
}

export const fixtures = Object.fromEntries(['harbor', 'cedar'].map((id, index) => {
  const domainRecords = domains.map((domain, n) => ({
    id: `${id}-${domain}`, kind: 'domain', domain,
    name: `${index ? 'Cedar' : 'Harbor'} ${['editorial plan', 'prospect research', 'client review', 'autumn campaign'][n]}`,
    summary: ['Two draft ideas ready for investigation.', 'Three fictional businesses awaiting research.', 'A quarterly review is approaching.', 'An upcoming campaign is in planning.'][n],
    evidence: ['Fixture note: operator review requested.', 'Fixture note: no execution has been authorized.'],
  }));
  const objectRecords = domains.flatMap(domain => businessObjects[id][domain].map(([name, stage, summary, facts, evidence], n) => enrich({
    id: `${id}-${domain}-${n + 1}`, kind: 'object', domain, parent: `${id}-${domain}`,
    type: objectType[domain], name, stage, summary, facts, evidence,
  })));
  const objectiveRecords = objectives[id].map((objective, n) => ({ ...objective, id: `${id}-objective-${n + 1}`, kind: 'objective', tenant: id,
    name: objective.title, summary: objective.description, stage: objective.status, facts: [['Owner', objective.owner], ['Progress', `${objective.progress}%`]],
    evidence: objective.evidence.map(([text, source, observed, confidence, verification], evidenceIndex) => ({ id: `${id}-objective-${n + 1}-evidence-${evidenceIndex + 1}`, text, source, observed, confidence, verification })),
    milestones: objective.milestones.map(([title, status]) => ({ title, status })), activity: objective.activity.map(([at, actor, text]) => ({ at, actor, text })) }));
  return [id, {
    id, name: index ? 'Cedar Studio' : 'Harbor Works',
    contactIntelligence: id === 'harbor' ? [{
      id: 'contact:northgate:mara-venn', tenantId: 'harbor', entityId: 'harbor-acquisition-1', displayName: 'Mara Venn', role: 'Co-owner',
      relationship: 'Likely marketing decision owner', decisionRelevance: { status: 'supported', confidence: 'medium',
        evidenceRefs: ['harbor-objective-1-evidence-1', 'harbor-objective-1-evidence-2'] },
      channels: { email: [{ id: 'contact-channel:northgate:mara-email', value: null, verification: 'missing', sourceRef: null, observedAt: null }], phone: [] },
    }] : [],
    entityContacts: id === 'harbor' ? { 'harbor-acquisition-1': ['contact:northgate:mara-venn'] } : {},
    recipientDiscovery: id === 'harbor' ? { 'contact:northgate:mara-venn': { channelId: 'contact-channel:northgate:mara-email',
      value: 'mara.venn@northgate-bakery.example', verification: 'fixture_verified', sourceRef: 'northgate-contact-card-fixture', observedAt: '2026-12-06T12:10:00Z',
      evidence: 'Fictional Northgate contact card lists Mara Venn’s direct fixture address.' } } : {},
    objectives: objectiveRecords,
    records: [...domainRecords, ...objectRecords, ...objectiveRecords],
    overview: {
      maxAnchor: { headline: 'Business context', subline: 'Four connected domains' },
      links: domainLinks.map(([from, to, label]) => ({ from, to, label })),
      domains: domains.map((domain, n) => ({
        id: domain, label: domain[0].toUpperCase() + domain.slice(1),
        priority: n === 1 ? 'elevated' : 'normal',
        status: domainMeta[domain].status, note: domainMeta[domain].note,
        position: { slot: ['top', 'left', 'right', 'bottom'][n] },
        summary: { compressed: ['Ideas for review', 'Research in focus', 'Relationships', 'Planned work'][n] },
        objectPlural: objectPlural[domain],
        intelligence: { active: n === 1 }, drawer: {},
      })),
    },
  }];
}));
