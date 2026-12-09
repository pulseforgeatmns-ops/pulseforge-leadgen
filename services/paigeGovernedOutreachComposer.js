'use strict';

const llm = require('../utils/llmMessages');
const { resolvePaigeWriterModel, isPaigeOpenAIModel, withPaigeEditorialIntelligence } = require('../utils/paigeWriting');
const { getTenantBusinessKnowledge, portalRelevantForContext } = require('./tenantBusinessKnowledge');
const { aoSenderDisplayFirstName } = require('../utils/aoCommunicationIdentity');

const FORBIDDEN = [
  '—',
  'em dash',
  'I hope this email finds you well',
  'I wanted to reach out',
  'leverage',
  'synergy',
  'best-in-class',
];

function clean(value) {
  return typeof value === 'string' ? value.trim() : '';
}

function buildSystemPrompt(knowledge, portal) {
  const lines = [
    'You write first-touch commercial cleaning outreach for a local service business.',
    'Sound like a real local rep or owner: contractions, varied sentences, clear purpose.',
    'Ground every claim in the structured context. Do not invent facts, roles, or urgency.',
    'Never use em dashes. Avoid stiff AI phrasing and generic compliments.',
    `Business: ${knowledge.businessName}. Geography: ${knowledge.geography}.`,
    `Services: ${(knowledge.services || []).join('; ')}.`,
    `Approved claims: ${(knowledge.approvedClaims || []).join(' ')}`,
    `Do not claim: ${(knowledge.prohibitedClaims || []).join(' ')}`,
  ];
  if (portal.relevant) {
    lines.push('You may briefly mention the client portal only if it strengthens the offer for this account type.');
  } else {
    lines.push('Do not mention the client portal for this prospect.');
  }
  lines.push('Return JSON only: {"subject":"","body":""}');
  return lines.join('\n');
}

function buildUserPrompt(context = {}) {
  return JSON.stringify({
    commercialObjective: context.commercialObjective || 'start_quote_conversation',
    company: context.company || {},
    facilityContext: context.facilityContext || {},
    contact: context.contact || {},
    qualification: context.qualification || {},
    targetingRationale: context.targetingRationale || null,
    uncertainties: context.uncertainties || [],
    sellingPoints: context.sellingPoints || [],
    priorOutreach: context.priorOutreach || null,
    greetingName: context.greetingName || null,
    senderName: context.senderName || null,
    senderSignature: context.senderSignature || null,
  }, null, 2);
}

function parseJsonBody(text) {
  const raw = clean(text);
  if (!raw) return null;
  const start = raw.indexOf('{');
  const end = raw.lastIndexOf('}');
  if (start < 0 || end <= start) return null;
  try {
    return JSON.parse(raw.slice(start, end + 1));
  } catch {
    return null;
  }
}

function deterministicChecks(message, context = {}) {
  const failures = [];
  const subject = clean(message?.subject);
  const body = clean(message?.body);
  if (!subject || !body) failures.push('missing_subject_or_body');
  const blob = `${subject}\n${body}`;
  for (const phrase of FORBIDDEN) {
    if (phrase === '—' && blob.includes('—')) failures.push('em_dash');
    else if (phrase !== '—' && new RegExp(phrase, 'i').test(blob)) failures.push(`forbidden_phrase:${phrase}`);
  }
  if (/^Hi,\s/m.test(body) && context.greetingName) failures.push('generic_greeting_with_known_name');
  if (context.facilityContext?.vertical === 'property_management' && /office interiors/i.test(blob)) {
    failures.push('vertical_language_mismatch');
  }
  const evidenceStatements = context.evidenceStatements || [];
  for (const statement of evidenceStatements) {
    const text = clean(statement);
    if (text.length >= 28 && body.includes(text)) failures.push('verbatim_evidence_fragment_in_body');
  }
  return failures;
}

async function composeGovernedOutreach(context = {}, opts = {}) {
  if (isPaigeOpenAIModel(resolvePaigeWriterModel(opts.env || process.env)) && !context.tenantId) {
    throw Object.assign(new Error('paige_openai_tenant_unverified'), { code: 'paige_openai_tenant_unverified' });
  }
  const tenantId = String(context.tenantId || '10');
  const knowledge = getTenantBusinessKnowledge(tenantId, opts.knowledgeOverrides);
  if (!knowledge.available) {
    return { ok: false, code: 'tenant_knowledge_unavailable', knowledge };
  }
  const portal = portalRelevantForContext(knowledge, context);
  const greetingName = context.greetingName
    || aoSenderDisplayFirstName(context.contact?.firstName, null);
  const client = llm.forAgent('paige', {
    tenantId: () => tenantId,
    env: opts.env || process.env,
    deps: opts.deps,
  });
  const response = await client.messages.create({
    model: resolvePaigeWriterModel(opts.env || process.env),
    max_tokens: 900,
    system: withPaigeEditorialIntelligence(buildSystemPrompt(knowledge, portal)),
    messages: [{ role: 'user', content: buildUserPrompt({ ...context, greetingName }) }],
  });
  const text = (response.content || []).map((b) => b.text || '').join('\n');
  const parsed = parseJsonBody(text);
  if (!parsed) {
    return { ok: false, code: 'paige_parse_failed', raw: text };
  }
  const failures = deterministicChecks(parsed, { ...context, greetingName });
  if (failures.length) {
    return { ok: false, code: 'paige_deterministic_failed', failures, message: parsed };
  }
  return {
    ok: true,
    message: {
      subject: clean(parsed.subject),
      body: clean(parsed.body),
    },
    model: response.model,
    portalMentionPolicy: portal,
    knowledgeTenantId: tenantId,
  };
}

module.exports = {
  composeGovernedOutreach,
  deterministicChecks,
  buildSystemPrompt,
  buildUserPrompt,
};
