const clone = value => structuredClone(value);
const SIGN_OFF = /^(best|thanks|thank you|regards|sincerely|warmly|cheers)[,!]?(?:\n|$)/i;
const DEFAULT_SIGN_OFF = { phrase: 'Best,', senderName: 'Harbor Works' };

export function initialEmailGreeting(contact, tenantId, entityId, fallback) {
  return contact?.tenantId === tenantId && contact.entityId === entityId
    && contact.decisionRelevance?.status === 'supported' && contact.displayName?.trim()
    ? `Hello ${contact.displayName.trim()},` : fallback;
}

export function parseLegacyEmail(subject = '', source = '') {
  const paragraphs = String(source).split(/\n\s*\n/).map(part => part.trim()).filter(Boolean);
  const greeting = /^(hello|hi|dear)\b/i.test(paragraphs[0] || '') ? paragraphs.shift() : 'Hello,';
  const signature = paragraphs.find(part => SIGN_OFF.test(part));
  const body = paragraphs.filter(part => !SIGN_OFF.test(part));
  const lines = signature?.split('\n').map(line => line.trim()).filter(Boolean) || [];
  const closingIndex = body.findLastIndex(part => /^(?:would|could|if useful|if this|happy to|let me know)\b[\s\S]*[?.!]$/i.test(part));
  const closing = closingIndex >= 0 ? body.splice(closingIndex, 1)[0] : '';
  return { subject: String(subject), greeting, bodyBlocks: body.map((text, index) => ({ id: `body-${index + 1}`, text })), closing,
    signOff: { phrase: lines[0] || DEFAULT_SIGN_OFF.phrase, senderName: lines.slice(1).join('\n') || DEFAULT_SIGN_OFF.senderName } };
}

function migratedEmailContent(subject, body) {
  const content = parseLegacyEmail(subject, body);
  // Only the adjacent, identical opening pair is the legacy duplication case.
  if (content.bodyBlocks.length > 1 && content.bodyBlocks[0].text === content.bodyBlocks[1].text)
    content.bodyBlocks = content.bodyBlocks.slice(1).map((block, index) => ({ ...block, id: `body-${index + 1}` }));
  return content;
}

export function serializeEmailContent(content) {
  return [content.greeting, ...(content.bodyBlocks || []).map(block => block.text), content.closing,
    [content.signOff?.phrase, content.signOff?.senderName].filter(Boolean).join('\n')].map(value => String(value || '').trim()).filter(Boolean).join('\n\n');
}

export function validateEmailContent(content) {
  if (!content || typeof content !== 'object' || typeof content.subject !== 'string' || typeof content.greeting !== 'string'
    || !Array.isArray(content.bodyBlocks) || content.bodyBlocks.some(block => !block || typeof block.id !== 'string' || typeof block.text !== 'string')
    || typeof content.closing !== 'string' || !content.signOff || typeof content.signOff.phrase !== 'string' || typeof content.signOff.senderName !== 'string') return false;
  return true;
}

export function coherentEmailContent(content) {
  return validateEmailContent(content) && !!content.subject.trim() && !!content.greeting.trim()
    && content.bodyBlocks.some(block => block.text.trim()) && !!content.signOff.phrase.trim() && !!content.signOff.senderName.trim();
}

const revisionId = (artifact, number) => `email-revision:${artifact.id}:${number}`;
export function currentEmailRevision(artifact) { return artifact?.revisions?.find(revision => revision.id === artifact.currentRevisionId) || null; }

export function createEmailArtifact({ tenantId, entityId, contactId = null, subject, body, createdAt = '2026-12-05T12:00:00Z', author = 'migration' }) {
  const id = `email-artifact:${entityId}`, content = parseLegacyEmail(subject, body);
  const artifact = { id, type: 'email', tenantId, entityId, workingCellId: `email:${entityId}`, intendedRecipient: { contactId, channelId: null },
    currentRevisionId: null, revisions: [], requiredDependencies: [{ kind: 'verified_recipient' }], createdAt, updatedAt: createdAt };
  const revision = { id: revisionId(artifact, 1), number: 1, previousRevisionId: null, author: { kind: author }, changeType: 'created', createdAt,
    recipientContext: { contactId, channelId: null, addressAtRevision: null, verificationAtRevision: 'missing' }, content };
  artifact.revisions.push(revision); artifact.currentRevisionId = revision.id; return artifact;
}

function recipientContext(artifact, contacts) {
  const contact = contacts?.[artifact.intendedRecipient.contactId], channel = contact?.channels?.email?.find(item => item.id === artifact.intendedRecipient.channelId)
    || contact?.channels?.email?.find(item => item.verification === 'fixture_verified') || null;
  return { contactId: contact?.id || artifact.intendedRecipient.contactId || null, channelId: channel?.id || null,
    addressAtRevision: channel?.value || null, verificationAtRevision: channel?.verification || 'missing' };
}

export function appendEmailRevision(artifact, { author, changeType, content, intendedRecipient, contacts, at = '2026-12-06T12:00:00Z' }) {
  const prior = currentEmailRevision(artifact); if (!prior) return false;
  const nextRecipient = intendedRecipient || artifact.intendedRecipient;
  const nextContent = content || prior.content;
  const nextRecipientContext = recipientContext({ ...artifact, intendedRecipient: nextRecipient }, contacts);
  const before = JSON.stringify({ content: prior.content, recipient: artifact.intendedRecipient, recipientContext: prior.recipientContext });
  const after = JSON.stringify({ content: nextContent, recipient: nextRecipient, recipientContext: nextRecipientContext });
  if (before === after) return false;
  artifact.intendedRecipient = clone(nextRecipient);
  const number = prior.number + 1, revision = { id: revisionId(artifact, number), number, previousRevisionId: prior.id,
    author: { kind: author }, changeType, createdAt: at, recipientContext: nextRecipientContext, content: clone(nextContent) };
  artifact.revisions.push(revision); artifact.revisions = artifact.revisions.slice(-20); artifact.currentRevisionId = revision.id; artifact.updatedAt = at; return true;
}

export function transformEmailContent(source, transformation) {
  const content = clone(source), blocks = content.bodyBlocks;
  if (transformation === 'longer') {
    const text = 'A practical next step could be to compare the ordering experience and local visibility, then decide together which focused improvement would be most useful before considering broader work.';
    const existing = blocks.find(block => block.id === 'max-practical-detail' || block.text === text);
    if (!existing) blocks.push({ id: 'max-practical-detail', text });
  }
  if (transformation === 'shorter') content.bodyBlocks = blocks.filter(block => !block.id.startsWith('max-')).slice(0, 1);
  if (transformation === 'warmer') {
    const alreadyWarm = /^Hi\b/i.test(source.greeting) || source.bodyBlocks.some(block => /I’d be glad|personally because/i.test(block.text));
    content.greeting = content.greeting.replace(/^Hello\b/i, 'Hi');
    content.bodyBlocks = blocks.map(block => ({ ...block, text: block.text.replace(/I would welcome/gi, 'I’d be glad to have').replace(/I noticed/gi, 'I was glad to notice') }));
    const changed = JSON.stringify(content) !== JSON.stringify(source);
    if (!changed && !alreadyWarm && !blocks.some(block => block.id === 'max-warmth')) content.bodyBlocks.unshift({ id: 'max-warmth', text: 'I wanted to reach out personally because this seemed worth sharing.' });
  }
  if (transformation === 'direct') {
    content.bodyBlocks = blocks.map(block => ({ ...block, text: block.text.replace(/I would welcome a conversation about whether/gi, 'Could we have a short conversation about whether').replace(/I’d be glad to have a conversation about whether/gi, 'Could we have a short conversation about whether') }));
    content.closing = 'Would a short conversation be useful?';
  }
  if (transformation === 'less_salesy') {
    content.bodyBlocks = blocks.map(block => ({ ...block, text: block.text.replace(/focused support could help/gi, 'a practical exchange might be useful') }));
    content.closing = content.closing.replace(/Would a short conversation be useful\?/g, 'If useful, I can share the observation in more detail.');
  }
  if (transformation === 'conversational') {
    content.greeting = content.greeting.replace(/^(Hello|Dear)\b/i, 'Hi');
    content.bodyBlocks = blocks.map(block => ({ ...block, text: block.text.replace(/I would welcome/gi, 'I’d enjoy').replace(/The idea would be/gi, 'One idea is') }));
  }
  if (transformation === 'subject') content.subject = 'Northgate Bakery — a practical growth idea';
  if (transformation === 'opening') content.greeting = content.greeting.replace(/^(Hello|Dear)\b/i, 'Hi');
  if (transformation === 'closing') content.closing = 'If this feels relevant, I’d be happy to compare notes.';
  return content;
}

export function deriveEmailReadiness(artifact, contacts, approvals) {
  const revision = currentEmailRevision(artifact), contact = contacts?.[artifact?.intendedRecipient?.contactId];
  const channel = contact?.channels?.email?.find(item => item.id === artifact.intendedRecipient.channelId)
    || contact?.channels?.email?.find(item => item.verification === 'fixture_verified');
  const approval = Object.values(approvals || {}).find(item => item.artifactId === artifact?.id && item.revisionId === artifact?.currentRevisionId && item.status === 'active');
  if (approval && channel?.verification === 'fixture_verified' && approval.recipientSnapshot?.channelId === channel.id && approval.recipientSnapshot?.address === channel.value)
    return { state: 'approved', label: 'Approved', blockers: [], nextAction: null, approval, contact, channel };
  const blockers = [];
  if (!contact) blockers.push('An intended contact has not been identified.');
  else if (!channel?.value || channel.verification !== 'fixture_verified') blockers.push(`${contact.displayName} has no verified direct email.`);
  if (blockers.length) return { state: 'needs_information', label: 'Needs information', blockers, nextAction: { kind: 'resolve_recipient', label: 'Find recipient details' }, contact, channel: channel || null };
  if (!revision || !coherentEmailContent(revision.content)) return { state: 'drafting', label: 'Drafting', blockers: ['The email content is incomplete.'], nextAction: { kind: 'continue_drafting', label: 'Complete draft' }, contact, channel };
  return { state: 'ready_for_approval', label: 'Ready for approval', blockers: [], nextAction: { kind: 'approve', label: 'Review & approve' }, contact, channel };
}

export function validateOperationsV2(value, tenantId) {
  if (!value || value.schemaVersion !== 2 || !value.contacts || !value.emailArtifacts || !value.emailApprovals) return false;
  if (Object.values(value.contacts).some(contact => contact.tenantId !== tenantId || !contact.id || !Array.isArray(contact.channels?.email))) return false;
  if (Object.values(value.emailArtifacts).some(artifact => artifact.tenantId !== tenantId || artifact.type !== 'email' || !currentEmailRevision(artifact) || artifact.revisions.some(revision => !validateEmailContent(revision.content)))) return false;
  return Object.values(value.emailApprovals).every(approval => approval.tenantId === tenantId && value.emailArtifacts[approval.artifactId]);
}

export function migrateOperationsV2({ tenantId, fixture, legacyCells = {} }) {
  const contacts = Object.fromEntries((fixture.contactIntelligence || []).map(contact => [contact.id, clone(contact)]));
  const emailArtifacts = {};
  for (const cell of Object.values(legacyCells)) {
    if (cell?.tenantId !== tenantId || cell.type !== 'email') continue;
    const contactId = fixture.entityContacts?.[cell.context?.recordId]?.[0] || null;
    const artifact = createEmailArtifact({ tenantId, entityId: cell.context.recordId, contactId, subject: cell.subject, body: cell.body, createdAt: cell.createdAt, author: 'migration' });
    const snapshots = [...(cell.revisions || []), { revision: cell.revision, actor: 'migration', subject: cell.subject, body: cell.body, at: cell.updatedAt }];
    artifact.revisions = snapshots.slice(-20).map((snapshot, index) => ({ id: revisionId(artifact, index + 1), number: index + 1,
      previousRevisionId: index ? revisionId(artifact, index) : null, author: { kind: ['operator', 'max'].includes(snapshot.actor) ? snapshot.actor : 'migration' },
      changeType: 'legacy_migration', createdAt: snapshot.at || cell.updatedAt, recipientContext: { contactId, channelId: null, addressAtRevision: cell.recipient || null,
      verificationAtRevision: cell.recipient ? 'operator_entered_unverified' : 'missing' }, content: migratedEmailContent(snapshot.subject, snapshot.body) }));
    artifact.currentRevisionId = artifact.revisions.at(-1).id; artifact.updatedAt = cell.updatedAt; emailArtifacts[artifact.id] = artifact;
  }
  return { schemaVersion: 2, contacts, emailArtifacts, emailApprovals: {} };
}
