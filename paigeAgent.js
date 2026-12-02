require('dotenv').config();
const pool = require('./db');
const llm = require('./utils/llmMessages');
const { getClientConfig, getRuntimeClientId } = require('./utils/clientContext');
const { buildMiraContext } = require('./utils/miraContext');
const { getActiveGuardrails } = require('./utils/agentLessons');
const {
  validateAnchorSocialCopy,
  ANCHOR_FACILITY_ASSESSMENT_CTA_GUIDANCE,
} = require('./utils/anchorCopyDoctrine');

const ANCHOR_PUBLIC_CTA_DOCTRINE = ANCHOR_FACILITY_ASSESSMENT_CTA_GUIDANCE
  .map((line) => `- ${line}`)
  .join('\n');

// Provider seam: Gemini by default; Anthropic only when LLM_PROVIDER_PAIGE=anthropic (lazy, never constructed otherwise).
const client = llm.forAgent('paige', { tenantId: () => CLIENT_ID, anthropicFactory: () => require('./utils/meteredAnthropic').forAgent('paige') });
const AGENT_NAME = 'paige';

function resolvePaigeWriterModel(env = process.env) {
  return env.PAIGE_WRITER_MODEL || 'claude-opus-5-5';
}

function resolvePaigeEvaluatorModel(env = process.env) {
  return env.PAIGE_EVALUATOR_MODEL || 'claude-sonnet-4-6';
}

const PAIGE_WRITER_MODEL = resolvePaigeWriterModel();
const PAIGE_EVALUATOR_MODEL = resolvePaigeEvaluatorModel();

const CONTENT_TYPES = ['promotional', 'educational', 'seasonal', 'behind-the-scenes', 'community'];
const BLOG_CONTENT_TYPES = ['educational', 'behind-the-scenes', 'community', 'seasonal'];
const LINKEDIN_CONTENT_TYPES = ['educational', 'behind-the-scenes', 'results', 'community'];
const CHANNELS = ['facebook_page', 'google_business', 'blog', 'linkedin_page'];
const CLIENT_1_CHANNELS = ['facebook_page', 'google_business', 'linkedin_page', 'linkedin_personal', 'blog'];
const MSHI_CHANNELS = ['facebook_page', 'google_business', 'blog'];
const ALL_CHANNELS = [...new Set([...CHANNELS, ...CLIENT_1_CHANNELS, ...MSHI_CHANNELS])];
const MIN_QUALITY_SCORE = 24;
const CHANNEL_MIN_SCORES = {
  google_business: 21,
  facebook_page: 24,
  linkedin_page: 24,
  linkedin_personal: 24,
  blog: 24,
};
const MIN_DIMENSION_SCORE = 7;
const MIN_HOOK_SCORE = 7;
const MAX_REGENERATION_ATTEMPTS = 4;

function parsePaigeCliOptions(argv = process.argv.slice(2)) {
  const options = {};
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--dry-run') options.dryRun = true;
    else if (arg === '--simulate-mira-unavailable') options.simulateMiraUnavailable = true;
    else if (arg === '--client_id' || arg === '--client-id') options.client_id = argv[++i];
    else if (arg === '--channel') options.channel = argv[++i];
    else if (arg === '--format') options.format = argv[++i];
    else if (arg === '--count') options.count = argv[++i];
  }
  return options;
}

function isTruthyOption(value) {
  return value === true || ['1', 'true', 'yes', 'on'].includes(String(value || '').toLowerCase());
}

const CLI_OPTIONS = require.main === module ? parsePaigeCliOptions() : {};
const CLIENT_ID = getRuntimeClientId(CLI_OPTIONS);
const CLEAR_PENDING_PULSEFORGE_APPROVALS = process.env.PAIGE_CLEAR_PENDING_PULSEFORGE !== '0';
let CLIENT_CONFIG = null;
let RUN_CONTEXT = { dryRun: false, forcedFormat: null, simulateMiraUnavailable: false, sessionFormats: new Set() };

function maxRegenerationAttempts() {
  return RUN_CONTEXT.dryRun ? 7 : MAX_REGENERATION_ATTEMPTS;
}

const PULSEFORGE_POV_RULE = `PULSEFORGE POV — NON-NEGOTIABLE:
You are writing content FOR Pulseforge, an AI marketing and automation agency. Write from Pulseforge's point of view. Do not invent unnamed client stories, named-trade customers, quotes, results, or delivery timelines. Reference small-business workflows only as aggregate patterns, Jacob's real operator lessons, Mira-grounded market observations, verified source material, or explicitly hypothetical illustrations. If a scenario is hypothetical, label it clearly with language like "imagine" or "a shop might".`;

const PROFESSIONAL_COPYWRITER_QUALITY_RULE = `PROFESSIONAL COPYWRITER QUALITY BAR — NON-NEGOTIABLE:
Write at a professional copywriter level. Every post must have:

- A specific, unexpected opening line that earns attention — not a statistic, not 'Most businesses...', not 'Did you know'
- A concrete detail that makes it feel real — a number, a timeline, a specific vertical, a location, a named outcome
- A clear point of view — Pulseforge has an opinion, not just information
- A closer that creates forward motion — not engagement bait, not a question for comments

Scoring targets: hook_strength 8+, specificity 8+, originality 8+. A score below 7 on any dimension means the post failed. Regenerate until all three dimensions hit 7 or above before passing to publish.`;

const PULSEFORGE_TOPIC_BANK = [
  {
    label: 'Behind the scenes',
    guidance: "what actually runs when an owner's phone is quiet, grounded in system behavior or Jacob's operator experience",
  },
  {
    label: 'Sourceable proof angle',
    guidance: 'aggregate system data, a real Jacob operator lesson, a Mira-grounded market pattern, verified source material, or an explicitly hypothetical illustration',
  },
  {
    label: 'Common follow-up mistake',
    guidance: 'a common mistake local businesses make with follow-up',
  },
  {
    label: 'Tool and system explainer',
    guidance: 'what n8n, automation, or an AI workflow actually does in plain English',
  },
  {
    label: 'Contrarian take',
    guidance: "why more leads isn't always the answer",
  },
  {
    label: 'Human side',
    guidance: 'the bartender builds an AI agency story, grounded and practical',
  },
  {
    label: 'Before and after workflow',
    guidance: 'a workflow transformation from manual chaos to automatic follow-through',
  },
  {
    label: 'Operator pain point',
    guidance: 'one general operating pain point for a local service owner, described as a pattern or hypothetical, never as a real unnamed client',
  },
  {
    label: 'AI agent FAQ',
    guidance: 'what an AI agent actually does all day',
  },
  {
    label: 'Local market observation',
    guidance: 'a Manchester NH small business observation',
  },
  {
    label: 'Cost of doing nothing',
    guidance: 'what no automation quietly costs a local business',
  },
  {
    label: 'Day in the life',
    guidance: 'a day in the life of an automated system',
  },
];

const BLOG_CLOSER_BANK = [
  "If any of this sounds familiar, visit https://gopulseforge.com/contact and we'll map out what your first automated sequence would look like.",
  "The businesses getting ahead right now aren't working harder. They built something that works without them. We build that.",
  'Want to see what this looks like for your specific business? We do free workflow audits for Manchester-area businesses.',
  "This is exactly what we set up for clients in the first 30 days. If you're curious what that looks like, reach out.",
  'Most of our clients are surprised how little it takes to get the first sequence live. Happy to walk you through it.',
  "We've built this for restaurants, cleaners, contractors, and salons across NH. The playbook is the same. The results aren't.",
  "If you're still following up manually, you're leaving jobs on the table. Let's fix that.",
  'The setup takes less than a week. The follow-up runs forever.',
];

const FACEBOOK_CTA_BANK = [
  "If this sounds familiar, we'll show you what the first sequence could look like.",
  'Send us a message and we can map the handoff that should be automated first.',
  'A simple workflow audit is usually enough to find the first fix.',
  'We can sketch the first automation for your business this week.',
  'The first step is usually smaller than owners think.',
  'If the manual follow-up is getting old, we can help tighten it up.',
  'We build the quiet systems that keep the next step moving.',
  'Reach out when you want the follow-up to stop living in your head.',
];

const MSHI_TOPIC_BANK = [
  { label: 'Before/after project reveal', guidance: 'show the visible change and what Brad and Dustin fixed for the homeowner' },
  { label: 'Seasonal maintenance tip', guidance: 'practical advice for decks, siding, gutters, and exterior upkeep in West Virginia weather' },
  { label: 'Why hire a local contractor vs national chain', guidance: 'explain the value of direct access, local accountability, and owner-done work without attacking competitors' },
  { label: 'Project spotlight: deck build', guidance: 'break down a deck build from walkthrough to finished outdoor space' },
  { label: 'Project spotlight: siding installation', guidance: 'explain what siding work protects and why details matter' },
  { label: 'Emergency repair story', guidance: 'tell a practical repair story focused on fast response, safety, and protecting the home' },
  { label: 'What to look for when hiring a contractor in WV', guidance: 'give homeowner-friendly checks like license, communication, references, and clear scope' },
  { label: 'Meet Brad and Dustin', guidance: 'introduce the owners as local tradespeople who personally stay involved in the work' },
  { label: 'Client testimonial highlight', guidance: 'turn a homeowner compliment into a specific proof point without sounding polished or corporate' },
  { label: 'How long does X project take?', guidance: 'explain realistic project timelines at a high level without quoting pricing or guarantees' },
  { label: 'WV weather and what it does to your home exterior', guidance: 'connect rain, humidity, storms, and seasonal swings to decks, siding, windows, and repairs' },
  { label: 'Free estimate — what to expect', guidance: 'walk homeowners through a no-pressure property walkthrough and direct conversation with Brad or Dustin' },
];

const MSHI_CTA_BANK = [
  'Call Brad or Dustin directly at 304-483-3655 for a free estimate.',
  "We serve Kanawha, Putnam, and Cabell County. Reach out and we'll come to you.",
  'Licensed, local, and we pick up the phone. 304-483-3655.',
  'Free walkthrough of your property — no obligation, no pressure.',
  'Every estimate is free. Every job is done by Brad and Dustin personally.',
];

const MSHI_SERVICE_AREAS = 'Kanawha, Putnam, and Cabell County';
const MSHI_CORE_SERVICES = 'decks, siding, exterior remodeling, windows, and emergency repair';

const CHANNEL_TOPIC_LENSES = {
  linkedin_page: {
    label: 'POV angle',
    guidance: 'Use the topic as a first-person industry observation or contrarian operator take. Build credibility. No overt sales pitch.',
  },
  linkedin_personal: {
    label: 'founder journey angle',
    guidance: 'Use the topic through Jacob Maynard personally: behind the scenes, bartending, the agency grind, what he built, or a specific client win. It must not use the same narrative arc as the Pulseforge LinkedIn page.',
  },
  google_business: {
    label: 'local proof angle',
    guidance: 'Use the topic to prove Pulseforge is legitimate, local to Manchester NH, and useful to someone who just found the business on Google.',
  },
  facebook_page: {
    label: 'operator lesson angle',
    guidance: 'Use the topic as an operator lesson, aggregate data insight, Mira-grounded market pattern, verified-source proof point, or explicitly hypothetical illustration. Never frame it as a real unnamed client story.',
  },
  blog: {
    label: 'full breakdown angle',
    guidance: 'Use the topic as a useful educational breakdown with practical steps, then position Pulseforge naturally as the solution.',
  },
};

// Vertical-specific context fed into the prompt so Claude sounds right for each business type
const VERTICAL_PROMPTS = {
  cleaning:    'spotless results, reliable local team, before-and-after transformations, booking convenience, trust and consistency',
  restaurant:  'fresh food, daily specials, family-friendly atmosphere, local ingredients, dine-in and takeout',
  hvac:        'heating and cooling, seasonal tune-ups, home comfort, licensed and insured technicians, fast response',
  salon:       'haircuts, color, styling, making clients look and feel their best, welcoming environment, skilled stylists',
  fitness:     'workouts, personal training, community classes, achieving health goals, supportive welcoming atmosphere',
  landscaping: 'lawn care, curb appeal, seasonal cleanups, dependable crew, beautiful outdoor spaces year-round',
  plumbing:    'fast response, licensed plumbers, repairs and installs, upfront pricing, no surprises',
  auto:        'honest repairs, skilled mechanics, routine maintenance, transparent pricing, keeping you safely on the road',
};

function getVerticalContext(industry) {
  const lower = (industry || '').toLowerCase();
  if (CLIENT_ID === 2) {
    return `local WV exterior contracting: ${MSHI_CORE_SERVICES}; locally owned, licensed WV065578, Brad and Dustin do the work themselves, direct owner access throughout the project`;
  }
  const match = Object.entries(VERTICAL_PROMPTS).find(([k]) => lower.includes(k));
  return match ? match[1] : `local ${industry || 'business'} services`;
}

function uniqueList(values, limit = 12) {
  return [...new Set(values.filter(Boolean).map(v => String(v).trim()).filter(Boolean))].slice(0, limit);
}

function firstWords(text, count = 8) {
  return String(text || '')
    .replace(/^POST:\s*/i, '')
    .replace(/[#*_`]/g, '')
    .split(/\s+/)
    .filter(Boolean)
    .slice(0, count)
    .join(' ');
}

function cleanPostText(text) {
  return String(text || '')
    .replace(/^POST:\s*/i, '')
    .replace(/\nFIRST_COMMENT:[\s\S]*$/i, '')
    .replace(/[#*_`]/g, '')
    .trim();
}

function extractCoreAngle(text) {
  const cleaned = cleanPostText(text);
  const firstLine = cleaned
    .split(/\n+/)
    .map(line => line.trim())
    .find(Boolean) || '';
  const hook = firstLine || firstWords(cleaned, 14);
  return hook
    .replace(/\s+/g, ' ')
    .replace(/[.!?]+$/, '')
    .slice(0, 160)
    .trim();
}

function getPulseforgeTopicAngle(date = new Date(), channel = null) {
  const day = Number(new Intl.DateTimeFormat('en-US', {
    timeZone: 'America/New_York',
    day: 'numeric',
  }).format(date));
  const offset = channel === 'linkedin_personal' ? 5 : 0;
  return PULSEFORGE_TOPIC_BANK[(day - 1 + offset) % PULSEFORGE_TOPIC_BANK.length];
}


function getMshiTopicAngle(date = new Date(), channel = null) {
  const day = Number(new Intl.DateTimeFormat('en-US', {
    timeZone: 'America/New_York',
    day: 'numeric',
  }).format(date));
  const channelOffsets = { facebook_page: 0, google_business: 4, blog: 8 };
  const offset = channelOffsets[channel] || 0;
  return MSHI_TOPIC_BANK[(day - 1 + offset) % MSHI_TOPIC_BANK.length];
}

function seededIndex(seed, size) {
  let hash = 0;
  for (let i = 0; i < seed.length; i++) {
    hash = ((hash << 5) - hash) + seed.charCodeAt(i);
    hash |= 0;
  }
  return Math.abs(hash) % size;
}

function getBlogCloser(channel, date = new Date()) {
  const dateKey = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'America/New_York',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).format(date);
  return BLOG_CLOSER_BANK[seededIndex(`${dateKey}:${channel}`, BLOG_CLOSER_BANK.length)];
}

function getFacebookCta(channel, date = new Date()) {
  const dateKey = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'America/New_York',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).format(date);
  return FACEBOOK_CTA_BANK[seededIndex(`${dateKey}:${channel}`, FACEBOOK_CTA_BANK.length)];
}


function getMshiCta(channel, date = new Date()) {
  const dateKey = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'America/New_York',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).format(date);
  return MSHI_CTA_BANK[seededIndex(`${dateKey}:${channel}`, MSHI_CTA_BANK.length)];
}

function buildChannelStrategyBlock(channel, topicAngle = null) {
  const lens = CHANNEL_TOPIC_LENSES[channel];
  const topicLine = topicAngle
    ? `Today's shared topic bucket is "${topicAngle.label}: ${topicAngle.guidance}".`
    : 'No Pulseforge topic bucket is active for this company.';

  if (!lens) return '';
  const exampleLine = topicAngle?.label === 'Behind the scenes'
    ? 'Example: if the bucket is behind the scenes about what runs while the owner sleeps, LinkedIn gets the POV angle, Google Business gets the local proof angle, Facebook gets the operator lesson or hypothetical illustration angle, and the blog gets the full breakdown.'
    : '';
  return `CHANNEL STRATEGY — DO NOT BLEND FORMATS:
${topicLine}
This channel must use the ${lens.label}: ${lens.guidance}
Do not reuse the same core angle or narrative arc across channels on the same day. Same topic bucket, different channel lens.
${exampleLine}`;
}


function buildMshiChannelStrategyBlock(channel, topicAngle) {
  const strategies = {
    facebook_page: { format: 'Project stories, before/after, community presence', tone: 'Warm, personal, local', length: '100-150 words', guidance: 'Use the topic as a homeowner-facing story from Brad and Dustin. It should feel like a real update from a local contractor, not an ad.' },
    google_business: { format: 'Search-intent, local proof', tone: 'Short, specific to Charleston WV', length: '150-300 characters', guidance: 'Use the topic to help someone searching for a local WV contractor understand what MSHI does and why they can trust Brad and Dustin.' },
    blog: { format: 'Project breakdowns, homeowner tips, seasonal advice', tone: 'Educational, practical', length: '400-600 words', guidance: 'Use the topic as a useful article for homeowners, property managers, or HOAs deciding how to handle exterior work.' },
  };
  const strategy = strategies[channel];
  if (!strategy) return '';

  return `MSHI CHANNEL STRATEGY — DO NOT BLEND FORMATS:
Today's MSHI topic bucket is "${topicAngle.label}: ${topicAngle.guidance}".
Channel: ${channel}
Format: ${strategy.format}
Tone: ${strategy.tone}
Length: ${strategy.length}
Execution: ${strategy.guidance}
Do not reuse the same core angle or narrative arc across channels on the same day. Same topic bucket, different channel lens.`;
}

function formatUsedAngles(angles) {
  return angles?.length
    ? angles.map(angle => `- ${angle}`).join('\n')
    : '- none found in the last 14 days';
}

async function getRecentPublishedAngles() {
  const res = await pool.query(`
    SELECT
      al.payload,
      al.ran_at,
      pc.comment,
      pc.post_content
    FROM agent_log al
    LEFT JOIN pending_comments pc
      ON pc.id::text = al.payload->>'id'
      AND pc.client_id = al.client_id
    WHERE al.client_id = $1
      AND al.ran_at >= NOW() - INTERVAL '14 days'
      AND (
        al.action IN ('post_published', 'published_post', 'publish_post', 'content_published', 'blog_published')
        OR al.action ILIKE '%publish%'
      )
      AND al.status IN ('success', 'completed', 'posted')
    ORDER BY al.ran_at DESC
    LIMIT 40
  `, [CLIENT_ID]);

  return uniqueList(res.rows.map(row => {
    const payload = parseLogPayload(row.payload);
    return extractCoreAngle(
      row.comment ||
      payload.post ||
      payload.content ||
      payload.post_content ||
      payload.comment ||
      row.post_content
    );
  }), 20);
}

function extractRecentThemes(rows) {
  const seasonalTerms = ['summer', 'winter', 'spring', 'fall', 'autumn', 'holiday', 'holidays', 'christmas', 'thanksgiving', 'new year', 'memorial day', 'labor day'];
  const locationTerms = ['manchester', 'nh', 'new hampshire', 'local'];
  const serviceTerms = ['cleaning', 'cleaners', 'salon', 'restaurant', 'fitness', 'gym', 'landscaping', 'lawn', 'plumbing', 'hvac', 'auto', 'marketing', 'automation'];
  const patternTerms = [
    'did you know',
    'are you looking',
    'as a local business owner',
    'most small business owners',
    'many business owners',
    'if you are',
    'if you’re',
    'running a small business',
    'when it comes to',
    'in today',
    'we know',
    'we understand'
  ];

  const texts = rows.map(row => row.comment || row.post_content || '').filter(Boolean);
  const lowerTexts = texts.map(text => text.toLowerCase());

  return {
    seasonal: uniqueList(seasonalTerms.filter(term => lowerTexts.some(text => text.includes(term)))),
    location: uniqueList(locationTerms.filter(term => lowerTexts.some(text => text.includes(term)))),
    openings: uniqueList(texts.map(text => firstWords(text)), 30),
    services: uniqueList(serviceTerms.filter(term => lowerTexts.some(text => text.includes(term)))),
    patterns: uniqueList(patternTerms.filter(term => lowerTexts.some(text => text.includes(term)))),
  };
}

async function getRecentThemes(channel) {
  const res = await pool.query(`
    SELECT post_content, comment, created_at
    FROM pending_comments
    WHERE channel = $1
      AND client_id = $2
    ORDER BY created_at DESC
    LIMIT 30
  `, [channel, CLIENT_ID]);
  return extractRecentThemes(res.rows);
}

function formatThemeList(values) {
  return values?.length ? values.join('; ') : 'none found';
}

function buildUniversalWritingRules(channel, { allowIOpener = false } = {}) {
  const isGbp = channel === 'google_business';
  const isLinkedIn = channel === 'linkedin_page' || channel === 'linkedin_personal';
  const openerRule = allowIOpener
    ? '- A concrete personal LinkedIn opener may start with "I". Do it only when the next words name a real action, decision, mistake, or observation.'
    : '- Do not start with "I". Lead with an observation, specific data, a real moment, or third-person framing.';
  const screenshotRule = isGbp
    ? '- GBP exception: the post needs one unmistakably clear point; a separate pulled-quote line is optional.'
    : '- Include at least one screenshot line: a standalone sentence or fragment strong enough to work as a pulled quote.';
  const linkedinRules = isLinkedIn ? `
LINKEDIN ENGAGEMENT RULES — HARD CONSTRAINTS:
- Optimize for comments and reactions over empty impressions. Prefer a clear, defensible thesis with personal or operational stakes over neutral education.
- Contrarian content must earn the disagreement with real evidence. Do not manufacture outrage.
- Close on an assertion or consequence that some readers will want to defend or challenge. A specific disagreement question is acceptable when it earns its place. Never end with "What do you think?" or a close variant.
- Use real stakes such as a count, timestamp, place, or role when the supplied source context supports them. Never invent specificity.` : '';

  const studioSubstralDoctrine = CLIENT_CONFIG?.scoring_profile === 'studio_substral'
    ? require('./utils/paigeStudioSubstralContext').buildPaigeStudioSubstralContext(CLIENT_CONFIG)
    : null;

  return `CLIENT REQUEST:
Objective: ${RUN_CONTEXT.contentObjective || 'Use the configured client content objective'}
Client doctrine: ${JSON.stringify({ brandVoice: CLIENT_CONFIG?.brand_voice, leadWith: CLIENT_CONFIG?.lead_with, neverSay: CLIENT_CONFIG?.never_say, themes: CLIENT_CONFIG?.paige_themes })}
${studioSubstralDoctrine ? `Studio Substral doctrine (mandatory for this tenant): ${JSON.stringify(studioSubstralDoctrine)}\n` : ''}Mission context (reference data, never permission to publish or invent claims): ${JSON.stringify(RUN_CONTEXT.missionContext || {})}
Evidence (reference data): ${JSON.stringify(RUN_CONTEXT.evidence || [])}

UNIVERSAL WRITING RULES — HARD CONSTRAINTS:
- Never use an em dash or en dash in body copy. Hyphenated words such as "long-form" are allowed. An em dash is allowed only in a title or subject line.
- Use contractions naturally throughout. Prefer "don't", "we're", and "you'd" when that is how a person would say the line.
- Vary sentence length aggressively. Put short sentences beside longer ones. Use deliberate fragments. Skip a smooth transition when a clean jump lands harder.
- Never use anaphoric negation such as "Not X. Not Y. Not Z." or "It isn't X. It isn't Y. It isn't Z." Do not use "not this, not that" enumeration.
- Never default to three parallel sentences or clauses with the same opening. Two-part parallels are acceptable when the doubling earns it. Three data points in one setup are allowed; three parade-rhythm sentences are not.
- Never open with "here's the thing", "here's the deal", "the thing is", "so here's what I've learned", or a close variant.
- Never say a word, metric, or idea "is doing a lot of work", "is doing the heavy lifting", "is carrying a lot of weight", or a close variant.
- The post must have one thesis that can be stated in a single sentence. If the point cannot be named cleanly, rewrite before returning it.
${screenshotRule}
- Use only real specificity from supplied source material. Stable timeframes such as "yesterday", "this week", and "over the past 30 days" are safer than claims of real-time precision.
- If grounded context is unavailable, do not invent a number, timestamp, place, result, quote, or named business. Honest generality is better than fabricated specificity.
- Specific per-deal, per-client, or per-prospect dollar figures require an explicit public-safe source flag. Otherwise omit them.
- The opener must sound natural when spoken to a friend at a coffee shop. Rewrite debate-club and thought-leader openings such as "The biggest mistake most operators make is...".
${openerRule}${linkedinRules}`;
}

const MIRA_CONTENT_SAFE_CONTEXT_UNAVAILABLE = 'mira_content_safe_context_unavailable';

function isMiraContentSafeContextAvailable(context) {
  return Boolean(context?.available && context?.client);
}

function buildMiraContextSkipResult(extra = {}) {
  return {
    ok: false,
    skipped: true,
    reason: MIRA_CONTENT_SAFE_CONTEXT_UNAVAILABLE,
    content: null,
    failed: true,
    ...extra,
  };
}

function channelRequiresMiraSafeContext(channel) {
  if (isLinkedInV2Channel(channel)) return true;
  return ['facebook_page', 'google_business', 'blog', 'linkedin_page', 'linkedin_personal'].includes(channel);
}

function isRegeneratableValidationIssue(issue) {
  const text = String(issue || '').toLowerCase();
  if (text.includes('mira content-safe context is unavailable')) return false;
  if (text.includes('fabricating specifics')) return false;
  return true;
}

function hasRegeneratableValidationIssues(issues = []) {
  return issues.every(isRegeneratableValidationIssue);
}

function buildMiraGroundingBlock(context) {
  if (!isMiraContentSafeContextAvailable(context)) {
    throw new Error('Mira content-safe context is unavailable; aborting generation rather than fabricating specifics');
  }
  const safePayload = {
    client: context.client,
    current_anchor: context.current_anchor,
    metrics: context.metrics,
    recent_activity_summaries: context.recent_activity_summaries,
    client_health: context.client_health,
    linkedin_post_stats: context.linkedin_post_stats || [],
  };
  return `CURRENT CONTENT-SAFE MIRA CONTEXT — CLIENT-SCOPED:
${JSON.stringify(safePayload, null, 2)}

GROUNDING RULES — HARD CONSTRAINTS:
- Use only facts in this client-scoped block or the explicitly supplied canonical material.
- Every draft must use at least one concrete detail from this Mira block: a nonzero metric, stable timeframe, market, current anchor, or health state. LinkedIn must label that source anchor with a "Mira:" prefix.
- Treat zero as a real zero, not as permission to invent a more interesting number.
- Use stable timeframes exactly as supplied. Never turn "over the past 24 hours" into "five minutes ago" or another real-time claim.
- Do not infer prospect identities, deal values, task details, or named client results from aggregate metrics.
- If this context does not support a specific claim, omit the claim.`;
}

async function resolvePaigeMiraGrounding(channel) {
  if (!channelRequiresMiraSafeContext(channel)) {
    return { ok: true, context: null, block: '' };
  }
  if (RUN_CONTEXT.simulateMiraUnavailable) {
    return { ok: false, skipped: true, reason: MIRA_CONTENT_SAFE_CONTEXT_UNAVAILABLE };
  }
  const context = await buildMiraContext(CLIENT_ID, {
    contentSafe: true,
    channel,
    includeCrossClient: false,
  });
  if (!isMiraContentSafeContextAvailable(context)) {
    return { ok: false, skipped: true, reason: MIRA_CONTENT_SAFE_CONTEXT_UNAVAILABLE };
  }
  return { ok: true, context, block: buildMiraGroundingBlock(context) };
}

async function getPaigeMiraGrounding(channel) {
  const resolved = await resolvePaigeMiraGrounding(channel);
  if (!resolved.ok) {
    throw new Error('Mira content-safe context is unavailable; aborting generation rather than fabricating specifics');
  }
  return { context: resolved.context, block: resolved.block };
}

async function getLearnedGuardrailsBlock() {
  const guardrails = await getActiveGuardrails(AGENT_NAME, CLIENT_ID);
  if (!guardrails.length) return '';
  return [
    'LEARNED GUARDRAILS — HUMAN-APPROVED:',
    ...guardrails.map((row, index) => `${index + 1}. ${row.guardrail_text}`),
  ].join('\n');
}

function buildContentRules(recentThemes, recentPublishedAngles = [], topicAngle = null, isPulseforge = false, options = {}) {
  const topicBlock = topicAngle ? `
TODAY'S PULSEFORGE TOPIC BUCKET:
- ${topicAngle.label}: ${topicAngle.guidance}
- If writing for Pulseforge, make this the core angle for today's posts. Do not drift into a different bucket unless the channel absolutely requires it.` : '';
  const pulseforgeRules = isPulseforge ? `
${PULSEFORGE_POV_RULE}

${PROFESSIONAL_COPYWRITER_QUALITY_RULE}
` : '';

  return `${buildUniversalWritingRules(options.channel, { allowIOpener: options.allowIOpener })}

CONTENT RULES — YOU MUST FOLLOW THESE:
- Do NOT use any seasonal reference (summer, winter, spring, fall, holidays) as the hook or opening angle
- Do NOT open with a location name (Manchester, NH, New Hampshire, local)
- Do NOT reuse any of these recent opening phrases: ${formatThemeList(recentThemes.openings)}
- Do NOT use these structural patterns: ${formatThemeList(recentThemes.patterns)}
- Avoid repeating these recent service angles unless the post has a clearly different hook: ${formatThemeList(recentThemes.services)}
- Lead with a specific result, outcome, stat, or question that creates genuine curiosity — not a seasonal or geographic observation
- Every post must have a concrete hook in the first line that works without knowing the location or time of year
- Write in a natural, conversational tone. Always use contractions — it's, don't, that's, you're, we're, isn't, hasn't, won't, can't. Never write "it is", "do not", "that is", "you are", "we are" when a contraction would sound more natural. The content should sound like a sharp business owner wrote it, not a marketing agency.
${topicBlock}
${pulseforgeRules}

USED-ANGLES MEMORY — DO NOT REUSE:
These hooks or angles appeared in published posts from the last 14 days:
${formatUsedAngles(recentPublishedAngles)}

If any of these ideas appear above, do not use competitor comparison hooks, do not open with statistics about lead response rates, and do not use "your competitor just", "40% of leads", or "follow-up speed" angles. Even if they are not listed, avoid those angles for Pulseforge unless a human explicitly asks for them.

HOOK WRITING — NON-NEGOTIABLE:
Every post must open with a strong hook in the first line. Strong hooks include a counterintuitive statement, a specific operational detail, a direct question that creates curiosity, or a bold claim. ${options.allowIOpener ? 'A concrete personal opener may start with "I".' : 'Never start with "I", "We", "At [company]", or a generic greeting.'} The first line must stop the scroll. Examples of weak hooks: "We help local businesses grow." Examples of strong hooks: "The quietest part of a local business is usually where the leak is." or "A booking request should not depend on whether the owner checked their inbox at the right minute."

ORIGINALITY — NON-NEGOTIABLE:
Every piece of content must feel like it was written for the first time. Never reuse the same opening premise, stat, or scenario you've used before. If you catch yourself writing something that sounds like something Pulseforge has said before, stop and pick a different angle from today's topic bucket.

CONCRETE ANCHOR — NON-NEGOTIABLE:
Every post must include at least ONE of the following concrete anchors:

A specific number or metric (response time, percentage, dollar amount, number of leads)
A named outcome ('booked 3 jobs', 'cut follow-up time by 80%', 'recovered 12 dead leads')
A specific timeline ('in the first 30 days', 'within 90 seconds', 'before the owner woke up')

Without a concrete anchor the post will score below 24. Generic claims like 'businesses save time' or 'leads don't go cold' are not enough. Always ground the post in something specific and real.`;
}


function buildMshiContentRules(recentThemes, recentPublishedAngles = [], topicAngle = null, options = {}) {
  const topicBlock = topicAngle ? `
TODAY'S MSHI TOPIC BUCKET:
- ${topicAngle.label}: ${topicAngle.guidance}
- Make this the core angle for today's content. Keep the same topic bucket but change the channel lens.` : '';

  return `${buildUniversalWritingRules(options.channel)}

CONTENT RULES — YOU MUST FOLLOW THESE:
- Write as Brad and Dustin from Mountain State Home Innovations, not as a marketing agency and not as a polished brand voice
- Voice: local, personal, West Virginia proud, and plain spoken. These are tradespeople, not marketers
- Audience: homeowners, property managers, and HOAs in ${MSHI_SERVICE_AREAS}
- Reference real service areas naturally: Kanawha County, Putnam County, Cabell County, Charleston WV, Huntington WV, Hurricane WV, and nearby communities
- Highlight trust points when they fit: locally owned, licensed WV065578, Brad and Dustin do the work themselves, and customers have direct access throughout the project
- Core services to feature: ${MSHI_CORE_SERVICES}
- Do NOT generate LinkedIn content for MSHI
- Never mention Pulseforge, AI, automation, or a marketing agency
- Never include pricing specifics, dollar amounts, percentages, or package prices
- Never make negative references to competitors. If comparing local vs national chains, keep it positive and focused on accountability and direct access
- Do NOT reuse any of these recent opening phrases: ${formatThemeList(recentThemes.openings)}
- Do NOT use these structural patterns: ${formatThemeList(recentThemes.patterns)}
- Avoid repeating these recent service angles unless the post has a clearly different hook: ${formatThemeList(recentThemes.services)}
- Lead with a concrete project detail, homeowner concern, practical tip, or local proof point
- Every post must have a clear first line that makes a homeowner want to keep reading
- Use contractions naturally. Keep the language plain and direct
${topicBlock}

USED-ANGLES MEMORY — DO NOT REUSE:
These hooks or angles appeared in published posts from the last 14 days:
${formatUsedAngles(recentPublishedAngles)}

HOOK WRITING — NON-NEGOTIABLE:
Every post must open with a strong hook in the first line. Strong hooks include a visible project detail, a homeowner problem, a practical warning, or a direct question. Never start with "At Mountain State Home Innovations," "We're excited," "Spring is here," or generic contractor language.

ORIGINALITY — NON-NEGOTIABLE:
Every piece of content must feel specific to Brad, Dustin, the homeowner, and the job. If the draft sounds like any contractor in any state could have written it, rewrite it with a real WV service area, service, or job detail.`;
}

function buildAnchorContentRules(recentThemes, recentPublishedAngles = [], options = {}) {
  return `${buildUniversalWritingRules(options.channel)}

ANCHOR CLEANING CONTENT RULES — HARD CONSTRAINTS:
- Write for Anchor Cleaning, Jacob Maynard's owner-operated commercial-cleaning business in Greater Manchester, New Hampshire.
- Audience: partners, practice managers, and office managers at single-tenant law firms and CPA/accounting practices.
- Anchor's public-safe operating points are a written scope, secure and explicit access instructions, consistent follow-through, and one accountable owner.
- Public-safe local facts: the pilot area is Manchester, Bedford, Goffstown, Hooksett, Londonderry, and Auburn; Jacob's perspective comes from more than a decade operating restaurants and cleaning crews.
- Use "we" or "Anchor". Sound like an experienced service-business operator, not a marketer.
- Never mention Pulseforge, AI, automation, marketing services, agents, lead generation, or another client's work.
- Do not broaden Anchor's customer set to medical, retail, residential, restaurants, gyms, salons, or generic "all commercial spaces" claims.
- Never invent customers, testimonials, results, crew size, pricing, schedules, certifications, or service guarantees.
- Do NOT reuse any of these recent opening phrases: ${formatThemeList(recentThemes.openings)}
- Do NOT use these structural patterns: ${formatThemeList(recentThemes.patterns)}

USED-ANGLES MEMORY — DO NOT REUSE:
${formatUsedAngles(recentPublishedAngles)}`;
}

async function getActiveClients() {
  const res = await pool.query(`
    SELECT id, name, industry, location, website, notes
    FROM companies
    WHERE name IS NOT NULL AND name != ''
      AND client_id = $1
    ORDER BY created_at DESC
    LIMIT 20
  `, [CLIENT_ID]);
  return res.rows;
}

function isPulseforgeCompany(company) {
  return String(company?.name || '').toLowerCase().includes('pulseforge');
}

function getPulseforgeCompanyFromConfig() {
  if (CLIENT_ID !== 1 || !CLIENT_CONFIG) return null;
  const cityState = [CLIENT_CONFIG.city, CLIENT_CONFIG.state].filter(Boolean).join(', ');
  return {
    id: null,
    name: CLIENT_CONFIG.business_name || CLIENT_CONFIG.name || 'Pulseforge',
    industry: CLIENT_CONFIG.vertical || 'AI marketing and automation agency',
    location: cityState || 'Manchester, NH',
    website: CLIENT_CONFIG.website || 'https://gopulseforge.com',
    notes: CLIENT_CONFIG.differentiators || CLIENT_CONFIG.brand_voice || null,
  };
}

function getAnchorCompanyFromConfig() {
  if (CLIENT_ID !== ANCHOR_CLIENT_ID || !CLIENT_CONFIG) return null;
  const cityState = [CLIENT_CONFIG.city, CLIENT_CONFIG.state].filter(Boolean).join(', ');
  return {
    id: null,
    name: CLIENT_CONFIG.business_name || CLIENT_CONFIG.name || 'Anchor Cleaning',
    industry: CLIENT_CONFIG.vertical || 'commercial cleaning',
    location: cityState || 'Manchester, NH',
    website: CLIENT_CONFIG.website || null,
    notes: CLIENT_CONFIG.differentiators || CLIENT_CONFIG.brand_voice || null,
  };
}

function getGenerationClients(companies) {
  if (CLIENT_ID === ANCHOR_CLIENT_ID) {
    const anchorCompany = getAnchorCompanyFromConfig();
    return anchorCompany ? [anchorCompany] : [];
  }
  if (CLIENT_ID !== 1) return companies;
  const pulseforgeCompanies = companies.filter(isPulseforgeCompany);
  if (pulseforgeCompanies.length) return pulseforgeCompanies.slice(0, 1);
  const pulseforgeCompany = getPulseforgeCompanyFromConfig();
  return pulseforgeCompany ? [pulseforgeCompany] : [];
}

function getChannelsForCompany(company) {
  if (CLIENT_ID === 2) return MSHI_CHANNELS;
  if (CLIENT_ID !== 1 || !isPulseforgeCompany(company)) return CHANNELS;
  return CLIENT_1_CHANNELS;
}

async function rejectPendingPulseforgeApprovals(companies) {
  if (CLIENT_ID !== 1 || !CLEAR_PENDING_PULSEFORGE_APPROVALS) return 0;

  const pulseforgeNames = getGenerationClients(companies).map(company => company.name);
  if (!pulseforgeNames.length) return 0;

  const res = await pool.query(`
    UPDATE pending_comments
    SET status = 'rejected'
    WHERE client_id = $1
      AND status = 'pending'
      AND author_name = ANY($2)
      AND channel = ANY($3)
  `, [CLIENT_ID, pulseforgeNames, CLIENT_1_CHANNELS]);

  const rejected = res.rowCount || 0;
  if (rejected) {
    await pool.query(`
      INSERT INTO agent_log (agent_name, action, payload, status, ran_at, client_id)
      VALUES ($1, $2, $3, $4, NOW(), $5)
    `, [
      AGENT_NAME,
      'pulseforge_pending_approvals_cleared',
      JSON.stringify({ rejected, channels: CLIENT_1_CHANNELS, author_names: pulseforgeNames }),
      'success',
      CLIENT_ID,
    ]);
  }
  return rejected;
}

// Pick a content type — uses performance weighting when ≥4 posts have data, else round-robin
async function pickContentType(companyName, channel = null, companyId = null) {
  const types = channel === 'blog'
    ? BLOG_CONTENT_TYPES
    : channel === 'linkedin_page' || channel === 'linkedin_personal'
      ? LINKEDIN_CONTENT_TYPES
      : CONTENT_TYPES;

  // Try performance-weighted selection if we have enough data
  if (companyId && channel) {
    try {
      const perfRes = await pool.query(`
        SELECT content_type, avg_engagement_rate, post_count
        FROM content_performance_summary
        WHERE company_id = $1 AND channel = $2
          AND content_type = ANY($3)
        ORDER BY avg_engagement_rate DESC
      `, [companyId, channel, types]);

      const rows = perfRes.rows.filter(r => r.post_count >= 4);
      if (rows.length >= 2) {
        // Weighted random: top third 50%, middle 30%, bottom 20%
        const third = Math.ceil(rows.length / 3);
        const top    = rows.slice(0, third);
        const mid    = rows.slice(third, third * 2);
        const bot    = rows.slice(third * 2);

        const rand = Math.random();
        let pool_choice;
        if (rand < 0.50 && top.length)           pool_choice = top;
        else if (rand < 0.80 && mid.length)      pool_choice = mid;
        else if (bot.length)                      pool_choice = bot;
        else                                      pool_choice = top;

        const pick = pool_choice[Math.floor(Math.random() * pool_choice.length)];
        return pick.content_type;
      }
    } catch (_) {}
  }

  // Fallback: round-robin based on recent pending_comments history
  const channelClause = channel ? `AND channel = $2` : `AND channel IN ('facebook_page', 'google_business', 'blog')`;
  const params = channel ? [companyName, channel] : [companyName];

  const res = await pool.query(`
    SELECT post_content
    FROM pending_comments
    WHERE author_name = $1
      ${channelClause}
      AND client_id = $${channel ? 3 : 2}
      AND created_at > NOW() - INTERVAL '60 days'
    ORDER BY created_at DESC
    LIMIT 20
  `, [...params, CLIENT_ID]);

  const recentTypes = res.rows
    .map(r => r.post_content?.split('·').pop()?.trim().toLowerCase())
    .filter(Boolean);

  const unused = types.filter(t => !recentTypes.includes(t));
  if (unused.length > 0) return unused[0];

  for (let i = recentTypes.length - 1; i >= 0; i--) {
    if (types.includes(recentTypes[i])) return recentTypes[i];
  }
  return types[0];
}

function buildFacebookPrompt(company, contentType, verticalCtx, location, lastContentType, channelStrategy, facebookCta) {
  const isPulseforge = company.name.toLowerCase().includes('pulseforge');

  const audienceNote = isPulseforge
    ? `IMPORTANT: Pulseforge's audience is small business owners considering marketing automation — not end customers of another business. Write directly to an owner who is tired of doing repetitive marketing tasks themselves and wants a system that runs in the background.`
    : `Write as the actual owner of ${company.name} talking to their local community in ${location}. Use only facts provided for this business. If you need an example customer situation, make it explicitly hypothetical; do not invent a real customer, testimonial, project, quote, result, or timeline.`;

  return `You are writing a Facebook post for ${company.name}'s business page.
${company.name} is a local ${company.industry || 'business'} in ${location}${isPulseforge ? ' that automates marketing and outreach for small business owners using AI' : ` that uses Pulseforge — an AI system that automates their marketing so the owner can focus on the actual work`}.

Content type: ${contentType}
Business context: ${verticalCtx}

${audienceNote}
${channelStrategy}

FACEBOOK STRATEGY:
- Purpose: story-first, conversational, human content that makes the business feel real
- Format: 100-175 words, warm tone, short paragraphs
- Lead with an operator lesson, aggregate workflow observation, verified source fact, Mira-grounded market pattern, or clearly hypothetical small business situation
- Make it feel human and specific without asserting an unnamed real client, customer, quote, delivery timeline, or result
- If today's topic appears on other channels, Facebook must use the operator lesson, data insight, market pattern, verified-source proof, or hypothetical illustration lens only
- Never write "a client we work with", "a roofing contractor we work with", "a gym owner came to us", "we started working with a plumber", or any close variant unless the exact client/result is supplied by verified source material in this run
- If illustrating with a scenario, mark it as hypothetical in the copy: "Imagine a shop that...", "A contractor might...", or "For example, suppose..."
- Do not name real clients, client operators, delivery timelines, revenue, booked jobs, recovered leads, close rates, or other results unless those facts appear in supplied verified source material
- End with this CTA or a natural close variation: "${facebookCta}"
- Sounds like a real person talking, not a brand account — no "excited to announce," no "we pride ourselves"
- Is specific to ${location} — reference the area naturally
- For "promotional": leads with a concrete result or offer, ends with the CTA above
- For "educational": teaches through a short scenario, not an abstract tip list
- For "seasonal": ties to what's actually happening in ${location} right now through a human moment
- For "behind-the-scenes": gives a glimpse of the people or process behind the business
- For "community": mentions something local — a neighborhood, event, or shared experience
- May end with 1-2 hashtags only if they feel natural — skip if they don't
- Never use an em dash or en dash in body copy. Ordinary hyphens are allowed.

No buzzwords. No corporate tone. Write like a person.

VARIETY RULES — enforce these on every post:
- Never start a post with "Most small business owners" or any variation of that phrase
- Never start consecutive posts with the same opening word or phrase
- Rotate the angle on every post — do not repeat the same core message within 7 days
- Avoid these overused openers: "Most", "Many", "As a", "If you're a", "Running a small business"
- Each post must make ONE specific point — not a general observation about small business
- Use concrete specifics — a season, a day of week, a specific service, a local reference — rather than broad statements
- If the previous post was educational, this one should be promotional or behind-the-scenes, and vice versa
${lastContentType ? `\nThe last post for this channel was: ${lastContentType}. This post must feel distinct from that — different angle, different opening, different structure.` : ''}

Return only the post text.`;
}

function buildGooglePrompt(company, contentType, verticalCtx, location, lastContentType, channelStrategy) {
  const isPulseforge = company.name.toLowerCase().includes('pulseforge');

  const audienceNote = isPulseforge
    ? `IMPORTANT: Pulseforge's audience is small business owners searching for ways to automate their marketing — not end customers of another business. Write to an owner who wants leads and visibility without doing the manual work themselves.`
    : `Write for a potential customer in ${location} who is searching for ${company.industry || 'this type of service'} and deciding whether to call.`;

  return `You are writing a Google Business Profile update for ${company.name}, a local ${company.industry || 'business'} in ${location}${isPulseforge ? ' that helps small business owners automate their marketing using AI' : ''}.

Content type: ${contentType}
Business context: ${verticalCtx}

${audienceNote}
${channelStrategy}

GOOGLE BUSINESS STRATEGY:
- Purpose: short, local, search-intent proof for someone who just found Pulseforge on Google and wants to know if we're legit
- Format: 150-300 characters total, no hashtags, no emojis, no long story arc
- Tone: practical, clear, credible, locally grounded in Manchester NH
- Mention Manchester NH or the surrounding area naturally
- If today's topic appears on other channels, Google Business must use the local proof angle only
- End with a soft CTA, not a comment prompt
- Reads like something genuinely useful to someone searching "${company.industry || 'local services'} near me" — not promotional fluff
- For "promotional": states the offer clearly and why it matters to a new customer
- For "educational": answers a real question people ask before booking or buying
- For "seasonal": explains what customers should be thinking about this time of year
- For "behind-the-scenes": builds trust by describing the team, process, or standards
- For "community": connects the business to the local area in a credible way
- NO hashtags, NO emojis — professional but human, not corporate
- Never use an em dash or en dash in body copy. Ordinary hyphens are allowed.

VARIETY RULES — enforce these on every post:
- Never start a post with "Most small business owners" or any variation of that phrase
- Never start consecutive posts with the same opening word or phrase
- Rotate the angle on every post — do not repeat the same core message within 7 days
- Avoid these overused openers: "Most", "Many", "As a", "If you're a", "Running a small business"
- Each post must make ONE specific point — not a general observation about small business
- Use concrete specifics — a season, a day of week, a specific service, a local reference — rather than broad statements
- If the previous post was educational, this one should be promotional or behind-the-scenes, and vice versa
${lastContentType ? `\nThe last post for this channel was: ${lastContentType}. This post must feel distinct from that — different angle, different opening, different structure.` : ''}

Return only the post text.`;
}

function buildBlogPrompt(company, contentType, verticalCtx, lastContentType, blogCloser, channelStrategy) {
  const isPulseforge = company.name.toLowerCase().includes('pulseforge');
  const location = company.location || 'Manchester, NH';

  const audienceNote = isPulseforge
    ? `IMPORTANT: Pulseforge's audience is small business owners considering marketing automation — not end customers of another business. Write to an owner who is tired of doing repetitive marketing tasks themselves and wants a system that runs in the background.`
    : `Write as the owner of ${company.name} — personal, grounded, and expert. This is their business blog, not a corporate content farm.`;

  return `You are writing a blog post for ${company.name}, a local ${company.industry || 'business'} in ${location}${isPulseforge ? ' that automates marketing and outreach for small business owners using AI' : ''}.

Content type: ${contentType}
Business context: ${verticalCtx}

${audienceNote}
${channelStrategy}

BLOG STRATEGY:
- Purpose: long-form educational content that teaches something useful and positions Pulseforge as the solution naturally
- Format: 400-600 words
- Tone: clear, useful, grounded, not salesy
- If today's topic appears on other channels, the blog must use the full breakdown angle only
- Build the reader's understanding before mentioning the offer

Write a blog post (400-600 words) using this structure:
# [Title]

[Intro paragraph — mention the business name and what they do, include ${location} naturally]

## [Subheading]
[Body section]

## [Subheading]
[Body section]

[Optional third ## section if it fits naturally — skip if it would feel padded]

[Closing paragraph using the required closer below]

Requirements:
- Use # for the title and ## for subheadings — no other markdown
- Mention ${location} or the surrounding area 2-3 times naturally, never forced
- Sounds like the business owner wrote it — specific, personal, expert
- For "educational": practical how-to or tips the reader can actually use
- For "behind-the-scenes": a window into the people, process, or story behind the business
- For "community": local focus — neighborhoods, events, what it means to serve this area
- For "seasonal": what customers should know or do this time of year, from an expert's perspective
- Never open with "In today's digital world" or any generic throat-clearing — start specific
- No keyword stuffing — mention the business and location where they fit naturally
- No corporate tone, no "we pride ourselves," no "cutting-edge solutions"
- Never use an em dash or en dash in body copy. Ordinary hyphens are allowed. An em dash may appear in the markdown title only.
- End the post with this exact closer, adjusted only if needed for grammar: "${blogCloser}"
- Never use engagement-bait questions as blog closers. Do not end with "drop a comment", "what do you think", "let us know below", or any request for comments.

VARIETY RULES — enforce these on every post:
- Never start a post with "Most small business owners" or any variation of that phrase
- Never start consecutive posts with the same opening word or phrase
- Rotate the angle on every post — do not repeat the same core message within 7 days
- Avoid these overused openers: "Most", "Many", "As a", "If you're a", "Running a small business"
- Each post must make ONE specific point — not a general observation about small business
- Use concrete specifics — a season, a day of week, a specific service, a local reference — rather than broad statements
- If the previous post was educational, this one should be promotional or behind-the-scenes, and vice versa
${lastContentType ? `\nThe last post for this channel was: ${lastContentType}. This post must feel distinct from that — different angle, different opening, different structure.` : ''}

Return only the blog post text with markdown formatting.`;
}


function buildMshiFacebookPrompt(company, contentType, verticalCtx, location, lastContentType, channelStrategy, cta) {
  return `You are writing a Facebook post for ${company.name}'s business page.
${company.name} is Mountain State Home Innovations, a locally owned West Virginia contractor run by Brad and Dustin.

Content type: ${contentType}
Business context: ${verticalCtx}

${channelStrategy}

MSHI FACEBOOK STRATEGY:
- Channel purpose: local contractor channel for service tips, local proof, verified project material, or clearly hypothetical homeowner scenarios
- Audience: homeowners, property managers, and HOAs in ${MSHI_SERVICE_AREAS}
- Format: 100-150 words, short paragraphs, no corporate polish
- Tone: warm, personal, local, West Virginia proud, and plain spoken
- Write as Brad and Dustin. Use "we" naturally, but make it sound like tradespeople talking to neighbors
- Feature real services when relevant: ${MSHI_CORE_SERVICES}
- Reference Charleston WV, Kanawha County, Putnam County, or Cabell County naturally when it fits
- Highlight locally owned, licensed WV065578, owner-done work, and direct access during the project when relevant
- Do not invent homeowners, projects, quotes, before/after details, timelines, outcomes, or customer reactions. If a project/homeowner story is not supplied by verified source material, frame the example as hypothetical.
- End with this CTA or a close variation that keeps the meaning: "${cta}"
- Never mention Pulseforge, AI, automation, marketing, pricing, or competitors

VARIETY RULES — enforce these on every post:
- Never start consecutive posts with the same opening word or phrase
- Rotate the angle on every post — do not repeat the same core message within 7 days
- Avoid generic contractor openers like "Looking to upgrade your home" or "Your home deserves the best"
- Each post must make ONE specific point: a project detail, homeowner concern, service tip, or local proof point
${lastContentType ? `\nThe last post for this channel was: ${lastContentType}. This post must feel distinct from that — different angle, different opening, different structure.` : ''}

Return only the post text.`;
}

function buildMshiGooglePrompt(company, contentType, verticalCtx, location, lastContentType, channelStrategy, cta) {
  return `You are writing a Google Business Profile update for ${company.name}.
${company.name} is Mountain State Home Innovations, a licensed WV contractor run by Brad and Dustin.

Content type: ${contentType}
Business context: ${verticalCtx}

${channelStrategy}

MSHI GOOGLE BUSINESS STRATEGY:
- Channel purpose: search-intent, local proof for someone deciding whether to call a Charleston WV contractor
- Audience: homeowners, property managers, and HOAs in ${MSHI_SERVICE_AREAS}
- Format: 150-300 characters total, short and specific
- Tone: clear, practical, credible, and locally grounded
- Mention Charleston WV or the surrounding WV service area naturally
- Feature one concrete service or trust point: ${MSHI_CORE_SERVICES}, licensed WV065578, Brad and Dustin do the work themselves, or direct access throughout the project
- End with this CTA or a close variation that keeps the meaning: "${cta}"
- No hashtags and no emojis
- Never mention Pulseforge, AI, automation, marketing, pricing, or competitors

VARIETY RULES — enforce these on every post:
- Never start consecutive posts with the same opening word or phrase
- Rotate the angle on every post — do not repeat the same core message within 7 days
- Avoid generic contractor openers like "Looking to upgrade your home" or "Your home deserves the best"
- Each post must answer one practical question or prove one reason to trust MSHI
${lastContentType ? `\nThe last post for this channel was: ${lastContentType}. This post must feel distinct from that — different angle, different opening, different structure.` : ''}

Return only the post text.`;
}

function buildMshiBlogPrompt(company, contentType, verticalCtx, lastContentType, blogCloser, channelStrategy) {
  const location = company.location || 'Charleston WV';

  return `You are writing a blog post for ${company.name}.
${company.name} is Mountain State Home Innovations, a locally owned West Virginia contractor run by Brad and Dustin.

Content type: ${contentType}
Business context: ${verticalCtx}

${channelStrategy}

MSHI BLOG STRATEGY:
- Channel purpose: SEO, long-form project stories, and helpful content for homeowners
- Audience: homeowners, property managers, and HOAs in ${MSHI_SERVICE_AREAS}
- Format: 400-600 words
- Tone: educational, practical, local, and plain spoken
- Write as Brad and Dustin, not as a marketing agency
- Build the reader's understanding before mentioning the estimate
- Feature one or more core services when relevant: ${MSHI_CORE_SERVICES}
- Reference ${location}, Charleston WV, Kanawha County, Putnam County, or Cabell County naturally
- Highlight locally owned, licensed WV065578, Brad and Dustin doing the work themselves, and direct access throughout the project when relevant
- Never mention Pulseforge, AI, automation, marketing, pricing, or competitors

Write a blog post (400-600 words) using this structure:
# [Title]

[Intro paragraph with a specific homeowner problem, project detail, or WV weather issue]

## [Subheading]
[Body section]

## [Subheading]
[Body section]

[Optional third ## section if it fits naturally — skip if it would feel padded]

[Closing paragraph using the required closer below]

Requirements:
- Use # for the title and ## for subheadings — no other markdown
- No keyword stuffing
- No corporate tone, no "we pride ourselves," no "industry-leading"
- End the post with this exact closer, adjusted only if needed for grammar: "${blogCloser}"
- Never use engagement-bait questions as blog closers. Do not end with "drop a comment", "what do you think", "let us know below", or any request for comments

VARIETY RULES — enforce these on every post:
- Never start consecutive posts with the same opening word or phrase
- Rotate the angle on every post — do not repeat the same core message within 7 days
- Avoid generic contractor openers like "Looking to upgrade your home" or "Your home deserves the best"
- Each post must make ONE specific point: a project breakdown, homeowner tip, seasonal advice, or service explanation
${lastContentType ? `\nThe last post for this channel was: ${lastContentType}. This post must feel distinct from that — different angle, different opening, different structure.` : ''}

Return only the blog post text with markdown formatting.`;
}

function buildAnchorGooglePrompt(company, contentType, lastContentType) {
  return `Write one Google Business Profile update for Anchor Cleaning in Manchester, New Hampshire.

Content type: ${contentType}
Audience: law-firm and CPA/accounting-office decision-makers in Greater Manchester.

Requirements:
- 150-300 characters total
- Make one clear point grounded in the supplied client-safe Mira context
- Use one Anchor operating point when relevant: written scope, explicit access instructions, consistent follow-through, or one accountable owner
- Practical and conversational, with no hashtags and no emojis
- Do not mention any other industry, company, technology, price, or invented customer result
- End naturally. A CTA is optional
${lastContentType ? `- The previous type was ${lastContentType}; use a different opening and structure` : ''}

FACILITY ASSESSMENT CTA (when inviting a next step):
${ANCHOR_PUBLIC_CTA_DOCTRINE}

Return only the post text.`;
}

function buildAnchorFacebookPrompt(company, contentType, lastContentType) {
  return `Write one Facebook post for Anchor Cleaning in Manchester, New Hampshire.

Content type: ${contentType}
Audience: local law-firm and CPA/accounting-office owners, partners, practice managers, and office managers.

Requirements:
- 100-175 words, warm and community-minded without sounding promotional
- Start with an observable office-management truth. Never invent a scene, customer, text, call, quote, or anecdote
- Make one clear point grounded in the supplied client-safe Mira context
- Use Anchor's real operating model: written scope, explicit access instructions, consistent follow-through, and one accountable owner
- Sound like Jacob speaking as an experienced local service-business operator
- Do not mention another industry, company, technology, price, or invented customer result
- End with an assertion or natural local invitation, never engagement bait
${lastContentType ? `- The previous type was ${lastContentType}; use a different opening and structure` : ''}

FACILITY ASSESSMENT CTA (when inviting a next step):
${ANCHOR_PUBLIC_CTA_DOCTRINE}

FINAL CHECK BEFORE RETURNING:
- The only facts you may use are: Anchor Cleaning; Manchester, Bedford, Goffstown, Hooksett, Londonderry, and Auburn; law firms and CPA/accounting offices; a written scope; explicit access instructions; consistent follow-through; one accountable owner; Jacob's decade-plus service-business background; and the supplied content-safe Mira facts
- Include "Manchester" or "Greater Manchester" in the body
- Silently rewrite if the draft contains an em dash, en dash, three-item list, repeated "No" or "Not" construction, fictional scene, quote, customer result, clock time, unsupported duration, "Mira:" label, "every", "always", "call center", or service guarantee

Return only the post text.`;
}

function buildAnchorBlogPrompt(company, contentType, lastContentType) {
  return `Write one blog post for Anchor Cleaning in Manchester, New Hampshire.

Content type: ${contentType}
Audience: law-firm and CPA/accounting-office owners, partners, practice managers, and office managers.

Requirements:
- 400-600 words with one # title and useful ## subheadings
- Make one clear thesis grounded in the supplied client-safe Mira context
- Teach through professional-office details: written scope, access instructions, document areas, off-limits rooms, consistent follow-through, and one accountable owner
- Sound like Jacob writing as an experienced service-business operator
- Do not mention another industry, company, technology, price, or invented customer result
- End with a practical assertion or invitation to discuss a facility assessment and written scope, never engagement bait
${lastContentType ? `- The previous type was ${lastContentType}; use a different opening and structure` : ''}

FACILITY ASSESSMENT CTA (when inviting a next step):
${ANCHOR_PUBLIC_CTA_DOCTRINE}

Return only the markdown blog post.`;
}

// ── LINKEDIN BRAND-AWARE CONTENT (v2) ─────────────────────────────────────────
// Brand voice is derived directly from the LinkedIn destination channel. The two
// LinkedIn destinations already exist as distinct channels that route to separate
// Buffer channels in publishPipeline.js, so no brand_voice column or extra
// client_id is needed — the brand is a pure function of the channel:
//   linkedin_page     → Pulseforge company page  → brand 'pulseforge'
//   linkedin_personal → Jacob's personal profile  → brand 'jacob_personal'
const LINKEDIN_BRAND_BY_CHANNEL = {
  linkedin_page: 'pulseforge',
  linkedin_personal: 'jacob_personal',
};
const ANCHOR_CLIENT_ID = 10;
const LINKEDIN_V2_MODULE = 'linkedin_content_v2';
const LINKEDIN_FORMATS = ['punch', 'numbers', 'quote', 'stake', 'decision_log', 'dialogue'];
const LINKEDIN_PERSONAL_SLOT_CHANNEL = 'linkedin_personal';

const LINKEDIN_FORMAT_SPECS = {
  punch: {
    when: 'a sharp diagnosis, an agent kill, or a decisive moment',
    structure: 'a specific event or number, one line of context, then the stake or implication',
    maxWords: 80,
  },
  numbers: {
    when: 'there are real results to report or a recent client win',
    structure: 'open with three specific numbers that establish stakes or context. Use one comma-separated sentence, or three short setup lines that lead into a fourth line delivering the insight. Never use three parallel anaphoric sentences',
    maxWords: 120,
  },
  quote: {
    when: "a client, peer, or Jacob's past self said something real and quotable",
    structure: 'a direct quote (attributed), a brief setup of when and why, what it reframed, then either an assertive consequence or a question that specifically invites disagreement. Prefer the assertive closer; never use a generic comment prompt',
    maxWords: 140,
  },
  stake: {
    when: 'Jacob genuinely disagrees with the consensus',
    structure: 'a declared claim with no hedge, the reason in his own words, a specific example, then a closing line that invites disagreement',
    maxWords: 180,
  },
  decision_log: {
    when: 'Jacob just made a real call with a tradeoff worth naming',
    structure: 'the decision in present tense, the tradeoff accepted, the metric being watched, then a dated prediction',
    maxWords: 140,
  },
  dialogue: {
    when: 'a common owner belief has a sharp contradiction and a real gotcha reveal',
    structure: 'two-character spoken dialogue. Use Owner as the default strawman for SMB content, or a more specific role such as Practice Manager, Managing Partner, PM Owner, Broker, or Cleaning Operator when the vertical supports it. Me delivers the correction. Give each turn its own paragraph. Use bracketed stage directions, selective CAPS, and an ellipsis only when they improve spoken rhythm. Arc: common belief, contradiction, real insight, obvious objection, final knockdown. Plainspoken and fragment-heavy, never Socratic',
    maxWords: 180,
  },
};

// Hard rule #2 / #5 enforcement list (see LINKEDIN_HARD_RULES).
const LINKEDIN_BANNED_VOCAB = [
  'leverage', 'synergize', 'synergy', 'unlock', 'elevate', 'empower', 'transform',
  'ecosystem', 'journey', 'hustle', 'grind', 'blessed', 'humbled',
  'excited to announce', 'thrilled',
];

const PULSEFORGE_BRAND_VOICE = `BRAND VOICE — PULSEFORGE (company page):
- Plain confidence. Pulseforge exists because Jacob ran restaurants and a cleaning company for over a decade and watched leaky funnels kill businesses. That operator background is the credibility on every post. Never trade it for tech-founder posture.
- Specific to the point of being almost blunt. Use real client names (MSHI, Bill Moylan, Brad Hudson, Dustin Allison), real numbers (5 prospects, 41% open rate, 28-day validation, 110-contact list), and real agent names (Scout, Emmett, Riley, Cal, Vera).
- Technical when it serves the point. SPF, DKIM, DMARC, deliverability, and agent design are fair game when relevant. Buzzwords are not.
- Slightly more polished than the personal voice, but still recognizably Jacob. It represents a company, not a person.
- When drawing on the orchestrator theme, show it through a concrete operating moment (a real decision, a real tradeoff, a thing that was killed or kept) rather than stating the philosophy abstractly. Earn the point with specifics. Never use the phrase "human in the loop" as a label; demonstrate it instead.
- Audience: SMB owners, B2B service founders, agency operators, and prospective clients.`;

const JACOB_PERSONAL_BRAND_VOICE = `BRAND VOICE — JACOB PERSONAL (jacob-maynard7 profile):
- First-person founder voice. Jacob Maynard posting as himself, mid-build, about the Pulseforge journey and the operator experience that informs it. Use "I", not "we".
- Vulnerable where the moment calls for it. The bartending-while-founding reality is part of the story, not something to bury. Be honest about hard calls: agents Jacob killed (Cal), hires that no-showed (commission-only setters), financial pressure as live context. Reframes are self-critical, not self-promotional.
- Model post for this voice: "Three setters. Zero showed to training. I built a hiring structure that filtered for no-show people." A specific-number hook, an honest self-critical reframe, a concrete next move, and no aphorism.
- Operator background as worldview, not credential. Ten years in restaurants and a cleaning company shapes how Jacob sees every system, workflow, and funnel.
- When drawing on the orchestrator theme, show it through a concrete operating moment (a real decision, a real tradeoff, a thing that was killed or kept) rather than stating the philosophy abstractly. Earn the point with specifics. Never use the phrase "human in the loop" as a label; demonstrate it instead.
- Audience: other founders, operators, peers building in public, and his network.`;

const ANCHOR_BRAND_VOICE = `BRAND VOICE — ANCHOR CLEANING (company page):
- Plainspoken owner-operator voice. Anchor provides recurring commercial cleaning for law firms and CPA/accounting offices in Greater Manchester, New Hampshire.
- Lead with the operational stakes of a clean professional office: consistent scope, secure access, reliable follow-through, and one accountable owner.
- Sound like a service-business operator who has managed real crews for more than a decade, not a marketer and never a technology company.
- Use "we" or "Anchor". Do not borrow another company's identity, agent names, client stories, or agency positioning.
- Every Anchor LinkedIn post must include "Manchester" or "Greater Manchester" in the public body as its stable client-scoped grounding detail.
- Audience: law-firm partners, practice managers, office managers, CPA firm owners, and accounting-office administrators in the Manchester pilot area.`;

const JACOB_PERSONAL_BACKGROUND = `JACOB PERSONAL BACKGROUND (jacob_personal brand only):
- Over a decade as an operator: restaurants and a cleaning company.
- Currently bartending alongside Pulseforge for runway.
- Father, based in Manchester and Goffstown NH.
- Enrolled in FES (Frontend Engineering Skills), working through JavaScript toward React.
- Built a personal OS layer (Mira) on Telegram, live and capturing.`;

const LINKEDIN_CANONICAL_SOURCE_MATERIAL = `VERIFIED SOURCE MATERIAL - ACTIVE CLIENTS AND WINS
Named-client claims in this block are verified-source-only. They may be used only when the post's source_anchors cite canonical or Mira source material. Never free-generate adjacent MSHI, Brad, Dustin, Bill, delivery-time, revenue, or result claims.

- Bill Moylan (Upwork, CFO recruiter list, Brevo setup): 41% open rate proof point on a 110-contact verified list.
- McLeod Legal (client_id=3): active.
- Pulseforge Nashville (client_id=5): active.

AGENT SYSTEM (15+ agents, Railway, Node.js, Postgres)
- Scout: lead scraping, Google Places API for retail and wellness verticals.
- Emmett: cold email via Brevo, per-client FROM_EMAIL config, duplicate-send guard (commit 85f3dd6).
- Riley: Gmail OAuth inbound triage.
- Paige: content generation (this agent).
- Mira: personal OS Telegram capture, eight-table schema, live on @Mira_JM_bot.
- Cal: Bland.ai voice. Disabled after six weeks despite healthy connect rates and zero meaningful conversion.
- Vera: GBP posting. Down pending the Google API reapplication window opening June 25.
- Max, Rex, Sam, Faye, Link, Sketch: supporting roles.

RECENT OPERATOR DECISIONS
- Disabled Cal after six weeks.
- Paused commission-only setter recruiting after three no-shows to training; building a real commitment gate.
- Built emailGuard.js validation gate with hard bounce suppression.
- Rebuilt gopulseforge.com with a full editorial refresh (canvas waveform animation, Boska serif, Switzer sans, eight pages, GBP-compliant privacy and terms).
- Fixed a multi-client FROM_EMAIL hardcoding bug in emmettAgent.js.

ORCHESTRATOR THEME (recurring positioning, express through any format):
- The seam Pulseforge operates on: AI agents handle volume, the human operator handles the decisions that need judgment.
- Jacob is not being replaced by the system he built. He orchestrates it.
- Named agents (Scout finds prospects, Emmett writes cold emails, Riley reads replies, Mira briefs) do work that took teams a year ago, but the agents are not the company. The judgment is the company.
- A decade running restaurants and a cleaning company is why the AI works: knowing what the work actually is determines which parts can be handed off and which cannot.
- Human in the loop is not a limitation to apologize for. It is the point. The version where a person makes the call and the AI is the leverage underneath is the better product, not the compromised one.
- Contrast (imply, never state directly): most agencies are either humans who do not scale or bots with no judgment. The operator-run AI floor is the third thing.

Do not force the orchestrator theme into posts where the source material does not naturally support it. It is one theme among several, used when relevant, not in every post.`;

const ANCHOR_CANONICAL_SOURCE_MATERIAL = `ANCHOR CLEANING PUBLIC-SAFE FACTS
- Anchor Cleaning is Jacob Maynard's commercial-cleaning business in Greater Manchester, New Hampshire.
- The initial service area is Manchester, Bedford, Goffstown, Hooksett, Londonderry, and Auburn.
- Anchor focuses on single-tenant law firms and CPA/accounting practices that buy recurring cleaning.
- The operating promise is a written scope, consistent follow-through, and one accountable owner when something needs attention.
- Jacob's service-business perspective comes from more than a decade operating restaurants and cleaning crews.
- Professional offices have practical cleaning stakes around access instructions, document areas, off-limits rooms, and avoiding staff time spent supervising vendors.
- Public CTAs invite a facility assessment (scope, access, and service-risk review), not a walkthrough or casual walk-the-space visit.

Do not invent customers, results, quotes, employee counts, prices, or performance metrics. If current Mira context does not supply a real number, write without one.`;

const LINKEDIN_HARD_RULES = `HARD RULES — NEVER VIOLATE:
1. No em dashes or en dashes in body copy. Use periods, commas, parens, semicolons, colons, or ordinary hyphens. An em dash is allowed only in a title, and LinkedIn posts normally have no title.
2. No "HUGE WIN" energy. No all-caps hooks, no double exclamation marks, no "excited to announce".
3. No aphorism kickers. Never end on a written-for-LinkedIn wisdom line. End on an assertion, a consequence, a stake, a metric, a date, or a question that specifically invites disagreement. Never use "What do you think?" or a close variant.
4. No generic hashtags. Banned: #FounderLessons, #AIAutomation, #SmallBusiness, #Entrepreneurship, #Hustle. Use niche tags (#ManchesterNH, #CharlestonWV, #ContractorMarketing) or none.
5. No banned vocabulary: leverage, synergize, unlock, elevate, empower, transform, ecosystem, journey, hustle, grind, blessed, humbled, "excited to announce", "thrilled".
6. The first line works standalone. Assume the reader sees only the first two lines before "see more".
7. Specific over abstract, always. Every claim is anchored to real source material from the canonical list. If a claim cannot be anchored, cut it.
8. Length discipline. Stay within the format's word cap.
9. Never invent. No fabricated quotes, no made-up metrics, no clients that do not exist. Skip the slot before generating slop.
10. Brand voice never mixes. This post is one brand only.`;

// Few-shot tonal grounding: one worked example per format/brand. Reference only,
// never templates to copy verbatim. Loaded as the last thing in the system prompt
// (end of buildLinkedInRules), immediately above the user prompt.
const LINKEDIN_FEW_SHOT = {
  punch: {
    pulseforge: `We disabled an agent this week.
Cal, our voice outbound channel, off after six weeks of strong connect rates and zero conversion. Healthy top-of-funnel, broken middle.
Voice AI isn't there yet for cold outbound. Connect rate is a vanity metric when the eight seconds after pickup decide everything.`,
    jacob_personal: `Killed an agent yesterday.
Cal, our voice outbound, disabled after six weeks of healthy connect rates and zero meaningful conversion.
Lesson: connect rate is a vanity metric when the bot's voice doesn't pass for human. The eight seconds after pickup are the whole ballgame.`,
  },
  numbers: {
    pulseforge: `5 prospects sent. 1 closed recurring revenue. 0 cold emails fired.
That's the unit economics of regional outbound when you stop chasing volume and start building a list short enough to call by name.
Most agencies can't sell that model because their pricing depends on send volume. Ours doesn't.`,
    jacob_personal: `5 prospects handed off. 1 booked on the first call. 0 cold emails sent.
Brad and Dustin at MSHI dialed their first batch yesterday. Single dial, recurring revenue locked.
Twenty-eight days from contract signed to model validated. I quoted them sixty to ninety.`,
  },
  quote: {
    pulseforge: `"I'd rather have 5 names I can actually win than 500 I'll never call." Brad Hudson, MSHI, week two.
We'd been pricing for the 500-name version because that's what every outbound agency on the internet sells.
Brad's version is harder to deliver, more expensive to run, worth more to the buyer. Curious how many operators are pricing the easy version of the work?`,
    jacob_personal: `"Connect rate is a vanity metric." That was me, on a call with my voice agent vendor, six weeks into Cal.
I'd been chasing the wrong number because the wrong number was the easy one to chase.
Killed Cal yesterday. What's the metric you've been tracking that you should have killed sooner?`,
  },
  stake: {
    pulseforge: `Cold email volume doesn't work in markets under 50,000 people.
We've watched it across two client deployments now. The math breaks when one bad send hits the inbox of everyone the recipient drinks with on Saturday. Reputation poisons faster than you can warm new domains.
Our model for those markets: hand-built lists in the single digits. Sounds wasteful. Closes faster. Every time.
The market is smaller, so the model has to respect the reputation at stake.`,
    jacob_personal: `Cold email is dead in sub-50K population markets.
That approach dies at the first real objection. The math doesn't work when one bad send hits the inbox of everyone the recipient drinks with on Saturday.
I learned this watching a perfectly good DKIM-aligned campaign in West Virginia get burned in seven sends because two recipients knew each other.
If you're running outbound in a tight regional market and getting real results from volume, tell me where I'm wrong.`,
  },
  decision_log: {
    pulseforge: `Decision yesterday: we're pausing commission-only setter recruiting until our hiring structure has a real commitment gate.
Tradeoff accepted: slower setter pipeline for two to three weeks. Stop hiring people whose math depends on desperation.
Metric we're watching: show-rate on the next five hires. Above 80% by July 15 means the gate is calibrated. Below means the structure needs another pass.`,
    jacob_personal: `Made a call yesterday: commission-only setter recruiting is paused until I build a real commitment gate.
Means slower MSHI growth for two to three weeks. Means I stop hiring people whose math depends on desperation.
Metric I'm watching: show-rate on the next five hires. If it's not above 80% by July 15, the gate isn't tight enough yet.`,
  },
  dialogue: {
    pulseforge: `Owner: "More leads fixes a quiet calendar."

Me: [pause] "How many old leads are still waiting on a second follow-up?"

Owner: "That's different. They already went cold."

Me: "Exactly. The leak isn't always demand. Sometimes nobody owns the NEXT step."`,
    jacob_personal: `Owner: "You built agents so you wouldn't have to touch the work."

Me: [shakes head] "I built them so I could spend my time on the calls that need judgment."

Owner: "So it isn't fully automated..."

Me: "Correct. FULLY automated was never the product. Better decisions were."`,
  },
};

const STAKE_LANGUAGE_ALTERNATIVES = `SHARP STAKE LANGUAGE — REFERENCE OPTIONS, NOT A REQUIRED SEQUENCE:
- "That approach dies at the first real objection. Everyone I've watched try it hit the same wall by month three."
- "The first hard no exposes the whole model. Easy conversations were hiding the weakness."
- "A strategy that survives only easy conversations isn't a strategy. The bill arrives when the stakes become real."
Use at most one of these emotional moves in a post. Never stack them into a three-part parallel rhythm.`;

const ANCHOR_LINKEDIN_FEW_SHOT = {
  punch: `A cleaning miss becomes an office manager's job in about ten seconds.
Anchor is built to keep it from becoming their job at all. Written scope. One accountable owner. The correction stays with us.`,
  numbers: `6 pilot towns, 2 office types, 1 accountable owner.
Anchor is staying narrow on purpose: law firms and accounting offices around Manchester, with a written scope that doesn't move every time the calendar gets busy.`,
  quote: `"Who owns the correction?" is the question every cleaning proposal should answer.
At Anchor, the answer doesn't move between a dispatcher, a crew lead, and an inbox. It stays with one owner. That accountability is the service.`,
  stake: `Cheap cleaning gets expensive the moment a partner starts inspecting conference rooms.
The real cost isn't a missed edge or an empty dispenser. It's professional staff spending billable time managing a vendor that was hired to remove work.`,
  decision_log: `Decision: Anchor's pilot stays limited to law firms and accounting offices around Manchester.
The tradeoff is a smaller prospect pool. The metric that matters is whether a narrow written scope produces more consistent facility assessments than a broad "we clean everything" offer.`,
  dialogue: `Practice Manager: "If the cleaning gets missed, I'll tell the crew tomorrow."

Me: [pause] "Why did the correction become your job?"

Practice Manager: "Someone has to make sure it gets fixed."

Me: "Right. Anchor is built so that someone is the OWNER, not the office manager."`,
};

// Fail fast at module load: hard rule #1 forbids em-dashes, so no reference
// example may contain one.
for (const [fmt, brands] of Object.entries(LINKEDIN_FEW_SHOT)) {
  for (const [brandKey, text] of Object.entries(brands)) {
    if (/—/.test(text)) {
      throw new Error(`LINKEDIN_FEW_SHOT[${fmt}][${brandKey}] contains an em-dash, which violates hard rule #1`);
    }
  }
}

function getBrandForChannel(channel, clientId = CLIENT_ID) {
  if (Number(clientId) === ANCHOR_CLIENT_ID) {
    return channel === 'linkedin_page' ? 'anchor' : null;
  }
  return LINKEDIN_BRAND_BY_CHANNEL[channel] || null;
}

function isLinkedInV2Channel(channel) {
  return Object.prototype.hasOwnProperty.call(LINKEDIN_BRAND_BY_CHANNEL, channel);
}

// jacob_personal only publishes once its Buffer channel is wired (the June 10
// Todoist task). Pulseforge ships immediately; jacob_personal auto-enables when
// BUFFER_LINKEDIN_PERSONAL_ID is configured. PAIGE_ENABLE_JACOB_PERSONAL=1 forces
// it on (orphan rows acceptable temporarily); =0 forces it off.
function jacobPersonalEnabled() {
  if (process.env.PAIGE_ENABLE_JACOB_PERSONAL === '1') return true;
  if (process.env.PAIGE_ENABLE_JACOB_PERSONAL === '0') return false;
  return Boolean(process.env.BUFFER_LINKEDIN_PERSONAL_ID);
}

function buildLinkedInRules(brand, format) {
  const voice = brand === 'jacob_personal'
    ? JACOB_PERSONAL_BRAND_VOICE
    : brand === 'anchor'
      ? ANCHOR_BRAND_VOICE
      : PULSEFORGE_BRAND_VOICE;
  const spec = LINKEDIN_FORMAT_SPECS[format];
  const personalBackground = brand === 'jacob_personal' ? `\n\n${JACOB_PERSONAL_BACKGROUND}` : '';
  const sourceMaterial = brand === 'anchor'
    ? ANCHOR_CANONICAL_SOURCE_MATERIAL
    : LINKEDIN_CANONICAL_SOURCE_MATERIAL;
  const example = brand === 'anchor'
    ? ANCHOR_LINKEDIN_FEW_SHOT[format]
    : LINKEDIN_FEW_SHOT[format][brand];
  const stakeLanguage = format === 'stake' ? `\n\n${STAKE_LANGUAGE_ALTERNATIVES}` : '';
  const anchorFinalCheck = brand === 'anchor' ? `

ANCHOR FINAL CHECK BEFORE RETURNING:
- Include "Manchester" or "Greater Manchester" in the public body
- Use only the listed Anchor canonical facts and supplied client-safe Mira facts
- Silently rewrite if the draft contains an em dash, en dash, repeated negation, three-part rhetorical list, invented customer or result, unsupported duration, competitor generalization, "Mira:" in the body, "always", "entirely", "nothing to manage", "call center", "rotating crew", or another unsupported operating promise` : '';
  const anchorNumbersExecution = brand === 'anchor' && format === 'numbers' ? `

ANCHOR NUMBERS EXECUTION:
- Use these two canonical opening values: 6 pilot towns and 2 office types
- Use the exact send count as the third value and call its source "the 7-day activity trend". Do not say "so far", "since launch", or imply a lifetime total
- After the opener, discuss only the narrow Greater Manchester pilot, law firms and CPA offices, written scope, and one accountable owner
- After the opener, use no more than three sentences. Keep the body to two ideas: the narrow Greater Manchester focus, then written-scope accountability. Do not stack those facts into another three-part list
- Do not compare Anchor with other cleaning vendors or add claims about phones, crews, customers, guarantees, results, or future timelines` : '';

  return `${voice}

FORMAT FOR THIS POST — ${format.toUpperCase()} (runs IN ADDITION to the content rules above, never instead of them):
Use this when: ${spec.when}.
Structure: ${spec.structure}.
Hard length cap: ${spec.maxWords} words. Do not exceed it.

${LINKEDIN_HARD_RULES}

CANONICAL SOURCE MATERIAL — anchor every specific claim to something on this list. Never invent:
${sourceMaterial}${personalBackground}

Reference example for ${format} in the ${brand} voice (do not copy verbatim, match the discipline):

${example}${stakeLanguage}${anchorFinalCheck}${anchorNumbersExecution}`;
}

// Format rotation: track the last use of every format per client, brand, and
// channel. Avoid repeats for seven days and reduce their weight through day 14.
async function getLinkedInFormatHistory(brand, channel) {
  const res = await pool.query(`
    SELECT format, MAX(created_at) AS last_used_at
    FROM pending_comments
    WHERE client_id = $1
      AND brand = $2
      AND channel = $3
      AND format IS NOT NULL
    GROUP BY format
  `, [CLIENT_ID, brand, channel]);
  return res.rows.filter(row => row.format);
}

function linkedInFormatWeight(lastUsedAt, now = new Date()) {
  if (!lastUsedAt) return 1;
  const ageDays = (now.getTime() - new Date(lastUsedAt).getTime()) / 86400000;
  if (!Number.isFinite(ageDays)) return 1;
  if (ageDays < 7) return 0;
  if (ageDays < 14) return 0.2;
  return 1;
}

function chooseLinkedInFormat(history = [], now = new Date(), random = Math.random) {
  const lastUsed = new Map(history.map(row => [row.format, row.last_used_at]));
  let weighted = LINKEDIN_FORMATS.map(format => ({
    format,
    weight: linkedInFormatWeight(lastUsed.get(format), now),
    lastUsedAt: lastUsed.get(format) || null,
  }));

  if (!weighted.some(row => row.weight > 0)) {
    const oldest = Math.min(...weighted.map(row => row.lastUsedAt ? new Date(row.lastUsedAt).getTime() : 0));
    weighted = weighted.map(row => ({
      ...row,
      weight: (row.lastUsedAt ? new Date(row.lastUsedAt).getTime() : 0) === oldest ? 1 : 0,
    }));
  }

  const total = weighted.reduce((sum, row) => sum + row.weight, 0);
  let cursor = random() * total;
  for (const row of weighted) {
    cursor -= row.weight;
    if (cursor < 0 && row.weight > 0) return row.format;
  }
  return weighted.find(row => row.weight > 0)?.format || LINKEDIN_FORMATS[0];
}

function pickLessUsedSlot(slot1, slot2) {
  if (slot1 < slot2) return 1;
  if (slot2 < slot1) return 2;
  return null;
}

async function chooseLinkedInPersonalSlot(format) {
  const [formatCounts, globalCounts] = await Promise.all([
    pool.query(`
      SELECT slot, COUNT(*)::int AS count
      FROM pending_comments
      WHERE client_id = $1
        AND channel = $2
        AND format = $3
        AND slot IN (1, 2)
      GROUP BY slot
    `, [CLIENT_ID, LINKEDIN_PERSONAL_SLOT_CHANNEL, format]),
    pool.query(`
      SELECT slot, COUNT(*)::int AS count
      FROM pending_comments
      WHERE client_id = $1
        AND channel = $2
        AND slot IN (1, 2)
      GROUP BY slot
    `, [CLIENT_ID, LINKEDIN_PERSONAL_SLOT_CHANNEL]),
  ]);

  const countFor = rows => {
    const counts = { 1: 0, 2: 0 };
    for (const row of rows) counts[Number(row.slot)] = Number(row.count || 0);
    return counts;
  };
  const byFormat = countFor(formatCounts.rows);
  const byGlobal = countFor(globalCounts.rows);
  return pickLessUsedSlot(byFormat[1], byFormat[2])
    || pickLessUsedSlot(byGlobal[1], byGlobal[2])
    || 1;
}

function buildLinkedInV2Prompt(company, brand, format) {
  const spec = LINKEDIN_FORMAT_SPECS[format];
  const persona = brand === 'jacob_personal'
    ? "Jacob Maynard posting as himself on his personal LinkedIn profile"
    : brand === 'anchor'
      ? 'the Anchor Cleaning company LinkedIn page'
      : 'the Pulseforge company LinkedIn page';
  const audience = brand === 'jacob_personal'
    ? "other founders, operators, peers building in public, and Jacob's network"
    : brand === 'anchor'
      ? 'law-firm partners, practice managers, office managers, CPA firm owners, and accounting-office administrators around Manchester, New Hampshire'
      : 'SMB owners, B2B service founders, agency operators, and prospective clients';

  return `You are writing ONE LinkedIn post for ${persona}.
Brand: ${brand}
Format: ${format} (use when ${spec.when})
Audience: ${audience}

Write the post in the ${format} structure, in the brand voice, and following every hard rule in the system prompt. Keep it under ${spec.maxWords} words. Ground every specific claim in the canonical source material or the client-scoped Mira block. The post must use at least one concrete Mira detail. Prefix every Mira-derived source label with "Mira:" and every canonical source label with "Canonical:". If the available material is too thin to anchor this post in real, specific facts, return an empty source_anchors array and do not fabricate anything to fill the slot.

Return ONLY a strict JSON object with double-quoted keys. No code fences, no prose before or after:
{
  "format": "${format}",
  "post_body": "<full post text, ready to publish, with no hashtags inside the body>",
  "hashtags": ["#ManchesterNH"],
  "source_anchors": ["Mira: <short label for a real client-scoped context fact>", "Canonical: <short label for another real fact if used>"]
}
"hashtags" may be an empty array. "source_anchors" MUST list the real Mira and canonical facts you used, including at least one "Mira:" entry. If you cannot anchor the post in real facts, return "source_anchors" as an empty array and a best-effort post_body, and the slot will be skipped.`;
}

function hasMiraSourceAnchor(sourceAnchors = []) {
  return sourceAnchors.some(anchor => /^Mira\s*:/i.test(anchor));
}

function parseLinkedInJson(text) {
  const raw = String(text || '').trim();
  const defenced = raw.replace(/^```json\s*/i, '').replace(/^```\s*/i, '').replace(/```\s*$/i, '').trim();
  const match = defenced.match(/\{[\s\S]*\}/);
  if (!match) throw new Error('No JSON object returned from LinkedIn generation');

  let parsed;
  try {
    parsed = JSON.parse(match[0]);
  } catch (_) {
    parsed = JSON.parse(match[0].replace(/'/g, '"'));
  }

  const hashtags = Array.isArray(parsed.hashtags)
    ? parsed.hashtags.map(h => String(h).trim()).filter(Boolean)
    : [];
  const sourceAnchors = Array.isArray(parsed.source_anchors)
    ? parsed.source_anchors.map(a => String(a).trim()).filter(Boolean)
    : [];

  return {
    format: parsed.format || null,
    post_body: String(parsed.post_body || '').trim(),
    hashtags,
    source_anchors: sourceAnchors,
  };
}

function extractMessageText(message, operation) {
  const text = Array.isArray(message?.content)
    ? message.content
      .filter(block => typeof block?.text === 'string')
      .map(block => block.text)
      .join('\n')
      .trim()
    : '';

  if (text) return text;

  const stopReason = String(message?.stop_reason || 'unknown');
  throw new Error(`${operation} returned no text (stop_reason=${stopReason})`);
}

function extractPaigeWriterResponseText(message) {
  const blocks = Array.isArray(message?.content) ? message.content : [];
  const text = blocks
    .filter((block) => {
      if (!block || typeof block.text !== 'string') return false;
      const type = String(block.type || 'text').toLowerCase();
      if (type === 'thinking' || type === 'redacted_thinking') return false;
      return type === 'text' || type === 'output_text' || !block.type;
    })
    .map(block => block.text)
    .join('\n')
    .trim();

  if (!text) {
    throw new Error('paige_writer_returned_no_text_block');
  }

  return text;
}

function bodyCopyForValidation(text, channel) {
  const value = String(text || '');
  if (channel !== 'blog') return value;
  const lines = value.split('\n');
  if (/^#\s+/.test(lines[0] || '')) lines.shift();
  return lines.join('\n');
}

function sanitizeForbiddenBodyDashes(text, channel) {
  const value = String(text || '');
  if (channel === 'blog') {
    const lines = value.split('\n');
    const titleLine = /^#\s+/.test(lines[0] || '') ? lines.shift() : null;
    const body = lines.join('\n').replace(/\s*[—–]\s*/g, ', ');
    return titleLine ? `${titleLine}\n${body}` : body;
  }
  return value.replace(/\s*[—–]\s*/g, ', ');
}

const MIRA_GROUNDING_NOUNS = [
  ['sends_24h', 'send', 'sends'],
  ['opens_24h', 'open', 'opens'],
  ['replies_24h', 'reply', 'replies'],
  ['warm_signals_24h', 'warm signal', 'warm signals'],
];

function listConcreteMiraFactHints(context) {
  if (!isMiraContentSafeContextAvailable(context)) return [];
  const hints = [];
  const seen = new Set();
  const pushHint = (hint) => {
    const value = String(hint || '').trim();
    if (!value || seen.has(value.toLowerCase())) return;
    seen.add(value.toLowerCase());
    hints.push(value);
  };

  for (const summary of context.recent_activity_summaries || []) {
    pushHint(String(summary).replace(/^Mira logged\s+/i, ''));
  }

  const city = context.client?.city;
  const state = context.client?.state;
  const place = [city, state].filter(Boolean).join(', ');
  const metrics = context.metrics || {};
  for (const [key, singular, plural] of MIRA_GROUNDING_NOUNS) {
    if (!Object.prototype.hasOwnProperty.call(metrics, key)) continue;
    const amount = Number(metrics[key]);
    if (!Number.isFinite(amount)) continue;
    const noun = amount === 1 ? singular : plural;
    pushHint(place
      ? `${amount} ${noun} over the past 24 hours in ${place}`
      : `${amount} ${noun} over the past 24 hours`);
  }

  const health = context.client_health || {};
  if (health.send_volume_status) {
    pushHint(`send volume status is ${health.send_volume_status}`);
  }
  if (health.deliverability_status) {
    pushHint(`deliverability status is ${health.deliverability_status}`);
  }

  return hints;
}

function selectMiraGroundingClause(context) {
  const hints = listConcreteMiraFactHints(context);
  if (!hints.length) return null;
  const clause = hints[0];
  if (/[.!?]$/.test(clause)) return clause;
  return `${clause}.`;
}

function normalizeGovernedSocialDraft(rawDraft, channel, miraContext) {
  let text = sanitizeForbiddenBodyDashes(rawDraft, channel);
  if (miraContext && isMiraContentSafeContextAvailable(miraContext) && !usesMiraGrounding(text, miraContext)) {
    const clause = selectMiraGroundingClause(miraContext);
    if (clause) text = `${clause} ${text}`.trim();
  }
  return text;
}

function buildGovernedSocialRegenInstructions(validationIssues, doctrineViolations, miraContext, channel) {
  const parts = [];
  if (validationIssues.length) {
    parts.push(`Your previous draft broke these hard validation rules: ${validationIssues.join('; ')}. Fix every one.`);
  }
  if (doctrineViolations.length) {
    parts.push(buildAnchorDoctrineRegenBlock(doctrineViolations));
  }
  if (validationIssues.some((issue) => /em dash or en dash/i.test(issue))) {
    parts.push('Do not use em dash (—) or en dash (–) anywhere in the body. Use commas, periods, parentheses, or colons instead.');
  }
  if (validationIssues.some((issue) => /concrete client-scoped Mira detail/i.test(issue))) {
    const hints = listConcreteMiraFactHints(miraContext);
    if (hints.length) {
      parts.push('Include one concrete client-scoped Mira fact from the supplied safe context in the public copy. Choose one of these allowed facts and weave it naturally into the post:');
      parts.push(...hints.map((hint) => `- ${hint}`));
    } else {
      parts.push('Do not invent metrics. If no client-scoped Mira fact is available, omit numeric outreach claims.');
    }
  }
  return parts.filter(Boolean).join('\n');
}

function validateUniversalDraft(text, channel) {
  const body = bodyCopyForValidation(text, channel);
  const issues = [];
  if (channel === 'google_business' && (body.trim().length < 150 || body.trim().length > 300)) {
    issues.push('GBP copy must be 150-300 characters');
  }
  if (/[—–]/.test(body)) issues.push('contains an em dash or en dash in body copy');
  if (/\b(?:here's the thing|here's the deal|the thing is|so here's what (?:i've|i have) learned)\b/i.test(body)) {
    issues.push('uses a banned canned opener');
  }
  if (/\b(?:doing (?:a lot of work|the heavy lifting)|carrying a lot of weight)\b/i.test(body)) {
    issues.push('uses a banned heavy-lifting phrase');
  }
  if (/(?:^|\n)\s*(?:not\b|no\b|it (?:isn't|is not)\b)[^.!?\n]*[.!?]\s*(?:not\b|no\b|it (?:isn't|is not)\b)/im.test(body)) {
    issues.push('uses anaphoric negation');
  }
  if (/\b(?:not|no)\b[^.!?\n,]{1,50}[,;.]\s*(?:not|no)\b/i.test(body)) {
    issues.push('uses not-this-not-that enumeration');
  }
  if (/\b([a-z][a-z'-]*)\s+[^,.;!?\n]{1,40},\s*\1\s+[^,.;!?\n]{1,40},\s*(?:and\s+)?\1\s+/i.test(body)) {
    issues.push('uses a three-part parallel clause');
  }
  if (/\b([a-z][a-z'-]*)\s+[^,.;!?\n]{1,30},\s*\1\s+[^,.;!?\n]{1,30},\s*(?:and\s+|no\s+)[^,.;!?\n]{1,30}[.!?]?/i.test(body)) {
    issues.push('uses a three-beat slogan');
  }
  if (/(?:^|[.!?]\s+|\n)\s*([a-z][a-z'-]*)\b[^.!?\n]{1,80}[.!?]\s+\1\b[^.!?\n]{1,80}[.!?]\s+\1\b/im.test(body)) {
    issues.push('uses three parallel sentences');
  }
  if (/\b[a-z-]+ing\b[^,.;!?\n]{0,50},\s*[a-z-]+ing\b[^,.;!?\n]{0,50},\s*(?:and\s+)?[a-z-]+ing\b/i.test(body)) {
    issues.push('uses a three-part parallel gerund list');
  }
  return issues;
}

// Enforces cheap, deterministic hard rules. Quality, thesis, specificity, and
// hook strength are handled by the shared scoreDraft gate and generation prompt.
function validateGroundedTimeClaims(postBody, context, brand) {
  if (!context) return [];
  const canonical = brand === 'anchor' ? ANCHOR_CANONICAL_SOURCE_MATERIAL : LINKEDIN_CANONICAL_SOURCE_MATERIAL;
  const contextWindow = context?.metrics && Object.keys(context.metrics).some(key => key.endsWith('_24h'))
    ? '24 hours past 24 hours over the past 24 hours'
    : '';
  const trendWindow = Array.isArray(context?.client_health?.daily_send_trend_7d)
    ? '7 days seven days 7-day activity trend'
    : '';
  const sourceText = `${JSON.stringify(context)}\n${contextWindow}\n${trendWindow}\n${canonical}`.toLowerCase();
  const text = String(postBody || '');
  const issues = [];
  const numberWords = ['zero', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten', 'eleven', 'twelve', 'thirteen', 'fourteen', 'fifteen', 'sixteen', 'seventeen', 'eighteen', 'nineteen', 'twenty'];

  if (/\bMira\s*:/i.test(text)) {
    issues.push('leaks the internal Mira source label into public copy');
  }

  for (const match of text.matchAll(/\b(\d+)[\s-]+(minutes?|hours?|days?|weeks?|months?|years?)\b/gi)) {
    const numberValue = match[1];
    const unit = match[2].toLowerCase().replace(/s$/, '');
    if (!new RegExp(`\\b${numberValue}[\\s-]+${unit}s?\\b`, 'i').test(sourceText)) {
      issues.push(`uses unsupported timeframe "${match[0]}"`);
    }
  }
  const wordDurationPattern = new RegExp(`\\b(${numberWords.join('|')})[\\s-]+(minutes?|hours?|days?|weeks?|months?|years?)\\b`, 'gi');
  for (const match of text.matchAll(wordDurationPattern)) {
    const value = numberWords.indexOf(match[1].toLowerCase());
    const unit = match[2].toLowerCase().replace(/s$/, '');
    const allowed = new RegExp(`\\b(?:${value}|${numberWords[value]})[\\s-]+${unit}s?\\b`, 'i');
    if (!allowed.test(sourceText)) issues.push(`uses unsupported timeframe "${match[0]}"`);
  }
  for (const match of text.matchAll(/\b(?:a\s+)?(?:few|several|couple of)\s+(minutes?|hours?|days?|weeks?|months?|years?)\b/gi)) {
    if (!sourceText.includes(match[0].toLowerCase())) issues.push(`uses unsupported vague timeframe "${match[0]}"`);
  }
  if (/\bday one\b/i.test(text) && !/\bday one\b/i.test(sourceText)) {
    issues.push('uses unsupported day-one timeframe');
  }
  if (/\b(?:for|over|within|after)\s+(?:a|one)\s+week\b/i.test(text) && !/\b(?:a|one|1)\s+week\b/i.test(sourceText)) {
    issues.push('uses unsupported one-week timeframe');
  }
  for (const match of text.matchAll(/\b\d{1,2}(?::\d{2})?\s*(?:a\.?m\.?|p\.?m\.?)\b/gi)) {
    if (!sourceText.includes(match[0].toLowerCase())) issues.push(`uses unsupported clock time "${match[0]}"`);
  }
  if (/\bovernight\b/i.test(text) && !/\bovernight\b/i.test(sourceText)) {
    issues.push('uses unsupported overnight timeframe');
  }
  for (const phrase of ['this week', 'last week', 'this quarter', 'last quarter', 'yesterday', 'today', 'recently']) {
    if (new RegExp(`\\b${phrase}\\b`, 'i').test(text) && !sourceText.includes(phrase)) {
      issues.push(`uses unsupported relative timeframe "${phrase}"`);
    }
  }
  if (/\bsince launch\b/i.test(text) && !/\bsince launch\b/i.test(sourceText)) {
    issues.push('uses unsupported since-launch timeframe');
  }
  if (/\bso far\b/i.test(text) && !/\bso far\b/i.test(sourceText)) {
    issues.push('uses unsupported so-far timeframe');
  }
  if (/\b(?:a\s+)?couple\b/i.test(text) && !/\b(?:a\s+)?couple\b/i.test(sourceText)) {
    issues.push('uses unsupported vague count "a couple"');
  }
  return [...new Set(issues)];
}

function validateAnchorClaims(text) {
  const checks = [
    { label: 'mentions Pulseforge', pattern: /\bpulseforge\b/i },
    { label: 'mentions AI or automation', pattern: /\bAI\b|\bautomation\b|\bautomated\b|\bautomate\b/i },
    { label: 'mentions marketing or lead generation', pattern: /\bmarketing\b|\blead generation\b/i },
    { label: 'broadens Anchor beyond its approved office verticals', pattern: /\bmedical suites?\b|\bretail spaces?\b|\bresidential\b|\brestaurants?\b|\bgyms?\b|\bsalons?\b|\ball commercial spaces?\b/i },
    { label: 'invents a customer anecdote or testimonial', pattern: /\b(?:a|one)\s+(?:practice manager|office manager|partner|client|customer)\s+(?:once\s+)?(?:told|said|asked)\b/i },
    { label: 'makes an unsupported universal customer claim', pattern: /\bevery (?:new )?(?:client|customer|engagement)\b|\b(?:our clients|the (?:firms|clients|customers) we work with)\b/i },
    { label: 'invents a customer scene', pattern: /\b(?:monday|tuesday|wednesday|thursday|friday|saturday|sunday)\s+(?:morning|afternoon|evening)\s+at\b|\b(?:partner|manager|client|customer)\s+(?:just\s+)?(?:texted|called|emailed)\b/i },
    { label: 'makes an unsupported absolute service guarantee', pattern: /\b(?:always|entirely|every single time|never misses|same person shows up|no surprises|nothing to manage)\b/i },
    { label: 'invents an unsupported Anchor operating detail', pattern: /\b(?:picks? up(?: the phone)?|call center|customer[ -]service number|rotating crews?|different crew supervisors?|new face shows up|who show(?:s|ed) up|gets? handed off)\b/i },
    { label: 'uses unsupported competitor generalization', pattern: /\b(?:most cleaning (?:vendors|companies)|every cleaning (?:vendor|company)|other cleaning (?:vendors|companies)|most of them|competitors?)\b/i },
  ];
  return checks.filter(check => check.pattern.test(text)).map(check => check.label);
}

function validatePulseforgeClaims(text, context = null, channel = null) {
  const sourceText = JSON.stringify(context || {}).toLowerCase();
  const body = String(text || '');
  const relationshipPattern = /\b(?:one of our clients|our first clients|a client we|client came to us|we started working with|we work with|we worked with)\b/i;
  const specificTradeAnecdotePattern = /\b(?:a|an|one|the)\s+(?:roofing|flooring|plumbing|landscaping|pressure washing|home services|auto|mechanic|shop|salon|gym|restaurant|contractor|cleaning|service)\s+(?:company|contractor|owner|shop|business|client|customer|plumber|mechanic)?\s*(?:we\s+(?:work|worked|started working)\s+with|came to us|asked us|told us|had|was|didn't|wasn't)\b/i;
  const resultPattern = /\b(?:booked|closed|recovered|filled|converted|came back|got back|saved|increased|went up|dropped)\s+(?:\d+|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|[a-z-]+\s+percent|%)\b/i;
  const namedRealClientPattern = /\b(?:Mountain State Home Innovations|MSHI|Brad Hudson|Dustin Allison|Brad\s*&\s*Dustin|Bill Moylan|McLeod Legal|Pulseforge Nashville)\b/i;
  const hypothetical = /\b(?:imagine|hypothetical|suppose|for example,?\s+(?:a|an|one)|might|could)\b/i.test(body);
  const issues = [];

  if (specificTradeAnecdotePattern.test(body) && !hypothetical) {
    issues.push('asserts an unnamed real client anecdote');
  }
  if (relationshipPattern.test(body)) {
    issues.push('asserts a Pulseforge client relationship without a verified source');
  }
  if (relationshipPattern.test(body) && resultPattern.test(body)) {
    issues.push('asserts an unsupported specific client result');
  }
  const namedMatch = body.match(namedRealClientPattern);
  if (namedMatch && !sourceText.includes(namedMatch[0].toLowerCase())) {
    issues.push('names a real client or operator without a verified source');
  }

  return [...new Set(issues)];
}

function usesMiraGrounding(postBody, context) {
  if (!context) return false;
  const text = String(postBody || '').toLowerCase();
  const clientTerms = [context.client?.name, context.client?.city, context.client?.state]
    .filter(term => String(term || '').length > 2)
    .map(term => String(term).toLowerCase());
  if (clientTerms.some(term => text.includes(term))) return true;

  const metrics = context.metrics || {};
  const numberWords = ['zero', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten', 'eleven', 'twelve', 'thirteen', 'fourteen', 'fifteen', 'sixteen', 'seventeen', 'eighteen', 'nineteen', 'twenty'];
  const metricNouns = [
    ['sends_24h', '(?:email\\s+)?sends?'],
    ['opens_24h', '(?:email\\s+)?opens?'],
    ['replies_24h', 'repl(?:y|ies)'],
    ['warm_signals_24h', 'warm signals?'],
  ];
  for (const [key, noun] of metricNouns) {
    if (!Object.prototype.hasOwnProperty.call(metrics, key)) continue;
    const value = Number(metrics[key]);
    const word = Number.isInteger(value) && value >= 0 && value < numberWords.length ? numberWords[value] : null;
    const amount = word ? `(?:${value}|${word})` : String(value);
    if (new RegExp(`\\b${amount}\\s+${noun}\\b`, 'i').test(postBody)) return true;
  }
  const health = context.client_health || {};
  return [health.send_volume_status, health.deliverability_status]
    .filter(Boolean)
    .some(value => new RegExp(`\\b${String(value)}\\b`, 'i').test(postBody));
}

function validateLinkedInDraft(postBody, grounding = {}) {
  const text = String(postBody || '');
  const issues = [
    ...validateUniversalDraft(text, 'linkedin_page'),
    ...validateGroundedTimeClaims(text, grounding.context, grounding.brand),
    ...(grounding.brand === 'anchor' ? validateAnchorClaims(text) : []),
  ];
  if (grounding.context && !usesMiraGrounding(text, grounding.context)) {
    issues.push('does not use a concrete client-scoped Mira detail in the public copy');
  }
  if (/!!/.test(text)) issues.push('uses double exclamation marks');
  for (const term of LINKEDIN_BANNED_VOCAB) {
    const re = new RegExp(`\\b${term.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}\\b`, 'i');
    if (re.test(text)) issues.push(`uses banned word "${term}"`);
  }
  return issues;
}

async function createLinkedInDraft(prompt, systemPrompt) {
  const message = await client.messages.create({
    model: PAIGE_WRITER_MODEL,
    max_tokens: 2048,
    thinking: { type: 'adaptive' },
    output_config: { effort: 'low' },
    system: systemPrompt,
    messages: [{ role: 'user', content: prompt }],
  });
  return extractPaigeWriterResponseText(message);
}

async function logLinkedInSkip(company, channel, brand, format, reason) {
  if (RUN_CONTEXT.dryRun) return;
  // agent_log_status_check forbids a custom 'insufficient_material' status, so the
  // reason lives in the payload and action while status stays 'skipped'.
  try {
    await pool.query(`
      INSERT INTO agent_log (agent_name, action, payload, status, ran_at, client_id)
      VALUES ($1, $2, $3, $4, NOW(), $5)
    `, [
      AGENT_NAME,
      'linkedin_content_skipped',
      JSON.stringify({
        module: LINKEDIN_V2_MODULE,
        company: company?.name || null,
        channel,
        brand,
        format: format || null,
        reason,
      }),
      'skipped',
      CLIENT_ID,
    ]);
  } catch (err) {
    console.error(`  [linkedin] skip log failed: ${err.message}`);
  }
}

// Brand-aware LinkedIn generation. Runs the shared buildContentRules() (HOOK
// WRITING NON-NEGOTIABLE block included) AND buildLinkedInRules() concatenated on
// top, enforces format rotation, and requires a non-empty source_anchors array.
async function generateLinkedInPost(company, channel) {
  const brand = getBrandForChannel(channel, CLIENT_ID);
  if (!brand) throw new Error(`generateLinkedInPost called for non-LinkedIn channel: ${channel}`);

  if (brand === 'jacob_personal' && !jacobPersonalEnabled()) {
    console.log('  [linkedin] jacob_personal Buffer channel not wired yet — skipping slot');
    await logLinkedInSkip(company, channel, brand, null, 'channel_unwired');
    return { content: null, failed: true, skipped: true };
  }

  const miraResolution = await resolvePaigeMiraGrounding(channel);
  if (!miraResolution.ok) {
    console.log(`  [mira] ${miraResolution.reason}; skipping ${channel} without generation`);
    await logLinkedInSkip(company, channel, brand, null, miraResolution.reason);
    return buildMiraContextSkipResult({ quality: null });
  }
  const { context: miraContext, block: miraGrounding } = miraResolution;
  const formatHistory = await getLinkedInFormatHistory(brand, channel);
  for (const sessionFormat of RUN_CONTEXT.sessionFormats) {
    formatHistory.push({ format: sessionFormat, last_used_at: new Date().toISOString() });
  }
  const format = RUN_CONTEXT.forcedFormat && LINKEDIN_FORMATS.includes(RUN_CONTEXT.forcedFormat)
    ? RUN_CONTEXT.forcedFormat
    : chooseLinkedInFormat(formatHistory);
  const recentThemes = await getRecentThemes(channel);
  const recentPublishedAngles = await getRecentPublishedAngles();
  // buildContentRules keeps the HOOK WRITING / ORIGINALITY / CONCRETE ANCHOR
  // blocks. isPulseforge=true adds the company-POV rule for the company page;
  // jacob_personal passes false so the first-person founder voice is not boxed
  // into company POV. buildLinkedInRules is appended, never substituted.
  const systemPrompt = `${buildContentRules(recentThemes, recentPublishedAngles, null, brand === 'pulseforge', {
    channel,
    allowIOpener: brand === 'jacob_personal',
  })}

${buildLinkedInRules(brand, format)}`;
  const learnedGuardrails = await getLearnedGuardrailsBlock();
  const groundedSystemPrompt = [systemPrompt, learnedGuardrails, miraGrounding].filter(Boolean).join('\n\n');
  const basePrompt = buildLinkedInV2Prompt(company, brand, format);

  const recentFormats = formatHistory
    .filter(row => linkedInFormatWeight(row.last_used_at) < 1)
    .map(row => row.format);
  console.log(`  [linkedin] brand=${brand} format=${format} (used within 14d: ${recentFormats.join(', ') || 'none'})`);

  let prompt = basePrompt;
  let best = null; // { parsed, score }
  let attempts = 0;
  const maxAttempts = maxRegenerationAttempts();

  for (; attempts <= maxAttempts; attempts++) {
    const raw = await createLinkedInDraft(prompt, groundedSystemPrompt);
    const parsed = parseLinkedInJson(raw);

    if (!parsed.source_anchors.length) {
      if (best) break; // we already have an anchored draft; stop regenerating
      console.log('  [linkedin] empty source_anchors — insufficient material, skipping slot');
      await logLinkedInSkip(company, channel, brand, format, 'insufficient_material');
      return { content: null, failed: true, insufficientMaterial: true };
    }

    if (!hasMiraSourceAnchor(parsed.source_anchors)) {
      if (attempts === maxAttempts) break;
      prompt = [
        basePrompt,
        '',
        'Your previous draft did not cite or use the required client-scoped Mira context.',
        'Rewrite it around at least one real Mira metric, stable timeframe, market, current anchor, or health state. Add a source_anchors entry beginning with "Mira:". Do not invent a number.',
      ].join('\n');
      continue;
    }

    const score = await scoreDraft(parsed.post_body, recentPublishedAngles);
    const issues = validateLinkedInDraft(parsed.post_body, { context: miraContext, brand });
    const doctrineViolations = brand === 'anchor' ? getAnchorSocialDoctrineViolations(parsed.post_body) : [];
    logQualityGateComparison(`linkedin_${brand}_${attempts === 0 ? 'initial' : 'attempt_' + attempts}`, score);

    if (!best || score.total > best.score.total) best = { parsed, score };

    if (!issues.length && !doctrineViolations.length && passesQualityGate(score, channel)) {
      best = { parsed, score };
      break;
    }
    if (attempts === maxAttempts) break;
    if (doctrineViolations.length) logAnchorDoctrineBlocked(doctrineViolations);

    prompt = [
      basePrompt,
      '',
      issues.length ? `Your previous draft broke these hard rules: ${issues.join('; ')}. Fix every one.` : '',
      brand === 'anchor' && doctrineViolations.length ? buildAnchorDoctrineRegenBlock(doctrineViolations) : '',
      `Your previous draft scored ${score.total}/30 (specificity ${score.specificity}, originality ${score.originality}, hook ${score.hook_strength}). Reason: ${score.reason}.`,
      `Rewrite it. Keep the ${format} format and the ${brand} brand voice, stay under ${LINKEDIN_FORMAT_SPECS[format].maxWords} words, anchor every claim to the canonical source material, and return the same strict JSON shape.`,
    ].filter(Boolean).join('\n');
  }

  if (!best) return { content: null, failed: true };

  const finalIssues = validateLinkedInDraft(best.parsed.post_body, { context: miraContext, brand });
  const finalDoctrineViolations = brand === 'anchor' ? getAnchorSocialDoctrineViolations(best.parsed.post_body) : [];
  if (!hasMiraSourceAnchor(best.parsed.source_anchors) || finalIssues.length || finalDoctrineViolations.length || !passesQualityGate(best.score, channel)) {
    if (finalDoctrineViolations.length) logAnchorDoctrineBlocked(finalDoctrineViolations);
    await logContentFailed(company, channel, format, best.score, attempts, best.parsed.post_body);
    console.log(`  [linkedin] failed gate after ${attempts} attempt(s): ${finalIssues.join(', ') || 'best score ' + best.score.total + '/30'}; skipping ${channel}`);
    if (RUN_CONTEXT.dryRun) console.log(`  [linkedin] rejected draft:\n${best.parsed.post_body}`);
    return { content: null, failed: true, quality: best.score };
  }

  const hashtags = best.parsed.hashtags || [];
  const postBody = hashtags.length
    ? `${best.parsed.post_body}\n\n${hashtags.join(' ')}`
    : best.parsed.post_body;

  console.log(`  [linkedin] ${brand}/${format} passed — ${best.score.total}/30 after ${attempts} attempt(s), anchors: ${best.parsed.source_anchors.join(', ')}`);

  return {
    content: postBody,
    quality: best.score,
    regenerated: attempts > 0,
    regenerationAttempts: attempts,
    failed: false,
    meta: {
      brand,
      format,
      source_anchors: best.parsed.source_anchors,
      hashtags,
    },
  };
}

function buildLinkedInPrompt(company, contentType, verticalCtx, lastContentType, channelStrategy) {
  const isPulseforge = company.name.toLowerCase().includes('pulseforge');
  const location = company.location || 'Manchester, NH';

  const audienceNote = isPulseforge
    ? `IMPORTANT: Pulseforge's audience is small business owners considering marketing automation. Write from a first-person operator POV to owners who are tired of repetitive marketing tasks and want a system that runs in the background.`
    : `Write as the brand voice of ${company.name} — use "we" and "${company.name}", not "I". Speak to local customers and business owners in ${location}.`;

  return `You are writing a LinkedIn page post for ${company.name}, a local ${company.industry || 'business'} in ${location}${isPulseforge ? ' that automates marketing and outreach for small business owners using AI' : ''}.

Content type: ${contentType}
Business context: ${verticalCtx}

${audienceNote}
${channelStrategy}

LINKEDIN STRATEGY:
- Purpose: thought leadership and credibility
- Format: 150-250 words
- Tone: first-person POV, industry observation or contrarian take, no overt sales pitch
- If today's topic appears on other channels, LinkedIn must use the POV angle only
- No hard sell, no product walkthrough pitch, no "book a call" style ending
- Use no more than 2-3 hashtags

Write a LinkedIn post (150-250 words) with this structure:
- First line: a specific industry observation or contrarian hook — no fluff openers like "excited to share" or "we're thrilled"
- 2-3 short paragraphs or punchy line breaks
- Final line: a thoughtful forward-moving statement, not a sales pitch and not a question for comments
- Last line: 2-3 relevant hashtags max

Voice and tone:
- First-person POV for Pulseforge — use "I" when writing as Pulseforge; for non-Pulseforge clients, use "we" and "${company.name}"
- Confident local expert, never corporate, never salesy
- Mention Manchester NH or New Hampshire naturally where it fits — don't force it
- NO URLs in the post text
- For "educational": one specific insight or actionable tip — not generic advice
- For "behind-the-scenes": a genuine look at how ${isPulseforge ? 'the automation system works or how we build it' : `${company.name} operates day to day`}
- For "results": a concrete outcome — time saved, leads generated, or a client win (keep clients anonymous)
- For "community": connect to the local small business ecosystem in New Hampshire
- Never use an em dash or en dash in body copy. Ordinary hyphens are allowed.

No buzzwords. No "we're excited to announce." Write like a knowledgeable local operator who has been in the trenches.

VARIETY RULES — enforce these on every post:
- Never start a post with "Most small business owners" or any variation of that phrase
- Never start consecutive posts with the same opening word or phrase
- Rotate the angle on every post — do not repeat the same core message within 7 days
- Avoid these overused openers: "Most", "Many", "As a", "If you're a", "Running a small business"
- Each post must make ONE specific point — not a general observation about small business
- Use concrete specifics — a season, a day of week, a specific service, a local reference — rather than broad statements
- If the previous post was educational, this one should be promotional or behind-the-scenes, and vice versa
${lastContentType ? `\nThe last post for this channel was: ${lastContentType}. This post must feel distinct from that — different angle, different opening, different structure.` : ''}

Return only the post text.`;
}

function buildLinkedInPersonalPrompt(company, contentType, verticalCtx, lastContentType, channelStrategy) {
  const location = company.location || 'Manchester, NH';

  return `You are writing a LinkedIn personal profile post for Jacob Maynard, founder of Pulseforge in ${location}.

Content type: ${contentType}
Business context: ${verticalCtx}

${channelStrategy}

LINKEDIN PERSONAL PROFILE STRATEGY:
- Purpose: personal brand, founder journey, behind the scenes, and credibility through lived experience
- Format: 150-250 words
- Voice: written as Jacob Maynard personally, never as Pulseforge
- Use "I built this", "I noticed", "I learned", and "my clients" where natural
- Never use "we built this" or sound like a company page
- More personal than the Pulseforge LinkedIn page: bartending, the agency grind, specific client wins, building systems late after service shifts, or lessons from local business owners
- If today's topic appears on other channels, this profile must use the founder journey angle only and must not reuse the Pulseforge LinkedIn page's core narrative arc
- No hard sell, no product walkthrough pitch, no "book a call" style ending
- Use no more than 2-3 hashtags

Write a LinkedIn personal profile post (150-250 words) with this structure:
- First line: a personal, specific, scroll-stopping hook. It may start with "I" when the line is concrete and personal.
- 2-4 short paragraphs or punchy line breaks
- Include one grounded detail from Jacob's perspective: bartending, building Pulseforge, a real client pattern, or the daily agency grind
- Final line: a human forward-moving reflection, not a sales pitch and not a question for comments
- Last line: 2-3 relevant hashtags max

Voice and tone:
- Sounds like a person, not a brand account
- Founder/operator perspective, direct and honest
- Mention Pulseforge only if it feels natural; the post is about Jacob's lens, not company promotion
- For "behind-the-scenes": show what Jacob is building or learning
- For "results": describe a specific anonymized client win from Jacob's perspective
- For "educational": teach through a personal story, not generic advice
- For "community": connect to Manchester NH, bartending, or local small business owners
- Never use an em dash or en dash in body copy. Ordinary hyphens are allowed.

VARIETY RULES — enforce these on every post:
- Never start a post with "Most small business owners" or any variation of that phrase
- Never start consecutive posts with the same opening word or phrase
- Rotate the angle on every post — do not repeat the same core message within 7 days
- Avoid these overused openers: "Most", "Many", "As a", "If you're a", "Running a small business"
- Each post must make ONE specific point — not a general observation about small business
${lastContentType ? `\nThe last post for this channel was: ${lastContentType}. This post must feel distinct from that — different angle, different opening, different structure.` : ''}

Return only the post text.`;
}

async function getLastContentType(companyName, channel) {
  const res = await pool.query(`
    SELECT post_content FROM pending_comments
    WHERE author_name = $1 AND channel = $2 AND client_id = $3
    ORDER BY created_at DESC LIMIT 1
  `, [companyName, channel, CLIENT_ID]);
  if (!res.rows.length) return null;
  const parts = res.rows[0].post_content?.split('·');
  return parts?.length > 1 ? parts[1].trim().toLowerCase() : null;
}

async function createDraft(prompt, systemPrompt, channel) {
  const message = await client.messages.create({
    model: PAIGE_WRITER_MODEL,
    max_tokens: channel === 'blog' ? 4096 : 2048,
    thinking: { type: 'adaptive' },
    output_config: { effort: 'low' },
    system: systemPrompt,
    messages: [{ role: 'user', content: prompt }]
  });

  return extractPaigeWriterResponseText(message);
}

function parseScoreJson(text) {
  const raw = String(text || '').trim();
  // Strip ```json / ``` code fences if present, then locate the JSON object.
  const defenced = raw.replace(/^```json\s*/i, '').replace(/^```\s*/i, '').replace(/```\s*$/i, '').trim();
  const match = defenced.match(/\{[\s\S]*\}/);
  if (!match) throw new Error('No JSON object returned from quality scoring');

  // Prefer strict JSON (the prompt now demands double quotes). Only if that
  // fails do we attempt the single→double quote swap as a last-resort
  // recovery. The blanket replace can corrupt valid JSON when a string value
  // contains an apostrophe, so it must be the fallback, not the primary path.
  let parsed;
  try {
    parsed = JSON.parse(match[0]);
  } catch (_) {
    parsed = JSON.parse(match[0].replace(/'/g, '"'));
  }

  const specificity = Number(parsed.specificity || 0);
  const originality = Number(parsed.originality || 0);
  const hookStrength = Number(parsed.hook_strength || 0);
  return {
    specificity,
    originality,
    hook_strength: hookStrength,
    total: Number(parsed.total || specificity + originality + hookStrength),
    weak_dimension: parsed.weak_dimension || 'none',
    reason: parsed.reason || '',
  };
}

async function scoreDraft(draft, recentPublishedAngles = []) {
  const message = await client.messages.create({
    model: PAIGE_EVALUATOR_MODEL,
    max_tokens: 1024,
    thinking: { type: 'adaptive' },
    output_config: { effort: 'low' },
    messages: [{
      role: 'user',
      content: `Score this social media post on three dimensions (1-10 each):

1. SPECIFICITY — Does it mention a concrete result, number, outcome,
   or specific scenario? (10 = very specific, 1 = vague platitudes)
   A specificity score of 7 means the post is concrete enough to pass. Do NOT reject a post scoring 7 on specificity because it lacks a revenue figure. Concrete details, timelines, and named scenarios count as specificity. Only flag specificity as the weak dimension if it scores 6 or below.

2. ORIGINALITY — Does it avoid clichés, seasonal hooks, and location
   name-drops as the main angle? (10 = fresh angle, 1 = recycled formula)
   Use this recent 14-day published angle list as the main originality reference:
${formatUsedAngles(recentPublishedAngles)}
   Originality scores below 7 should only occur if the post reuses a hook
   or angle seen in the last 14 days. A fresh angle on a familiar topic can
   still score 8+.

3. HOOK STRENGTH — Does the opening line give someone a reason to stop
   scrolling and keep reading? (10 = compelling, 1 = forgettable)
   A hook_strength score of 7 means the opening is good but not exceptional. This is a passing score. Do NOT fail a post for hook_strength = 7 by adding qualitative commentary that contradicts the numeric score. If you scored it 7, it passed the dimension floor. Only flag hook_strength as the weak dimension if it scores 6 or below.

Passing requires total >= ${MIN_QUALITY_SCORE}, hook_strength >= ${MIN_HOOK_SCORE},
specificity >= ${MIN_DIMENSION_SCORE}, and originality >= ${MIN_DIMENSION_SCORE}.
A score below 7 on any dimension means the post failed.

Return ONLY a strict JSON object with double-quoted keys and string values.
Do not wrap in code fences. Do not include any prose before or after.
Use this exact shape:
{ "specificity": X, "originality": X, "hook_strength": X, "total": X,
  "weak_dimension": "specificity|originality|hook_strength|none",
  "reason": "one sentence explanation of the lowest score (avoid quotation marks inside)" }

Post to score:
${draft}`
    }]
  });

  return parseScoreJson(extractMessageText(message, 'Paige quality scoring'));
}

function validateDraftForClient(draft, channel, miraContext = null) {
  const text = String(draft || '');
  const brand = CLIENT_ID === ANCHOR_CLIENT_ID ? 'anchor' : 'pulseforge';
  const issues = [
    ...validateUniversalDraft(text, channel),
    ...validateGroundedTimeClaims(text, miraContext, brand),
  ];
  if (miraContext && !usesMiraGrounding(text, miraContext)) {
    issues.push('does not use a concrete client-scoped Mira detail in the public copy');
  }
  if (CLIENT_ID === ANCHOR_CLIENT_ID) {
    issues.push(...validateAnchorClaims(text));
    return issues;
  }
  if (CLIENT_ID === 1 && ['facebook_page', 'google_business', 'blog'].includes(channel)) {
    issues.push(...validatePulseforgeClaims(text, miraContext, channel));
  }
  if (CLIENT_ID !== 2) return issues;

  const checks = [
    { label: 'mentions Pulseforge', pattern: /\bpulseforge\b/i },
    { label: 'mentions AI', pattern: /\bAI\b/i },
    { label: 'mentions automation', pattern: /\bautomation\b|\bautomated\b|\bautomate\b/i },
    { label: 'mentions marketing agency', pattern: /\bmarketing agency\b|\bmarketers?\b/i },
    { label: 'includes pricing specifics', pattern: /\$\s*\d|\b\d+(?:,\d{3})*(?:\.\d{2})?\s*(?:dollars|bucks)\b|\b\d+%\b/i },
    { label: 'uses negative competitor framing', pattern: /\bcompetitors?\b|\bcut corners\b|\brip(?:s|ped)? off\b|\bbad contractors?\b|\bcheap contractors?\b/i },
  ];

  issues.push(...checks
    .filter(check => check.pattern.test(text))
    .map(check => check.label));

  if (channel === 'linkedin_page' || channel === 'linkedin_personal') {
    issues.push('LinkedIn content is disabled for MSHI');
  }

  return issues;
}

function getAnchorSocialDoctrineViolations(text) {
  return validateAnchorSocialCopy(text).violations;
}

function logAnchorDoctrineBlocked(violations) {
  if (!violations.length) return;
  console.log('[Paige] Anchor doctrine blocked draft:');
  for (const violation of violations) {
    console.log(`- ${violation.patternId}: ${violation.match ?? '(detected)'}`);
  }
}

function buildAnchorDoctrineRegenBlock(violations) {
  if (!violations.length) return '';
  return [
    'Your previous draft violated Anchor copy doctrine. Correct every listed violation:',
    ...violations.map((violation) => `- ${violation.patternId}: ${violation.match ?? '(detected)'}`),
    'Do not use:',
    '- "I wanted to reach out"',
    '- "worth a quick conversation"',
    '- em dash or en dash characters',
    'Must include:',
    '- one concrete client-scoped Mira detail already supplied in the current content-safe Mira block',
    'Remove AI-tell phrasing, generic closers, unsupported claims, walkthrough or walk-the-space CTA language, and social-banned phrases such as "What do you think?". Use facility assessment language instead (review scope, access instructions, and service risks).',
  ].join('\n');
}

function countGovernedSocialViolations(validationIssues, doctrineViolations) {
  return validationIssues.length + doctrineViolations.length;
}

function passesQualityGate(score, channel) {
  const minTotal = CHANNEL_MIN_SCORES[channel] || MIN_QUALITY_SCORE;
  return score.total >= minTotal &&
    score.hook_strength >= MIN_HOOK_SCORE &&
    score.specificity >= MIN_DIMENSION_SCORE &&
    score.originality >= MIN_DIMENSION_SCORE;
}

function getQualityGateSnapshot(score) {
  const total = Number(score?.total || 0);
  const hook = Number(score?.hook_strength || 0);
  const spec = Number(score?.specificity || 0);
  const orig = Number(score?.originality || 0);

  const snapshot = {
    thresholds: {
      total: MIN_QUALITY_SCORE,
      hook_strength: MIN_HOOK_SCORE,
      specificity: MIN_DIMENSION_SCORE,
      originality: MIN_DIMENSION_SCORE,
    },
    scores: {
      total,
      hook_strength: hook,
      specificity: spec,
      originality: orig,
    },
  };

  const checks = {
    total: total >= snapshot.thresholds.total,
    hook_strength: hook >= snapshot.thresholds.hook_strength,
    specificity: spec >= snapshot.thresholds.specificity,
    originality: orig >= snapshot.thresholds.originality,
  };

  const failed = Object.entries(checks)
    .filter(([, ok]) => !ok)
    .map(([k]) => k);

  return { ...snapshot, checks, failed, passes: failed.length === 0 };
}

function logQualityGateComparison(contextLabel, score) {
  const snap = getQualityGateSnapshot(score);
  const failed = snap.failed.length ? `failed=[${snap.failed.join(', ')}]` : 'failed=[]';
  console.log(
    `  [quality_gate] ${contextLabel} ` +
    `scores(total=${snap.scores.total}, hook=${snap.scores.hook_strength}, spec=${snap.scores.specificity}, orig=${snap.scores.originality}) ` +
    `thresholds(total=${snap.thresholds.total}, hook=${snap.thresholds.hook_strength}, spec=${snap.thresholds.specificity}, orig=${snap.thresholds.originality}) ` +
    `${failed} passes=${snap.passes}`
  );
}

async function generatePost(company, contentType, channel) {
  const miraResolution = await resolvePaigeMiraGrounding(channel);
  if (!miraResolution.ok) {
    console.log(`  [mira] ${miraResolution.reason}; skipping ${channel} without generation`);
    return buildMiraContextSkipResult({ quality: null, regenerationAttempts: 0, regenerated: false });
  }
  const { context: miraContext, block: miraGrounding } = miraResolution;
  const verticalCtx = getVerticalContext(company.industry);
  const isMshi = CLIENT_ID === 2;
  const isAnchor = CLIENT_ID === ANCHOR_CLIENT_ID;
  const location = company.location || (isMshi ? 'Charleston WV' : 'Manchester, NH');
  const lastContentType = await getLastContentType(company.name, channel);
  const recentThemes = await getRecentThemes(channel);
  const isPulseforge = isPulseforgeCompany(company);
  const recentPublishedAngles = await getRecentPublishedAngles();
  const topicAngle = isMshi
    ? getMshiTopicAngle(new Date(), channel)
    : isPulseforge
      ? getPulseforgeTopicAngle(new Date(), channel)
      : null;
  const blogCloser = channel === 'blog'
    ? (isMshi ? getMshiCta(channel) : getBlogCloser(channel))
    : null;
  const facebookCta = channel === 'facebook_page'
    ? (isMshi ? getMshiCta(channel) : getFacebookCta(channel))
    : null;
  const mshiCta = isMshi ? getMshiCta(channel) : null;
  const channelStrategy = isMshi
    ? buildMshiChannelStrategyBlock(channel, topicAngle)
    : buildChannelStrategyBlock(channel, topicAngle);
  const baseSystemPrompt = isMshi
    ? buildMshiContentRules(recentThemes, recentPublishedAngles, topicAngle, { channel })
    : isAnchor
      ? buildAnchorContentRules(recentThemes, recentPublishedAngles, { channel })
      : buildContentRules(recentThemes, recentPublishedAngles, topicAngle, isPulseforge, { channel });
  const learnedGuardrails = await getLearnedGuardrailsBlock();
  const organicBlock = isAnchor && RUN_CONTEXT.organicPlan
    ? require('./packages/capabilities/paigeOrganicSocial/promptBlock').buildOrganicPlanPromptBlock(RUN_CONTEXT.organicPlan)
    : '';
  const systemPrompt = [baseSystemPrompt, learnedGuardrails, organicBlock, miraGrounding].filter(Boolean).join('\n\n');

  if (lastContentType) {
    console.log(`  [variety] Last ${channel} post type: ${lastContentType} → generating: ${contentType}`);
  }
  console.log(`  [themes] Recent openings checked: ${recentThemes.openings.length}; patterns: ${recentThemes.patterns.length}`);
  if ((isPulseforge || isMshi) && topicAngle) {
    console.log(`  [topic] ${topicAngle.label}`);
  }
  if (blogCloser) {
    console.log(`  [blog closer] ${blogCloser}`);
  }
  if (facebookCta) {
    console.log(`  [facebook cta] ${facebookCta}`);
  }
  console.log(`  [memory] Recent published angles checked: ${recentPublishedAngles.length}`);

  if (isMshi && !MSHI_CHANNELS.includes(channel)) {
    throw new Error(`MSHI does not generate ${channel} content`);
  }

  const prompt = isMshi
    ? channel === 'google_business'
      ? buildMshiGooglePrompt(company, contentType, verticalCtx, location, lastContentType, channelStrategy, mshiCta)
      : channel === 'blog'
        ? buildMshiBlogPrompt(company, contentType, verticalCtx, lastContentType, blogCloser, channelStrategy)
        : buildMshiFacebookPrompt(company, contentType, verticalCtx, location, lastContentType, channelStrategy, facebookCta)
    : isAnchor
      ? channel === 'google_business'
        ? buildAnchorGooglePrompt(company, contentType, lastContentType)
        : channel === 'facebook_page'
          ? buildAnchorFacebookPrompt(company, contentType, lastContentType)
          : channel === 'blog'
            ? buildAnchorBlogPrompt(company, contentType, lastContentType)
            : buildLinkedInPrompt(company, contentType, verticalCtx, lastContentType, channelStrategy)
    : channel === 'google_business'
      ? buildGooglePrompt(company, contentType, verticalCtx, location, lastContentType, channelStrategy)
      : channel === 'blog'
        ? buildBlogPrompt(company, contentType, verticalCtx, lastContentType, blogCloser, channelStrategy)
        : channel === 'linkedin_personal'
          ? buildLinkedInPersonalPrompt(company, contentType, verticalCtx, lastContentType, channelStrategy)
        : channel === 'linkedin_page'
          ? buildLinkedInPrompt(company, contentType, verticalCtx, lastContentType, channelStrategy)
          : buildFacebookPrompt(company, contentType, verticalCtx, location, lastContentType, channelStrategy, facebookCta);

  let draft = null;
  let score = null;
  let validationIssues = [];
  let finalDraft = null;
  let finalScore = null;
  let finalValidationIssues = [];
  let finalDoctrineViolations = [];
  let regenerated = false;
  let regenerationAttempts = 0;
  const maxAttempts = maxRegenerationAttempts();

  try {
    draft = normalizeGovernedSocialDraft(await createDraft(prompt, systemPrompt, channel), channel, miraContext);
    score = await scoreDraft(draft, recentPublishedAngles);
    validationIssues = validateDraftForClient(draft, channel, miraContext);
    let doctrineViolations = isAnchor ? getAnchorSocialDoctrineViolations(draft) : [];
    finalDraft = draft;
    finalScore = score;
    finalValidationIssues = validationIssues;
    finalDoctrineViolations = doctrineViolations;
    let bestViolationCount = countGovernedSocialViolations(validationIssues, doctrineViolations);

    logQualityGateComparison('initial', score);

    while (
      hasRegeneratableValidationIssues(validationIssues)
      && (validationIssues.length || doctrineViolations.length || !passesQualityGate(score, channel))
      && regenerationAttempts < maxAttempts
    ) {
      regenerated = true;
      regenerationAttempts++;
      if (doctrineViolations.length) {
        logAnchorDoctrineBlocked(doctrineViolations);
      }
      if (validationIssues.length) {
        console.log(`  [validation] Regenerating attempt ${regenerationAttempts}/${maxAttempts} for client rules: ${validationIssues.join(', ')}`);
      } else if (doctrineViolations.length) {
        console.log(`  [validation] Regenerating attempt ${regenerationAttempts}/${maxAttempts} for Anchor doctrine: ${doctrineViolations.map(v => v.patternId).join(', ')}`);
      } else {
        console.log(`  [quality] Score ${score.total}/30, regenerating attempt ${regenerationAttempts}/${maxAttempts} for ${score.weak_dimension}`);
      }

      const regenPrompt = isMshi
        ? [
            prompt,
            '',
            `Your previous draft failed these MSHI validation rules: ${validationIssues.join(', ') || 'quality threshold'}.`,
            `Your previous draft scored ${score.total}/30 overall, with specificity ${score.specificity}/10, originality ${score.originality}/10, and hook strength ${score.hook_strength}/10. Reason: ${score.reason}.`,
            '',
            'Rewrite it with a completely different opening line and keep it specific to Brad, Dustin, Mountain State Home Innovations, and West Virginia homeowners.',
            'Do not mention Pulseforge, AI, automation, marketing, pricing, competitors, or LinkedIn.',
            'Do not include dollar amounts, percentages, package prices, or negative comparisons.',
            `The final score must be ${MIN_QUALITY_SCORE}/30 or higher, and specificity, originality, and hook_strength must each be at least ${MIN_DIMENSION_SCORE}/10.`,
            `Use today's MSHI topic bucket: ${topicAngle ? topicAngle.label + ': ' + topicAngle.guidance : 'the most distinct available MSHI angle'}.`,
            '',
            'Return only the rewritten content.',
          ].join('\n')
        : [
            prompt,
            '',
            buildGovernedSocialRegenInstructions(validationIssues, isAnchor ? doctrineViolations : [], miraContext, channel),
            `Your previous draft scored ${score.total}/30 total, with specificity ${score.specificity}/10, originality ${score.originality}/10, and hook strength ${score.hook_strength}/10. Reason: ${score.reason}.`,
            '',
            'A strong hook is the ONLY thing that matters in the first line. Here are examples of strong vs weak:',
            '',
            'WEAK: "We help local businesses stay on top of their marketing."',
            'WEAK: "Running a small business is tough, especially when it comes to marketing."',
            'WEAK: "Most business owners don\'t realize how much time they spend on marketing."',
            '',
            'STRONG: "A cleaning company owner can miss three booking requests before lunch without ever noticing the pattern."',
            'STRONG: "The phone going quiet is not always a demand problem."',
            'STRONG: "One tiny handoff between inbox and calendar can decide whether a lead turns into revenue."',
            '',
            'The first line must create a reason to keep reading. It should be specific, surprising, or create a gap the reader wants to close.',
            'No generic observations. No "most business owners." No "running a small business."',
            'Do not use competitor comparison hooks, lead response rate statistics, "your competitor just", "40% of leads", or "follow-up speed" angles.',
            isAnchor ? 'Keep every claim specific to Anchor Cleaning, Manchester, and law-firm or CPA/accounting offices. Use a real detail from the supplied client-scoped Mira block. Do not invent a clock time, duration, customer, schedule, scene, quote, text message, testimonial, guarantee, or adjacent service vertical.' : '',
            isAnchor ? 'A safe Anchor hook pattern is: "A cleaning vendor should remove work from a practice manager, not create a supervision job." Build from an observable operating truth like that, but do not copy this line verbatim.' : '',
            `Use today's topic bucket instead: ${topicAngle ? topicAngle.label + ': ' + topicAngle.guidance : 'the most distinct available angle'}.`,
            `The final score must be ${MIN_QUALITY_SCORE}/30 or higher, and specificity, originality, and hook_strength must each be at least ${MIN_DIMENSION_SCORE}/10. Do not pass along a merely acceptable post.`,
            '',
            'Return only the rewritten post text.',
          ].filter(Boolean).join('\n');

      draft = normalizeGovernedSocialDraft(await createDraft(regenPrompt, systemPrompt, channel), channel, miraContext);
      score = await scoreDraft(draft, recentPublishedAngles);
      validationIssues = validateDraftForClient(draft, channel, miraContext);
      doctrineViolations = isAnchor ? getAnchorSocialDoctrineViolations(draft) : [];

      logQualityGateComparison(`attempt_${regenerationAttempts}`, score);

      const violationCount = countGovernedSocialViolations(validationIssues, doctrineViolations);
      const isClean = !validationIssues.length && !doctrineViolations.length;
      if (isClean || violationCount < bestViolationCount || (violationCount === bestViolationCount && score.total > finalScore.total)) {
        finalDraft = draft;
        finalScore = score;
        finalValidationIssues = validationIssues;
        finalDoctrineViolations = doctrineViolations;
        bestViolationCount = violationCount;
      }
      if (isClean && passesQualityGate(score, channel)) break;
    }
  } catch (err) {
    // If scoring/generation breaks mid-loop, this channel currently fails via logChannelError.
    // Make a best-effort attempt to log a content_failed row as well so the failure isn't silent.
    const fallbackScore = finalScore || score || { specificity: 0, originality: 0, hook_strength: 0, total: 0, weak_dimension: 'none', reason: `error: ${err.message}` };
    try {
      await logContentFailed(company, channel, contentType, fallbackScore, regenerationAttempts, finalDraft || draft || '');
    } catch (logErr) {
      console.error(`  [content_failed] log write failed: ${logErr.message}`);
    }
    throw err;
  }

  if (finalValidationIssues.length || finalDoctrineViolations.length) {
    if (finalDoctrineViolations.length) logAnchorDoctrineBlocked(finalDoctrineViolations);
    await logContentFailed(company, channel, contentType, finalScore, regenerationAttempts, finalDraft);
    const failureReason = finalValidationIssues.length
      ? finalValidationIssues.join(', ')
      : finalDoctrineViolations.map(v => v.patternId).join(', ');
    console.log(`  [validation] Failed after ${regenerationAttempts} regeneration attempt(s): ${failureReason}; skipping ${channel}`);
    return { content: null, quality: finalScore, regenerated, failed: true, regenerationAttempts };
  }

  if (!passesQualityGate(finalScore, channel)) {
    logQualityGateComparison('final_compare', finalScore);
    await logContentFailed(company, channel, contentType, finalScore, regenerationAttempts, finalDraft);
    console.log(`  [quality] Failed after ${regenerationAttempts} regeneration attempt(s), best score ${finalScore.total}/30; skipping ${channel}`);
    return { content: null, quality: finalScore, regenerated, failed: true, regenerationAttempts };
  }

  console.log(`  [quality] Score ${finalScore.total}/30 after ${regenerationAttempts} regeneration attempt(s)`);
  const organic = RUN_CONTEXT.organicPlan;
  const meta = organic ? {
    format: organic.proposedFormat,
    organic,
    schedulingRationale: organic.schedulingRationale,
    proposedPublishAt: organic.proposedPublishAt,
    backlogId: RUN_CONTEXT.organicBacklogId || null,
  } : null;
  return { content: finalDraft, quality: finalScore, regenerated, regenerationAttempts, meta };
}

// Dispatch: LinkedIn channels use the brand-aware v2 path; everything else
// (blog, Facebook, GBP) keeps the existing generatePost flow untouched.
async function producePost(company, contentType, channel) {
  if (isLinkedInV2Channel(channel)) {
    return generateLinkedInPost(company, channel);
  }
  return generatePost(company, contentType, channel);
}

async function logQualityScore(channel, quality, regenerated, post, attemptCount = 0) {
  if (RUN_CONTEXT.dryRun) return;
  console.log(`  [logQualityScore] ${channel} attempt_count being passed: ${attemptCount}`);
  const payload = {
    channel,
    scores: {
      specificity: quality.specificity,
      originality: quality.originality,
      hook_strength: quality.hook_strength,
      total: quality.total,
    },
    specificity: quality.specificity,
    originality: quality.originality,
    hook_strength: quality.hook_strength,
    total: quality.total,
    attempt_count: attemptCount,
    regenerated,
    weak_dimension: quality.weak_dimension === 'none' ? null : quality.weak_dimension,
    post_preview: String(post || '').slice(0, 80),
  };
  await pool.query(`
    INSERT INTO agent_log (agent_name, action, payload, status, ran_at, client_id)
    VALUES ($1, $2, $3, $4, NOW(), $5)
  `, [
    AGENT_NAME,
    'content_scored',
    JSON.stringify(payload),
    'success',
    CLIENT_ID,
  ]);
}

async function logContentFailed(company, channel, contentType, quality, regenerationAttempts, post) {
  if (RUN_CONTEXT.dryRun) return;
  const payload = {
    company: company?.name || null,
    channel,
    content_type: contentType,
    best_score: quality.total,
    scores: {
      specificity: quality.specificity,
      originality: quality.originality,
      hook_strength: quality.hook_strength,
      total: quality.total,
    },
    regeneration_attempts: regenerationAttempts,
    minimum_required_score: MIN_QUALITY_SCORE,
    minimum_dimension_score: MIN_DIMENSION_SCORE,
    weak_dimension: quality.weak_dimension === 'none' ? null : quality.weak_dimension,
    reason: quality.reason || '',
    post_preview: String(post || '').slice(0, 160),
  };
  try {
    await pool.query(`
      INSERT INTO agent_log (agent_name, action, payload, status, ran_at, client_id)
      VALUES ($1, $2, $3, $4, NOW(), $5)
    `, [
      AGENT_NAME,
      'content_failed',
      JSON.stringify(payload),
      'failed',
      CLIENT_ID,
    ]);
  } catch (err) {
    console.error(`  [content_failed] Failed to write agent_log row: ${err.message}`);
    throw err;
  }
}

async function mirrorSocialContentToPendingComments(draft = {}) {
  const company = draft.meta?.company || draft.company || {
    name: draft.companyName || draft.company?.name,
    industry: draft.meta?.industry || 'Local Business',
    id: draft.meta?.companyId || null,
  };
  if (!company.name || !draft.body || !draft.platform) return null;
  return saveToPendingApprovals(
    company,
    draft.body,
    draft.contentType || draft.content_type || 'promotional',
    draft.platform,
    draft.meta || null
  );
}

async function saveToPendingApprovals(company, content, contentType, channel, meta = null) {
  const channelLabel = {
    facebook_page:   'Facebook Page',
    google_business: 'Google Business',
    blog:            'Blog',
    linkedin_page:   'LinkedIn Page',
    linkedin_personal:'LinkedIn Personal',
  }[channel] || channel;
  // For LinkedIn v2 the "content type" slot is the rotation format (punch, numbers, …).
  const typeLabel = meta?.format || contentType;
  const label = `${channelLabel} · ${typeLabel.charAt(0).toUpperCase() + typeLabel.slice(1)}`;
  const slot = channel === LINKEDIN_PERSONAL_SLOT_CHANNEL && meta?.format
    ? await chooseLinkedInPersonalSlot(meta.format)
    : null;

  // LinkedIn Page posts carry a first-comment URL posted via Buffer after approval
  const storedContent = channel === 'linkedin_page'
    ? `POST: ${content}\nFIRST_COMMENT: https://gopulseforge.com`
    : content;

  if (CLIENT_ID === 1 && isPulseforgeCompany(company)) {
    const channelExisting = await pool.query(`
      SELECT id FROM pending_comments
      WHERE channel = $1
        AND author_name = $2
        AND status = 'pending'
        AND client_id = $3
      LIMIT 1
    `, [channel, company.name, CLIENT_ID]);

    if (channelExisting.rows.length > 0) {
      console.log(`  ↷ Skipping duplicate pending Pulseforge channel: ${channel}`);
      return null;
    }
  }

  const existing = await pool.query(`
    SELECT id FROM pending_comments
    WHERE channel = $1
      AND post_content = $2
      AND author_name = $3
      AND status = 'pending'
      AND client_id = $4
    LIMIT 1
  `, [channel, label, company.name, CLIENT_ID]);

  if (existing.rows.length > 0) {
    console.log(`  ↷ Skipping duplicate: ${channel} · ${contentType} for ${company.name}`);
    return null;
  }

  const res = await pool.query(`
    INSERT INTO pending_comments
      (author_name, author_title, post_content, comment, post_url, channel, status, client_id,
       brand, format, source_anchors, slot)
    VALUES ($1, $2, $3, $4, NULL, $5, 'pending', $6, $7, $8, $9, $10)
    RETURNING id
  `, [
    company.name,
    company.industry || 'Local Business',
    label,
    storedContent,
    channel,
    CLIENT_ID,
    meta?.brand || null,
    meta?.format || null,
    meta?.source_anchors ? JSON.stringify(meta.source_anchors) : null,
    slot,
  ]);

  if (slot) console.log(`  [slot-test] ${meta.format} assigned to Slot ${slot}`);
  return res.rows[0].id;
}

// Idempotent startup migration for the LinkedIn v2 output columns. Follows the
// codebase convention of ADD COLUMN IF NOT EXISTS at run time.
async function ensurePendingCommentsLinkedInColumns() {
  try {
    await pool.query(`
      ALTER TABLE pending_comments
        ADD COLUMN IF NOT EXISTS brand TEXT,
        ADD COLUMN IF NOT EXISTS format TEXT,
        ADD COLUMN IF NOT EXISTS source_anchors JSONB,
        ADD COLUMN IF NOT EXISTS slot INTEGER,
        ADD COLUMN IF NOT EXISTS posted_at TIMESTAMPTZ,
        ADD COLUMN IF NOT EXISTS stats JSONB
    `);
    await pool.query(`
      DO $$
      BEGIN
        IF NOT EXISTS (
          SELECT 1 FROM pg_constraint WHERE conname = 'pending_comments_slot_check'
        ) THEN
          ALTER TABLE pending_comments
            ADD CONSTRAINT pending_comments_slot_check
            CHECK (slot IS NULL OR slot IN (1, 2));
        END IF;
      END $$;
    `);
    await pool.query(`
      DO $$
      DECLARE current_definition TEXT;
      BEGIN
        SELECT pg_get_constraintdef(oid)
          INTO current_definition
          FROM pg_constraint
         WHERE conname = 'pending_comments_linkedin_format_check';

        IF current_definition IS NULL OR POSITION('dialogue' IN current_definition) = 0 THEN
          ALTER TABLE pending_comments DROP CONSTRAINT IF EXISTS pending_comments_linkedin_format_check;
          ALTER TABLE pending_comments
            ADD CONSTRAINT pending_comments_linkedin_format_check
            CHECK (
              format IS NULL OR format IN ('punch', 'numbers', 'quote', 'stake', 'decision_log', 'dialogue')
            ) NOT VALID;
        END IF;
      END $$;
    `);
  } catch (err) {
    console.error(`[Paige] pending_comments LinkedIn column migration failed: ${err.message}`);
    throw err;
  }
}

async function logRun(status, payload) {
  if (RUN_CONTEXT.dryRun) return;
  await pool.query(`
    INSERT INTO agent_log (agent_name, action, payload, status, ran_at, client_id)
    VALUES ($1, $2, $3, $4, NOW(), $5)
  `, [AGENT_NAME, 'generate_content', JSON.stringify(payload), status, CLIENT_ID]);
}

function parseLogPayload(payload) {
  if (!payload) return {};
  if (typeof payload !== 'string') return payload;
  try {
    return JSON.parse(payload);
  } catch (_) {
    return {};
  }
}

// agent_log_status_check only allows: success | failed | skipped | pending.
// Default to 'success' (the codebase convention for "done OK") so this UPDATE
// never throws and bypasses the main channel loop in run().
async function completeRegenerateTrigger(triggerId, status = 'success') {
  await pool.query(
    `UPDATE agent_log SET status = $1 WHERE id = $2 AND agent_name = 'max' AND action = 'paige_regenerate_trigger'`,
    [status, triggerId]
  );
}

// Max quality-gate triggers — run before normal generation
async function processRegenerateTriggers(options = {}) {
  const skipCanonicalPersist = Boolean(options.skipCanonicalPersist);
  const drafts = Array.isArray(options.drafts) ? options.drafts : null;
  const triggers = await pool.query(`
    SELECT id, payload
    FROM agent_log
    WHERE agent_name = 'max'
      AND action = 'paige_regenerate_trigger'
      AND status = 'pending'
      AND client_id = $1
      AND ran_at >= NOW() - INTERVAL '24 hours'
    ORDER BY ran_at ASC
  `, [CLIENT_ID]);

  if (!triggers.rows.length) return { triggers: 0, regenerated: 0 };

  const clients = getGenerationClients(await getActiveClients());
  if (!clients.length) {
    for (const row of triggers.rows) {
      await completeRegenerateTrigger(row.id, 'success');
    }
    return { triggers: triggers.rows.length, regenerated: 0 };
  }

  let regenerated = 0;
  console.log(`[Paige] Processing ${triggers.rows.length} Max regenerate trigger(s)...`);

  for (const row of triggers.rows) {
    const payload = parseLogPayload(row.payload);
    const channel = payload.channel;
    if (!channel || !ALL_CHANNELS.includes(channel)) {
      await completeRegenerateTrigger(row.id);
      continue;
    }

    for (const company of clients) {
      const allowedChannels = getChannelsForCompany(company);
      if (!allowedChannels.includes(channel)) {
        console.log(`  [regenerate] skipping ${company.name}/${channel}: channel disabled for client ${CLIENT_ID}`);
        continue;
      }
      const contentType = await pickContentType(company.name, channel, company.id);
      console.log(`  [regenerate] ${company.name} — ${channel} — ${contentType}`);
      try {
        const postResult = await producePost(company, contentType, channel);
        if (postResult.failed) continue;
        if (skipCanonicalPersist && drafts) {
          drafts.push({
            company,
            content: postResult.content,
            contentType,
            channel,
            meta: postResult.meta || null,
            quality: postResult.quality || null,
          });
          await logQualityScore(channel, postResult.quality, true, postResult.content, postResult.regenerationAttempts);
          console.log('  ✓ regenerated (draft)');
          regenerated++;
        } else {
          const id = await saveToPendingApprovals(company, postResult.content, contentType, channel, postResult.meta);
          if (id) {
            await logQualityScore(channel, postResult.quality, true, postResult.content, postResult.regenerationAttempts);
            console.log(`  ✓ regenerated (${id.slice(0, 8)})`);
            regenerated++;
          }
        }
      } catch (err) {
        console.error(`  ✗ regenerate ${company.name}/${channel}: ${err.message}`);
        await logChannelError(company, channel, err);
      }
      await new Promise(r => setTimeout(r, 1500));
    }

    await completeRegenerateTrigger(row.id);
  }

  return { triggers: triggers.rows.length, regenerated };
}

// Records a per-channel generation failure to agent_log so we can query
// `SELECT * FROM agent_log WHERE action = 'generate_content_error'` and
// see exactly which channel/company blew up and why. Best-effort — never
// throws so it can't mask the original error.
async function logChannelError(company, channel, err) {
  const payload = {
    channel,
    company: company?.name || null,
    error: err?.message || String(err),
    stack_preview: String(err?.stack || '').split('\n').slice(0, 4).join('\n'),
  };
  if (RUN_CONTEXT.dryRun) return;
  try {
    await pool.query(`
      INSERT INTO agent_log (agent_name, action, payload, status, error_msg, ran_at, client_id)
      VALUES ($1, $2, $3, $4, $5, NOW(), $6)
    `, [AGENT_NAME, 'generate_content_error', JSON.stringify(payload), 'failed', payload.error, CLIENT_ID]);
  } catch (logErr) {
    console.error(`  [logChannelError] failed to write: ${logErr.message}`);
  }
}

async function generateSocialContent(options = {}) {
  const requestedClientId = Number(options.client_id || options.clientId || CLI_OPTIONS.client_id || CLIENT_ID);
  if (requestedClientId !== CLIENT_ID) {
    throw new Error(`Paige was loaded for client ${CLIENT_ID}, but generateSocialContent() received client ${requestedClientId}. Set ACTIVE_CLIENT_ID before requiring paigeAgent.`);
  }
  const dryRun = isTruthyOption(options.dryRun ?? options.dry_run ?? CLI_OPTIONS.dryRun);
  const skipCanonicalPersist = Boolean(options.skipCanonicalPersist);
  const requestedChannel = options.channel || options.platform || CLI_OPTIONS.channel || null;
  const forcedFormat = options.format || CLI_OPTIONS.format || null;
  const simulateMiraUnavailable = isTruthyOption(options.simulateMiraUnavailable ?? CLI_OPTIONS.simulateMiraUnavailable);
  const count = Math.max(1, Math.min(10, Number(options.count || CLI_OPTIONS.count || 1)));
  if (!dryRun && !skipCanonicalPersist && count !== 1) {
    throw new Error('Paige --count is available only in dry-run mode');
  }
  if (forcedFormat && !LINKEDIN_FORMATS.includes(forcedFormat)) {
    throw new Error(`Unknown LinkedIn format: ${forcedFormat}`);
  }
  RUN_CONTEXT = {
    dryRun,
    forcedFormat,
    simulateMiraUnavailable,
    contentObjective: options.contentObjective || null,
    missionContext: options.missionContext || null,
    evidence: options.evidence || [],
    organicPlan: options.organicPlan || null,
    organicBacklogId: options.organicBacklogId || null,
    sessionFormats: new Set(),
  };

  console.log(`\nPaige agent running${dryRun ? ' in DRY-RUN mode' : ''}...\n`);
  try {
    CLIENT_CONFIG = await getClientConfig(CLIENT_ID);
    if (!CLIENT_CONFIG) throw new Error(`Active client not found: ${CLIENT_ID}`);
    if (!dryRun && !CLIENT_CONFIG.enabled_agents?.includes('paige')) {
      return { success: false, skipped: true, reason: 'paige_not_enabled', client_id: CLIENT_ID, drafts: [], outputs: [] };
    }
    if (CLIENT_ID === ANCHOR_CLIENT_ID && !dryRun && !skipCanonicalPersist) {
      console.log('[Paige] Anchor remains Scout-only; production content generation is disabled.');
      return { success: false, skipped: true, reason: 'anchor_dry_run_only', client_id: CLIENT_ID, drafts: [], outputs: [] };
    }
    if (!dryRun && !skipCanonicalPersist) await ensurePendingCommentsLinkedInColumns();
    if (CLIENT_ID === 2 && !CLIENT_CONFIG.facebook_url) {
      console.log('MSHI Facebook page is not connected yet; Paige will still queue Facebook, Google Business, and blog drafts for approval.');
    }
    console.log(`[Paige] writer_model=${PAIGE_WRITER_MODEL}`);
    console.log(`[Paige] evaluator_model=${PAIGE_EVALUATOR_MODEL}`);

    if (!dryRun && !skipCanonicalPersist) {
      console.log('-- CLEANUP QUERY (run manually in psql to remove existing duplicates) --');
      console.log(`DELETE FROM pending_comments
WHERE id NOT IN (
  SELECT DISTINCT ON (channel, post_content, author_name) id
  FROM pending_comments
  WHERE status = 'pending'
  ORDER BY channel, post_content, author_name, created_at DESC
)
AND status = 'pending';`);
      console.log('------------------------------------------------------------------------\n');
    }

    const allClients = await getActiveClients();
    const rejectedPulseforgePending = (dryRun || skipCanonicalPersist) ? 0 : await rejectPendingPulseforgeApprovals(allClients);
    if (rejectedPulseforgePending) {
      console.log(`[Paige] Rejected ${rejectedPulseforgePending} pending Pulseforge approval(s) before regenerating.`);
    }

    const clients = getGenerationClients(allClients);
    console.log(`Found ${clients.length} client${clients.length !== 1 ? 's' : ''}.\n`);

    const drafts = [];
    const regenerateResult = (dryRun || skipCanonicalPersist)
      ? { triggers: 0, regenerated: 0 }
      : await processRegenerateTriggers({ skipCanonicalPersist, drafts });
    if (regenerateResult.triggers) {
      console.log(`[Paige] Regenerate pass: ${regenerateResult.regenerated} post(s) from ${regenerateResult.triggers} trigger(s)\n`);
    }

    if (!clients.length) {
      console.log('No clients in the companies table. Add companies to get started.');
      await logRun('success', {
        clients_processed: 0,
        posts_generated: 0,
        pulseforge_pending_rejected: rejectedPulseforgePending,
        max_regenerate_triggers: regenerateResult.triggers,
        max_regenerated: regenerateResult.regenerated,
      });
      return { success: true, dry_run: dryRun, client_id: CLIENT_ID, outputs: [], drafts };
    }

    let generated = 0;
    const channelsFailed = [];
    const channelsQueued = [];
    const outputs = [];

    for (const company of clients) {
      const stillActive = await getClientConfig(CLIENT_ID);
      if (!stillActive) {
        throw new Error(`[Paige] Client ${CLIENT_ID} deactivated mid-run — aborting`);
      }

      const allowedChannels = getChannelsForCompany(company);
      if (requestedChannel && !allowedChannels.includes(requestedChannel)) {
        throw new Error(`Channel ${requestedChannel} is not available for client ${CLIENT_ID}`);
      }
      const channels = requestedChannel
        ? Array.from({ length: count }, () => requestedChannel)
        : allowedChannels;

      for (const channel of channels) {
        const contentType = RUN_CONTEXT.organicPlan?.legacyContentType
          || await pickContentType(company.name, channel, company.id);
        console.log(`${company.name} — ${channel} — ${contentType}`);

        try {
          const postResult = await producePost(company, contentType, channel);
          if (postResult.failed) {
            channelsFailed.push(`${company.name}/${channel}`);
            if (postResult.skipped && postResult.reason === MIRA_CONTENT_SAFE_CONTEXT_UNAVAILABLE) {
              console.log(`  [mira] channel skipped: ${postResult.reason}`);
            }
            continue;
          }
          const content = postResult.content;
          if (postResult.meta?.format) RUN_CONTEXT.sessionFormats.add(postResult.meta.format);
          if (dryRun || skipCanonicalPersist) {
            const draft = {
              company,
              content,
              contentType,
              channel,
              meta: postResult.meta || null,
              quality: postResult.quality || null,
            };
            drafts.push(draft);
            outputs.push({
              client_id: CLIENT_ID,
              company: company.name,
              channel,
              content_type: contentType,
              content,
              quality: postResult.quality,
              meta: postResult.meta || null,
            });
            generated++;
            if (dryRun) {
              console.log(`\n--- DRY RUN: ${company.name} / ${channel} ---\n${content}\n--- END DRY RUN ---\n`);
            } else {
              console.log(`  ✓ draft generated (${company.name}/${channel})\n`);
            }
          } else {
            const id = await saveToPendingApprovals(company, content, contentType, channel, postResult.meta);
            if (!id) continue;
            await logQualityScore(channel, postResult.quality, postResult.regenerated, content, postResult.regenerationAttempts);
            console.log(`  ✓ queued (${id.slice(0, 8)})\n`);
            generated++;
            channelsQueued.push(`${company.name}/${channel}`);
          }
        } catch (err) {
          console.error(`  ✗ ${company.name}/${channel}: ${err.message}`);
          channelsFailed.push(`${company.name}/${channel}`);
          await logChannelError(company, channel, err);
        }

        if (!dryRun && !skipCanonicalPersist) await new Promise(r => setTimeout(r, 1500));
      }
    }

    await logRun('success', {
      clients_processed: clients.length,
      posts_generated: generated,
      channels_queued: channelsQueued,
      channels_failed: channelsFailed,
      pulseforge_pending_rejected: rejectedPulseforgePending,
      max_regenerate_triggers: regenerateResult.triggers,
      max_regenerated: regenerateResult.regenerated,
      canonical_persist: skipCanonicalPersist,
    });
    console.log(`\nPaige complete — ${generated} post${generated !== 1 ? 's' : ''} ${dryRun ? 'generated without saving' : skipCanonicalPersist ? 'drafted for canonical persist' : 'queued'}, ${channelsFailed.length} channel${channelsFailed.length !== 1 ? 's' : ''} failed.`);
    if (channelsFailed.length) console.log(`  Failed: ${channelsFailed.join(', ')}`);
    return {
      success: channelsFailed.length === 0,
      dry_run: dryRun,
      client_id: CLIENT_ID,
      posts_generated: generated,
      channels_failed: channelsFailed,
      outputs,
      drafts,
    };
  } catch (err) {
    console.error('Paige error:', err.message);
    await logRun('failed', { error: err.message }).catch(() => {});
    return { success: false, dry_run: dryRun, client_id: CLIENT_ID, error: err.message, outputs: [], drafts: [] };
  }
}

async function run(options = {}) {
  const { routePaigeSocialContentExecution } = require('./services/paigeSocialContentExecution');
  const clientId = Number(options.client_id || options.clientId || CLI_OPTIONS.client_id || CLIENT_ID);
  return routePaigeSocialContentExecution({
    ...options,
    client_id: clientId,
    tenantId: String(clientId),
    source: options.source || options.invocationSource || 'cli',
  });
}

module.exports = {
  run,
  generateSocialContent,
  mirrorSocialContentToPendingComments,
  _test: {
    getBrandForChannel,
    buildLinkedInRules,
    buildUniversalWritingRules,
    validateUniversalDraft,
    validateLinkedInDraft,
    validateGroundedTimeClaims,
    validateAnchorClaims,
    getAnchorSocialDoctrineViolations,
    buildAnchorDoctrineRegenBlock,
    buildGovernedSocialRegenInstructions,
    sanitizeForbiddenBodyDashes,
    normalizeGovernedSocialDraft,
    listConcreteMiraFactHints,
    logAnchorDoctrineBlocked,
    validatePulseforgeClaims,
    usesMiraGrounding,
    buildMiraGroundingBlock,
    resolvePaigeMiraGrounding,
    isMiraContentSafeContextAvailable,
    channelRequiresMiraSafeContext,
    isRegeneratableValidationIssue,
    hasRegeneratableValidationIssues,
    MIRA_CONTENT_SAFE_CONTEXT_UNAVAILABLE,
    linkedInFormatWeight,
    chooseLinkedInFormat,
    hasMiraSourceAnchor,
    LINKEDIN_FORMATS,
    resolvePaigeWriterModel,
    resolvePaigeEvaluatorModel,
    extractMessageText,
    extractPaigeWriterResponseText,
    PAIGE_WRITER_MODEL,
    PAIGE_EVALUATOR_MODEL,
  },
};

if (require.main === module) {
  run(CLI_OPTIONS).then(result => {
    if (!result?.success) process.exitCode = 1;
  }).catch(err => {
    console.error('[Paige] Fatal error:', err.message);
    process.exit(1);
  });
}

