const express = require('express');
const { isApiUsageQuestion, parseApiSpendCommand, answerApiUsageQuestion } = require('../services/apiUsageService');
const Anthropic = require('../utils/meteredAnthropic').forAgent('max_chat');
const pool = require('../db');
const { requireAuth: sessionAuth, requireRole } = require('../middleware/auth');
const { getRequestClientId } = require('../utils/clientContext');
const { routeIntent, ROUTE_KINDS, activeMissionResolverEnabled } = require('../packages/mission-engine');
const { getMissionEngine, missionEnabled } = require('../utils/missionRuntime');
const { detectConversationSubject } = require('../packages/max/workspace/ConversationSubject');
const { maybeHandleIdentityTurn } = require('../packages/max/workspace/IdentityConversationContext');
const { LEGACY_CHAT_SYSTEM } = require('../packages/max/identity/MaxIdentity');
const { observeLegacyChat } = require('../packages/decision-service/httpObserver');

function shouldRouteAoQuestion(question) {
  return /\b(ao|anchor|mike|field visit|campaign 001|direct mail|walkthrough|escalation|ao lead|who do i need to call|what happened today|what needs my attention|hottest ao|current cleaner|objection|promot.*crm)\b/i.test(question);
}

const router = express.Router();
const { reviewNavigationForRequest } = require('../services/reviewNavigation');
const requireDashboardAuth = [sessionAuth, requireRole('admin', 'manager')];
const anthropic = new Anthropic();

async function loadPipelineContext(clientId) {
  const [prospectCounts, recentTouchpoints, warmSignals] = await Promise.all([
    pool.query(`
      SELECT
        COUNT(*)::int AS total,
        COUNT(*) FILTER (WHERE status = 'cold')::int AS cold,
        COUNT(*) FILTER (WHERE status = 'warm')::int AS warm,
        COUNT(*) FILTER (WHERE is_hot = true)::int AS hot,
        COUNT(*) FILTER (WHERE status = 'dead')::int AS dead,
        COUNT(*) FILTER (WHERE COALESCE(setter_visible, false) = true)::int AS setter_visible,
        COUNT(*) FILTER (WHERE setter_status = 'booked')::int AS booked,
        COUNT(*) FILTER (WHERE setter_status = 'closed')::int AS closed
      FROM prospects
      WHERE client_id = $1
    `, [clientId]),
    pool.query(`
      SELECT
        p.first_name, p.last_name, p.email, p.status, p.icp_score,
        COALESCE(c.name, NULLIF(COALESCE(p.notes, ''), '')) AS business,
        t.channel, t.action_type, t.content_summary, t.outcome, t.created_at
      FROM touchpoints t
      JOIN prospects p ON p.id = t.prospect_id AND p.client_id = t.client_id
      LEFT JOIN companies c ON c.id = p.company_id AND c.client_id = p.client_id
      WHERE t.client_id = $1
        AND t.created_at >= NOW() - INTERVAL '7 days'
      ORDER BY t.created_at DESC
      LIMIT 25
    `, [clientId]),
    pool.query(`
      SELECT
        p.first_name, p.last_name, p.email, p.status, p.icp_score,
        COALESCE(c.name, NULLIF(COALESCE(p.notes, ''), '')) AS business,
        MAX(t.created_at) AS last_signal_at,
        COUNT(*) FILTER (WHERE t.action_type IN ('email_opened', 'open'))::int AS opens,
        COUNT(*) FILTER (WHERE t.action_type IN ('email_clicked', 'click'))::int AS clicks,
        COUNT(*) FILTER (WHERE t.action_type IN ('reply', 'inbound', 'email_reply'))::int AS replies
      FROM touchpoints t
      JOIN prospects p ON p.id = t.prospect_id AND p.client_id = t.client_id
      LEFT JOIN companies c ON c.id = p.company_id AND c.client_id = p.client_id
      WHERE t.client_id = $1
        AND t.created_at >= NOW() - INTERVAL '14 days'
        AND t.action_type IN ('email_opened', 'open', 'email_clicked', 'click', 'reply', 'inbound', 'email_reply')
      GROUP BY p.id, p.first_name, p.last_name, p.email, p.status, p.icp_score, c.name
      ORDER BY clicks DESC, replies DESC, last_signal_at DESC
      LIMIT 15
    `, [clientId]),
  ]);

  return {
    generated_at: new Date().toISOString(),
    prospect_counts: prospectCounts.rows[0] || {},
    recent_touchpoints: recentTouchpoints.rows,
    warm_signals: warmSignals.rows,
  };
}

function shouldLoadProspectContext(question) {
  return /\b(prospect|prospects|contact|contacts|lead|leads|ready|warm|hot|flag|flagging|trigger|emmett|send|email|outreach|follow[-\s]?up|name|names)\b/i.test(question)
    || getProspectSearchTerms(question).length > 0;
}

function getProspectSearchTerms(question) {
  const stopWords = new Set([
    'Max', 'Pulseforge', 'Emmett', 'What', 'Who', 'Which', 'Where', 'When', 'Why', 'How',
    'Can', 'Could', 'Would', 'Should', 'Please', 'Send', 'Flag', 'Trigger', 'Show', 'Find',
  ]);
  const terms = new Set();

  for (const match of question.matchAll(/["']([^"']{2,80})["']/g)) {
    terms.add(match[1].trim());
  }

  for (const match of question.matchAll(/\b[A-Z][a-zA-Z0-9&.'-]*(?:\s+[A-Z][a-zA-Z0-9&.'-]*){0,4}\b/g)) {
    const words = match[0].trim().split(/\s+/);
    while (words.length && stopWords.has(words[0])) words.shift();
    const term = words.join(' ');
    if (!stopWords.has(term) && term.length >= 3) terms.add(term);
  }

  return [...terms].slice(0, 5);
}

function dedupeProspects(prospects) {
  return [...new Map(prospects.map(prospect => [prospect.id, prospect])).values()];
}

async function loadProspectContext(clientId, question) {
  const prospectContext = await pool.query(`
    SELECT p.id, p.first_name, p.last_name,
           COALESCE(c.name, NULLIF(TRIM(SPLIT_PART(p.notes, ' — ', 1)), '')) AS company,
           p.email, p.phone, p.vertical, c.location AS city, p.icp_score, p.status, p.is_hot,
           (SELECT COUNT(*)::int FROM touchpoints t WHERE t.prospect_id = p.id AND t.client_id = p.client_id) as touch_count
    FROM prospects p
    LEFT JOIN companies c ON c.id = p.company_id AND c.client_id = p.client_id
    WHERE p.client_id = $1
    AND p.do_not_contact IS NOT TRUE
    AND p.status IN ('cold', 'warm')
    AND p.email IS NOT NULL
    ORDER BY
      CASE WHEN p.status = 'warm' THEN 0 ELSE 1 END,
      p.is_hot DESC NULLS LAST,
      p.icp_score DESC
    LIMIT 50
  `, [clientId]);

  const searchTerms = getProspectSearchTerms(question);
  if (!searchTerms.length) return prospectContext.rows;

  const searchResults = await Promise.all(searchTerms.map(term => pool.query(`
    SELECT p.id, p.first_name, p.last_name,
           COALESCE(c.name, NULLIF(TRIM(SPLIT_PART(p.notes, ' — ', 1)), '')) AS company,
           p.email, p.phone, p.vertical, c.location AS city, p.icp_score, p.status, p.is_hot,
           (SELECT COUNT(*)::int FROM touchpoints t WHERE t.prospect_id = p.id AND t.client_id = p.client_id) as touch_count
    FROM prospects p
    LEFT JOIN companies c ON c.id = p.company_id AND c.client_id = p.client_id
    WHERE p.client_id = $1
      AND (
        COALESCE(c.name, NULLIF(TRIM(SPLIT_PART(p.notes, ' — ', 1)), '')) ILIKE $2
        OR p.first_name ILIKE $2
        OR p.last_name ILIKE $2
      )
    ORDER BY
      CASE WHEN p.status = 'warm' THEN 0 ELSE 1 END,
      p.is_hot DESC NULLS LAST,
      p.icp_score DESC
    LIMIT 20
  `, [clientId, `%${term}%`])));

  return dedupeProspects([
    ...prospectContext.rows,
    ...searchResults.flatMap(result => result.rows),
  ]);
}

router.post('/api/max/ask', requireDashboardAuth, async (req, res) => {
  try {
    const question = String(req.body?.question || '').trim().slice(0, 100000);
    if (!question) return res.status(400).json({ error: 'Question is required' });

    let reviewNavigation;
    try { reviewNavigation = await reviewNavigationForRequest(req); }
    catch (error) { return res.status(error.statusCode || 503).json({ error: 'review_navigation_unavailable', message: 'Review scope could not be verified. No review was opened.' }); }
    if (reviewNavigation) { res.set('Cache-Control', 'no-store'); return res.json({ ...reviewNavigation, answer: reviewNavigation.prose, reply: reviewNavigation.prose }); }

    if (isApiUsageQuestion(question) || parseApiSpendCommand(question)) {
      if (parseApiSpendCommand(question)) {
        try {
          if (!req.get('origin') || new URL(req.get('origin')).host !== req.get('host')) return res.status(403).json({ error: 'same_origin_required' });
        } catch { return res.status(403).json({ error: 'same_origin_required' }); }
      }
      res.set('Cache-Control', 'no-store');
      return res.json(await answerApiUsageQuestion(question));
    }

    const clientId = getRequestClientId(req);

    const explain = await require('../services/maxCandidateExplainChat').maybeAnswerCandidateExplainQuestion(req, {
      tenantId: String(clientId),
      question,
      context: req.body?.context || null,
    });
    if (explain) {
      res.set('Cache-Control', 'no-store');
      return res.json({
        answer: explain.prose || explain.message,
        reply: explain.prose || explain.message,
        route: 'acquisition_candidate_explain',
        sources: ['acquisition_candidate_decisions'],
        context: explain,
      });
    }
    observeLegacyChat(req, res, undefined, clientId);

    const conversationSubject = detectConversationSubject(question);
    if (conversationSubject.subject === 'identity') {
      const identityTurn = await maybeHandleIdentityTurn({
        question,
        conversationSubject,
        session: { context: { tenantId: String(clientId) } },
      });
      if (identityTurn && identityTurn.handled) {
        return res.json({
          answer: identityTurn.prose,
          route: 'identity',
          sources: ['max_identity'],
          context_generated_at: new Date().toISOString(),
        });
      }
    }

    // SPEC-039 / ADR-025: Active Mission Resolver before IntentRouter.
    if (missionEnabled()) {
      const engine = await getMissionEngine();
      const sessionKey = [
        'max-chat',
        (req.session && req.session.id) || req.sessionID || 'anon',
        (req.session && req.session.user && req.session.user.id) || 'user',
        clientId,
      ].join(':');

      if (activeMissionResolverEnabled() && engine.activeMissionResolver) {
        const resolution = await engine.activeMissionResolver.resolve({
          sessionId: sessionKey,
          message: question,
          tenantId: String(clientId),
          clientId,
          operatorId:
            (req.session && req.session.user && req.session.user.email) || null,
        });

        if (
          resolution.action === 'created' &&
          resolution.mission &&
          resolution.route &&
          resolution.route.kind === ROUTE_KINDS.MISSION
        ) {
          const mission = resolution.mission;
          const card = engine.toCard(mission);
          const answer = [
            `Mission created: ${mission.title || mission.objectiveText}.`,
            `Status: ${mission.status}.`,
            `Stage: ${(mission.progress && mission.progress.currentStage) || 'n/a'}.`,
            mission.status === 'review_required'
              ? 'Ready for review — no outbound actions were taken. Open Operations on the Command Deck.'
              : 'Track progress in Operations on the Command Deck.',
          ].join(' ');
          return res.json({
            answer,
            route: 'mission',
            mission,
            card,
            resolution: {
              action: resolution.action,
              classification: resolution.classification,
              resolutionPath: resolution.resolutionPath,
            },
            context_generated_at: new Date().toISOString(),
          });
        }

        if (
          resolution.mission &&
          (resolution.action === 'resumed' ||
            resolution.action === 'modified' ||
            resolution.action === 'diagnosed')
        ) {
          const mission = resolution.mission;
          const card = engine.toCard(mission);
          let answer;
          if (resolution.action === 'diagnosed' && resolution.diagnosis) {
            answer = resolution.diagnosis.summary;
          } else if (resolution.action === 'modified' && resolution.modification) {
            answer = [
              `Mission updated: ${mission.title || mission.objectiveText}.`,
              resolution.modification.summary,
              `Status: ${mission.status}.`,
            ].join(' ');
          } else {
            answer = [
              `Resumed Mission: ${mission.title || mission.objectiveText}.`,
              `Status: ${mission.status}.`,
              `Stage: ${(mission.progress && mission.progress.currentStage) || 'n/a'}.`,
              'Continuing with the active Mission (no new Mission created).',
            ].join(' ');
          }
          return res.json({
            answer,
            route: 'mission',
            mission,
            card,
            resolution: {
              action: resolution.action,
              classification: resolution.classification,
              resolutionPath: resolution.resolutionPath,
            },
            context_generated_at: new Date().toISOString(),
          });
        }
      } else {
        const route = routeIntent(question);
        if (route.kind === ROUTE_KINDS.MISSION) {
          const mission = await engine.createFromObjective({
            objective: question,
            tenantId: String(clientId),
            clientId,
            createdBy:
              (req.session && req.session.user && req.session.user.email) || null,
            missionType: route.missionType,
          });
          const card = engine.toCard(mission);
          const answer = [
            `Mission created: ${mission.title || mission.objectiveText}.`,
            `Status: ${mission.status}.`,
            `Stage: ${(mission.progress && mission.progress.currentStage) || 'n/a'}.`,
            mission.status === 'review_required'
              ? 'Ready for review — no outbound actions were taken. Open Operations on the Command Deck.'
              : 'Track progress in Operations on the Command Deck.',
          ].join(' ');
          return res.json({
            answer,
            route: 'mission',
            mission,
            card,
            context_generated_at: new Date().toISOString(),
          });
        }
      }
    }

    if (shouldRouteAoQuestion(question)) {
      const aoBriefing = require('../services/aoBriefingService');
      const aoResult = await aoBriefing.answerAoQuestion(clientId, question);
      return res.json({
        answer: aoResult.answer,
        route: 'ao_briefing',
        sources: aoResult.sources || ['ao_briefing'],
        note: aoResult.note || null,
        context_generated_at: new Date().toISOString(),
      });
    }

    if (!process.env.ANTHROPIC_API_KEY) return res.status(500).json({ error: 'ANTHROPIC_API_KEY is not configured' });

    const context = await loadPipelineContext(clientId);
    const actionableProspects = shouldLoadProspectContext(question)
      ? await loadProspectContext(clientId, question)
      : [];
    const message = await anthropic.messages.create({
      model: process.env.MAX_CHAT_MODEL || 'claude-sonnet-4-6',
      max_tokens: 700,
      system: LEGACY_CHAT_SYSTEM,
      messages: [{
        role: 'user',
        content: `Current pipeline context:
${JSON.stringify(context, null, 2)}

Actionable prospect context:
${JSON.stringify(actionableProspects, null, 2)}

User question:
${question}`,
      }],
    });

    const answer = message.content
      .filter(part => part.type === 'text')
      .map(part => part.text)
      .join('\n')
      .trim();

    res.json({
      answer,
      route: 'intelligence',
      context_generated_at: context.generated_at,
    });
  } catch (err) {
    console.error('[max_chat] ask error:', err.response?.data || err.message);
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;

