'use strict';

/**
 * Max Intelligence Workspace API — SPEC-009 / ADR-005.
 *
 * POST /api/v1/max/workspace/open
 * POST /api/v1/max/workspace/ask
 *
 * Legacy dashboard chat remains at POST /api/max/ask (routes/maxChat.js).
 */

const express = require('express');
const { isApiUsageQuestion, parseApiSpendCommand, answerApiUsageQuestion } = require('../services/apiUsageService');
const { createGeminiClient } = require('../utils/meteredGemini');
const router = express.Router();
const { reviewNavigationForRequest } = require('../services/reviewNavigation');
const { requireAuth, requireRole } = require('../middleware/auth');
const {
  normalizeClientId,
} = require('../utils/clientContext');
const { getMaxRuntime } = require('../utils/maxRuntime');
const { presentMaxResultForClient } = require('../utils/clientFacingPresentation');
const {
  resolveActiveTenantId,
  NO_ACTIVE_CLIENT,
} = require('../packages/max/workspace/TenantContextResolver');
const { getTenantWorkspace, loadTenantKnowledge } = require('../services/tenantWorkspace');
const {
  maxAcquisitionReply,
} = require('../services/pilotOnboarding');
const { loadPublishedAimForClient } = require('../services/aicPersistence');
const { hydrateLivingWorkspaceMaxContext } = require('../services/livingWorkspaceMaxContext');

const requireDashboardRead = [
  requireAuth,
  requireRole('admin', 'manager', 'viewer', 'client'),
];

let geminiClient = null;
function getGemini() {
  if (!process.env.GEMINI_API_KEY) return null;
  if (!geminiClient) geminiClient = createGeminiClient();
  return geminiClient;
}

/**
 * POST /api/v1/max/workspace/open
 * Body: MaxContext
 */
router.post(
  '/api/v1/max/workspace/open',
  requireDashboardRead,
  async (req, res) => {
    try {
      const tenantId = resolveTenantId(req);
      if (tenantId == null) {
        return res.status(400).json({
          error: 'no_active_client',
          message: NO_ACTIVE_CLIENT,
        });
      }

      let envelope = {
        ...(req.body || {}),
        tenantId: String(tenantId),
      };
      envelope = await hydrateLivingWorkspaceMaxContext(req, envelope, tenantId);
      try {
        const snapshot = await getTenantWorkspace({ clientId: tenantId });
        envelope.tenantWorkspace = snapshot.status;
        envelope.tenant = snapshot.client;
        envelope.tenantName = snapshot.client && snapshot.client.name;
      } catch (_err) {
        // An unavailable snapshot must not leave a browser-supplied count in place.
        envelope.tenantWorkspace = { knowledge: { status: 'Unavailable', count: null } };
      }
      if (
        req.body &&
        req.body.tenantId != null &&
        String(req.body.tenantId) !== String(tenantId)
      ) {
        return res.status(403).json({
          error: 'tenant_mismatch',
          message: 'Context tenantId does not match session client',
        });
      }

      const max = await getWorkspaceRuntime();
      let result = await max.openWorkspace(envelope);
      if (isClientRole(req)) {
        result = presentMaxResultForClient(result);
      }
      res.set('Cache-Control', 'no-store');
      return res.json(result);
    } catch (err) {
      console.error('[max-workspace] open:', err);
      const status = err.statusCode || err.status || (/required|must be one of/i.test(err.message) ? 400 : 500);
      return res.status(status).json({
        error: 'workspace_open_failed',
        message: err && err.message ? String(err.message) : 'open failed',
      });
    }
  }
);

router.use(require('./reviewNavigation').createReviewNavigationRouter());

/**
 * POST /api/v1/max/workspace/ask
 * Body: { sessionId?, question, context? }
 */
router.post(
  '/api/v1/max/workspace/ask',
  requireDashboardRead,
  async (req, res) => {
    try {
      const tenantId = resolveTenantId(req);
      if (tenantId == null) {
        return res.status(400).json({
          error: 'no_active_client',
          message: NO_ACTIVE_CLIENT,
        });
      }

      const question = String(req.body?.question || '').trim();
      if (!question) {
        return res.status(400).json({ error: 'Question is required' });
      }
      const spatialContext = req.body?.context?.livingWorkspaceSelection != null;
      const hydratedContext = await hydrateLivingWorkspaceMaxContext(req, req.body?.context || null, tenantId);
      if (spatialContext) req.body = { ...req.body, context: hydratedContext };

      // Shared backend owner for typed review requests and explicit UI navigation.
      // Resolve before mission context; this never performs an approval or action.
      const navigation = await reviewNavigationForRequest(req);
      if (navigation) {
        res.set('Cache-Control', 'no-store');
        return res.json(navigation);
      }

      const admission = await require('../services/maxConversationalObjectiveAdmission').maybeAdmitObjectiveFromChat(req, {
        tenantId: String(tenantId),
        question,
      });
      if (admission?.handled) {
        res.set('Cache-Control', 'no-store');
        return res.json({
          ok: admission.ok !== false,
          answer: admission.prose,
          reply: admission.prose,
          prose: admission.prose,
          route: 'objective_admission',
          admission: admission.admission || null,
          error: admission.error || null,
        });
      }

      const explain = await require('../services/maxCandidateExplainChat').maybeAnswerCandidateExplainQuestion(req, {
        tenantId: String(tenantId),
        question,
        context: req.body?.context || null,
      });
      if (explain) {
        res.set('Cache-Control', 'no-store');
        return res.json({
          ok: explain.ok !== false,
          answer: explain.prose || explain.message,
          reply: explain.prose || explain.message,
          prose: explain.prose || explain.message,
          route: 'acquisition_candidate_explain',
          sources: ['acquisition_candidate_decisions'],
          context: explain,
        });
      }

      if (isApiUsageQuestion(question) || parseApiSpendCommand(question)) {
        if (parseApiSpendCommand(question)) {
          try {
            if (!req.get('origin') || new URL(req.get('origin')).host !== req.get('host')) return res.status(403).json({ error: 'same_origin_required' });
          } catch { return res.status(403).json({ error: 'same_origin_required' }); }
        }
        const role = req.user?.role || req.session?.user?.role;
        if (!['admin', 'manager'].includes(role)) return res.status(403).json({ error: 'api_usage_operator_only' });
        res.set('Cache-Control', 'no-store');
        return res.json(await answerApiUsageQuestion(question));
      }

      if (isClientRole(req)) {
        const snapshot = await getTenantWorkspace({ clientId: tenantId }).catch(() => null);
        const publishedAim = (snapshot && snapshot.publishedAim)
          || await loadPublishedAimForClient(tenantId).catch(() => null);
        const lock = maxAcquisitionReply({
          tenantId,
          hasTenant: true,
          passwordChangeRequired: Boolean(req.user && req.user.password_change_required),
          clientIntelligence: snapshot && snapshot.status && snapshot.status.clientIntelligence,
          aim: publishedAim || (snapshot && snapshot.status && snapshot.status.aim) || {},
        });
        if (lock) {
          res.set('Cache-Control', 'no-store');
          return res.json({
            ok: false,
            spec: 'SPEC-115',
            error: lock.code,
            message: lock.message,
            reply: lock.message,
            answer: lock.message,
            prose: lock.message,
          });
        }
      }

      console.info('[mission-objective-len]', {
        stage: 'api',
        chars: question.length,
        newlines: (question.match(/\n/g) || []).length,
        bodyKeys: req.body && typeof req.body === 'object' ? Object.keys(req.body) : [],
      });

      let context = hydratedContext;
      if (context) {
        if (
          context.tenantId != null &&
          String(context.tenantId) !== String(tenantId)
        ) {
          return res.status(403).json({
            error: 'tenant_mismatch',
            message: 'Context tenantId does not match session client',
          });
        }
        context = { ...context, tenantId: String(tenantId) };
      }

      const max = await getWorkspaceRuntime();

      let existing;
      if (req.body?.sessionId) {
        existing = max.workspace?.sessions?.get(req.body.sessionId);
        if (!existing && max.workspace?.recoverConversationSession) {
          const recovery = await max.workspace.recoverConversationSession({ tenantId, sessionId: req.body.sessionId });
          if (recovery?.reason === 'tenant_mismatch') {
            return res.status(403).json({ error: 'tenant_mismatch', message: 'Workspace session belongs to a different tenant — open a new workspace' });
          }
          existing = max.workspace.sessions.get(req.body.sessionId);
        }
        if (
          existing &&
          existing.context &&
          existing.context.tenantId != null &&
          String(existing.context.tenantId) !== String(tenantId)
        ) {
          return res.status(403).json({
            error: 'tenant_mismatch',
            message:
              'Workspace session belongs to a different tenant — open a new workspace',
          });
        }
      }

      // Refresh only the graph count. Do not re-run unrelated briefing reads
      // or turn a session-only follow-up into a fresh selection envelope.
      if (context) {
        context.tenantWorkspace = { knowledge: await loadTenantKnowledge(tenantId) };
      } else if (existing?.context && String(existing.context.tenantId) === String(tenantId)) {
        const knowledge = await loadTenantKnowledge(tenantId);
        existing.context.tenantWorkspace = { ...existing.context.tenantWorkspace, knowledge };
      }

      let result = await max.askWorkspace({
        sessionId: req.body?.sessionId || null,
        question,
        context,
      });
      if (isClientRole(req)) {
        result = presentMaxResultForClient(result);
      }

      res.set('Cache-Control', 'no-store');
      return res.json(result);
    } catch (err) {
      console.error('[max-workspace] ask:', err);
      const status = err.statusCode || err.status || (/required|Unknown workspace/i.test(err.message)
        ? 400
        : 500);
      return res.status(status).json({
        error: 'workspace_ask_failed',
        message: 'The workspace request could not be completed. No review or action is confirmed.',
      });
    }
  }
);

async function getWorkspaceRuntime() {
  const max = await getMaxRuntime();
  // Ensure only the presentation writer uses Gemini when its dedicated key is present.
  if (max.workspace && max.workspace._presentation) {
    const client = getGemini();
    if (client) {
      max.workspace._presentation._gemini = client;
      max.workspace._presentation._disableLlm = false;
    }
  }
  return max;
}

function resolveTenantId(req) {
  const active = resolveActiveTenantId(req);
  if (active != null) return active;
  // Query/body client_id is allowed only when the session already has no
  // tenant — still fail closed rather than defaulting to Pulseforge (id=1).
  if (req.query.client_id != null && req.query.client_id !== '') {
    const role =
      (req.session && req.session.user && req.session.user.role) || null;
    if (role === 'admin' || role === 'manager') {
      return normalizeClientId(req.query.client_id);
    }
  }
  if (req.body && req.body.client_id != null && req.body.client_id !== '') {
    const role =
      (req.session && req.session.user && req.session.user.role) || null;
    if (role === 'admin' || role === 'manager') {
      return normalizeClientId(req.body.client_id);
    }
  }
  return null;
}

function isClientRole(req) {
  const role =
    (req.user && req.user.role) ||
    (req.session && req.session.user && req.session.user.role) ||
    null;
  return role === 'client';
}

module.exports = router;

