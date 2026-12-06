'use strict';

/**
 * SPEC-PENNY-GADS-005 — Penny acquisition Living Workspace.
 *
 * GET /penny/acquisition                  → render-only workspace surface
 * GET /api/v1/penny/acquisition-workspace → composed, read-only workspace data
 *
 * Read-only with respect to Google Ads and Pulseforge records. The tenant is
 * the session's active workspace; only admin/manager may select another one.
 */

const path = require('path');
const express = require('express');
const { requireAuth, requireRole } = require('../middleware/auth');

const PUBLIC_DIR = path.join(__dirname, '..', 'public', 'penny-acquisition');
const READ_ROLES = ['admin', 'manager', 'viewer'];

function positiveInt(value) {
  const n = Number(value);
  return Number.isSafeInteger(n) && n > 0 ? n : null;
}

/**
 * Admin/manager: query override → active client. Viewer: only their own
 * assigned tenant (fail closed when unassigned).
 */
function resolvePennyTenant(req) {
  const user = req.session?.user || req.user || {};
  if (user.role === 'admin' || user.role === 'manager') {
    return positiveInt(req.query?.client_id) || positiveInt(req.session?.active_client_id) || positiveInt(user.client_id);
  }
  return positiveInt(user.client_id);
}

function parseWindow(query = {}) {
  const date = /^\d{4}-\d{2}-\d{2}$/;
  if (date.test(String(query.start || '')) && date.test(String(query.end || ''))) {
    return { start: String(query.start), end: String(query.end) };
  }
  const days = positiveInt(query.days);
  return days ? { days } : {};
}

function createPennyAcquisitionWorkspaceRouter(deps = {}) {
  const router = express.Router();
  const read = [requireAuth, requireRole(...READ_ROLES)];
  const getPool = deps.getPool || (() => require('../db'));
  const loadWorkspace = deps.loadWorkspace
    || require('../packages/penny-paid-acquisition/acquisitionWorkspace').loadPennyAcquisitionWorkspace;

  router.get('/penny/acquisition', read, (req, res) => {
    res.set('Cache-Control', 'no-store').sendFile(path.join(PUBLIC_DIR, 'index.html'));
  });

  router.use('/penny/acquisition/assets', read, express.static(PUBLIC_DIR, { index: false, fallthrough: false }));

  router.get('/api/v1/penny/acquisition-workspace', read, async (req, res) => {
    const tenantId = resolvePennyTenant(req);
    if (!tenantId) {
      return res.status(400).json({ error: 'ACTIVE_TENANT_REQUIRED', message: 'Select an active workspace' });
    }
    try {
      const workspace = await loadWorkspace({
        pool: getPool(),
        tenantId,
        window: parseWindow(req.query),
      });
      return res.set('Cache-Control', 'no-store').json(workspace);
    } catch (err) {
      console.error('[penny-acquisition-workspace]', err.message);
      return res.status(503).json({
        error: err.code || 'PENNY_WORKSPACE_UNAVAILABLE',
        message: 'Penny acquisition evidence is unavailable right now.',
      });
    }
  });

  return router;
}

module.exports = createPennyAcquisitionWorkspaceRouter();
module.exports.createPennyAcquisitionWorkspaceRouter = createPennyAcquisitionWorkspaceRouter;
module.exports.resolvePennyTenant = resolvePennyTenant;
module.exports.parseWindow = parseWindow;
