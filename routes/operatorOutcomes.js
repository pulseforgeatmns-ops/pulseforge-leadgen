'use strict';

/**
 * SPEC-OUTCOME-001 HTTP surface for governed operator outcome ingestion.
 * Preview never mutates. Confirm requires tenant-scoped operator authority.
 */

const express = require('express');
const { requireAuth, requireRole } = require('../middleware/auth');
const ingestion = require('../services/operatorOutcomeIngestion');
const { ERROR } = require('../packages/outcome-ingestion');

const router = express.Router();

function sendIngestionError(res, error) {
  if (error && error.code === ERROR.CATALOG_LOAD_FAILED) {
    return res.status(error.status || 503).json({
      error: ERROR.CATALOG_LOAD_FAILED,
      source: error.source || null,
      message: error.message || 'Entity catalog load failed',
    });
  }
  return null;
}

function activeTenantId(req) {
  const bodyTenant = Number(req.body?.tenantId || req.body?.clientId);
  if (Number.isInteger(bodyTenant) && bodyTenant > 0) return bodyTenant;
  const sessionTenant = Number(req.session?.active_client_id || req.session?.user?.client_id);
  return Number.isInteger(sessionTenant) && sessionTenant > 0 ? sessionTenant : null;
}

function actorFromReq(req) {
  const user = req.session?.user || {};
  return {
    userId: user.id || user.email,
    role: user.role,
    clientId: user.client_id != null ? Number(user.client_id) : null,
    activeClientId: activeTenantId(req),
    actorType: 'user',
    impersonating: Boolean(req.session?.ao_impersonation),
  };
}

router.post(
  '/api/v1/outcomes/preview',
  requireAuth,
  requireRole('admin', 'manager'),
  async (req, res, next) => {
    try {
      const tenantId = activeTenantId(req);
      if (!tenantId) {
        return res.status(400).json({ error: 'ACTIVE_TENANT_REQUIRED', message: 'Select an active tenant' });
      }
      const rawIntent = {
        ...(req.body || {}),
        tenantId,
        actorUserId: req.body?.actorUserId || actorFromReq(req).userId,
      };
      const session = await ingestion.previewOutcome(rawIntent, actorFromReq(req));
      return res.status(200).json({
        ...session,
        mutated: false,
      });
    } catch (error) {
      const sent = sendIngestionError(res, error);
      if (sent) return sent;
      return next(error);
    }
  }
);

router.post(
  '/api/v1/outcomes/confirm',
  requireAuth,
  requireRole('admin', 'manager'),
  async (req, res, next) => {
    try {
      const tenantId = activeTenantId(req);
      if (!tenantId) {
        return res.status(400).json({ error: 'ACTIVE_TENANT_REQUIRED', message: 'Select an active tenant' });
      }

      const confirmation = {
        confirmed: req.body?.confirmed === true,
        confirmationToken: req.body?.confirmationToken || null,
      };

      let previewSession = req.body?.previewSession || null;
      if (!previewSession && req.body?.previewId) {
        const loaded = await ingestion.loadPreviewSession(tenantId, req.body.previewId);
        if (!loaded) {
          return res.status(404).json({ error: 'PREVIEW_NOT_FOUND' });
        }
        if (loaded.alreadyConfirmed) {
          return res.status(200).json({
            status: 'confirmed',
            idempotentReplay: true,
            mutated: false,
            receipt: loaded.receipt,
          });
        }
        if (!loaded.plan) {
          return res.status(409).json({
            error: 'PREVIEW_PLAN_UNAVAILABLE',
            message: 'Stored preview is missing its plan; request a fresh preview',
          });
        }
        previewSession = {
          intent: loaded.intent,
          resolution: loaded.resolution,
          preview: loaded.preview,
          plan: loaded.plan,
          authority: { role: actorFromReq(req).role },
        };
      }

      if (!previewSession) {
        return res.status(400).json({ error: 'PREVIEW_SESSION_REQUIRED' });
      }

      const result = await ingestion.confirmOutcome(
        previewSession,
        confirmation,
        actorFromReq(req)
      );
      return res.status(result.idempotentReplay ? 200 : 201).json(result);
    } catch (error) {
      return next(error);
    }
  }
);

module.exports = router;
