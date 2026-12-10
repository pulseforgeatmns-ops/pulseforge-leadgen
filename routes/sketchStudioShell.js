'use strict';

const express = require('express');
const { requireAuth, requireRole } = require('../middleware/auth');
const { getRequestClientId, normalizeClientId } = require('../utils/clientContext');
const { readStudioShell } = require('../packages/max/sketch/StudioShell');
const router = express.Router();

router.get('/api/v1/sketch/studio/shell', requireAuth,
  requireRole('admin','manager','viewer','client'), async (req, res) => {
    const canSwitch = ['admin','manager'].includes(req.user?.role);
    if (req.query.client_id != null && (!canSwitch || !/^\d+$/.test(String(req.query.client_id))))
      return res.status(403).json({ error:'sketch_studio_forbidden' });
    const tenantId = canSwitch && req.query.client_id
      ? normalizeClientId(req.query.client_id)
      : getRequestClientId({ ...req, query:{} });
    if (!tenantId || !req.user?.id) return res.status(403).json({ error:'sketch_studio_forbidden' });
    try {
      const shell = await readStudioShell({ db:require('../db'),
        auth:{ authenticated:true, tenantId:String(tenantId), actorId:String(req.user.id) },
        intent:{ schemaVersion:'sketch.studio.open.v1', tenantId:String(tenantId),
          objectiveId:req.query.objectiveId, siteId:req.query.siteId, entry:req.query.entry,
          revisionId:req.query.revisionId || null, artifactId:req.query.artifactId || null } });
      res.set('Cache-Control','no-store');
      return res.json(shell);
    } catch (error) {
      const code = error.code || 'sketch_studio_unavailable';
      const status = code === 'sketch_studio_not_found' ? 404
        : code === 'sketch_studio_forbidden' ? 403
          : code === 'sketch_studio_intent_invalid' ? 400 : 503;
      return res.status(status).json({ error:code });
    }
  });

module.exports = router;
