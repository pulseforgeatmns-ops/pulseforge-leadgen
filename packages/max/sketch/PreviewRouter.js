'use strict';

const express = require('express');

/** Unmounted until private storage and auth wiring are separately approved. */
function createSketchPreviewRouter({ store, authorize }) {
  if (!store || typeof store.getArtifact !== 'function' || typeof authorize !== 'function') throw new Error('Sketch preview requires store and authorization');
  const router = express.Router();
  router.get('/preview/:artifactId', async (req, res) => {
    try {
      const auth = await authorize(req);
      if (!auth || !auth.authenticated || !auth.tenantId) return res.sendStatus(403);
      const { manifest, bytes } = await store.getArtifact(auth, { tenantId:String(auth.tenantId), artifactId:req.params.artifactId });
      if (manifest.kind !== 'rendered_preview' || manifest.blob.mimeType !== 'text/html') return res.sendStatus(404);
      res.set({
        'Content-Type':'text/html; charset=utf-8', 'Cache-Control':'private, no-store',
        'X-Content-Type-Options':'nosniff', 'Referrer-Policy':'no-referrer',
        'Content-Security-Policy':"sandbox allow-scripts; default-src 'none'; style-src 'unsafe-inline'; img-src data: blob:; script-src 'unsafe-inline'; connect-src 'none'; form-action 'none'; base-uri 'none'; frame-ancestors 'self'",
      });
      return res.send(bytes);
    } catch (e) {
      if (['sketch_unauthorized','sketch_artifact_missing','sketch_invalid_id'].includes(e.code)) return res.sendStatus(404);
      if (e.code === 'sketch_content_mismatch' || e.code === 'sketch_artifact_invalid') return res.sendStatus(409);
      return res.sendStatus(503);
    }
  });
  return router;
}
module.exports = { createSketchPreviewRouter };
