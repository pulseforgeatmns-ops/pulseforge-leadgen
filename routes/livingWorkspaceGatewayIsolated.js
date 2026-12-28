'use strict';

// Test-only composition. No application entry point imports or mounts it.
function createLivingWorkspaceGatewayIsolatedRouter({ Router,
  requireAuth, integration } = {}) {
  if (typeof Router !== 'function' || typeof requireAuth !== 'function'
    || !integration?.perform || !integration?.issueReviewChallenge
    || !integration?.confirmReview)
    throw new Error('isolated_gateway_route_dependencies_required');
  const router = Router();
  const respond = fn => async (req,res) => {
    res.set('Cache-Control','no-store');
    try {
      const result = await fn(req);
      res.status(result.ok === false ? 403 : 200).json(result);
    } catch (error) {
      // No raw claim, credential, recipient, stack or untrusted error text.
      res.status(error.code === 'stale_session_response' ? 409 : 403)
        .json({ok:false,code:'authorization_refused'});
    }
  };
  router.post('/operation',requireAuth,respond(req=>{
    const body = req.body;
    if (!body || !['operation|scope','args|operation|scope']
      .includes(Object.keys(body).sort().join('|')))
      throw new Error('invalid_request');
    return integration.perform({req,operation:body.operation,
      scope:body.scope,args:body.args || {}});
  }));
  router.post('/review-challenge',requireAuth,respond(req=>{
    if (!req.body || Object.keys(req.body).join('|') !== 'artifactId')
      throw new Error('invalid_request');
    return integration.issueReviewChallenge({req,artifactId:req.body.artifactId});
  }));
  router.post('/review-confirm',requireAuth,respond(req=>{
    if (!req.body || Object.keys(req.body).sort().join('|') !== 'action|challengeId|csrfToken')
      throw new Error('invalid_request');
    return integration.confirmReview({req,...req.body});
  }));
  return router;
}
module.exports = Object.freeze({createLivingWorkspaceGatewayIsolatedRouter});
