'use strict';

const google = require('../services/aoPersonalGoogle');
const {getAuthenticatedActor} = require('../utils/requestIdentity');

function authorized(req,scope) {
  const actor=getAuthenticatedActor(req);
  return actor?.role==='ao' && actor.active!==false && Number(actor.id)===scope?.aoUserId &&
    Number(actor.client_id)===scope?.clientId && Boolean(req.sessionID) && Boolean(google.config(scope));
}

function mount(router,{requireAoWrite,refreshAoSession,scope,pool}) {
  function write(handler, emptyBody=false) {
    return async (req,res)=>{
      const actor=scope(req);
      if (!authorized(req,actor) || !req.is('application/json') ||
          req.headers['x-ao-workspace']!=='10/24/0' || req.headers.origin!==google.config(actor).origin) {
        return res.sendStatus(403);
      }
      if (emptyBody && (!req.body || typeof req.body!=='object' || Array.isArray(req.body) ||
          Object.keys(req.body).length)) return res.sendStatus(400);
      try { return res.json(await handler(req,actor)); }
      catch { return res.status(503).json({error:'Mailbox unavailable'}); }
    };
  }
  router.post('/api/workspace/mailbox/connect',requireAoWrite,refreshAoSession,write(async (req,actor)=>({
    url:await google.start(pool,actor,req.sessionID),
  })));
  router.post('/api/workspace/mailbox/verify',requireAoWrite,refreshAoSession,write(
    (_req,actor)=>google.verify(pool,actor),true));
  // No generic error logger here. Its originalUrl may contain the single-use code.
  router.get('/api/workspace/mailbox/callback',requireAoWrite,refreshAoSession,async(req,res)=>{
    res.set('Referrer-Policy','no-referrer');
    res.set('Cache-Control','private, no-store');
    const actor=scope(req);
    try {
      if (!authorized(req,actor)) return res.sendStatus(403);
      await google.complete(pool,actor,req.sessionID,req.query);
      return res.redirect(303,'/ao/workspace?mailbox=connected');
    } catch { return res.redirect(303,'/ao/workspace?mailbox=failed'); }
  });
  router.post('/api/workspace/accounts/:prospectId/replies',requireAoWrite,refreshAoSession,write(async(req,actor)=>{
    if (!req.aoWorkspace) throw new Error('Account unavailable');
    const replies=await require('../services/aoPersonalMailbox').replies(pool,{...actor,prospectId:req.params.prospectId});
    return {replies};
  }));
}

module.exports={mount,authorized};
