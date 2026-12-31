'use strict';

// Admin-only shell for the SPEC-SCOUT-P0-003 research mission and
// research-only grant. The existing POST /api/v1/tenant-outreach/anchor-program
// research-mission/* and research-only-grant/* endpoints remain the sole
// authority; this router serves the page, a non-secret identity summary, and the
// password step-up that those install endpoints require.
const express = require('express');
const path = require('node:path');
const { requireAuth, requireRole } = require('../middleware/auth');
const fresh = require('../utils/freshConfirmation');

const PAGE_PATH = '/admin/scout-research-approval';
const CONTEXT_PATH = '/api/v1/admin/scout-research-approval/context';
const CONFIRM_PATH = '/api/v1/auth/fresh-confirmation';
const ASSETS = { [`${PAGE_PATH}/assets/style.css`]: 'scout-research-approval.css',
  [`${PAGE_PATH}/assets/controller.js`]: 'scout-research-approval.js',
  [`${PAGE_PATH}/assets/tokens.css`]: 'shared/tokens.css' };
const CSP = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'";

function guard(res) {
  res.set({ 'Cache-Control': 'no-store', 'Vary': 'Cookie', 'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'same-origin', 'Content-Security-Policy': CSP });
}
function sameOrigin(req, env) {
  const origin = require('./identityTenantSelection').canonicalOrigin(env.APP_URL);
  return Boolean(origin) && req.get('origin') === origin && req.get('sec-fetch-site') !== 'cross-site' && req.is('application/json');
}

function createScoutResearchApprovalRouter({ pool, env = process.env } = {}) {
  const router = express.Router();
  const db = () => pool || require('../db');
  const adminOnly = [requireAuth, requireRole('admin')];
  if(env.ANCHOR_INVENTORY_WORKER_ENABLED==='true')
    require('../services/anchorInventoryWorker').schedule(db());

  router.get([PAGE_PATH, ...Object.keys(ASSETS)], ...adminOnly, (req, res) => {
    guard(res);
    const file = ASSETS[req.path] || 'scout-research-approval.html';
    return res.sendFile(path.join(__dirname, '..', 'public', file));
  });

  // What the page may show about the signed-in operator. No session ID, cookie,
  // hash, credential or account secret is ever returned.
  router.get(CONTEXT_PATH, ...adminOnly, (req, res) => {
    guard(res);
    const user = req.session?.user || {};
    const tenant = Number(req.session?.active_client_id);
    let approvalReady = true;
    try { require('../services/anchorCrmPreparationAction').actorFromRequest(req); } catch { approvalReady = false; }
    return res.json({ name: user.name || null, email: user.email || null, role: user.role || null, activeClientId: Number.isInteger(tenant) ? tenant : null,
      anchorSelected: tenant === 10, impersonating: Boolean(req.session?.impersonation), approvalReady,
      rememberedSession: Boolean(req.session?.remembered), freshConfirmationSeconds: fresh.VALID_MS / 1000 });
  });

  const queuePage = '/scout/queue-admission';
  const queueApi = '/api/v1/scout/queue-admission';
  const queueAssets = Object.fromEntries(Object.entries(ASSETS).map(([k,v])=>[k.replace(PAGE_PATH,queuePage),v]));
  async function managerOnly(req,res,next) {
    guard(res);
    const session=req.session, user=session?.user;
    try {
      if (session?.authenticated!==true || String(user?.id)!=='33' || user.role!=='manager' ||
          user.active===false || user.password_change_required || user.email_verified!==true ||
          String(user.client_id)!=='10' || String(session.active_client_id)!=='10' ||
          session.impersonation || req.impersonation?.active || !req.sessionID) throw Error();
      const actor={id:'33',role:'manager',sessionId:req.sessionID};
      await require('../services/scoutQueueAdmission').operator(db(),actor.id,actor.role);
      req.scoutQueueActor=actor;
    } catch { return res.status(403).json({error:'scout_queue_operator'}); }
    return next();
  }
  // The application also has a project-root static mount. Do not serve
  // review materials through it without the queue session gate.
  router.get(['/public/scout-queue-admission.html','/config/scoutQueueReview.json'],(_req,res)=>res.sendStatus(404));
  router.get([queuePage,...Object.keys(queueAssets)],requireAuth,managerOnly,(req,res)=>{
    return res.sendFile(path.join(__dirname,'..','public',queueAssets[req.path] || 'scout-queue-admission.html'));
  });
  // These routes grant no access to research, general user management or execution.
  async function queueAction(req,res) {
    guard(res);
    const approve=req.params.mode==='approve', scoped=!!req.scoutQueueActor;
    const subjects=scoped && req.params.mode==='subjects';
    const intake=scoped && ['intake-plan','intake'].includes(req.params.mode);
    const insert=intake && req.params.mode==='intake';
    const mission=scoped && ['autonomous-plan','autonomous-approve','autonomous-revoke-plan','autonomous-revoke'].includes(req.params.mode);
    const missionApply=mission && ['autonomous-approve','autonomous-revoke'].includes(req.params.mode);
    const keys=mission ? (missionApply ? 'input,planHash' : 'input') : subjects?'':approve||insert?'packet,planHash':intake?'packet':scoped?'key':'packet';
    if (!sameOrigin(req,env) || (!mission && !intake && !subjects && !approve && req.params.mode!=='preview') ||
        Object.keys(req.body||{}).sort().join(',')!==keys)
      return res.status(403).json({error:'scout_queue_request'});
    try {
      const actor=req.scoutQueueActor || require('../services/anchorCrmPreparationAction').actorFromRequest(req);
      if (approve || insert || missionApply) req.session=null;
      const {controls}=require('../services/scoutQueueRecoveryPolicy');
      if (process.env.RENDER_SERVICE_ID!=='srv-dbtgtp3bc2fs73f5ukr0' ||
          !Object.entries(controls).every(([k,v])=>process.env[k]===v) ||
          !(await db().query("SELECT current_database()='pulseforge_production' AND current_user='pulseforge_runtime' AND session_user=current_user ok")).rows[0].ok)
        return res.status(403).json({error:'scout_queue_scope'});
      if (mission) {
        if (missionApply && !/^[a-f0-9]{64}$/.test(req.body.planHash || ''))
          return res.status(403).json({error:'scout_queue_request'});
        return res.json(await require('../services/scoutAutonomousAuthority').processApproval(
          db(),req.body.input,missionApply?req.body.planHash:null,actor,req.params.mode.startsWith('autonomous-revoke')));
      }
      if (intake) return res.json(await require('../services/maxOutboundControlLoop')
        .intakeOrdinaryCandidate(db(),req.body.packet,insert?{planHash:req.body.planHash}:null,actor));
      if (subjects) return res.json(await require('../services/scoutQueueReview').subjects(db()));
      if (scoped && !approve) return res.json(await require('../services/scoutQueueReview').preview(db(),req.body.key,actor));
      const {processAdmission}=require('../services/scoutQueueAdmission');
      return res.json(await processAdmission(db(),req.body.packet,approve?{planHash:req.body.planHash}:null,actor));
    } catch (e) {
      const error=/^scout_queue_[a-z_]+$/.test(e.code)?e.code:'admission_failed';
      return res.status(409).json({error});
    }
  }
  const packetBody=express.json({limit:'5mb',strict:true});
  router.post('/api/v1/admin/scout-research-approval/queue-admission/:mode',...adminOnly,packetBody,queueAction);

  // Password step-up. Required by the research install endpoints for every
  // session, remembered or not. Never echoes the password or any token.
  async function confirm(req,res) {
    guard(res);
    if (!sameOrigin(req, env)) return res.status(403).json({ error: 'fresh_confirmation_forbidden' });
    const user = req.session?.user;
    const purpose = req.body?.purpose, password = req.body?.password;
    const queuePurpose=fresh.isScoutPlanBound(purpose);
    if ((req.scoutQueueActor && !queuePurpose) || (!req.scoutQueueActor && queuePurpose && purpose!=='scout_queue_admission'))
      return res.status(403).json({error:'fresh_confirmation_forbidden'});
    if (!user?.id || !fresh.PURPOSES.includes(purpose) || typeof password !== 'string' || !password || password.length > 1024)
      return res.status(400).json({ error: 'fresh_confirmation_invalid' });
    if (queuePurpose &&
        (typeof req.body.planHash !== 'string' || !/^[a-f0-9]{64}$/.test(req.body.planHash)))
      return res.status(400).json({ error: 'fresh_confirmation_invalid' });
    const locked = fresh.lockedUntil(user.id);
    if (locked) return res.status(429).json({ error: 'fresh_confirmation_locked', retryAfterSeconds: Math.ceil((locked - Date.now()) / 1000) });
    let row;
    try {
      row = (await db().query('SELECT id, role, active, password_hash FROM users WHERE id = $1', [user.id])).rows[0];
    } catch { return res.status(503).json({ error: 'fresh_confirmation_unavailable' }); }
    const { bcrypt } = require('../middleware/auth');
    const ok = row && row.active === true && row.role === (req.scoutQueueActor ? 'manager' : 'admin') && await bcrypt.compare(password, row.password_hash || '');
    if (!ok) { fresh.recordFailure(user.id); return res.status(401).json({ error: 'fresh_confirmation_rejected' }); }
    fresh.clearFailures(user.id);
    req.session.freshConfirmation = fresh.marker(user.id, purpose);
    if (queuePurpose) req.session.freshConfirmation.planHash = req.body.planHash;
    try { await new Promise((resolve, reject) => req.session.save(error => error ? reject(error) : resolve())); }
    catch { return res.status(503).json({ error: 'fresh_confirmation_unavailable' }); }
    return res.json({ confirmed: true, purpose, validForSeconds: fresh.VALID_MS / 1000, singleUse: true });
  }
  const passwordBody=express.json({limit:'4kb',strict:true});
  router.post(CONFIRM_PATH,passwordBody,...adminOnly,confirm);
  router.post(queueApi+'/confirm',requireAuth,managerOnly,passwordBody,confirm);
  router.post(queueApi+'/search-results',requireAuth,managerOnly,express.json({limit:'2kb',strict:true}),async(req,res)=>{
    if(!sameOrigin(req,env))return res.status(403).json({error:'search_origin'});
    try {
      const evidence=require('../services/anchorSearchEvidence');
      if(Object.keys(req.body).length===0)return res.json(await evidence.list(db()));
      if(req.body.planHash)req.session=null;
      return res.json(await evidence.attach(db(),req.scoutQueueActor,req.body));
    }catch {return res.status(409).json({error:'search_review_held'});}
  });
  router.post(queueApi+'/verified-admission',requireAuth,managerOnly,express.json({limit:'2kb',strict:true}),async(req,res)=>{
    if(!sameOrigin(req,env))return res.status(403).json({error:'admission_origin'});
    try {
      const actor=req.scoutQueueActor;
      if(req.body?.planHash)req.session=null;
      res.json(await require('../services/anchorSearchEvidence').admit(db(),actor,req.body));
    } catch {res.status(409).json({error:'admission_unavailable'});}
  });
  router.post(queueApi+'/continuous-status',requireAuth,managerOnly,express.json({limit:'2kb',strict:true}),async(req,res)=>{
    if(!sameOrigin(req,env))return res.status(403).json({error:'continuous_origin'});
    try {return res.json(await require('../services/anchorContinuousProjection').status(db()));}
    catch(e){return res.status(409).json({error:/^[a-z_]{3,80}$/.test(e.code)?e.code:'continuous_status_held'});}
  });
  router.post(queueApi+'/continuous-grant',requireAuth,managerOnly,express.json({limit:'2kb',strict:true}),async(req,res)=>{
    if(!sameOrigin(req,env))return res.status(403).json({error:'continuous_origin'});
    try{
      const actor=req.scoutQueueActor;
      if(req.body?.planHash)req.session=null;
      return res.json(await require('../services/anchorContinuousGrant').approve(db(),actor,req.body));
    }catch(e){return res.status(409).json({error:/^[a-z_]{3,80}$/.test(e.code)?e.code:'continuous_approval_held'});}
  });
  router.post(queueApi+'/transfer',requireAuth,managerOnly,express.json({limit:'2kb',strict:true}),async(req,res)=>{
    if(!sameOrigin(req,env))return res.status(403).json({error:'transfer_origin'});
    try {
      const actor=req.scoutQueueActor;
      if(req.body?.planHash)req.session=null;
      res.json(await require('../services/anchorPairResume').approve(db(),actor,req.body));
    } catch {res.status(409).json({error:'transfer_unavailable'});}
  });
  router.post(queueApi+'/ready-pair',requireAuth,managerOnly,express.json({limit:'2kb',strict:true}),async(req,res)=>{
    if(!sameOrigin(req,env))return res.status(403).json({error:'pair_origin'});
    try {
      const actor=req.scoutQueueActor;
      if(req.body?.planHash)req.session=null;
      res.json(await require('../services/anchorReadyPair').approve(db(),actor,req.body));
    } catch(e){res.status(409).json({error:/^[a-z_]{3,80}$/.test(e.code)?e.code:'pair_held'});}
  });
  router.post(queueApi+'/inventory',requireAuth,managerOnly,express.json({limit:'2kb',strict:true}),async(req,res)=>{
    if(!sameOrigin(req,env))return res.status(403).json({error:'inventory_origin'});
    try {
      const actor=req.scoutQueueActor;
      if(req.body?.planHash)req.session=null;
      return res.json(await require('../services/anchorInventoryWorker').approval(db(),actor,req.body));
    } catch {return res.status(409).json({error:'inventory_approval_blocked'});}
  });
  router.post(queueApi+'/ramp',requireAuth,managerOnly,express.json({limit:'2kb',strict:true}),async(req,res)=>{
    if(!sameOrigin(req,env))return res.status(403).json({error:'ramp_origin'});
    try {
      const actor=req.scoutQueueActor;
      if(req.body?.planHash)req.session=null;
      return res.json(await require('../services/anchorRampGrant').approval(db(),actor,req.body));
    } catch {return res.status(409).json({error:'ramp_approval_blocked'});}
  });
  router.post(queueApi+'/:mode',requireAuth,managerOnly,packetBody,queueAction);

  return router;
}

module.exports = { createScoutResearchApprovalRouter, PAGE_PATH, CONTEXT_PATH, CONFIRM_PATH };
