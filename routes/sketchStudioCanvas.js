'use strict';
const express=require('express');
const {requireAuth,requireRole}=require('../middleware/auth');
const {getRequestClientId,normalizeClientId}=require('../utils/clientContext');
const {readStudioCanvas,readCanvasScreenshot,saveStudioCanvasState,readStudioEventCursor,submitStudioTurn}=require('../packages/max/sketch/StudioCanvas');
const {validateCanvasSelectionV1}=require('../packages/max/sketch/StudioCanvasContracts');
const router=express.Router();
const read=[requireAuth,requireRole('admin','manager','viewer','client')];
function scope(req){
  const canSwitch=['admin','manager'].includes(req.user?.role);
  if(req.query.client_id!=null&&(!canSwitch||!/^\d+$/.test(String(req.query.client_id))))return null;
  const tenantId=canSwitch&&req.query.client_id?normalizeClientId(req.query.client_id):getRequestClientId({...req,query:{}});
  return tenantId&&req.user?.id?{authenticated:true,tenantId:String(tenantId),actorId:String(req.user.id)}:null;
}
function selection(req,auth){return {schemaVersion:'sketch.canvas.selection.v1',tenantId:auth.tenantId,
  objectiveId:req.query.objectiveId,siteId:req.query.siteId,revisionId:req.query.revisionId||null,
  comparedRevisionId:req.query.comparedRevisionId||null,viewport:req.query.viewport||'desktop',
  pagePath:req.query.pagePath||'/',scaleMode:req.query.scaleMode||'fit'};}
function failure(res,error){const code=error.code||'sketch_canvas_unavailable';const status=code==='sketch_studio_forbidden'?403
  :code==='sketch_studio_not_found'||code==='sketch_canvas_not_found'?404
  :code==='sketch_studio_contract_invalid'?400:code==='sketch_studio_stale_baseline'||code==='sketch_studio_stale_snapshot'||code==='sketch_canvas_integrity'?409:503;
  return res.status(status).json({error:code});}
router.get('/api/v1/sketch/studio/canvas',read,async(req,res)=>{
  const auth=scope(req);if(!auth)return res.status(403).json({error:'sketch_studio_forbidden'});
  try{const view=await readStudioCanvas({store:req.app.locals.sketchArtifactStore,
    publicationJournal:req.app.locals.sketchPublicationJournal,auth,rawSelection:selection(req,auth)});
    res.set('Cache-Control','no-store');
    res.set('X-Sketch-Max-Turn-Available',String(Boolean(req.app.locals.sketchStudioTurnLedger&&req.app.locals.sketchStudioMaxTurn)));
    return res.json(view);}catch(error){return failure(res,error);}
});
router.get('/api/v1/sketch/studio/screenshot',read,async(req,res)=>{
  const auth=scope(req);if(!auth)return res.sendStatus(403);
  try{const bytes=await readCanvasScreenshot({store:req.app.locals.sketchArtifactStore,auth,
    rawSelection:selection(req,auth),artifactId:req.query.artifactId,expectedHash:req.query.sha256});
    res.set({'Cache-Control':'private, no-store','Content-Type':'image/png','X-Content-Type-Options':'nosniff',
      'Content-Security-Policy':"default-src 'none'; sandbox",'Referrer-Policy':'no-referrer'});return res.send(bytes);
  }catch(error){return failure(res,error);}
});
router.get('/api/v1/sketch/studio/interactive',read,(req,res)=>{
  const auth=scope(req);if(!auth)return res.status(403).json({error:'sketch_studio_forbidden'});
  try{validateCanvasSelectionV1(selection(req,auth));}catch(error){return failure(res,error);}
  res.set('Cache-Control','no-store');return res.status(503).json({error:'sketch_interactive_isolation_unapproved'});
});
router.get('/api/v1/sketch/studio/events',read,async(req,res)=>{
  const auth=scope(req);if(!auth)return res.status(403).json({error:'sketch_studio_forbidden'});
  try{const result=await readStudioEventCursor({db:require('../db'),auth,tenantId:auth.tenantId,
    objectiveId:req.query.objectiveId,siteId:req.query.siteId,cursor:Number(req.query.cursor||0)});
    res.set('Cache-Control','no-store');return res.json(result);}catch(error){return failure(res,error);}
});
router.post('/api/v1/sketch/studio/snapshot',read,express.json({limit:'8kb'}),async(req,res)=>{
  const auth=scope(req);if(!auth)return res.status(403).json({error:'sketch_studio_forbidden'});
  try{if(!req.get('origin')||new URL(req.get('origin')).host!==req.get('host'))return res.status(403).json({error:'same_origin_required'});}
  catch{return res.status(403).json({error:'same_origin_required'});}
  try{const snapshot=await saveStudioCanvasState({store:req.app.locals.sketchArtifactStore,auth,
    rawSelection:{...req.body.selection,tenantId:auth.tenantId},version:req.body.version,inspectorOpen:req.body.inspectorOpen});
    res.set('Cache-Control','no-store');return res.json(snapshot);}catch(error){return failure(res,error);}
});
router.post('/api/v1/sketch/studio/turn',read,express.json({limit:'32kb'}),async(req,res)=>{
  const auth=scope(req);if(!auth)return res.status(403).json({error:'sketch_studio_forbidden'});
  try{if(!req.get('origin')||new URL(req.get('origin')).host!==req.get('host'))return res.status(403).json({error:'same_origin_required'});}
  catch{return res.status(403).json({error:'same_origin_required'});}
  try{const rawTurn={...req.body,tenantId:auth.tenantId};
    const feedback=await submitStudioTurn({store:req.app.locals.sketchArtifactStore,auth,rawTurn,
      ledger:req.app.locals.sketchStudioTurnLedger,maxTurn:req.app.locals.sketchStudioMaxTurn});
    res.set('Cache-Control','no-store');return res.json(feedback);}catch(error){return failure(res,error);}
});
module.exports=router;
