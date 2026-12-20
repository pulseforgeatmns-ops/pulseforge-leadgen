'use strict';

// Optional observer for existing session events. No production bootstrap
// installs it. The source of identity remains express-session and its tenant
// coordinator; this observer only consumes outstanding review challenges.
const {sessionHash} = require('./livingWorkspaceExpressSessionAuthority');

const positive=value=>/^[1-9]\d*$/.test(String(value??''))
  && Number.isSafeInteger(Number(value));
const reasons=new Set(['invalidated_session','invalidated_tenant',
  'invalidated_authority']);
function createChallengeLifecycle({store}={}){
  if(!store?.invalidateSession || !store?.invalidateActor)
    throw new Error('challenge_lifecycle_store_required');
  async function invalidateRequest(req,reason){
    if(!reasons.has(reason))throw new Error('challenge_lifecycle_reason_invalid');
    const sid=req?.sessionID;
    const sess=req?.session;
    if(typeof sid!=='string'||!sid||!positive(sess?.user?.id)
      ||!positive(sess?.active_client_id))return 0;
    return store.invalidateSession({sessionHash:sessionHash(sid),
      actorId:String(sess.user.id),tenantId:String(sess.active_client_id),reason});
  }
  async function invalidateActor(actorId){
    if(!positive(actorId))throw new Error('challenge_lifecycle_actor_invalid');
    return store.invalidateActor({actorId:String(actorId),
      reason:'invalidated_authority'});
  }
  return Object.freeze({invalidateRequest,invalidateActor});
}
module.exports=Object.freeze({createChallengeLifecycle});
