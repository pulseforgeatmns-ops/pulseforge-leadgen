'use strict';
// Pure, fail-closed gates. Authoritative rows must come from a tenant-scoped source, not model output.
const crypto=require('crypto');
function text(v){return typeof v==='string'?v.trim():'';}
function statementHash(v){return crypto.createHash('sha256').update(text(v)).digest('hex');}
function evidenceRows(row={}){
  const meta=row.acquisition_metadata||row.metadata||{};
  return [row.evidence,row.signals,meta.evidence].flatMap(x=>Array.isArray(x)?x:[]).filter(x=>x&&typeof x==='object');
}
function checkScopedEvidence(row={},context={}){
  const tenantId=text(context.tenantId);if(!tenantId)return {ok:false,code:'tenant_scope_required'};
  const candidateId=text(context.candidateId||row.candidateId||row.id);
  for(const item of evidenceRows(row)){
    const tenantClaims=[item.tenantId,item.tenant_id,item.provenance?.tenantId].map(text).filter(Boolean);
    const sourceTenant=tenantClaims[0]||'';
    const publicSource=item.provenance?.public===true&&Boolean(text(item.sourceUrl||item.source_url));
    if(tenantClaims.some(t=>t!==tenantId))return {ok:false,code:'cross_tenant_evidence'};
    if(!sourceTenant&&!publicSource)return {ok:false,code:'evidence_scope_unverified'};
    const candidateClaims=[item.candidateId,item.candidate_id,item.provenance?.candidateId].map(text).filter(Boolean);
    if(candidateClaims.some(c=>c!==candidateId))return {ok:false,code:'candidate_evidence_mismatch'};
    const authority=(context.evidenceAuthority||[]).find(a=>a.verified===true&&
      text(a.id)===text(item.id)&&text(a.tenantId)===tenantId&&
      text(a.candidateId)===candidateId&&text(a.statementHash)===statementHash(item.statement||item.summary||item.label||item.text));
    if(!authority)return {ok:false,code:'evidence_provenance_unverified'};
    const eventId=text(item.eventId||item.event_id);
    const eventLike=Boolean(eventId)||/trigger|expansion|new_location|opening|contract_renewal/i.test(text(item.kind||item.type));
    if(eventLike){
      if(!eventId)return {ok:false,code:'trigger_identity_missing'};
      const latest=(context.authoritativeEvents||[])
        .filter(e=>text(e.eventId)===eventId&&text(e.tenantId)===tenantId&&text(e.candidateId)===candidateId&&e.verified===true)
        .sort((a,b)=>Date.parse(b.verifiedAt||'')-Date.parse(a.verifiedAt||''))[0];
      if(!latest||latest.verified!==true)return {ok:false,code:'trigger_authority_unverified'};
      if(latest.status!=='active')return {ok:false,code:'trigger_not_current'};
      const at=Date.parse(latest.verifiedAt||'');
      const now=Date.parse(context.now||new Date().toISOString());
      if(!Number.isFinite(at)||!Number.isFinite(now)||at>now||now-at>30*86400000)return {ok:false,code:'trigger_verification_stale'};
    }
  }
  return {ok:true,code:null};
}
function checkEvidenceBoundClaims(message={},context={}){
  const copy=[message.subject,message.body,message.cta].map(text).join('\n');
  const sentences=copy.match(/[^.!?\n]+[.!?]?/g)||[];
  const claimPattern=/\b(?:guarantee(?:d|s)?|promise(?:d)?|assur(?:e|ed)|risk[- ]free|worry[- ]free|zero[- ]risk|no[- ]risk|no[- ]disruption|never\s+miss|every\s+visit\s+(?:will|meets))\b|\b\d+(?:\.\d+)?\s*%\s*(?:less|lower|more|fewer|savings?|improvement)\b|\b(?:reduce|reduction|save|savings|increase|improve|improvement|cut|lower|boost)\b[^.!?\n]{0,80}\b\d+(?:\.\d+)?\s*%/i;
  // A caution such as "a signal, not a guarantee" does not make a guarantee.
  // Remove only the explicit negation phrase, then inspect the rest of the sentence.
  const affirmative=s=>s.replace(/\b(?:not|never|no|without)\s+(?:an?\s+)?guarantee(?:d|s)?\b|\b(?:cannot|can't|do not|don't)\s+guarantee\b/gi,'');
  const flagged=sentences.filter(s=>claimPattern.test(affirmative(s)));
  if(!flagged.length)return {ok:true,code:null};
  const tenantId=text(context.tenantId||context.tenantKnowledge?.tenantId);
  const claims=context.tenantKnowledge?.approvedClaims||[];
  const normalize=s=>text(s).replace(/\s+/g,' ').toLowerCase();
  const now=Date.parse(context.now||new Date().toISOString());
  const approved=flagged.every(sentence=>claims.some(c=>c&&typeof c==='object'&&c.status==='approved'&&
    text(c.tenantId)===tenantId&&normalize(c.statement)===normalize(sentence)&&
    Array.isArray(c.sourceRefs)&&c.sourceRefs.length>0&&
    (!c.expiresAt||(Number.isFinite(Date.parse(c.expiresAt))&&Date.parse(c.expiresAt)>now))&&
    c.sourceRefs.every(ref=>(context.approvedClaimEvidence||[]).some(e=>e.verified===true&&
      text(e.tenantId)===tenantId&&text(e.id)===text(ref)))));
  return approved?{ok:true,code:null}:{ok:false,code:'claim_evidence_binding_required'};
}
function checkTriggerClaim(message={},context={}){
  const copy=[message.subject,message.body].map(text).join('\n');
  // Concrete event references require source authority even when the timing is paraphrased.
  const eventClaim=/\b(?:expansion|expand(?:ing|ed|s)?|new (?:location|site|office|facility)|another (?:location|site|office)|open(?:ing|s|ed)? (?:a |your |another )?(?:location|site|office|facility)|second shift|add(?:ing|ed)? (?:a |your )?(?:second|night) shift|launch(?:ing|ed)?|renewal|renew(?:ing|ed)? (?:your |the )?contract|relocat(?:e|ing|ion)|mov(?:e|ing) into (?:a |the )?new)\b/i.test(copy);
  if(!eventClaim)return {ok:true,code:null};
  const t=context.authoritativeTrigger;
  const now=Date.parse(context.now||new Date().toISOString());
  const verifiedAt=Date.parse(t?.verifiedAt||'');
  if(!t||t.verified!==true||text(t.tenantId)!==text(context.tenantId)||
    !text(context.candidateId)||text(t.candidateId)!==text(context.candidateId)||
    t.status!=='active'||!Number.isFinite(verifiedAt)||verifiedAt>now||now-verifiedAt>30*86400000)
    return {ok:false,code:'trigger_authority_or_freshness_required'};
  return {ok:true,code:null};
}
module.exports={evidenceRows,statementHash,checkScopedEvidence,checkEvidenceBoundClaims,checkTriggerClaim};
