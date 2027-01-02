'use strict';

// Never retain transport messages, response bodies, credentials or SQL details.
const stages=new Set(['source_url','source_dns','source_http','source_replay']);
function details(stage,error,status=null) {
  const code=/^[A-Z][A-Z0-9_]{1,63}$/.test(error?.code || '') ? error.code : null;
  const reason=['request_timeout','proxy_connect_timeout','tls_timeout','tls_certificate_unverified','response_too_large']
    .includes(error?.message) ? error.message : null;
  const proxy=/^proxy_connect_([1-5][0-9]{2})$/.exec(error?.message || '');
  return {stage:stages.has(stage)?stage:'source_replay',networkCode:code,
    httpStatus:Number.isInteger(status)&&status>=100&&status<=599?status:null,
    ...(reason ? {transportReason:reason} : {}),...(proxy ? {transportReason:'proxy_connect_http',proxyHttpStatus:Number(proxy[1])} : {})};
}
async function read(web,url,{timeoutMs,responseBytes},stage='source_http',permanentTarget=null) {
  let ip;
  try {ip=await web.resolvePublicHost(url.hostname)}
  catch(error) {error.sourceFailure=details('source_dns',error);throw error}
  let response;
  try {response=await web.httpsTransport(url,ip,{timeoutMs,responseBytes})}
  catch(error) {error.sourceFailure=details(stage,error);throw error}
  const valid=typeof response.body==='string' && Buffer.byteLength(response.body)<=responseBytes &&
    !response.body.includes('\uFFFD');
  // Never follow a redirect in the transport. Discovery may inspect a
  // permanent move, then fence a separate read. All other callers require 200.
  if(valid && permanentTarget && !response.ambiguousLocation && [301,308].includes(response.status)) {
    const target=permanentTarget(response.headers?.location);
    if(target) return {status:response.status,target};
  }
  if(response.status!==200 || !valid) {
    const error=require('./scoutBoundedAcquisitionBudget').error('scout_queue_source_unavailable');
    error.sourceFailure=details(stage,null,response.status);
    throw error;
  }
  return response;
}
module.exports={details,read};
