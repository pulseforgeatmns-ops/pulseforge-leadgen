'use strict';
// Isolated benchmark transport. No production imports, persistence, tools, or side effects on load.
const MODELS=Object.freeze({
  'gemini-3.1-flash-lite':{provider:'google',input:0.25,output:1.50},
  'gemini-3.8-flash':{provider:'google',input:0.75,output:3.75},
  'gemini-3.1-pro-preview':{provider:'google',input:2.00,output:12.00},
  'gpt-6.1-terra':{provider:'openai',input:1.00,output:5.00},
  'gpt-6.2-sol':{provider:'openai',input:2.00,output:10.00},
});
const fs=require('fs');
const crypto=require('crypto');
const PRICE_SOURCE=Object.freeze({
  checkedAt:'2026-12-09',
  google:'https://aistudio.google.com/docs/pricing',
  openai:'https://developers.openai.com/api/docs/pricing',
  note:'Standard text rates; Gemini 3.8 promotional rate ends 2026-12-31. Reverify before a paid run.',
});
function fail(code){throw Object.assign(new Error(code),{code});}
function diagnostic(error,{provider,model,fixtureId,stage='transport',response,ticket}={}){
  const timedOut=error?.name==='TimeoutError'||error?.code===23;
  const httpStatus=Number.isSafeInteger(response?.status)?response.status:null;
  const providerCode=typeof error?.providerCode==='string'?error.providerCode:null;
  const requestId=['x-request-id','x-goog-request-id','x-google-request-id']
    .map(name=>response?.headers?.get?.(name)).find(x=>typeof x==='string'&&/^[\w.-]{1,160}$/.test(x))||null;
  return {type:'benchmark_failure',at:new Date().toISOString(),provider,requestedModel:model,
    fixtureId:fixtureId||null,reservationId:ticket?.id||null,stage,
    failureKind:stage==='provider_http'?'provider_http':timedOut?'timeout':
      stage==='usage_accounting'?'usage_accounting':stage==='model_identity'?'returned_model_mismatch':
      stage==='capture'?'capture':stage==='provider_response'?'provider_response':'transport',
    httpStatus,providerErrorCode:providerCode,providerRequestId:requestId,
    retryable:false,outcome:stage==='pre_request'?'not_submitted':
      stage==='capture'?'response_received_capture_failed':
      stage==='model_identity'?'response_received_model_mismatch':'unknown'};
}
function attachDiagnostic(error,context){
  if(!error.diagnostic)error.diagnostic=diagnostic(error,context);
  return error;
}
function returnedModelMatches(requested,returned){
  if(typeof returned!=='string'||!MODELS[requested])return false;
  if(MODELS[requested].provider==='openai')return returned===requested;
  return returned===requested||returned.startsWith(requested+'-');
}
class Budget{
  constructor({maxRequests=270,maxInputTokens=1620000,maxOutputTokens=1105920,maxUsd=11,developmentMaxUsd=22,priorDevelopmentUsd=0,ledgerPath=null}={}){
    if(!Number.isFinite(priorDevelopmentUsd)||priorDevelopmentUsd<0||priorDevelopmentUsd>developmentMaxUsd)fail('invalid_prior_development_spend');
    this.limits={maxRequests,maxInputTokens,maxOutputTokens,maxUsd,developmentMaxUsd,priorDevelopmentUsd};
    this.ledgerPath=ledgerPath;
    this.lockPath=ledgerPath?ledgerPath+'.lock':null;
    if(this.lockPath){
      try{this.lockFd=fs.openSync(this.lockPath,'wx',0o600);}catch{fail('ledger_locked');}
    }
    this.ledger={requests:0,inputTokens:0,outputTokens:0,usd:0};
    this.pending=[];
    if(ledgerPath&&fs.existsSync(ledgerPath)){
      const prior=JSON.parse(fs.readFileSync(ledgerPath,'utf8'));
      if(prior.version!==1||!prior.ledger||!Array.isArray(prior.pending))fail('ledger_invalid');
      this.ledger=prior.ledger;this.pending=prior.pending;
      if(this.pending.length){this.close();fail('unsettled_request_requires_reconciliation');}
    }
  }
  persist(){
    if(!this.ledgerPath)return;
    const temp=this.ledgerPath+'.'+process.pid+'.tmp';
    fs.writeFileSync(temp,JSON.stringify({version:1,ledger:this.ledger,pending:this.pending}),{mode:0o600,flag:'wx'});
    fs.renameSync(temp,this.ledgerPath);
  }
  close(){
    if(this.lockFd!==undefined){fs.closeSync(this.lockFd);this.lockFd=undefined;fs.unlinkSync(this.lockPath);}
  }
  reserve(model,inputText,outputCap){
    const price=MODELS[model];if(!price)fail('unpriced_model');
    if(!Number.isSafeInteger(outputCap)||outputCap<1||outputCap>4096)fail('invalid_output_cap');
    // Reserve explicit framing overhead as well as a conservative text bound.
    const inputUpper=2*Buffer.byteLength(inputText,'utf8')+1024;
    if(inputUpper>6000)fail('input_byte_cap');
    const worst=(inputUpper*price.input+outputCap*price.output)/1e6;
    const l=this.ledger,c=this.limits;
    if(l.requests+1>c.maxRequests||l.inputTokens+inputUpper>c.maxInputTokens||l.outputTokens+outputCap>c.maxOutputTokens||l.usd+worst>c.maxUsd||c.priorDevelopmentUsd+l.usd+worst>c.developmentMaxUsd)fail('budget_exhausted');
    const ticket={id:crypto.randomUUID(),model,inputUpper,outputCap,reservedUsd:worst,settled:false};
    l.requests++;l.inputTokens+=inputUpper;l.outputTokens+=outputCap;l.usd+=worst;
    this.pending.push(ticket.id);this.persist();
    return ticket;
  }
  settle(ticket,usage){
    if(ticket.settled)fail('double_settlement');
    const input=usage?.inputTokens,output=usage?.outputTokens;
    if(!Number.isSafeInteger(input)||input<0||!Number.isSafeInteger(output)||output<0)fail('usage_missing');
    if(input>ticket.inputUpper||output>ticket.outputCap)fail('usage_exceeds_reservation');
    const p=MODELS[ticket.model];
    const actual=(input*p.input+output*p.output)/1e6;
    this.ledger.inputTokens-=ticket.inputUpper-input;
    this.ledger.outputTokens-=ticket.outputCap-output;
    this.ledger.usd-=ticket.reservedUsd-actual;
    ticket.settled=true;this.pending=this.pending.filter(id=>id!==ticket.id);this.persist();return actual;
  }
}
async function getJson(url,headers,fetchFn=fetch){
  const response=await fetchFn(url,{method:'GET',headers,signal:AbortSignal.timeout(10000)});
  if(!response.ok)fail('provider_access_http_'+response.status);
  return response.json();
}
async function verifyAccountAccess(env=process.env,fetchFn=fetch){
  const report={google:{credentialPresent:Boolean(env.PAIGE_BENCHMARK_GEMINI_API_KEY),available:[]},openai:{credentialPresent:Boolean(env.PAIGE_BENCHMARK_OPENAI_API_KEY),available:[]}};
  if(report.google.credentialPresent){
    const data=await getJson('https://generativelanguage.googleapis.com/v1beta/models',{'x-goog-api-key':env.PAIGE_BENCHMARK_GEMINI_API_KEY},fetchFn);
    report.google.available=Object.keys(MODELS).filter(m=>MODELS[m].provider==='google'&&(data.models||[]).some(x=>x.name==='models/'+m));
  }
  if(report.openai.credentialPresent){
    const data=await getJson('https://api.openai.com/v1/models',{Authorization:'Bearer '+env.PAIGE_BENCHMARK_OPENAI_API_KEY},fetchFn);
    report.openai.available=Object.keys(MODELS).filter(m=>MODELS[m].provider==='openai'&&(data.data||[]).some(x=>x.id===m));
  }
  report.ready=Object.keys(MODELS).every(m=>report[MODELS[m].provider].available.includes(m));
  return report;
}
async function generate({model,system,user,outputCap=4096,budget,env=process.env,fetchFn=fetch,fixtureId=null}){
  if(!budget||!MODELS[model])fail('budget_or_model_missing');
  if(fetchFn===fetch&&!budget.ledgerPath)fail('durable_ledger_required');
  if(!system||!user)fail('prompt_missing');
  const p=MODELS[model],key=env[p.provider==='google'?'PAIGE_BENCHMARK_GEMINI_API_KEY':'PAIGE_BENCHMARK_OPENAI_API_KEY'];
  if(!key)fail('credential_missing');
  const inputText=JSON.stringify({system,user});
  const ticket=budget.reserve(model,inputText,outputCap);
  const started=Date.now();let response,raw,stage='transport';
  try{
  if(p.provider==='google'){
    response=await fetchFn('https://generativelanguage.googleapis.com/v1beta/models/'+model+':generateContent',{
      method:'POST',headers:{'Content-Type':'application/json','x-goog-api-key':key},signal:AbortSignal.timeout(60000),
      body:JSON.stringify({systemInstruction:{parts:[{text:system}]},contents:[{role:'user',parts:[{text:user}]}],generationConfig:{maxOutputTokens:outputCap}}),
    });
    if(!response.ok){stage='provider_http';
      try{const body=await response.json();
        const code=body?.error?.status;
        if(typeof code==='string'&&/^[A-Z_]{1,80}$/.test(code)){
          const error=Object.assign(new Error('provider_http_rejection'),{providerCode:code});
          throw error;
        }
      }catch(error){if(error.providerCode)throw error;}
      fail('provider_http_rejection');
    }
    stage='provider_response';raw=await response.json();
    const u=raw.usageMetadata||{};
    const input=u.promptTokenCount,output=u.totalTokenCount-input;
    stage='usage_accounting';const usd=budget.settle(ticket,{inputTokens:input,outputTokens:output});
    return {reservationId:ticket.id,modelRequested:model,modelReturned:raw.modelVersion||null,provider:'google',text:(raw.candidates?.[0]?.content?.parts||[]).filter(x=>!x.thought).map(x=>x.text||'').join(''),usage:{inputTokens:input,outputTokens:output},usd,latencyMs:Date.now()-started,raw};
  }
  response=await fetchFn('https://api.openai.com/v1/responses',{
    method:'POST',headers:{'Content-Type':'application/json',Authorization:'Bearer '+key},signal:AbortSignal.timeout(60000),
    body:JSON.stringify({model,instructions:system,input:user,max_output_tokens:outputCap,store:false,tools:[]}),
  });
  if(!response.ok){stage='provider_http';
    try{const body=await response.json();
      const code=body?.error?.code;
      if(typeof code==='string'&&/^[\w.-]{1,80}$/.test(code)){
        const error=Object.assign(new Error('provider_http_rejection'),{providerCode:code});
        throw error;
      }
    }catch(error){if(error.providerCode)throw error;}
    fail('provider_http_rejection');
  }
  stage='provider_response';raw=await response.json();
  const input=raw.usage?.input_tokens,output=raw.usage?.output_tokens;
  stage='usage_accounting';const usd=budget.settle(ticket,{inputTokens:input,outputTokens:output});
  return {reservationId:ticket.id,modelRequested:model,modelReturned:raw.model||null,provider:'openai',text:(raw.output||[]).flatMap(x=>x.content||[]).map(x=>x.text||'').join(''),usage:{inputTokens:input,outputTokens:output},usd,latencyMs:Date.now()-started,raw};
  }catch(error){throw attachDiagnostic(error,{provider:p.provider,model,fixtureId,stage,response,ticket});}
}
module.exports={MODELS,PRICE_SOURCE,Budget,verifyAccountAccess,generate,returnedModelMatches,diagnostic,attachDiagnostic};
