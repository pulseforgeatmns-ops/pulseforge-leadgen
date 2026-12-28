'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { createHash } = require('node:crypto');
const { AsyncLocalStorage } = require('node:async_hooks');
const { Client,Pool } = require('pg');
const stage=process.env.PF_007B_STAGE;
const evidence=process.env.PF_007B_EVIDENCE;
const calls=new AsyncLocalStorage();
const poolQuery=Pool.prototype.query;
const query=Client.prototype.query;

if(stage && evidence) {
  Pool.prototype.query=function (...args) {
    return calls.run(new Error().stack,()=>poolQuery.apply(this,args));
  };
  Client.prototype.query=function(statement,...args) {
    const stack=(calls.getStore()||'')+'\n'+new Error().stack;
    if (!stack.includes('ensureClientArchitectureOnce')) return query.call(this,statement,...args);
    const sql=(typeof statement==='string'?statement:statement.text).trim();
    const verb=sql.split(/\s+/,1)[0];
    const relation=sql.match(/^(?:UPDATE|INSERT INTO)\s+(\w+)/i)?.[1]||null;
    const slug=['maynard-web','studio-substral','mcleod'].find(value=>sql.includes("'"+value+"'"));
    const target=slug||sql.match(/WHERE id\s*=\s*(\d+)/i)?.[1]||null;
    const kind=verb==='INSERT' && slug ? 'slug-upsert' :
      sql.includes('pf_runtime_backfill_activity_client') ? 'activity-function' :
      verb==='SELECT' ? 'prerequisite' : 'write';
    const entry={stage, pid:process.pid, connection:this.processID, verb,relation,target,kind,
      statementDigest:createHash('sha256').update(sql).digest('hex'),
      source:stack.match(/utils\/clientContext\.js:\d+:\d+/)?.[0]};
    const record=(err,result)=>fs.appendFileSync(path.join(evidence,'client-statements.jsonl'),
      JSON.stringify({...entry,outcome:err?.code||(err?'error':'ok'),rows:result?.rowCount??null})+'\n');
    if(typeof args.at(-1)==='function') {
      const callback=args.pop();
      return query.call(this,statement,...args,(err,result)=>{record(err,result);callback(err,result);});
    }
    return query.call(this,statement,...args).then(result=>{record(null,result);return result;},
      error=>{record(error);throw error;});
  };
}
