'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { createHash } = require('node:crypto');
const { AsyncLocalStorage } = require('node:async_hooks');
const { Client, Pool } = require('pg');
const stage = process.env.PF_007B_STAGE;
const evidence = process.env.PF_007B_EVIDENCE;
const calls = new AsyncLocalStorage();
const poolQuery = Pool.prototype.query;
const query = Client.prototype.query;

if (stage && evidence) {
  Pool.prototype.query = function (...args) {
    return calls.run(new Error().stack, () => poolQuery.apply(this,args));
  };
  Client.prototype.query = function (statement,...args) {
    if (!((calls.getStore() || '') + new Error().stack).includes('enforceMiraClientState')) {
      return query.call(this,statement,...args);
    }
    const sql = typeof statement==='string' ? statement : statement.text;
    const record = (error,result) => fs.appendFileSync(path.join(evidence,'mira-statements.jsonl'),
      JSON.stringify({stage,phase:'enforceMiraClientState',verb:sql.trim().split(/\s+/,1)[0],
        digest:createHash('sha256').update(sql).digest('hex'),pid:process.pid,connection:this.processID,
        role:this.user,ids:args[0]?.[0],affected:result?.rowCount??null,outcome:error?.code||(error?'error':'ok')})+'\n');
    if (typeof args.at(-1)==='function') {
      const callback=args.pop();
      return query.call(this,statement,...args,(err,res)=>{record(err,res);callback(err,res);});
    }
    return query.call(this,statement,...args).then(res=>{record(null,res);return res;},
      err=>{record(err);throw err;});
  };
}
