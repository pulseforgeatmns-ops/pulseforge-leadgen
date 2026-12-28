'use strict';
const fs=require('node:fs'),cp=require('node:child_process'),assert=require('node:assert/strict');
const local=require('node:module').createRequire(process.cwd()+'/test/databaseRuntimePostgres.test.js');
module.exports=function install(file,observe=false){
  let count=0;
  const trace=(event,...info)=>fs.appendFileSync(file,JSON.stringify([process.pid,++count,event,...info])+'\n');
  const pg=local('pg'),pools=[],live=new Set(),children=new Set();
  const physicalEnds=[];
  const {trackUnopenedPostgresPool,closePostgresPool}=local('./helpers/closePostgresPool');
  const origin=()=>new Error().stack.split('\n').filter(l=>!l.includes('lifecycle.cjs')&&!l.includes('node:')).slice(1,3).map(l=>l.split('/').pop().trim());
  const physical=(client,id)=>{
    const key=id+'.'+count;
    live.add(key);trace('client',key,origin());
    physicalEnds.push(new Promise(resolve=>client.once('end',()=>{live.delete(key);trace('end',key);resolve();})));
  };
  pg.Client=class Direct extends pg.Client{
    constructor(...a){super(...a);physical(this,'direct');}
  };
  pg.Pool=class Observed extends pg.Pool{
    constructor(...a){
      super(...a);
      const id=pools.push(this);
      trace('pool',id,origin());
      this.Client=class Physical extends this.Client{
        constructor(...args){super(...args);physical(this,id);}
      };
      if(!observe)trackUnopenedPostgresPool(this);
      this.on('remove',()=>trace('remove',id,this.ending));
      const end=this.end.bind(this);
      this.end=(...args)=>{
        trace('shutdown',id);
        const done=end(...args);
        return done?.then(()=>trace('resolved',id,[...live]));
      };
    }
  };
  for(const name of ['spawn','spawnSync','execFileSync']){
    const orig=cp[name];
    cp[name]=function(file,args,...rest){
      const bin=file.split('/').pop();
      const label=bin==='node'?args.find(v=>/\.(cjs|js)$/.test(v))?.split('/').pop()||'node':bin;
      const stop=bin==='pg_ctl'&&args.includes('stop');
      trace(stop?'pg_ctl stop':'spawn',label,[...live],[...children]);
      const child=orig.call(this,file,args,...rest);
      if(name==='spawn'){
        children.add(child.pid);
        child.once('exit',(code,signal)=>{children.delete(child.pid);trace('exit',label,child.pid,code,signal);});
      }else trace('returned',label,child?.status);
      return child;
    };
  }
  const helper=local('./helpers/disposablePostgres');
  const start=helper.startDisposablePostgres;
  helper.startDisposablePostgres=async(...args)=>{
    const instance=await start(...args);
    trace('cluster',instance.postmasterPid);
    const stop=instance.stop.bind(instance);
    instance.stop=async()=>{
      const errors=[];
      trace('stop requested',[...live],[...children]);
      if(!observe){
        // A rejected pool.end can short-circuit the helper's Promise.all.
        // Keep the original 10s bound for the entire drain, including faults.
        let timer;
        const drain=async()=>{
          const results=await Promise.allSettled(pools.map(p=>closePostgresPool(p)));
          await Promise.all(physicalEnds);
          return results;
        };
        const results=await Promise.race([drain(),new Promise(resolve=>{
          timer=setTimeout(()=>resolve([{status:'rejected',reason:Error('physical drain timeout')}]),10000);
        })]);
        clearTimeout(timer);
        for(const r of results)if(r.status==='rejected')errors.push(r.reason);
        if(live.size||children.size)errors.push(Error('cluster still has clients or children'));
      }
      try{await stop();}
      catch(e){errors.push(e);}
      trace('stopped',live.size,children.size,errors.length);
      if(errors.length)throw new AggregateError(errors,'shutdown failure');
    };
    return instance;
  };
  return {helper,pg,live,trace,closePostgresPool};
};
