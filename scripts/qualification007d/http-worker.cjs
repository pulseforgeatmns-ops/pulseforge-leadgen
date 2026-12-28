'use strict';
const path = require('node:path');
const fs = require('node:fs');
const vm = require('node:vm');
const { setImmediate: checkpoint } = require('node:timers/promises');
const root = process.argv[2];
const scenario = JSON.parse(process.argv[3]);
const local = require('node:module').createRequire(path.join(root,'package.json'));
const express = local('express');
const app = express();
const { runClientsStartup, PHASES } = local('./utils/clientsStartup');
const logs = [];
const phases = [];
const source = fs.readFileSync(path.join(root,'server.js'),'utf8').split('app.use(session(')[0];
let started = 0, sql = 0, dbAvailable = true;
let release;
const barrier = new Promise(resolve=>{ release=resolve; });
const logger = {log:(...args)=>logs.push(args),error:(...args)=>logs.push(args),warn:(...args)=>logs.push(args)};
const noop = ()=>Promise.resolve();
const stub = new Proxy(noop,{get:()=>noop});
vm.runInNewContext(source,{
  process:{ env:{}, on(){} }, console:logger,
  require(name) {
    if(name==='express') return ()=>app;
    if(name==='./db') return {async query(statement) {
      if(statement!=='SELECT 1') throw Error('Unexpected SQL in readiness test');
      sql++;
      if(!dbAvailable) throw Object.assign(Error('private database details'),{code:'08006'});
      return {rows:[{'?column?':1}]};
    }};
    if(name==='./utils/anchorPortalReadiness') return {
      createAnchorPortalReadiness:()=>({middleware(){throw Error('Pre-session health probe reached portal middleware');}}),
    };
    if(name==='./services/governedOutboundTenant') return {parseGovernedOutboundTenantIds:()=>[]};
    if(name==='./utils/clientsStartup') return {runClientsStartup(steps) {
      started++;
      if(JSON.stringify(Object.keys(steps))!==JSON.stringify(PHASES)) throw Error('Client phase registration changed');
      let result;
      if(scenario.special==='reject') result=Promise.reject(Error('private startup detail'));
      else if(Object.hasOwn(scenario,'special')) result=Promise.resolve(scenario.special);
      else result=runClientsStartup(Object.fromEntries(PHASES.map((phase,index)=>[phase,async()=>{
        phases.push(phase);
        if(scenario.hold===index) {
          process.send({held:phase});
          await barrier;
        }
        if(scenario.fail===index) throw Object.assign(Error('private SQL parameter'),{code:'23514'});
      }])),logger);
      result.then(async value=>{await checkpoint();process.send({settled:true,value});},
        async()=>{await checkpoint();process.send({settled:true,rejected:true});});
      return result;
    }};
    return stub;
  },
});
const listener=app.listen(0,'127.0.0.1',()=>process.send({port:listener.address().port}));
process.on('message',message=>{
  if(message.release)release();
  if(Object.hasOwn(message,'dbAvailable'))dbAvailable=message.dbAvailable;
  if(message.snapshot)process.send({snapshot:message.snapshot,started,sql,phases,logs});
  if(message.stop)listener.close(()=>process.disconnect());
});
