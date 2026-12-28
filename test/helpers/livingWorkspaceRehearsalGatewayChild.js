'use strict';

if(process.env.REHEARSAL_CHILD==='gateway' && process.send){
// Test-only process wrapper around the existing standalone gateway entry.
const {start}=require('../../standalone/living-workspace-authorization-gateway/run');
start().then(server=>{
  process.send?.({type:'ready',port:server.address().port});
  process.once('SIGTERM',()=>server.close());
}).catch(()=>{
  process.send?.({type:'startup_refused'});
  process.exitCode=1;
});
}
