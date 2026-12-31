'use strict';
// Supersede only the three immutable receipts from the failed first request.
// Never remove the old claim from rolling quota accounting.
const oldTransfer='c4184235db59f879bb4e0c571ebbbd45587f66374637c3952e4f089468232b12';
const subject='0159698e-a1d3-43a7-b081-3d97b69c64c8';
function matches(rows,hash){
  const claim=hash([oldTransfer,'benchmark',0]);
  const expected=new Map([
    ['anchor_search_claim',claim],
    ['anchor_search_result',hash([claim,'anchor_search_result'])],
    ['anchor_search_stop',hash([claim,'anchor_search_stop'])]
  ]);
  if(rows.length!==3)return false;
  for(const {id,event_type:type,payload:p} of rows){
    if(!expected.has(type)||expected.get(type)!==id||p?.transfer!==oldTransfer||
       p.index!==0||p.domain!=='panerabread.com'||p.queueId!==subject)return false;
    if(type==='anchor_search_claim'?p.reserved!==true:
      p.provider!=='parallel'||p.reason!==(type==='anchor_search_stop'?'provider_422':'provider_hold'))return false;
    expected.delete(type);
  }
  return expected.size===0;
}
module.exports={matches,oldTransfer};
