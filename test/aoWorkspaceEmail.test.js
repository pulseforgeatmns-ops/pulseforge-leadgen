'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { collaborate, delivery, canReview } = require('../services/aoWorkspaceEmail');

test('Max reads current writing and conversation but cannot return recipient or execution instructions',async()=>{
  const detail={summary:{company_name:'Northline'},contact:{name:'Alex',email:'unneeded@example.test'},
    sales_state:{next_action:'visit'},history:[]};
  const body={question:'Can we shorten it?',subject:'Thursday',message:'How about four?',
    history:[{role:'user',text:'Keep the time.'},{role:'max',text:'Of course.'}]};
  let calls=0;
  const writer={messages:{async create(request,options){
    calls++;
    const input=JSON.parse(request.messages[0].content);
    assert.equal(input.currentEmail.message,body.message);
    assert.equal(input.history.length,2);
    assert.equal(options.apiUsageContext.tenantId,10);
    assert.doesNotMatch(request.messages[0].content,/unneeded/);
    return {content:[{type:'text',text:JSON.stringify({
      reply:'Shorter option',send:true,suggestion:{message:'Four?',to:'other@example.test',subject:'a\nb'}
    })}]};
  }}};
  assert.deepEqual(await collaborate({clientId:10,body,detail,writer}),
    {reply:'Shorter option',suggestion:{message:'Four?'}});
  assert.equal((await collaborate({clientId:21,body,detail,writer})).status,422);
  assert.equal((await collaborate({clientId:10,detail,writer,body:{...body,question:' '}})).status,400);
  assert.equal(calls,1);
});

test('the human send gate is closed for other AOs, pilots and impersonation',()=>{
  const actor={clientId:10,aoUserId:24};
  const env={PF_AO_MANUAL_SEND:'10/24'};
  assert.ok(!canReview(actor,{}));
  assert.ok(canReview(actor,env));
  assert.ok(!canReview({...actor,acting:true},env));
  assert.ok(!canReview({...actor,aoUserId:25},env));
  assert.ok(!canReview({...actor,clientId:21},{PF_AO_MANUAL_SEND:'21/24'}));
});

test('only explicit confirmation of the reviewed copy and current mailbox can dispatch once',async t=>{
  const old=process.env.PF_AO_MANUAL_SEND;
  t.after(()=>{if(old==null)delete process.env.PF_AO_MANUAL_SEND;else process.env.PF_AO_MANUAL_SEND=old;});
  process.env.PF_AO_MANUAL_SEND='10/24';
  const scope={clientId:10,aoUserId:24,prospectId:'account'};
  const db={connect:async()=>({query:async()=>({}),release(){}})};
  const session={}, draft={subjectLine:'Thursday',emailDraft:'What time works?'};
  const sender={sender:'ao@example.test',recipient:'account@example.test',id:'ao-only'};
  const calls=[];
  const deps={senderFor:async()=>sender,send:async req=>{
    calls.push(req);return {sent:true,message:{providerMessageId:'receipt'}};
  }};
  const request=(action,body)=>delivery({db,scope,session,action,draft,body},deps);
  const {token}=await request('review',{});
  assert.ok(token);
  const confirmation={token,confirm:true};
  assert.equal((await request('send',{token})).allowed,false);
  draft.subjectLine='Changed';
  assert.equal((await request('send',confirmation)).allowed,false);
  draft.subjectLine='Thursday';
  sender.id='changed';
  assert.equal((await request('send',confirmation)).allowed,false);
  sender.id='ao-only';
  assert.equal(calls.length,0);
  assert.equal((await request('send',confirmation)).sent,true);
  assert.equal((await request('send',confirmation)).allowed,false);
  assert.equal(calls.length,1);
  assert.equal(calls[0].body,draft.emailDraft);
  assert.equal(calls[0].to,sender.recipient);
  const again=await request('review',{});
  deps.send=async()=>{throw new Error('connection interrupted');};
  assert.deepEqual(await request('send',{token:again.token,confirm:true}),{uncertain:true});
});
