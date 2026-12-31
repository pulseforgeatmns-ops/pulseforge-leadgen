'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const {resolve}=require('../services/anchorOfficialDirectory');
const {matchingResult,matchesAdmission}=require('../services/anchorSearchEvidence');
const {hash}=require('../services/scoutBoundedAcquisitionBudget');
const job={company:'Trinity High School',city:'Manchester',domain:'trinity-hs.org'};
const row='<tr><td></td><td>Tebbetts, Sy</td><td>Facilities Manager</td><td>Maintenance</td></tr>';
const page=body=>'<title>Trinity High School</title><h2>Faculty &amp; Staff Directory</h2><table>'+body+'</table>Manchester, NH';
test('one exact manager in the local directory, never a guessed alias',()=>{
  assert.equal(resolve(job,page(row)).person.name,'Sy Tebbetts');
  assert.equal(resolve(job,page(row).replace('NH','New Hampshire 03104')).person.name,'Sy Tebbetts');
  for(const body of [row+row,row.replace('Tebbetts, Sy','Clement, Ray'),row.replace('Manager','Assistant'),''])
    assert.equal(resolve(job,page(body)),null);
  assert.equal(resolve(job,page(row).replace('Manchester','Concord')),null);
  assert.equal(resolve({...job,domain:'example.org'},page(row)),null);
});
test('keep earlier approved results but never fall back from a changed result',()=>{
  const task={id:'source',domain:'example.org'};
  const receipt=(v,a)=>({id:hash([v,'10',task.domain,'result']),payload:{domain:task.domain,source:task.id,approval:a}});
  const old=receipt('v8','old'),versions=[['v9','new'],['v8','old']];
  assert.equal(matchingResult(task,[old],versions),old.payload);
  assert.equal(matchingResult(task,[old,receipt('v9','wrong')],versions),null);
  assert.equal(matchingResult({...task,id:'other'},[old],versions),null);
});
test('queue admissions bind one exact verified record and actor',()=>{
  const purpose='anchor_verified_admit_v1',email='a@example.org';
  const p={purpose,tenant:'10',actor:'33',source:'s',binding:'b',recipient:hash(email)};
  const r={id:hash([purpose,'10','s']),payload:{...p,planHash:hash(p)}};
  assert.ok(matchesAdmission(r,'s','b',email));
  assert.ok(!matchesAdmission(r,'s','b2',email));
  assert.ok(!matchesAdmission(r,'s','b','other@example.org'));
  r.payload.actor='34';
  assert.ok(!matchesAdmission(r,'s','b',email));
});
