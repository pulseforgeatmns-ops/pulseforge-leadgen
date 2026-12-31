'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {classify,evaluate}=require('../services/anchorBuyerRole');
const positives=[
  ...['Facilities','Facility Maintenance','Building Operations','Physical Plant','Building Services',
    'Procurement','Purchasing','Facilities Operations','Buildings and Grounds','Custodial Services']
    .flatMap(x=>[x+' Manager','Director of '+x,'Head of '+x,x+' Supervisor','Sr. Mgr., '+x]),
  'Facilities Maintenance Manager','General Manager','Building Ops Mgr','Facilities & Maintenance Director',
  'Dir. of Facilities','School Principal','Owner','Office Manager','Purchasing Agent','GM','Bldgs & Grounds Supervisor'
];
const negatives=[
  ...['Former','Retired','Sales','Marketing','Academic','Regional','Student','Assistant to','IT','Interim']
    .flatMap(x=>['Facilities Manager','Director of Operations','General Manager','Head of Purchasing','School Principal'].map(t=>x+' '+t)),
  'Maintenance Technician','Marketing Director','Director','Facilities','Facilities Assistant','Maintenance Worker','Facilities Manager Assistant','Building Operations Aide',
  'Administrative Assistant','School Teacher','Purchasing Clerk','Facilities Manager Assistant to Director','IT Operations Manager',
  'Director of Admissions','Project Manager','Director of Athletics','Assistant to the Facilities Manager','Former GM'
];
test('title variation and rejection thresholds',()=>{
  assert.ok(new Set(positives).size>=50&&new Set(negatives).size>=50);
  const misses=positives.filter(t=>!classify(t).score);
  assert.ok(misses.length<=positives.length*.05,misses.join(', '));
  assert.deepEqual(negatives.filter(t=>classify(t).score),[]);
  assert.equal(classify('Facilities Maintenance Manager').classification,'qualified_decision_maker');
  assert.equal(classify('Buildings and Grounds Supervisor').classification,'qualified_purchasing_influencer');
});
test('compound function, exact location and two different identities',()=>{
  const job={city:'Manchester',company:'Trinity High School',domain:'trinity-hs.org'};
  const first={name:'James Smith',title:'Facilities Maintenance Manager',company:job.company,location:'Manchester, NH'};
  assert.equal(evaluate(job,[first]).person.name,first.name);
  const second={...first,name:'Jim Smith',company:job.company+'- Manchester NH'};
  const both=evaluate(job,[first,second]);
  assert.equal(both.conflict,true);assert.equal(both.person,null);
  for(const override of [{location:'Manchester, CT'},{company:'Other High School'}])
    assert.equal(evaluate(job,[{...first,...override}]).decisions[0].classification,'conflicting_evidence');
});
