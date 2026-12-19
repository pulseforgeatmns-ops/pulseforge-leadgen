'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const {resolveFacilityBuyerContacts, selectHunterDomainSearchMatch} = require('../utils/contactRoleMatching');
const domain = 'north.example';
const person = (position, local='riley.jones') => ({value:local+'@'+domain,position,type:'personal'});
const resolve = (rows,vertical='manufacturer') => resolveFacilityBuyerContacts(rows,{domain,vertical});

test('facility roles match normalized leadership titles, independent of email text', () => {
  for (const [category,titles] of Object.entries({
    facilities:['Sr. Dir., Facilities Mgmt.', 'Head of Facilities', 'Facility Mgr', 'Director, Physical Plant',
      'VP of Facilities & Operations', 'Maintenance / Facilities Director'],
    building:['Bldg. Supt.', 'Building Manager', 'Director of Building Operations'],
    property:['Regional Property Manager', 'V.P. of Property Management'],
    maintenance:['Maintenance Supervisor','Head of Maint.', 'Building Maintenance Mgr.'],
    operations:['V.P., Ops.', 'SVP – Operations', 'Director of Operations', 'Sr Ops Mgr'],
    plant:['Plant Manager','Plant General Manager','Mfg. Director','Plant Operations Mgr'],
    warehouse:['Warehouse Manager', 'WHSE MGR.', 'Head of Distribution Center'],
    office:['Office Manager','Mgr., Office Operations'],
    executive:['CEO','C.O.O.', 'Chief Executive Officer','Executive Director','President'],
    owner_founder:['Owner/Operator','Co-Founder','Owner & President','Managing Member','Proprietor'],
    general_management:['G.M.', 'General Manager', 'Business Manager'],
    procurement:['Procurement Director','Head of Procurement','Chief Procurement Officer'],
    purchasing:['Manager of Purchasing','Purchasing Agent','VP, Purchasing'],
  })) {
    for (const title of titles) {
      const {selected,stats}=resolve([person(title)]);
      assert.equal(stats.selectedRole,category,title);
      assert.equal(selected.email,'riley.jones@'+domain);
    }
  }
});

test('rejects incidental keywords, subordinate and unrelated roles even on keyword domains', () => {
  for (const title of [null, '', 'Assistant to the CEO', 'Former Owner','Product Owner','Facilities Coordinator',
    'Sales Operations Manager','Maintenance Technician','Property Accountant','Warehouse Associate',
    'Plant Engineer', 'Junior Ops Lead','VP of Marketing','President of Sales', 'Office Assistant',
    'Property Management Consultant', 'Executive Assistant', 'Facilities', 'Operations Intern', 'Sales Rep']) {
    const {selected,stats}=resolveFacilityBuyerContacts([{position:title,value:'owner.sam@facility.example'}],
      {domain:'facility.example',vertical:'warehouse'});
    assert.equal(selected,null,title);
    assert.equal(stats.roleExclusions,1);
  }
});

test('business mailbox and explicit role are both required, including Hunter personal records',()=>{
  const generic=person('COO','kpatel');
  const bad=[null,{}, {...generic,type:'generic'}, {...generic,value:'not-an-address'},
    {...generic,value:'kpatel@other.example'}, {...generic,value:'kpatel@gmail.com'},
    ...['info','contact','reception','office','hr','operations','admin','sales','facilities',
      'office-manager','no-reply','purchasing','president','warehouse.manager','team','owner+sales'].map(x=>person('Owner',x))];
  const {selected,stats}=resolve(bad);
  assert.equal(selected,null);
  assert.equal(stats.usableEmails,0);
  assert.equal(stats.contactsReturned,bad.length);
  assert.equal(resolve([generic]).selected.email,generic.value);
  assert.equal(resolve([generic,{...generic,type:'generic'}]).selected,null);
  const uri='https://north.example/team';
  assert.equal(resolve([{...generic,sources:[{uri}]}]).selected.sourceUrl,uri);
  assert.equal(resolveFacilityBuyerContacts([generic],{}).selected,null);
});

test('direct responsibility outranks incidental matches and executive fallback in either order',()=>{
  const rows=['Owner', 'Sales Operations Manager', 'C.O.O.', 'Facilities Supervisor', 'Sr. Director of Facilities',
    'Plant Mgr', 'Purchasing Agent'].map((x,i)=>person(x,'user'+i));
  for(const contacts of [rows,rows.slice().reverse()]){
    const result=resolve(contacts);
    assert.equal(result.selected.title,'Sr. Director of Facilities');
    assert.equal(result.stats.roleMatches,6);
    assert.equal(result.stats.roleExclusions,1);
  }
  // Outside the facility intent the existing owner-only fallback is unchanged.
  assert.equal(selectHunterDomainSearchMatch([person('Marketing')],{jobTitle:'owner'}).email,person().value);
});
