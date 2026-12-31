'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const {assess,fromBranches}=require('../services/anchorCommercialQualification');
const {reviewedOn,records}=require('../config/anchorBusinessReview.json');
const now=Date.parse(reviewedOn)+10000;
const sample=[["Panera Bread","7 Colby Ct, Bedford, NH 03110","restaurant","panerabread.com"],["Apotheca Flowers","24 Main St, Goffstown, NH 03045","restaurant","apothecaflowers.com"],["Thirsty Moose Taphouse","360 Daniel Webster Hwy, Merrimack, NH 03054","restaurant","thirstymoosetaphouse.com"],["Putnam's Waterview Restaurant","40 Main St, Goffstown, NH 03045","restaurant","putnamswaterview.com"],["Chen Yang Li Restaurant","124 S River Rd Ste 10, Bedford, NH 03110","restaurant","chenyangli.com"],["Carrabba's Italian Grill","2 Upjohn St, Bedford, NH 03110","restaurant","locations.carrabbas.com"],["Krispy Krunchy Chicken","566 Mast Rd, Goffstown, NH 03045","restaurant","locations.krispykrunchy.com"],["Vallarta Tequila Bar","827 Elm St, Manchester, NH 03101","restaurant","vallartatequilabar.com"],["Sweet Ginger","6 Dobson Way, Merrimack, NH 03054","restaurant","sweetgingerthai.com"],["Murphy's Taproom & Carriage House","393 State Rte 101, Bedford, NH 03110","restaurant","murphystaproom.com"],["St. Peter's Home","300 Kelley St, Manchester, NH 03102","school","stpetershome.com"],["Bartlett Elementary School","689 Mast Rd, Manchester, NH 03102","school","sau19.org"],["Nova Farm School","97 Shirley Hill Rd, Goffstown, NH 03045","school","novafarmschool.com"],["Goffstown Creative Kids Academy","231 Mast Rd, Goffstown, NH 03045","school","goffstowncreativekids.com"],["Henry J. McLaughlin Jr Middle School","201 Jack Lovering Dr, Manchester, NH 03109","school","mclaughlin.mansd.org"],["The Learning Tree","2 Young Rd, Londonderry, NH 03053","school","thelearningtreenh.com"],["Mount Saint Mary Early Childhood Center","2291 Elm St, Manchester, NH 03104","school","mtstmaryacademy.com"],["Affordable Carz","207B Mast Rd, Goffstown, NH 03045","dealership","affordablecarz.com"],["Loki Auto Sales","403 Amherst St, Manchester, NH 03104","dealership","lokiautosales.com"],["Bob & Sons Automotive Inc.","321 Kelley St, Manchester, NH 03102","dealership","bobandsonsauto.com"],["Auto City Sales and Service","90 South Commercial Street #2610, Manchester, NH 03101","dealership","autocitysalesandservice.net"],["FC Motors","1086 Candia Rd, Manchester, NH 03109","dealership","fcmotorsllc.com"],["Trinity High School","581 Bridge St, Manchester, NH 03104","campus","trinity-hs.org"],["University of New Hampshire at Manchester","88 Commercial St, Manchester, NH 03101","campus","manchester.unh.edu"],["Intelligent Manufacturing Solutions (IMS)","12 Innovation Wy, Londonderry, NH 03053","manufacturer","imscorp-us.com"],["Tinker Manufacturing","26 Harvey Rd Unit 3, Bedford, NH 03110","manufacturer","tinkermfg.com"],["SVN The Masiello Group","163 S River Rd, Bedford, NH 03110","property_manager","svnmasiellogroup.com"],["MILLYARD OFFICE PARK","41 Technology Way, Nashua, NH 03060","commercial_office","millyardtechnologypark.com"],["Primmer Piper Eggleston & Cramer PC","Manchester NH","law_firm","primmer.com"],["American Warehouse, Inc.","23 Dumaine Ave, Nashua, NH 03063","warehouse","ameraware.net"]];
const rows=sample.map(([company,location,vertical,domain],i)=>({company,location,vertical,domain,id:String(i),client_id:10}));
const review=(i,patch={},blocked=false)=>assess({...rows[i],...patch},rows[i].domain,records[i],reviewedOn,now,blocked);
test('original thirty with independent expected business and contact outcomes',()=>{
  assert.equal(records.length,30);
  const qualified=[0,2,4,5,7,8,9,12,13,14,15,17,18,21,22,23,25,26,29];
  for(let i=0;i<30;i++){
    const result=review(i);
    assert.equal(result.business,qualified.includes(i)?'qualified':'hold',rows[i].company);
    assert.equal(result.outreach,'blocked');
    assert.equal(review(i,{},true).business,'hold');
    assert.equal(review(i,{client_id:21}).business,'hold');
  }
  assert.equal(review(0).scope,'front of house only');
  assert.equal(review(12).contact,'verify published email');
  assert.equal(review(21).contact,'research decision maker');
  assert.equal(review(23).contact,'review alternate email domain');
  assert.equal(review(29).contact,'find named address');
});
test('unit, company, location, stale evidence and category conflicts are held',()=>{
  for(const patch of [{location:'26 Harvey Rd Unit 4, Bedford, NH 03110'},{company:'Acme'},{vertical:'school'},
    {location:'26 Harvey Rd Unit 3, Nashua, NH 03063'}])assert.equal(review(25,patch).business,'hold');
  assert.equal(assess(rows[0],rows[0].domain,records[0],reviewedOn,now+31*86400000).business,'hold');
});
test('new branch can qualify without a procurement event or contact, never cross-join locations',()=>{
  const row={...rows[0],company:'Example Cafe'},domain='example.org';
  const branch={entity:{name:row.company,'@type':'Restaurant',openingHours:'Mo 09:00-16:00',
    address:{streetAddress:'7 Colby Court',addressLocality:'Bedford',addressRegion:'NH',postalCode:'03110'}},
    sourceUrl:'https://example.org/bedford',capturedAt:reviewedOn,body:'Example Cafe 7 Colby Court Bedford NH 03110 Hours Monday'};
  const other={...branch,entity:{...branch.entity,address:{...branch.entity.address,streetAddress:'9 Colby Court'}},
    body:branch.body.replace('7 Colby','9 Colby')};
  const result=fromBranches(row,domain,[other,branch],now);
  assert.equal(result.contact,'research decision maker');
  assert.equal(result.outreach,'blocked');
  assert.equal(fromBranches(row,domain,[other,{...branch,entity:{...branch.entity,openingHours:null}}],now),null);
  assert.equal(fromBranches(row,domain,[{...branch,sourceUrl:'https://other.org'}],now),null);
  assert.equal(fromBranches(row,domain,[{...branch,body:branch.body+' permanently closed'}],now).business,'hold');
});
test('contact research ranks published contacts and excludes holds, duplicates and non-benchmark rows',()=>{
  const {worklist}=require('../services/anchorCommercialQualification');
  const items=rows.map(({id,domain},index)=>({id,index,domain,qualification:review(index)}));
  const tasks=worklist(items);
  assert.equal(tasks.length,19);
  assert.deepEqual(tasks.filter(t=>t.task==='verify published email').map(t=>t.id).sort(),['12']);
  assert.equal(tasks.filter(t=>t.task==='review alternate email domain').length,3);
  assert.equal(tasks.filter(t=>t.task==='find named address').length,2);
  assert.equal(tasks.filter(t=>t.task==='research decision maker').length,10);
  assert.equal(tasks.filter(t=>t.task==='confirm current role').length,3);
  assert.equal(worklist([...items,items[12]]).length,18);
  assert.deepEqual(worklist([{...items[0],index:null}]),[]);
});
test('real visible JSON-LD card extraction never accepts hidden-only addresses',()=>{
  const {fromPages}=require('../services/anchorCommercialQualification');
  const row={...rows[0],company:'Example Cafe'};
  const entity={name:row.company,'@type':'Restaurant',openingHours:'Mo 09:00-16:00',
    address:{streetAddress:'7 Colby Court',addressLocality:'Bedford',addressRegion:'NH',postalCode:'03110'}};
  const script='<script type="application/ld+json">'+JSON.stringify({'@graph':[entity]})+'</script>';
  const check=body=>fromPages(row,'example.org',[{sourceUrl:'https://example.org/',capturedAt:reviewedOn,html:script+body}],now);
  const card='<div>Example Cafe 7 Colby Court Bedford NH 03110 Hours Monday</div>';
  assert.equal(check(card).business,'qualified');
  assert.equal(check('<div hidden>'+card+'</div>'),null);
  assert.equal(check(card.replace('7 Colby','9 Colby')),null);
});
