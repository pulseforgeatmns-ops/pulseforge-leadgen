'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const reviewedOn='2026-12-31',now=Date.parse(reviewedOn);
const rows=[{id:'q',client_id:10,location:'7 Colby Ct, Bedford, NH 03110',vertical:'restaurant'}];
test('real visible JSON-LD card extraction never accepts hidden-only addresses',()=>{
  const {fromPages}=require('../services/anchorCommercialQualification');
  const row={...rows[0],company:'Example Cafe'};
  const entity={name:row.company,'@type':'Restaurant',openingHours:'Mo 09:00-16:00',
    address:{streetAddress:'7 Colby Court',addressLocality:'Bedford',addressRegion:'NH',postalCode:'03110'}};
  const script='<script type="application/ld+json">'+JSON.stringify({'@graph':[entity]})+'</script>';
  const check=body=>fromPages(row,'example.org',[{sourceUrl:'https://example.org/',capturedAt:reviewedOn,html:script+body}],now);
  const card='<div>Example Cafe 7 Colby Court Bedford NH 03110 Hours Monday</div>';
  assert.equal(check(card).business,'qualified');
  assert.equal(check('<div hidden>'+card+'</div>').business,'hold');
  assert.equal(check(card.replace('7 Colby','9 Colby')).business,'hold');
});
