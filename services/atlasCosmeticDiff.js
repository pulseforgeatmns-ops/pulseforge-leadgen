'use strict';

// Offline, deliberately narrow PF-ATLAS-COSMETIC-DIFF-v1 comparator.
const {createHash}=require('node:crypto');
const {canonical}=require('./atlasCanonicalContracts');
const PROFILE='PF-ATLAS-COSMETIC-DIFF-v1';
const TYPO_PAIRS=Object.freeze([['teh','the'],['recieve','receive'],['adress','address']]);
const PUNCT_PAIRS=Object.freeze([['!!!','!!'],['!!','!']]);
const TYPO_DIGEST=`sha256:${createHash('sha256').update('PF-ATLAS-TYPO-LEXICON/v1\n'+canonical(TYPO_PAIRS)).digest('hex')}`;
const tokenPattern=/(\s+|[A-Za-z]+|[^\sA-Za-z]+)/gu;
function fail(code){const error=new Error(`atlas_cosmetic_${code}`);error.code=`atlas_cosmetic_${code}`;throw error;}
function tokens(body){return [...body.matchAll(tokenPattern)].map((m)=>({text:m[0],offset:[...body.slice(0,m.index)].length}));}
function changedLine(body,offset){const units=[...body];let start=offset,end=offset;
  while(start>0&&units[start-1]!=='\n')start--;
  while(end<units.length&&units[end]!=='\n')end++;
  return units.slice(start,end).join('');
}
function protectedPayload(value){const {body,...rest}=value;return rest;}
function compare(from,to,fromDigest,toDigest,{findingAnchors=[]}={}){
  if(!from||!to||typeof from.body!=='string'||typeof to.body!=='string')fail('draft_invalid');
  if(canonical(protectedPayload(from))!==canonical(protectedPayload(to)))fail('protected_field_changed');
  if(!Array.isArray(findingAnchors))fail('findings_invalid');
  const a=tokens(from.body),b=tokens(to.body);
  if(a.length!==b.length)fail('token_structure_changed');
  const operations=[];
  for(let i=0;i<a.length;i++){
    if(a[i].text===b[i].text)continue;
    const before=a[i].text,after=b[i].text;
    let permittedClass;
    if(/^\s+$/u.test(before)&&/^\s+$/u.test(after))permittedClass='whitespace';
    else if(TYPO_PAIRS.some(([old,next])=>old===before&&next===after))permittedClass='approved_typo';
    else if(PUNCT_PAIRS.some(([old,next])=>old===before&&next===after)
        && /[.!?]$/.test(before))permittedClass='safe_punctuation';
    else fail('unlisted_change');
    // Markdown, HTML, URLs, code, quotes and protected inline structure require a fresh review.
    for(const line of [changedLine(from.body,a[i].offset),changedLine(to.body,b[i].offset)])
      if(/https?:\/\/|[\[\]<>`#*_"']/u.test(line))fail('protected_body_region');
    if(findingAnchors.length)fail('finding_applicability_uncertain');
    operations.push({path:'/body',startCodePoint:a[i].offset,before,after,permittedClass});
  }
  if(!operations.length)fail('no_revision');
  return {fromDigest,toDigest,operations,approvedTypoLexiconDigest:TYPO_DIGEST};
}
module.exports={PROFILE,TYPO_PAIRS,PUNCT_PAIRS,TYPO_DIGEST,compare};
