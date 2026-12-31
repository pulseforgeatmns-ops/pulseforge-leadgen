'use strict';
// Offline only. Pipe a JSON object of captured pages keyed by official domain.
// Each page requires sourceUrl, capturedAt and either html or visible body and title.
// No network, database, label lookup, credentials, provider calls or dispatch.
const {reason,fromPages}=require('../services/anchorCommercialQualification');
const subjects=require('../test/fixtures/anchorBlindSubjects.json');
const paths=require('../config/anchorReviewedSourcePaths.json');
const {readFileSync}=require('node:fs');
const captured=JSON.parse(readFileSync(0,'utf8'));
const now=Date.now();
// Frozen historical search limits for this benchmark only.
const exhausted=new Set([13,21,24,25]);
const results=subjects.map(([company,location,vertical,domain],index)=>{
  const row={company,location,vertical,id:String(index),client_id:10};
  if(!Object.hasOwn(paths,domain)||exhausted.has(index))
    return {index,domain,status:'excluded',reason:exhausted.has(index)?'research exhausted':'prior review hold'};
  const pages=captured[domain]||[];
  if(!Array.isArray(pages)||pages.length>4)throw Error('invalid page count');
  const hasHtml=pages.some(p=>typeof p.html==='string');
  if(hasHtml&&!pages.every(p=>typeof p.html==='string'))throw Error('mixed captures');
  const result=(hasHtml?fromPages:reason)(row,domain,pages,now);
  return {index,domain,mode:hasHtml?'html':'visible text',...result};
});
console.log(JSON.stringify(results,null,2));
