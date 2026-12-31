'use strict';
const {parseDocument,DomUtils}=require('htmlparser2');
const {createHash}=require('node:crypto');
const {evaluate}=require('./anchorBuyerRole');
const url='https://www.trinity-hs.org/about/faculty-staff-directory.cfm';
function resolve(job,html){
  if(job.domain!=='trinity-hs.org'||job.city.toLowerCase()!=='manchester')return null;
  const doc=parseDocument(html);
  const text=node=>DomUtils.getText(node).replace(/\s+/g,' ').trim();
  const page=text(doc.children);
  if(!/Trinity High School/i.test(page)||!/Faculty\s*(?:&|and)\s*Staff Directory/i.test(page)||
    !/Manchester,?\s+(?:NH|New Hampshire)\b/i.test(page))return null;
  const people=[];
  for(const row of DomUtils.findAll(n=>n.name==='tr',doc.children)){
    const cells=row.children.filter(n=>n.name==='td').map(text);
    const index=cells.findIndex(c=>/^Facilities Manager$/i.test(c));
    if(index<0)continue;
    const match=cells[index-1]?.match(/^([a-zA-Z’'-]+),\s*([a-zA-Z’'-]+)$/);
    if(!match || !cells.some(c=>/^Maintenance$/i.test(c)))return null;
    people.push({name:match[2]+' '+match[1],title:cells[index],company:'Trinity High School',location:'Manchester, NH'});
  }
  if(people.length!==1 || /\bClement$/i.test(people[0].name))return null;
  return evaluate(job,people);
}
async function read(job){
  const res=await fetch(url,{redirect:'error',signal:AbortSignal.timeout(15000)});
  if(!res.ok||!/^text\/html\b/i.test(res.headers.get('content-type')||''))throw Error('directory unavailable');
  const chunks=[];
  let size=0;
  for await(const chunk of res.body){
    if((size+=chunk.length)>2000000)throw Error('directory size');
    chunks.push(chunk);
  }
  const raw=Buffer.concat(chunks);
  const source={url,digest:createHash('sha256').update(raw).digest('hex'),observedAt:new Date().toISOString()};
  return {source,assessment:resolve(job,raw.toString('utf8'))};
}
module.exports={read,resolve};
