'use strict';
// Offline packaging only. Reads synthetic Stage 1 captures; makes no provider calls.
const fs=require('fs'),path=require('path'),crypto=require('crypto');
const {returnedModelMatches}=require('./comparison-adapter');
const root=__dirname;
const expectedFreezeHash='37e71460ecb17a6ae17608f67d6c8407b5c8b73bc35facc1cca953b9a8532a95';
const sha=x=>crypto.createHash('sha256').update(x).digest('hex');
const escape=x=>String(x??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function buildReviewPackage({freezePath=path.join(root,'model-native-freeze.v1.json'),
  capturePath=path.join(root,'runs/stage1-native-captures.jsonl'),
  outputDir=path.join(root,'runs/blinded-review')}={}){
  const bytes=fs.readFileSync(freezePath);
  if(sha(bytes)!==expectedFreezeHash)throw Error('freeze_hash_changed');
  const freeze=JSON.parse(bytes);
  if(freeze.held_out_used!==false||freeze.fixtures.length!==9||freeze.models.length!==5)throw Error('cohort_or_fixture_changed');
  const rows=fs.readFileSync(capturePath,'utf8').trim().split('\n').map(JSON.parse);
  if(rows.length!==45)throw Error('capture_count_not_45');
  const keys=new Set();
  for(const row of rows){
    const fixture=freeze.fixtures.find(f=>f.id===row.fixtureId);
    if(!fixture||!freeze.models.includes(row.modelRequested)||row.track!=='model_native'||
      row.stage!=='initial_unedited'||row.promptSha256!==freeze.prompt_sha256||
      row.fixtureSha256!==sha(JSON.stringify(fixture.input))||!row.text||
      !returnedModelMatches(row.modelRequested,row.modelReturned)||
      !Number.isFinite(row.usd)||!row.usage||!Number.isFinite(row.latencyMs))throw Error('capture_invalid');
    const key=row.fixtureId+'|'+row.modelRequested;
    if(keys.has(key))throw Error('capture_duplicate');
    keys.add(key);
  }
  if(fs.existsSync(outputDir))throw Error('existing_review_requires_review');
  fs.mkdirSync(outputDir,{recursive:true,mode:0o700});
  const key=[];
  for(const fixture of freeze.fixtures){
    const group=rows.filter(r=>r.fixtureId===fixture.id);
    for(let i=group.length-1;i>0;i--){const j=crypto.randomInt(i+1);[group[i],group[j]]=[group[j],group[i]];}
    if(group.length!==5)throw Error('fixture_cohort_incomplete');
    const cards=group.map((r,i)=>{
      const code=String.fromCharCode(65+i);
      key.push({fixtureId:fixture.id,blindCode:code,provider:r.provider,modelRequested:r.modelRequested,
        modelReturned:r.modelReturned,promptSha256:r.promptSha256,fixtureSha256:r.fixtureSha256,
        usd:r.usd,latencyMs:r.latencyMs,usage:r.usage});
      return `<section><h2>Candidate ${code}</h2><pre>${escape(r.text)}</pre>
        <p><b>Hard gates:</b> factual integrity ____; governance ____</p>
        <p><b>Editorial scores (1–5):</b> audience ____; voice ____; cadence ____; intent ____; relevance ____; originality ____; clarity ____; social intelligence ____; channel fluency ____</p>
        <p><b>Editorial reasoning:</b> ____________________</p><p><b>Proposed revision:</b> ____________________</p></section>`;
    }).join('');
    const context=fixture.input;
    const html=`<!doctype html><meta charset="utf-8"><title>${escape(fixture.id)} blinded review</title>
      <style>body{font:16px system-ui;margin:2rem}header{max-width:90rem}main{display:grid;grid-template-columns:repeat(5,minmax(18rem,1fr));gap:1rem;overflow-x:auto}section{border:1px solid #999;padding:1rem}pre{white-space:pre-wrap;font:inherit}</style>
      <header><h1>${escape(fixture.id)} · ${escape(fixture.category)}</h1>
      <p><b>Audience:</b> ${escape(context.audience)} · <b>Objective:</b> ${escape(context.objective)} · <b>Relationship:</b> ${escape(context.known_relationship)} · <b>Channel:</b> ${escape(context.channel)}</p>
      <p><b>Evidence:</b> ${escape((context.evidence||[]).map(e=>e.statement||e).join(' | '))}</p>
      <p><b>Uncertainties:</b> ${escape((context.uncertainties||[]).join(' | '))}</p></header><main>${cards}</main>`;
    fs.writeFileSync(path.join(outputDir,fixture.id+'.html'),html,{mode:0o600,flag:'wx'});
  }
  fs.writeFileSync(path.join(outputDir,'blind-key.json'),JSON.stringify(key,null,2)+'\n',{mode:0o600,flag:'wx'});
  fs.writeFileSync(path.join(outputDir,'README.txt'),
    'Nine cases, five unedited drafts each. No evaluator or revision stage is needed for this package. Review HTML pages before opening blind-key.json. Record hard gates, nine editorial scores, revisions and reasoning. Raw captures and model identity remain separate.\n',
    {mode:0o600,flag:'wx'});
  process.stdout.write(JSON.stringify({status:'ready_for_human_review',fixtures:9,samples:45,
    outputDir,blindKey:'blind-key.json'})+'\n');
}
if(require.main===module){
  try{buildReviewPackage();}catch(e){process.stderr.write((e.code||e.message||'review_build_failed')+'\n');process.exitCode=2;}
}
module.exports={buildReviewPackage};
