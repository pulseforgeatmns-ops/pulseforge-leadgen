(function (global) {
  'use strict';
  // Phase 6 offline mount only. This file is not loaded by a production route.
  function node(tag,text,attrs={}) {const el=document.createElement(tag);
    if(text!=null)el.textContent=String(text);
    for(const [key,value] of Object.entries(attrs))el.setAttribute(key,String(value));return el;}
  function add(parent,tag,text,attrs){const el=node(tag,text,attrs);parent.append(el);return el;}
  function line(parent,label,value){const p=add(parent,'p');add(p,'strong',`${label}: `);
    p.append(document.createTextNode(value==null||value===''?'Unknown':String(value)));return p;}
  function sameVersion(a,b){return !!a&&!!b&&['tenantId','missionId','physicalId','logicalId','version','artifactType','digest']
    .every(key=>a[key]===b[key]);}
  function refText(ref){return ref?.restricted?'Protected record':ref
    ?`${ref.artifactType} v${ref.version} · ${ref.digest}`:'No record';}
  function summary(parent,title,build){const details=add(parent,'details');const trigger=add(details,'summary',title);
    const content=add(details,'div');build(content);
    const h=content.querySelector('h3,h4');if(h)h.tabIndex=-1;
    details.addEventListener('toggle',()=>{if(details.open&&h&&!content.contains(document.activeElement))h.focus();else if(!details.open&&
      details.contains(document.activeElement))trigger.focus();});return details;}
  function section(root,title){const part=add(root,'section',null,{'class':'atlas-section'});
    add(part,'h2',title);return part;}
  function status(value){return String(value||'Unknown').replace(/_/g,' ');}
  function metric(value){if(!value)return 'Unknown';
    if(value.state==='measured_zero')return `Measured zero ${value.unit} · ${value.period?.end||''}`;
    if(value.state==='measured_nonzero')return `${value.value} ${value.unit} · ${value.period?.end||''}`;
    return `${status(value.state)} · ${value.reason||'No measurement'}`;}
  function evidenceList(root,items){if(!items?.length){add(root,'p','No evidence available for this view.');return;}
    for(const e of items)summary(root,`${e.claim} · ${status(e.classification)} · ${status(e.checkProvenance)}`,body=>{
      add(body,'h3','Evidence detail');line(body,'Source',e.source);line(body,'Observed',e.observedAt);
      line(body,'Recorded',e.recordedAt);line(body,'Verdict',status(e.verdict));
      line(body,'Freshness',status(e.freshness));line(body,'Interpreted by',e.specialist);
      line(body,'Artifact',refText(e.artifactRef));line(body,'Limitations',(e.limitations||[]).join('; ')||'None stated');
      line(body,'Contradictions',(e.contradictions||[]).join('; ')||'None recorded');});}
  function getEvidence(model){const out=[];for(const group of Object.values(model.groups||{}))
    for(const row of group||[]){if(Array.isArray(row.evidence))out.push(...row.evidence);
      for(const f of row.findings||[])if(Array.isArray(f.evidence))out.push(...f.evidence);
      if(Array.isArray(row.sourceRefs))out.push(...row.sourceRefs);}
    return out;}
  function renderOpportunities(root,model){const panel=section(root,'SEO opportunities');
    // A mission stage alone cannot establish activity on an individual opportunity.
    const groups=[['Qualified',x=>x.decision==='qualified'],
      ['Needs review',x=>x.decision==='needs_review'],
      ['Rejected history',x=>x.decision==='rejected']];
    if(!model.opportunities.length)add(panel,'p','No Atlas opportunity is available in this view.');
    for(const [label,predicate] of groups){const rows=model.opportunities.filter(predicate);
      if(!rows.length)continue;add(panel,'h3',label);
      for(const o of rows)summary(panel,`${o.title} · ${status(o.decision)} · ${o.category}`,body=>{
        add(body,'h3',o.title);line(body,'Business objective',model.mission.objective);
        line(body,'Site or publication',o.siteOrPublication);line(body,'Destination',o.destination);
        line(body,'Priority',o.priority??'Not assigned');line(body,'Evidence reliability',o.evidenceReliability);
        line(body,'Commercial relevance',o.commercialRelevance);
        line(body,'Mission stage',status(o.missionStage));
        line(body,'Latest evidence date',o.latestEvidenceAt);if(o.blockingReason)line(body,'Blocking reason',o.blockingReason);
        line(body,'Next permitted action',o.nextAction);line(body,'Reason codes',o.reasonCodes.join(', '));
        line(body,'Unknowns',o.unknowns.join('; ')||'None recorded');
        line(body,'Artifact version',refText(o.ref));evidenceList(body,o.evidence);});}
  }
  function renderOrganic(root,model){const panel=section(root,'Organic collaboration');
    const g=model.groups;
    for(const b of g.briefs)summary(panel,`Atlas brief · ${b.topic} · v${b.ref.version}`,body=>{
      add(body,'h3','Exact Atlas brief');line(body,'Audience',b.audience);
      line(body,'Business objective',model.mission.objective);line(body,'Primary keyword',b.primaryKeyword);
      line(body,'Supporting keywords',b.supportingKeywords?.items?.join(', ')||'None recorded');
      line(body,'Keyword coverage',b.supportingKeywords?.coverage?.status);
      line(body,'Search intent',b.intent);line(body,'Competitive gaps',b.competitiveGaps?.items
        ?.map(x=>`${x.pageUrl}: ${x.gap}`).join('; ')||'None recorded');
      line(body,'Existing overlap',b.existingContentOverlap);line(body,'Editorial angle',b.editorialAngle);
      line(body,'Reader value',b.readerValue);line(body,'Internal links',b.internalLinks?.items
        ?.map(x=>x.url).join(', ')||'None recorded');line(body,'Proposed metadata',b.proposedMetadata?.description);
      line(body,'Destination',b.destination);line(body,'Unknowns',b.uncertainties.join('; ')||'None recorded');
      line(body,'Limitations',b.limitations.join('; ')||'None recorded');
      line(body,'Exact version',refText(b.ref));evidenceList(body,b.evidence);});
    for(const d of g.drafts)summary(panel,`Paige article · ${d.title} · v${d.ref.version}`,body=>{
      add(body,'h3','Paige article');line(body,'Editorial owner','Paige');
      body.setAttribute('data-draft-id',d.ref.physicalId);
      line(body,'Draft status',status(d.completion));line(body,'Version',refText(d.ref));
      const outline=add(body,'nav',null,{'aria-label':'Article headings'});
      const headingNodes=[];
      for(const [index,h] of d.headings.entries()){const link=add(outline,'button',h.text,{'type':'button'});
        link.addEventListener('click',()=>headingNodes[index]?.focus());}
      for(const [index,h] of d.headings.entries())headingNodes.push(add(body,'h4',h.text,{
        'data-passage-anchor':h.anchor||`heading-${index}`,'tabindex':'-1'}));
      add(body,'article',d.body,{'class':'atlas-article','aria-label':'Exact Paige article',
        'tabindex':'-1','data-passage-anchor':'article-body'});
      line(body,'Metadata',`${d.metadata?.title||''} · ${d.metadata?.description||''}`);
      line(body,'Internal links',d.internalLinks?.map(x=>x.href).join(', ')||'None recorded');
      line(body,'Editorial limitations',d.editorialLimitations.join('; ')||'None recorded');
      evidenceList(body,d.sourceRefs);});
    for(const r of g.reviews)summary(panel,`Atlas SEO review · ${status(r.assessment)} · draft v${r.draftRef.version}`,body=>{
      add(body,'h3','Atlas SEO findings');line(body,'Reviewed exact draft',refText(r.draftRef));
      line(body,'Review version',refText(r.ref));
      for(const f of r.findings){const p=add(body,'div');add(p,'h4',`${status(f.severity)} · ${f.id}`);
        line(p,'Reason',f.reason);line(p,'Remedy',f.remedy);
        line(p,'Passage',f.passageAnchor||f.component);
        if(f.passageAnchor){const jump=add(p,'button','Go to reviewed passage',{'type':'button',
          'aria-label':`Go to passage ${f.passageAnchor} in reviewed draft v${r.draftRef.version}`});
          jump.addEventListener('click',()=>{const target=Array.from(panel.querySelectorAll('[data-draft-id]'))
            .find(el=>el.getAttribute('data-draft-id')===r.draftRef.physicalId);
            if(!target)return;const details=target.closest('details');if(details)details.open=true;
            const passage=Array.from(target.querySelectorAll('[data-passage-anchor]'))
              .find(el=>el.getAttribute('data-passage-anchor')===f.passageAnchor)
              ||target.querySelector('article');passage?.focus();});}
        const disposition=g.dispositions.filter(x=>sameVersion(x.reviewRef,r.ref))
          .flatMap(x=>x.items||[]).find(x=>x.findingId===f.id&&sameVersion(x.reviewedDraftRef,r.draftRef));
        line(p,'Paige disposition',disposition?`${status(disposition.decision)} · ${disposition.rationale} · Paige · ${disposition.decidedAt}`:'Unresolved');
        evidenceList(p,f.evidence);}
      if(!r.findings.length)add(body,'p','No findings recorded for this reviewed version.');});
    if(!g.briefs.length&&!g.drafts.length&&!g.reviews.length)add(panel,'p','No organic collaboration artifact is recorded.');
    const families=new Map();
    for(const draft of g.drafts){
      if(!families.has(draft.ref.logicalId))families.set(draft.ref.logicalId,[]);
      families.get(draft.ref.logicalId).push(draft);
    }
    for(const versions of families.values())
      renderCompare(panel,versions.sort((a,b)=>a.ref.version-b.ref.version),g.reviews,model.packages);
  }
  function renderCompare(panel,drafts,reviews,packages){if(drafts.length<2)return;
    const box=add(panel,'div');add(box,'h3','Article version comparison');
    const previous=add(box,'select',null,{'aria-label':'Previous article version'});
    const current=add(box,'select',null,{'aria-label':'Current article version'});
    for(const [i,d] of drafts.entries()){add(previous,'option',`v${d.ref.version} · ${d.createdAt}`,{'value':i});
      add(current,'option',`v${d.ref.version} · ${d.createdAt}`,{'value':i});}
    current.value=String(drafts.length-1);previous.value='0';
    const switcher=add(box,'button','Show previous',{'type':'button'});
    const display=add(box,'div',null,{'aria-live':'polite'});let showingCurrent=false;
    const update=()=>{display.replaceChildren();const before=drafts[Number(previous.value)],after=drafts[Number(current.value)];
      if(!before||!after)return;
      const shown=showingCurrent?after:before;
      add(display,'h4',`${showingCurrent?'Current':'Previous'} · v${shown.ref.version}`);
      line(display,'Title',shown.title);line(display,'Metadata',JSON.stringify(shown.metadata));
      line(display,'Headings',shown.headings.map(x=>x.text).join(' / '));
      add(display,'article',shown.body,{'class':'atlas-article'});
      line(display,'Internal links',shown.internalLinks.map(x=>x.href).join(', ')||'None');
      const carry=packages.some(p=>p.packageType==='publication'&&p.applicable&&p.reviewBasis==='cosmetic carry-forward'
        &&p.bindings.some(r=>r.role==='article'&&sameVersion(r,shown.ref))
        &&p.bindings.some(r=>r.role==='review_applicability'));
      line(display,'Review applicability',reviews.some(r=>sameVersion(r.draftRef,shown.ref))
        ?'Direct Atlas review recorded':carry?'Validated Max carry-forward bound in current package'
          :'Fresh Atlas review required unless Max records valid carry-forward');
      const changed=[];
      for(const [label,a,b] of [['Title',before.title,after.title],
        ['Metadata',before.metadata,after.metadata],['Headings',before.headings,after.headings],
        ['Body',before.body,after.body],['Internal links',before.internalLinks,after.internalLinks]])
        if(JSON.stringify(a)!==JSON.stringify(b))changed.push(label);
      line(display,'Change summary',changed.length?`${changed.join(', ')} changed. Materiality requires authoritative review.`
        :'No visible field change; inspect both exact digests.');
      line(display,'Exact version',refText(shown.ref));
      switcher.textContent=showingCurrent?'Show previous':'Show current';};
    previous.addEventListener('change',update);current.addEventListener('change',update);
    switcher.addEventListener('click',()=>{showingCurrent=!showingCurrent;update();});update();
  }
  function renderEarned(root,model){const panel=section(root,'Earned-link collaboration');const g=model.groups;
    for(const q of g.qualifications)summary(panel,`Publication · ${q.title} · ${status(q.decision)}`,body=>{
      add(body,'h3','Editorial placement');line(body,'Audience',q.audience);
      line(body,'Target',q.destination);line(body,'Payment terms',q.paymentTerms);
      line(body,'Spam checks',q.spamChecks?.join('; '));line(body,'Reason',q.reasonCodes.join('; '));
      evidenceList(body,q.evidence);});
    for(const c of g.contacts)summary(panel,`Scout contact · ${status(c.verification)} · ${c.kind}`,body=>{
      add(body,'h3','Scout investigation');line(body,'Verification',status(c.verification));
      line(body,'Investigated route',c.kind==='official_publication_route'?'Official publication route':'Named person');
      line(body,'Verified at',c.verifiedAt);line(body,'Coverage',c.investigationCoverage);
      line(body,'Identity',c.detailRestricted?'Protected':c.name||'No named person');
      line(body,'Affiliation',c.detailRestricted?'Protected':c.affiliation);
      line(body,'Professional route',c.detailRestricted?'Protected':c.professionalRouteRef);
      line(body,'Deliverability','Separate Emmett assessment required');
      line(body,'Contact authorization','Separate Max policy decision required');
      if(!c.detailRestricted)evidenceList(body,c.evidence);});
    for(const p of g.pitches)summary(panel,`Paige pitch · v${p.ref.version}`,body=>{
      add(body,'h3','Exact Paige outreach');line(body,'Editorial owner','Paige');
      line(body,'Subject',p.subject);add(body,'p',p.body,{'class':'atlas-article'});
      line(body,'Call to action',p.cta);line(body,'Personalization',p.personalizationRationale);
      line(body,'Recipient',p.recipient);line(body,'Target',p.targetUrl);line(body,'Version',refText(p.ref));});
    for(const c of g.contributions)summary(panel,`Paige contribution · ${c.kind}`,body=>{
      add(body,'h3','Editorial contribution');line(body,'Reader value',c.readerValue);
      add(body,'article',c.content,{'class':'atlas-article'});line(body,'Version',refText(c.ref));});
    for(const item of g.preparations||[])summary(panel,`Emmett preparation · ${status(item.status)}`,body=>{
      line(body,'Recorded',item.createdAt);line(body,'Version',refText(item.ref));
      add(body,'p','Historical preparation only. No permission to queue or send.');});
    for(const a of g.assessments)summary(panel,`Emmett assessment · ${status(a.governorObservation)}`,body=>{
      add(body,'h3','Dated preparation assessment');line(body,'Observed at',a.assessedAt);
      line(body,'Infrastructure',a.infrastructure);line(body,'Capacity',a.capacity);
      line(body,'Pacing',a.pacing);line(body,'Restrictions',a.restrictions.join('; ')||'None recorded');
      line(body,'Blocked reasons',a.blockingReasons.join('; ')||'None recorded');
      line(body,'Send permission','This assessment is not future send authorization.');});
    if(!g.qualifications.length&&!g.contacts.length&&!g.pitches.length&&!g.assessments.length&&!g.preparations?.length)
      add(panel,'p','No earned-link collaboration artifact is recorded.');
  }
  function renderApprovals(root,model,onDecision,announce){const panel=section(root,'Exact approval packages');
    if(!model.packages.length)add(panel,'p','No sealed approval package is recorded.');
    for(const p of model.packages)summary(panel,`${p.packageType} package · ${status(p.approvalStatus)}`,body=>{
      add(body,'h3',`Exact ${p.packageType} review`);line(body,'Package digest',p.digest);
      const currentStatus=line(body,'Status',status(p.approvalStatus));
      if(p.approvalEventId)line(body,'Approval event',p.approvalEventId);
      if(p.reviewBasis)line(body,'Review basis',status(p.reviewBasis));
      line(body,'Blockers',p.blockers.join('; ')||'None recorded');
      if(p.packageType==='publication'){
        line(body,'Article',p.title);line(body,'Metadata',JSON.stringify(p.metadata));
        line(body,'Site',p.siteId);line(body,'Path',p.path);line(body,'Canonical',p.canonicalUrl);
        line(body,'Internal links',p.internalLinkPlan.map(x=>x.targetUrl).join(', ')||'None');
        if(p.boundArticle)add(body,'article',p.boundArticle.body,{'class':'atlas-article',
          'aria-label':'Exact approved Paige article'});
      }else{line(body,'Publication',p.publicationUrl);line(body,'Recipient',p.recipient);
        line(body,'Sender',p.sender);line(body,'Target',p.targetUrl);
        line(body,'Assessment date',p.assessmentObservedAt);
        line(body,'Contact authorization',p.contactAuthorization);
        line(body,'Restrictions',p.contactRestrictions.join('; ')||'None recorded');
        if(p.boundPitch){line(body,'Exact Paige subject',p.boundPitch.subject);
          add(body,'p',p.boundPitch.body,{'class':'atlas-article'});
          line(body,'Exact Paige CTA',p.boundPitch.cta);}}
      line(body,'Bound versions',p.bindings.map(refText).join(' | '));
      if(!p.reviewContentPresent)line(body,'Review blocker','Bound work product unavailable in this authorized view');
      add(body,'p',p.consequence);
      if(!p.canDecide){add(body,'p','Inspection only. No decision authority for this package.');return;}
      const approve=add(body,'button',p.consequence,{'type':'button'});approve.disabled=!p.approvalReady;
      const decline=add(body,'button','Decline exact package',{'type':'button'});
      decline.disabled=!p.canDecline;
      for(const [button,decision] of [[approve,'approved_for_internal_handoff'],[decline,'declined']])
        button.addEventListener('click',async()=>{
          if(!root.isConnected||!global.confirm(`${decision==='declined'?'Decline this package?':p.consequence} ${p.title||p.publicationUrl} · ${p.path||p.targetUrl} · ${p.digest}. Continue?`))return;
          for(const control of panel.querySelectorAll('button'))control.disabled=true;
          announce('Recording decision…');
          try{
            const saved=await onDecision({packageRef:p.ref,expectedDigest:p.digest,decision,
              confirmed:true,confirmation:model.confirmation});
            if(!root.isConnected)return;
            if(!sameVersion(saved?.packageRef,p.ref)||saved.decision!==decision||p.digest!==p.ref.digest
              ||saved.ref?.artifactType!=='max.approval_decision'||saved.ref.tenantId!==p.ref.tenantId
              ||saved.ref.missionId!==p.ref.missionId||!saved.ref.digest||saved.execution!=='unverified')throw Error();
            const label=decision==='declined'?'Declined':'Approved for internal handoff';
            body.closest('details').querySelector('summary').textContent=`${p.packageType} package · ${label}`;
            currentStatus.lastChild.textContent=label;
            line(body,'Recorded decision',refText(saved.ref));
            announce(`${label}. No publication or outreach has occurred. Reopen the mission before another decision.`);
          }catch{announce('Decision outcome unconfirmed. Reopen the mission to inspect the recorded status before retrying.');}
        });});
  }
  function recordDetails(body,row){
    if(!row.snapshotDigest)return;
    line(body,'Selected version',refText(row.ref));
    line(body,'Subject',refText(row.subjectRef));
    line(body,'Source reference',row.sourceId);
    line(body,'Source snapshot',row.snapshotDigest);
    line(body,'Observed',row.observedAt);
    line(body,'Recorded',row.recordedAt);
    if(row.period)line(body,'Measurement window',`${row.period.start} to ${row.period.end} · ${row.period.timezone}`);
    if(!row.support.length)add(body,'p','Supporting evidence unavailable.');
    for(const e of row.support)line(body,`Evidence ${e.evidenceId}`,
      `${status(e.classification)} · ${status(e.checkProvenance)} · observed ${e.observedAt} · recorded ${e.recordedAt}`);
    if(row.comparison){
      const c=row.comparison;
      if(typeof c==='string')add(body,'p',c);
      else line(body,`Change in ${c.metric}`,`${c.delta>0?'+':''}${c.delta} from ${refText(c.prior)}`);
    }
    line(body,'Limitations',row.limitations.join('; ')||'None recorded');
  }
  function metricLine(body,name,value){
    line(body,name,metric(value));
    if(value?.evidenceIds?.length)line(body,'Supporting evidence',value.evidenceIds.join(', '));
  }
  function renderMeasurement(root,model){const panel=section(root,'Verification, outcomes and learning');const g=model.groups;
    add(panel,'h3','Atlas · SEO verification');
    add(panel,'p','Dated observations only. The latest selected record may be historical.');
    if(!g.verifications.length)add(panel,'p','Page and link verification unavailable for this view.');
    for(const v of g.verifications)summary(panel,`${v.history||'Dated'} · ${v.kind} check · ${v.observedAt}`,body=>{
      add(body,'h3','Dated verification');line(body,'Reported claim',refText(v.reportedClaimRef));
      line(body,'Requested URL',v.requestedUrl);line(body,'Observed page',v.resolvedUrl);
      if(v.kind==='organic')line(body,'Canonical',v.canonical);
      else {
        line(body,'Source publication',v.publication);line(body,'Intended target',v.intendedTarget);
        line(body,'Actual target',v.targetUrl);line(body,'Link rel',v.relAttributes?.join(', ')||'Unknown');
      }
      for(const [name,check] of Object.entries(v.checks))if(check){
        line(body,({linkPresence:'Placement',targetCheck:'Target match',sourceCheck:'Source page',
          canonicalCheck:'Canonical match'})[name]||status(name),
          `${status(check.verdict)} · ${status(check.checkProvenance)} · ${check.checkedAt||'not checked'}`);
        if(check.evidenceIds?.length)line(body,'Supporting evidence',check.evidenceIds.join(', '));
      }
      line(body,'Contradictions',v.contradictions.map(status).join('; ')||'None recorded');
      if(!v.snapshotDigest)line(body,'Version',refText(v.ref));
      recordDetails(body,v);});
    if(!g.visibility.length)add(panel,'p','Search visibility unavailable for this view.');
    for(const v of g.visibility)summary(panel,`${v.history||'Dated'} · Search visibility · ${v.queryOrCluster} · ${v.period.end}`,body=>{
      add(body,'h3','Dated search observation');line(body,'Scope',`${v.geography||'Unknown'} · ${v.device||'Unknown'}`);
      for(const key of ['position','impressions','clicks','ctr'])metricLine(body,status(key),v[key]);
      recordDetails(body,v);});
    add(panel,'h3','Rex · Commercial measurements');
    if(!g.outcomes.length)add(panel,'p','Traffic and conversions unavailable for this view.');
    for(const o of g.outcomes)summary(panel,`${o.history||'Dated'} · Rex ${o.kind} outcome · ${o.period.end}`,body=>{
      add(body,'h3','Dated Rex measurement');metricLine(body,'Sessions',o.sessions);
      metricLine(body,'Qualified activity',o.qualifiedActivity);
      if(o.completeness)line(body,'Coverage',status(o.completeness));
      if(!o.conversions.length)add(body,'p','Conversion measurements unavailable.');
      if(!o.commercialOutcomes.length)add(body,'p','Commercial outcomes unavailable.');
      for(const c of [...o.conversions,...o.commercialOutcomes]){
        metricLine(body,c.count?`Conversion ${c.definitionId}`:`Commercial ${c.kind}`,c.count||c.value);
        line(body,'Attribution method',status(c.attributionMethod));
        if(c.confirmationId)line(body,'Confirmation evidence',c.confirmationId);
        if(c.limitations?.length)line(body,'Attribution limitations',c.limitations.join('; '));
      }
      if(!o.snapshotDigest)line(body,'Limitations',o.limitations.join('; ')||'None recorded');
      recordDetails(body,o);});
    for(const l of g.learnings)summary(panel,`Advisory learning · ${status(l.level)}`,body=>{
      add(body,'h3','Evidence-backed recommendation');line(body,'Statement',l.statement);
      line(body,'Confidence',l.confidence);line(body,'Alternative explanations',l.alternativeExplanations.join('; '));
      line(body,'Supporting records',l.supportingRefs.map(refText).join(' | '));
      line(body,'Contradicting records',l.contradictingRefs.map(refText).join(' | ')||'None recorded');
      line(body,'Effect','Advisory only; Max decides future work.');});
    if(!g.verifications.length&&!g.visibility.length&&!g.outcomes.length&&!g.learnings.length)
      add(panel,'p','No later verification or measurement is recorded. Unknown is not zero.');
  }
  function renderTimeline(root,model){const panel=section(root,'Mission history');
    if(!model.history.length){add(panel,'p','No authorized audit history available.');return;}
    const list=add(panel,'ol');for(const e of model.history){const li=add(list,'li');
      add(li,'span',`${e.at} · ${e.actor} · ${status(e.kind)} · ${e.reason}`);
      summary(li,'Authoritative event reference',body=>{add(body,'h3','Audit reference');
        line(body,'Event ID',e.eventId);line(body,'Related versions',e.relatedRefs.map(refText).join(' | '));});}}
  function mount(root,{load,onDecision}){
    if(!root||typeof load!=='function'||typeof onDecision!=='function')throw Error('atlas_panel_dependencies_required');
    root.classList.add('atlas-mission');root.replaceChildren();
    const live=add(root,'p','Loading Atlas mission review…',{'role':'status','aria-live':'polite'});
    const announce=(value)=>{live.textContent=value;};
    const ready=Promise.resolve().then(load).then(model=>{root.replaceChildren();root.append(live);
      announce('Atlas mission review loaded.');
      const header=section(root,'Max mission · Atlas contributions');
      if(model.inspections){
        for(const item of model.inspections){
          line(header,'Package inspection',item.applicable?'Applicable':status(item.reason));
          if(item.packageRef)line(header,'Exact version',refText(item.packageRef));
        }
        add(header,'p','Package inspection only. Execution is unverified.');
        return model;
      }
      line(header,'Business objective',model.mission.objective);line(header,'Durable state',status(model.mission.stage));
      line(header,'Last visible event',model.mission.lastDurableEventId||'No event visible');
      if(model.contributors?.length){
        summary(header,'Recorded specialist contributions',body=>{
          add(body,'h3','Historical contributions');
          add(body,'p','These records do not establish current activity.');
          for(const item of model.contributors)line(body,item.actor,
            `${status(item.type)} ${item.version?'v'+item.version:''} · ${item.at||'Date unknown'}`);
        });
      }
      renderOpportunities(root,model);const evidence=section(root,'Evidence inspector');
      evidenceList(evidence,getEvidence(model));renderOrganic(root,model);renderEarned(root,model);
      renderApprovals(root,model,onDecision,announce);renderMeasurement(root,model);
      renderTimeline(root,model);return model;
    }).catch(()=>{root.replaceChildren();root.append(live);
      announce('Atlas review unavailable. No decision was recorded.');throw Error('atlas_review_unavailable');});
    return {ready,announce};
  }
  // The offline host owns mission selection. Its existing workspace content stays mounted.
  const active=new WeakMap();
  function attach(host,{tenantId,missionId,load,onDecision,onClose}){
    if(!host?.matches('#workspacePanel[data-component="missionWorkspace"]')||!tenantId||!missionId)
      throw Error('atlas_mission_host_required');
    active.get(host)?.();
    const root=add(host,'div',null,{'aria-label':'Atlas mission review','role':'region'});
    const current=()=>active.get(host)===close&&root.isConnected;
    function close(){
      if(active.get(host)!==close)return;
      active.delete(host);root.remove();
      document.removeEventListener('pulseforge:tenant-changed',close);
      onClose?.();
    }
    active.set(host,close);
    document.addEventListener('pulseforge:tenant-changed',close);
    const view=mount(root,{load:async()=>{
      const result=await load();
      if(!current()||result.mission.tenantId!==tenantId||result.mission.missionId!==missionId
        ||[...Object.values(result.groups||{}).flat(),...result.packages||[],...result.inspections||[]]
          .some(item=>{const ref=item.ref||item.packageRef;return ref&&(ref.tenantId!==tenantId||ref.missionId!==missionId);}))
        throw Error('atlas_mission_changed');
      return result;
    },onDecision:async command=>{
      if(!current()||command.packageRef.tenantId!==tenantId||command.packageRef.missionId!==missionId)
        throw Error('atlas_mission_changed');
      const result=await onDecision(command);
      if(!current())throw Error('atlas_mission_changed');
      return result;
    }});
    return {ready:view.ready,close};
  }
  global.AtlasMissionPanel={mount,attach};
})(typeof window!=='undefined'?window:globalThis);
