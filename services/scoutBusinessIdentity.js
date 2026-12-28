'use strict';

// A collision is a reason to withhold work, never a canonical candidate
// ID. Only the ticket store derives that ID from the provider reference.
const I=require('./scoutIntakeIdentity');
const {parse,compareSites}=require('./scoutPremises');
const {ownershipDomain}=require('./governedOutboundStore');

function companyOf(raw) {
  const location=raw.location || raw.address || raw.formattedAddress;
  const label=typeof raw.company==='string' && raw.company || raw.name || raw.companyName || raw.displayName?.text;
  const name=I.displayName(label,location);
  const website=raw.website_url || raw.website || raw.websiteUri;
  return {name,location,domain:ownershipDomain(raw.domain || website),website};
}

function profile(raw) {
  const company=companyOf(raw);
  const name=I.name(company.name,company.location);
  const {domain,location}=company;
  if(!name || !domain?.includes('.')) return null;
  const site=parse(location);
  const organization=JSON.stringify([name,domain]);
  const building=site && JSON.stringify([name,domain,site.base,site.municipality,site.state,site.zip]);
  return {name,domain,organization,site,building};
}

// Only compare occupancies within a single full name, domain and
// numbered street/locality. Partial evidence does not connect siblings
// transitively. A suite omitted on one side cannot prove a new site.
function businessIndex() {
  const buildings=new Map();
  function add(facts,record) {
    if(!facts?.building) return;
    let sites=buildings.get(facts.building);
    if(!sites) buildings.set(facts.building,sites=new Map());
    const key=JSON.stringify([facts.site.key,facts.site.extension]);
    if(!sites.has(key)) sites.set(key,{site:facts.site,records:new Set()});
    sites.get(key).records.add(record);
  }
  function *matches(facts) {
    const sites=buildings.get(facts?.building);
    if(!sites) return;
    for(const {site,records} of sites.values()) {
      const relation=compareSites(facts.site,site);
      if(relation!=='distinct') yield {relation,records};
    }
  }
  return {add,matches};
}
module.exports={companyOf,profile,businessIndex};
