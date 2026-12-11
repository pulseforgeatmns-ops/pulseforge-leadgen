'use strict';

function invalid(field) { const e=new Error(`Invalid Sketch source bundle: ${field}`); e.code='sketch_source_invalid'; throw e; }
function parseRenderSource(bytes, profile) {
  if (!Buffer.isBuffer(bytes) || bytes.length>profile.maxSourceBytes) invalid('bytes');
  let input; try { input=JSON.parse(bytes.toString('utf8')); } catch { invalid('json'); }
  if (!input || typeof input!=='object' || Array.isArray(input)
    || Object.keys(input).sort().join(',')!=='pages,schemaVersion' || input.schemaVersion!=='sketch.render.source.v1') invalid('schemaVersion');
  if (!Array.isArray(input.pages) || !input.pages.length || input.pages.length>profile.maxPages) invalid('pages');
  const pages=new Map();
  for(const page of input.pages) {
    if (!page || typeof page!=='object' || Array.isArray(page) || Object.keys(page).sort().join(',')!=='html,path') invalid('page');
    if (typeof page.path!=='string' || !/^\/(?:[a-zA-Z0-9_-]+\/)*?(?:[a-zA-Z0-9_-]+)?$/.test(page.path)
      || page.path.includes('//') || pages.has(page.path)) invalid('page.path');
    if (typeof page.html!=='string' || !page.html.trim() || Buffer.byteLength(page.html)>profile.maxSourceBytes) invalid('page.html');
    pages.set(page.path,page.html);
  }
  if (!pages.has('/')) invalid('pages.root');
  return pages;
}
module.exports={parseRenderSource};
