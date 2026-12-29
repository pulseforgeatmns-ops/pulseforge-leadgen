'use strict';
const {execFileSync} = require('node:child_process');
const {TextDecoder} = require('node:util');

// No checkout or shell interpolation of pushed filenames. Detect files on both
// sides of a rename, even if an intermediate commit then undoes the change.
function files(before, after, mode='push', cwd=process.cwd()) {
  for (const rev of [before,after]) {
    if (!/^[a-f0-9]{40}$/.test(rev || '') || /^0+$/.test(rev)) throw Error('missing or malformed revision');
  }
  const git = (...args) => execFileSync('git',args,{cwd,stdio:['ignore','pipe','pipe'],maxBuffer:16*1024*1024});
  if (mode==='push') git('merge-base','--is-ancestor',before,after);
  const bytes = mode==='push'
    ? git('log','--format=','--name-only','--no-renames','--diff-merges=first-parent','-z',before+'..'+after,'--')
    : git('diff','--no-renames','--name-only','-z',before+'...'+after,'--');
  const paths = new TextDecoder('utf-8',{fatal:true}).decode(bytes).split('\0').filter(Boolean);
  if (paths.some(file=>/[\x00-\x1f\\]/.test(file) || file.trim()!==file)) throw Error('ambiguous path');
  return [...new Set(paths)].sort();
}
module.exports = {files};
