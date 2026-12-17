'use strict';
const assert=require('node:assert/strict');
const test=require('node:test');
const {releaseRevision}=require('../scripts/scoutCandidateMaturityImport.cjs');
const SHA='5af8ae8588dca35215c02a6efb41b8311b77de39';
const OTHER='a9661843ceccb0dbb1cb162a709c49a475dea438';
const noGit=()=>{throw Error('not a git repository');};
const git=sha=>()=>`${sha}\n`;

test('Render commit identifies packaged deployment without .git',()=>{
  assert.equal(releaseRevision({RENDER_GIT_COMMIT:SHA},noGit),SHA);
});
test('matching Render and Git identities are accepted',()=>{
  assert.equal(releaseRevision({RENDER_GIT_COMMIT:SHA},git(SHA)),SHA);
});
test('conflicting Render and Git identities fail closed',()=>{
  assert.throws(()=>releaseRevision({RENDER_GIT_COMMIT:SHA},git(OTHER)),/import_release_revision_conflict/);
});
test('invalid or conflicting platform identifiers cannot fall back to Git',()=>{
  assert.throws(()=>releaseRevision({RENDER_GIT_COMMIT:'short'},git(SHA)),/import_release_revision_unavailable/);
  assert.throws(()=>releaseRevision({RENDER_GIT_COMMIT:SHA,RAILWAY_GIT_COMMIT_SHA:OTHER},git(SHA)),/import_release_revision_unavailable/);
});
test('Git checkout remains supported outside Render',()=>{
  assert.equal(releaseRevision({},git(SHA)),SHA);
  assert.throws(()=>releaseRevision({},noGit),/import_release_revision_unavailable/);
  assert.throws(()=>releaseRevision({},git('short')),/import_release_revision_unavailable/);
});
