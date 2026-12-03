#!/usr/bin/env node
'use strict';

/**
 * Alias entry for Anchor replacement canary review on Render (Tenant 10).
 *
 *   node scripts/engineering/postDeployShadowRolloutComplete.cjs --confirm-production
 *
 * Canonical implementation: replacementCanaryReviewOrchestrator.cjs (same argv).
 */

const path = require('node:path');
const { execFileSync } = require('node:child_process');

const orchestrator = path.join(__dirname, 'replacementCanaryReviewOrchestrator.cjs');
const childArgv = [orchestrator, ...process.argv.slice(2)];

if (!process.argv.includes('--confirm-production')) {
  console.log(`Refusing without --confirm-production.

Usage:
  node scripts/engineering/postDeployShadowRolloutComplete.cjs --confirm-production

Same as:
  node scripts/engineering/replacementCanaryReviewOrchestrator.cjs --confirm-production
`);
  process.exit(2);
}

execFileSync(process.execPath, childArgv, { stdio: 'inherit', env: process.env });