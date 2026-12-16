'use strict';
const { test, describe, before } = require('node:test');
const assert = require('node:assert/strict');
const { createMissionReview } = require('../services/atlasMissionReview');
module.exports = ({
  getFixture,
  organicFixture,
  earnedFixture,
  input,
  execute,
  grant,
  invoke,
  write,
  evidence,
  guard,
}) => {
  describe('Stage E offline workspace', () => {
    let selection, pkg, scope, review, admin, reader, objective;
    const permissions = [
      'atlas.mission.read',
      'atlas.paige.read',
      'atlas.evidence.read',
      'atlas.contact.summary.read',
      'atlas.emmett.read',
      'atlas.approval.publication',
      'atlas.approval.outreach',
      'atlas.contact.detail.read',
      'atlas.audit.read',
      'atlas.measurement.read',
    ];
    const runMaxDecision = async (cmd, sid, actorId) =>
      invoke(await grant(cmd, { approverId: actorId }), cmd, sid);
    const factory = (changes = {}) =>
      createMissionReview({
        reader,
        resolveSelection: ({ actorId }) => ({
          ...scope,
          actorId,
          objectiveRef: objective,
          permissions,
          selection,
        }),
        runMaxDecision,
        ...changes,
      });
    const approve = (model) => ({
      packageRef: model.packages[0].ref,
      decision: 'approved_for_internal_handoff',
      expectedDigest: pkg.digest,
      confirmed: true,
      confirmation: model.confirmation,
    });
    before(async () => {
      ({ scope, reader, objective, admin } = getFixture());
      const f = await organicFixture(true),
        g = await earnedFixture();
      pkg = (
        await execute('organic', 'sealPackage', {
          articleRef: f.draft.ref,
          reviewRef: f.reviewed.ref,
          dispositionsRef: f.resolved.ref,
          input: input(),
        })
      ).ref;
      const outreach = (await execute('earned', 'sealPackage', { refs: g.refs, input: input() })).ref;
      const audit = (
        await admin.query(
          "SELECT physical_id FROM atlas_artifact_versions WHERE artifact_type='max.mission_audit_event' AND canonical_json::jsonb->'payload'->>'kind'='package_sealed' AND position($1 in canonical_json::text)>0 LIMIT 1",
          [pkg.physicalId],
        )
      ).rows[0];
      const auditRef = (await getFixture().store.read(scope, audit.physical_id)).ref;
      const period = {
        start: '2026-12-01T00:00:00.000Z',
        end: '2026-12-11T00:00:00.000Z',
        timezone: 'UTC',
        sourceWindowDefinition: 'days',
      };
      const absent = { state: 'unavailable', reason: 'private@example.test', unit: 'count', sourceRefs: [] };
      const zero = {
        state: 'measured_zero',
        value: 0,
        period,
        unit: 'count',
        definitionId: 'sessions',
        sourceRefs: [evidence()],
      };
      const outcome = await write(
        'rex.outcome_observation',
        'rex',
        {
          subjectRef: f.draft.ref,
          kind: 'organic',
          canonicalPageOrTarget: 'https://example.test/guide',
          source: 'fixture',
          period,
          sessions: zero,
          qualifiedActivity: absent,
          conversions: [],
          commercialOutcomes: [],
          completeness: 'partial',
          unknownFields: ['qualifiedActivity'],
          limitations: [],
        },
        [f.draft.ref],
      );
      const visibility = await write(
        'atlas.search_visibility_observation',
        'atlas',
        {
          pageRef: f.draft.ref,
          queryOrCluster: 'Guide',
          source: 'fixture',
          period,
          position: absent,
          clicks: zero,
          impressions: absent,
          ctr: absent,
          comparabilityKey: 'one',
          limitations: [],
        },
        [f.draft.ref],
      );
      selection = {
        outcomes: [outcome],
        visibility: [visibility],
        pitches: [g.pitch.ref],
        preparations: [g.prepared.prepared.ref],
        opportunities: [f.qualification, g.q],
        briefs: [f.briefSaved.ref],
        drafts: [f.draft.ref],
        reviews: [f.reviewed.ref],
        dispositions: [f.resolved.ref],
        qualifications: [g.q],
        contacts: [g.contact.ref],
        assessments: [g.prepared.assessment.ref],
        publicationPackages: [pkg],
        outreachPackages: [outreach],
        audits: [auditRef],
      };
      review = factory();
    });
    test('Stage E projects scoped, exact collaboration records and restricted Stage C inspections', async () => {
      const m = await review.open('manager', scope).load();
      assert.deepEqual(
        m.opportunities.map((o) => o.category),
        ['organic', 'earned_link'],
      );
      assert.equal(
        m.groups.drafts[0].body,
        (await getFixture().store.read(scope, selection.drafts[0].physicalId)).content.payload.body,
      );
      assert.equal(m.groups.reviews[0].draftRef.digest, selection.drafts[0].digest);
      assert.equal(m.groups.outcomes[0].sessions.value, 0);
      assert.equal(m.groups.visibility[0].position.state, 'unavailable');
      assert.equal(m.groups.preparations[0].status, 'prepared');
      assert.equal(m.groups.contacts[0].detailRestricted, true);
      assert.equal(m.groups.assessments[0].isFutureSendAuthorization, false);
      assert.equal(m.packages[0].approvalReady, true);
      assert.equal(m.packages[1].canDecide, false);
      assert.deepEqual(m.history, []);
      assert.doesNotMatch(
        JSON.stringify(m),
        /private@example|editor@journal|owner@example|professionalRouteRef|ownershipToken|journalEvent/,
      );
      assert.equal((await review.open('admin', scope).load()).history[0].kind, 'package_sealed');
      const limited = await factory({
        resolveSelection: ({ actorId }) => ({
          ...scope,
          actorId,
          objectiveRef: objective,
          permissions: ['atlas.mission.read'],
          selection,
        }),
      })
        .open('manager', scope)
        .load();
      assert.deepEqual(limited.groups.outcomes, []);
      assert.deepEqual(limited.groups.drafts, []);
      const client = await review.open('client', scope).load();
      assert.equal(client.inspections.length, 2);
      assert.doesNotMatch(JSON.stringify(client), /draft|editor@|objective|confirmation|history/);
    });
    test('Stage E refuses forged authority, revoked access, stale selections and changed scope', async () => {
      for (const change of [{ tenantId: '11' }, { missionId: 'other' }])
        await assert.rejects(review.open('manager', { ...scope, ...change }).load(), /unavailable/);
      let handle = review.open('manager', scope);
      for (const change of [
        { confirmed: false },
        { actor: 'admin' },
        { expectedDigest: 'wrong' },
        { confirmation: 'reused' },
      ]) {
        const m = await handle.load();
        await assert.rejects(handle.decide({ ...approve(m), ...change }), /unconfirmed/);
      }
      const m = await handle.load();
      handle.close();
      await assert.rejects(handle.decide(approve(m)), /unconfirmed/);
      await assert.rejects(handle.load(), /unavailable/);
      handle = review.open('manager', scope);
      const stale = await handle.load();
      await admin.query('UPDATE users SET active=false WHERE id=42');
      try {
        await assert.rejects(handle.decide(approve(stale)), /unconfirmed/);
      } finally {
        await admin.query('UPDATE users SET active=true WHERE id=42');
      }
      const original = selection.drafts;
      try {
        selection.drafts = [];
        assert.equal((await handle.load()).packages[0].approvalReady, false);
        selection.drafts = [{ ...original[0], version: 999 }];
        await assert.rejects(handle.load(), /unavailable/);
      } finally {
        selection.drafts = original;
      }
      const bad = factory({
        runMaxDecision: async (cmd) => ({ ref: { physicalId: cmd.data.input.physicalId } }),
      }).open('manager', scope);
      await assert.rejects(bad.decide(approve(await bad.load())), /unconfirmed/);
    });
    test('Stage E confirms a Max decision by immutable read-back, rejects repeats and recovers on reopen', async () => {
      const h = review.open('manager', scope),
        other = review.open('manager', scope);
      const request = approve(await h.load()),
        old = approve(await other.load());
      const puppeteer = require('puppeteer');
      const browser = await puppeteer.launch({
        pipe: true,
        headless: true,
        executablePath: process.env.CHROMIUM_PATH || '/usr/bin/chromium',
        args: ['--no-sandbox', '--disable-background-networking'],
      });
      let result;
      try {
        const page = await browser.newPage();
        const requests = [];
        await page.setRequestInterception(true);
        page.on('request', (r) => {
          requests.push(r.url());
          r.abort();
        });
        const html = require('node:fs').readFileSync(
          require.resolve('../public/acquisition-missions.html'),
          'utf8',
        );
        await page.setContent(html.match(/<section [^>]*id="workspacePanel"[^>]*><\/section>/)[0]);
        await page.addScriptTag({ path: require.resolve('../public/shared/atlas-mission-panel.js') });
        await page.exposeFunction('loadReview', () => h.load());
        await page.exposeFunction('record', async (cmd) => {
          result = await h.decide(cmd);
          return result;
        });
        await page.evaluate(async (scope) => {
          window.confirm = () => true;
          await AtlasMissionPanel.attach(document.querySelector('#workspacePanel'), {
            ...scope,
            load: window.loadReview,
            onDecision: window.record,
          }).ready;
          const button = [...document.querySelectorAll('button')].find((b) =>
            b.textContent.startsWith('Approve article'),
          );
          button.closest('details').open = true;
          button.focus();
        }, scope);
        await page.keyboard.press('Enter');
        await page.waitForFunction(
          () => document.querySelector('[role=status]').textContent.includes('Approved for internal handoff'),
          { timeout: 15000 },
        );
        assert.deepEqual(requests, []);
      } finally {
        await browser.close();
      }

      assert.equal(result.packageRef.digest, pkg.digest);
      assert.equal(result.execution, 'unverified');
      await assert.rejects(h.decide(request), /unconfirmed/);
      await assert.rejects(other.decide(old), /unconfirmed/);
      const reloaded = await review.open('manager', scope).load();
      assert.equal(reloaded.packages[0].approvalStatus, 'approved_for_handoff');
      assert.equal(reloaded.packages[0].approvalReady, false);
      assert.equal(guard.attempts(), 0);
    });
  });
};
