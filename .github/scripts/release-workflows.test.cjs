// Copyright (C) 2026 ScyllaDB
const {test} = require('node:test');
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {join} = require('node:path');
const {spawnSync} = require('node:child_process');
const yaml = require('js-yaml');

const root = join(__dirname, '../..');
const load = path => yaml.load(readFileSync(join(root, path), 'utf8'));
const workflows = ['release', 'release-dry-run'].map(name =>
  load(`.github/workflows/${name}.yml`));
const releasePr = load('.github/workflows/release-pr.yml');
const validation = load('.github/actions/release-validate/action.yml');
const preparation = load('.github/actions/release-prepare/action.yml');
const action = (job, name) => job.steps.find(step =>
  step.uses === `./.github/actions/${name}`);
const expanded = job => job.steps.flatMap(step => step.uses?.startsWith('./')
  ? load(`${step.uses}/action.yml`).runs.steps : [step]);

test('release entry points expose only their applicable inputs and steps', () => {
  const [release, dryRun] = workflows;
  // A merged release PR publishes; dispatch only recovers one by number.
  assert.deepEqual(release.on.push, {branches: ['master'], paths: ['pom.xml']});
  assert.deepEqual(Object.keys(release.on), ['push', 'workflow_dispatch']);
  assert.deepEqual(Object.keys(dryRun.on), ['workflow_dispatch']);
  assert.deepEqual(Object.keys(release.on.workflow_dispatch.inputs),
    ['pr']);
  assert.equal(release.on.workflow_dispatch.inputs.pr.required, true);
  assert.deepEqual(Object.keys(dryRun.on.workflow_dispatch.inputs),
    ['target-tag', 'release-version']);

  const drySteps = Object.values(dryRun.jobs).flatMap(expanded);
  const drySource = JSON.stringify(drySteps);
  for (const irrelevant of ['check-blockers.sh', 'github-release', 'git push',
    'action-send-mail', 'gh issue create', 'EMAIL_USERNAME', 'EMAIL_PASSWORD']) {
    assert.ok(!drySource.includes(irrelevant), irrelevant);
  }
  assert.ok(drySteps.some(step => step.run?.endsWith(' release-dry-run')));
  assert.ok(!expanded(release.jobs.release).some(step =>
    step.run?.endsWith(' release-dry-run')));
  assert.ok(expanded(release.jobs.release).some(step => step.run?.endsWith(' release')));
  for (const workflow of workflows) {
    assert.ok(!JSON.stringify(workflow).includes('inputs.dry-run'));
  }
});

test('project tests are mandatory in unsigned validation', () => {
  const [, dryRun] = workflows;
  const checks = releasePr.jobs.checks.steps;
  const prBuild = checks.find(step => step.name === 'Test and build without release credentials');
  assert.match(prBuild.run, /-Prelease -Dgpg.skip=true verify$/);
  assert.ok(!prBuild.if);
  assert.ok(!JSON.stringify(releasePr).includes('skipTests'));
  assert.ok(!Object.hasOwn(action(dryRun.jobs.validate, 'release-validate').with,
    'skip-tests'));
  assert.equal(validation.inputs['skip-tests'].default, 'false');
  const build = validation.runs.steps.find(step =>
    step.name === 'Validate target without release credentials');
  assert.equal(build.env.RELEASE_SKIP_TESTS, '${{ inputs.skip-tests }}');
  assert.match(build.run, /-Prelease -Dgpg.skip=true verify/);
  assert.ok(!build.if);
});

test('release PR validation is unprivileged and gates every check', () => {
  assert.deepEqual(Object.keys(releasePr.on), ['pull_request']);
  assert.deepEqual(releasePr.permissions, {contents: 'read', issues: 'read'});
  const {candidate, checks, validation: gate} = releasePr.jobs;
  assert.ok(!JSON.stringify(releasePr).includes('secrets.'));
  for (const job of Object.values(releasePr.jobs)) {
    assert.ok(!job.environment);
    assert.ok(!job.permissions);
  }
  assert.equal(candidate.steps[0].with.ref, '${{ github.event.pull_request.base.sha }}');
  assert.equal(checks.steps[0].with.ref, '${{ needs.candidate.outputs.target }}');
  assert.deepEqual(gate.needs, ['candidate', 'checks']);
  assert.match(gate.if, /^always\(\)/);
});

test('a merged PR is verified before approval and only its tag is published', () => {
  const {handoff, release} = workflows[0].jobs;
  assert.deepEqual(handoff.permissions, {actions: 'read', contents: 'read', 'pull-requests': 'read'});
  assert.ok(!handoff.environment);
  assert.ok(!JSON.stringify(handoff).includes('secrets.'));
  assert.equal(release.needs, 'handoff');
  assert.equal(release.if, "needs.handoff.outputs.release == 'true'");
  const prepare = action(release, 'release-prepare');
  assert.equal(prepare.with['target-tag'], 'release-pr');
  assert.equal(prepare.with['target-sha'], '${{ steps.landed.outputs.base }}');
  assert.equal(prepare.with['release-version'], '${{ steps.landed.outputs.version }}');
  const pushes = release.steps.filter(step => step.run?.includes('git push'));
  assert.equal(pushes.length, 1);
  assert.match(pushes[0].run, /^git push origin "refs\/tags\/\$VERSION"$/m);
  for (const job of [handoff, release]) {
    assert.equal(job.steps[0].with['persist-credentials'], false);
  }
});

test('dry run validates before approval', () => {
  const {validate, release} = workflows[1].jobs;
  assert.ok(!validate.environment);
  assert.ok(!JSON.stringify(validate).includes('secrets.'));
  assert.equal(validate.outputs['target-sha'], '${{ steps.target.outputs.target-sha }}');
  const validateCall = action(validate, 'release-validate');
  assert.equal(validateCall.id, 'target');
  assert.equal(validateCall.with['target-tag'], '${{ inputs.target-tag }}');
  assert.equal(validateCall.with['release-version'], '${{ inputs.release-version }}');
  assert.equal(release.needs, 'validate');
  const prepare = action(release, 'release-prepare');
  assert.equal(prepare.with['target-sha'], '${{ needs.validate.outputs.target-sha }}');
  assert.equal(prepare.with['target-tag'], '${{ inputs.target-tag }}');
  assert.equal(prepare.with['release-version'], '${{ inputs.release-version }}');
  for (const job of [validate, release]) {
    assert.deepEqual(job.permissions, {contents: 'read'});
    assert.equal(job.steps[0].with['persist-credentials'], false);
  }
  assert.equal(validation.outputs['target-sha'].value, '${{ steps.target.outputs.sha }}');
});

test('both entry points share preparation behind the release environment', () => {
  for (const {jobs} of workflows) {
    const {release} = jobs;
    assert.equal(release.environment, 'release');
    assert.deepEqual(release.concurrency,
      {group: 'connector-release', 'cancel-in-progress': false});
    const prepare = action(release, 'release-prepare');
    assert.equal(prepare.with['signing-private-key'], '${{ secrets.GPG_PRIVATE_KEY }}');
    assert.equal(prepare.with['signing-passphrase'], '${{ secrets.GPG_PASSPHRASE }}');
    assert.equal(prepare.with['sonatype-token-username'], '${{ secrets.SONATYPE_TOKEN_USERNAME }}');
    assert.equal(prepare.with['sonatype-token-password'], '${{ secrets.SONATYPE_TOKEN_PASSWORD }}');
    assert.equal(release.steps[0].with.ref, '${{ github.sha }}');
    const logs = release.steps.filter(step => step.uses?.startsWith('actions/upload-artifact@'));
    assert.deepEqual(logs.map(step => step.with.path),
      ['${{ runner.temp }}/release-logs/stdout.log', '${{ runner.temp }}/release-logs/stderr.log']);
    assert.ok(logs.every(step => step.if === 'always()'));
  }
});

test('shared actions use pinned dependencies and valid bash without shell input interpolation', () => {
  for (const composite of [validation, preparation]) {
    assert.equal(composite.runs.using, 'composite');
    for (const step of composite.runs.steps) {
      if (step.uses) assert.match(step.uses, /@[0-9a-f]{40}$/);
      if (step.run) {
        assert.equal(step.shell, 'bash');
        assert.ok(!step.run.includes('${{'), step.name);
        const parsed = spawnSync('bash', ['-n'], {input: step.run, encoding: 'utf8'});
        assert.equal(parsed.status, 0, `${step.name}: ${parsed.stderr}`);
      }
    }
  }
  const steps = preparation.runs.steps;
  const position = name => steps.findIndex(step => step.name === name);
  assert.ok(position('Checkout release target') <
    position('Check release credential safety before importing credentials'));
  assert.ok(position('Check release credential safety before importing credentials') <
    position('Reject missing or placeholder Sonatype tokens'));
  assert.ok(position('Reject missing or placeholder Sonatype tokens') <
    position('Prepare release'));
  const prepare = steps.find(step => step.name === 'Prepare release');
  assert.equal(prepare.env.RELEASE_GPG_PRIVATE_KEY, '${{ inputs.signing-private-key }}');
  assert.equal(prepare.env.MAVEN_GPG_PASSPHRASE, '${{ inputs.signing-passphrase }}');
});
