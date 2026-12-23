const test = require('node:test');
const assert = require('node:assert/strict');
const retry = require('./retry_runner_loss');

const unassigned = {
    id: 123, conclusion: 'cancelled', labels: ['macos-latest'], runner_name: '', steps: [],
    check_run_url: 'https://api.github.com/repos/databendlabs/bendsql/check-runs/123',
};
const message = 'The job was not acquired by Runner of type hosted even after multiple attempts';

async function simulate(jobs, overrides = {}, annotation = message) {
    const repository = { id: 1 };
    const run = {
        id: 42, status: 'completed', conclusion: 'failure', run_attempt: 1,
        repository, head_repository: repository, head_branch: 'main', event: 'push',
        path: '.github/workflows/release.yml', ...overrides,
    };
    const calls = [];
    const actions = {
        getWorkflowRun: async () => ({ data: run }),
        listJobsForWorkflowRunAttempt: async () => jobs,
        reRunJobForWorkflowRun: async ({ job_id }) => calls.push(job_id),
        reRunWorkflowFailedJobs: async () => calls.push('failed'),
    };
    const checks = { listAnnotations: async () => [
        { path: '.github', annotation_level: 'failure', message: annotation },
    ] };
    await retry({
        github: { rest: { actions, checks }, paginate: fn => fn() },
        context: { repo: {}, payload: { repository, workflow_run: run } },
        core: { notice() {}, info() {} },
    });
    return calls;
}

test('retry only unassigned macOS jobs on the first main or release attempt', async () => {
    assert.deepEqual(await simulate([unassigned, { conclusion: 'success' }]), [123]);
    assert.deepEqual(await simulate([unassigned, { ...unassigned, id: 124 }],
        { path: '.github/workflows/ci.yml' }), ['failed']);
    assert.deepEqual(await simulate([unassigned], { run_attempt: 2 }), []);
    assert.deepEqual(await simulate([unassigned], { head_branch: 'other' }), []);
    assert.deepEqual(await simulate([unassigned], {}, 'The operation was canceled.'), []);
});

test('do not replay a started release job or a mixed failure', async () => {
    for (const change of [
        { runner_name: 'assigned' }, { steps: [{ conclusion: 'success' }] },
        { conclusion: 'failure' }, { labels: ['ubuntu-latest'] },
    ]) {
        assert.deepEqual(await simulate([unassigned, { ...unassigned, ...change }]), []);
    }
});
