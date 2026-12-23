// Retry jobs that failed only because GitHub could not assign or lost a runner, or
// because github.com rejected the anonymous maturin download made inside the
// manylinux container (see check_maturin_download.sh).
// Test failures, crashes (exit 134/139) and timeouts are never retried.

const NOT_ACQUIRED = 'The job was not acquired by Runner of type hosted even after multiple attempts';
const RUNNER_LOST = /^The (?:hosted|self-hosted) runner lost communication with the server\.(?:\s|$)/;
const FAIL_FAST = /^The strategy configuration was canceled because "[^"]+" failed$/;
// Emitted by .github/scripts/check_maturin_download.sh.
const MATURIN_DOWNLOAD = /^Anonymous maturin download from github\.com failed on this runner /;

function eligibleRun(run, repoId) {
    if (run?.repository?.id !== repoId || run.status !== 'completed' ||
        run.conclusion !== 'failure' || run.run_attempt !== 1) return false;

    if (run.event === 'push') {
        return run.head_branch === 'main' && run.head_repository?.id === repoId &&
            ['.github/workflows/ci.yml', '.github/workflows/release.yml'].includes(run.path);
    }
    if (run.path === '.github/workflows/ci.yml') return run.event === 'pull_request';
    return run.path === '.github/workflows/cron.integration.yml' &&
        (run.event === 'schedule' || run.event === 'workflow_dispatch') &&
        run.head_branch === 'main' && run.head_repository?.id === repoId;
}

async function isCurrentPR(github, repo, run) {
    const headRepo = run.head_repository;
    if (!headRepo?.id || !run.head_branch || !run.head_sha) return false;
    const samePR = pr => pr.base.repo.id === run.repository.id && pr.base.ref === 'main' &&
        pr.head.repo?.id === headRepo.id && pr.head.ref === run.head_branch;

    // pull_requests lists every open PR whose head SHA or branch matches the
    // run, so it can include unrelated PRs that share the commit.
    let prs = (run.pull_requests ?? []).filter(samePR);
    if (prs.length === 0) {
        // Fork PR runs usually have no association. Never match on branch alone.
        if (!headRepo.owner?.login || !run.created_at) return false;
        prs = await github.paginate(github.rest.pulls.list, {
            ...repo, state: 'open', base: 'main', head: `${headRepo.owner.login}:${run.head_branch}`,
            per_page: 100,
        });
        prs = prs.filter(pr => samePR(pr) && pr.created_at <= run.created_at);
    }
    if (prs.length !== 1) return false;
    const { data: pr } = await github.rest.pulls.get({ ...repo, pull_number: prs[0].number });
    // A newer push makes this run obsolete; its own CI run covers the new head.
    return pr.state === 'open' && samePR(pr) && pr.head.sha === run.head_sha;
}

async function failureMessages(github, repo, job) {
    const checkId = Number(job.check_run_url?.split('/').at(-1));
    if (!Number.isSafeInteger(checkId) || checkId <= 0) return [];
    // Annotations survive when the runner never uploaded its log.
    const annotations = await github.paginate(github.rest.checks.listAnnotations, {
        ...repo, check_run_id: checkId, per_page: 100,
    });
    return annotations
        .filter(annotation => annotation.annotation_level === 'failure' && annotation.path === '.github')
        .map(annotation => annotation.message);
}

module.exports = async ({ github, context, core }) => {
    const eventRun = context.payload.workflow_run;
    const repoId = context.payload.repository.id;
    if (eventRun?.conclusion !== 'failure' || eventRun.run_attempt !== 1) return;
    const repo = context.repo;
    const runRequest = { ...repo, run_id: eventRun.id };
    const { data: run } = await github.rest.actions.getWorkflowRun(runRequest);
    if (!eligibleRun(run, repoId)) return;

    const jobs = await github.paginate(github.rest.actions.listJobsForWorkflowRunAttempt, {
        ...runRequest, attempt_number: run.run_attempt, per_page: 100,
    });
    const retryable = [];
    let cancelled = 0;
    for (const job of jobs) {
        if (job.conclusion === 'success' || job.conclusion === 'skipped') continue;
        const messages = await failureMessages(github, repo, job);
        const failedSteps = (job.steps ?? []).filter(step => step.conclusion === 'failure');
        if (job.conclusion === 'cancelled' && job.labels?.includes('macos-latest') &&
            !job.runner_name && job.steps?.length === 0 && messages.includes(NOT_ACQUIRED)) {
            retryable.push({ job, reason: 'no macOS runner assigned' });
        } else if (run.event === 'push') {
            // Never replay a started release job or a mixed failure on main.
            return;
        } else if (job.conclusion === 'failure' && failedSteps.length === 0 &&
            messages.some(message => RUNNER_LOST.test(message))) {
            retryable.push({ job, reason: 'runner lost' });
        } else if (job.conclusion === 'failure' && failedSteps.length > 0 &&
            failedSteps.every(step => step.name === 'Build wheels') &&
            messages.some(message => MATURIN_DOWNLOAD.test(message))) {
            retryable.push({ job, reason: 'maturin download rejected' });
        } else if (job.conclusion === 'cancelled' && messages.some(message => FAIL_FAST.test(message))) {
            // A matrix sibling cancelled by fail-fast. Safe to rerun only if
            // every real failure in the run is retryable.
            cancelled += 1;
        } else {
            core.info(`Not retrying run ${run.id}: ${job.name} ended with ${job.conclusion} for another reason.`);
            return;
        }
    }
    if (retryable.length === 0) return;
    if (run.event === 'pull_request' && !await isCurrentPR(github, repo, run)) {
        core.info(`Not retrying run ${run.id}: its PR is closed or has a newer head.`);
        return;
    }

    // Someone may have started a rerun while we were reading annotations.
    const { data: current } = await github.rest.actions.getWorkflowRun(runRequest);
    if (!eligibleRun(current, repoId)) return;
    const names = retryable.map(({ job, reason }) => `${job.name} (${reason})`).join(', ');
    if (retryable.length === 1 && cancelled === 0) {
        await github.rest.actions.reRunJobForWorkflowRun({ ...repo, job_id: retryable[0].job.id });
    } else {
        // Also reruns the fail-fast cancellations.
        await github.rest.actions.reRunWorkflowFailedJobs(runRequest);
    }
    core.notice(`Retrying run ${run.id} for: ${names}.`);
};
