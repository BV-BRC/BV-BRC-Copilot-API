/**
 * Workflow Monitor Service
 *
 * A Bull queue-based poller that monitors GoWe workflow submissions
 * for completion.  When a watched workflow reaches a terminal state
 * (COMPLETED, FAILED, CANCELLED) the service:
 *   1. Writes a completion message to the chat session in MongoDB
 *   2. Pushes a `workflow_complete` SSE event to any active frontend
 *      streams so the PlanCard can resume execution
 *
 * The watch is registered by orchestratorClient.js when a plan step
 * submits a workflow via the service agent.
 */

const Queue = require('bull');
const axios = require('axios');
const { v4: uuidv4 } = require('uuid');
const config = require('../config.json');
const { createLogger } = require('./logger');
const { connectToDatabase } = require('./database');
const { addMessagesToSession, getChatSession } = require('./dbUtils');
const { pushToSession } = require('./sessionStreamRegistry');
const { getQueueRedisConfig } = require('./queueRedisConfig');

const logger = createLogger('WorkflowMonitor');

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------
const monitorConfig = config.workflow_monitor || {};
const ENABLED = monitorConfig.enabled !== false;
const POLL_INTERVAL_MS = monitorConfig.poll_interval_ms || 60000;
// No default: bin/launch-copilot refuses to start with the monitor on and no gowe_url,
// so a deployment never polls another instance's GoWe.
const GOWE_URL = (monitorConfig.gowe_url || '').replace(/\/+$/, '');
const GOWE_TIMEOUT_MS = monitorConfig.gowe_timeout_ms || 30000;
const WORKER_CONCURRENCY = monitorConfig.worker_concurrency || 1;
const MAX_WATCH_AGE_HOURS = monitorConfig.max_watch_age_hours || 72;

// GoWe terminal states
const TERMINAL_STATES = new Set(['COMPLETED', 'FAILED', 'CANCELLED']);

// ---------------------------------------------------------------------------
// Bull Queue — repeatable poller
// ---------------------------------------------------------------------------
const redisConfig = getQueueRedisConfig();

const workflowMonitorQueue = new Queue('workflow-monitor', {
  redis: redisConfig,
  defaultJobOptions: {
    attempts: 1,
    timeout: 120000,       // 2 min max per poll cycle
    removeOnComplete: { age: 300, count: 10 },
    removeOnFail: { age: 3600 }
  }
});

// ---------------------------------------------------------------------------
// Register the repeatable poller job on startup
// ---------------------------------------------------------------------------
if (ENABLED) {
  // Remove any stale repeatable jobs from a previous run, then add fresh
  workflowMonitorQueue.getRepeatableJobs().then(jobs => {
    const removes = jobs
      .filter(j => j.name === 'poll-workflows')
      .map(j => workflowMonitorQueue.removeRepeatableByKey(j.key));
    return Promise.all(removes);
  }).then(() => {
    return workflowMonitorQueue.add(
      'poll-workflows',
      {},
      { repeat: { every: POLL_INTERVAL_MS }, jobId: 'workflow-poll' }
    );
  }).then(() => {
    logger.info('Workflow monitor repeatable job registered', {
      pollIntervalMs: POLL_INTERVAL_MS,
      goweUrl: GOWE_URL,
      maxWatchAgeHours: MAX_WATCH_AGE_HOURS
    });
  }).catch(err => {
    logger.error('Failed to register workflow monitor repeatable job', { error: err.message });
  });

  // -----------------------------------------------------------------------
  // Worker — runs on each tick of the repeatable job
  // -----------------------------------------------------------------------
  workflowMonitorQueue.process('poll-workflows', WORKER_CONCURRENCY, async (_job) => {
    return await pollActiveWorkflows();
  });

  logger.info('Workflow monitor service initialized', {
    enabled: true,
    pollIntervalMs: POLL_INTERVAL_MS,
    goweUrl: GOWE_URL
  });
} else {
  logger.info('Workflow monitor service is DISABLED');
}

// ---------------------------------------------------------------------------
// Core polling logic
// ---------------------------------------------------------------------------

/**
 * Poll all active workflow watches and handle any that have completed.
 */
async function pollActiveWorkflows() {
  const db = await connectToDatabase();
  const collection = db.collection('workflow_watches');

  // Find all active watches (not yet completed, not too old)
  const cutoff = new Date(Date.now() - MAX_WATCH_AGE_HOURS * 3600 * 1000);
  const watches = await collection.find({
    status: 'active',
    created_at: { $gte: cutoff }
  }).toArray();

  if (watches.length === 0) {
    return { checked: 0, completed: 0 };
  }

  logger.debug('Polling active workflow watches', { count: watches.length });

  let completedCount = 0;

  for (const watch of watches) {
    try {
      const result = await checkAndHandleWorkflow(watch, collection);
      if (result) completedCount++;
    } catch (err) {
      logger.error('Error checking workflow', {
        submission_id: watch.submission_id,
        error: err.message
      });
    }
  }

  if (completedCount > 0) {
    logger.info('Workflow poll cycle completed', {
      checked: watches.length,
      completed: completedCount
    });
  }

  return { checked: watches.length, completed: completedCount };
}

/**
 * Check a single workflow watch against GoWe and handle completion.
 *
 * @returns {boolean} true if the workflow reached a terminal state
 */
async function checkAndHandleWorkflow(watch, collection) {
  const { submission_id, session_id, auth_token } = watch;

  // Fetch submission status from GoWe
  const submission = await fetchGoWeSubmission(submission_id, auth_token);
  if (!submission) {
    logger.warn('GoWe returned null for submission', { submission_id });
    return false;
  }

  const state = (submission.state || '').toUpperCase();

  // Extract external_ids from task-level data (e.g., BV-BRC job IDs)
  const externalIds = (submission.tasks || [])
    .filter(t => t.external_id)
    .map(t => ({
      task_id: t.id || '',
      step_id: t.step_id || '',
      external_id: t.external_id
    }));

  // Update last-known state and external_ids on every poll
  const updateFields = { gowe_state: state, last_checked: new Date() };
  if (externalIds.length > 0) {
    updateFields.external_ids = externalIds;
  }
  await collection.updateOne(
    { _id: watch._id },
    { $set: updateFields }
  );

  // Not terminal yet — keep watching
  if (!TERMINAL_STATES.has(state)) {
    return false;
  }

  // ----- Terminal state reached -----
  // Atomically mark the watch as completed.  If another path (e.g. the
  // other gateway's poller) already marked it, the update matches zero
  // documents and we skip writing a duplicate completion message.  The
  // user's token was only needed to poll GoWe, so it goes now.
  const markResult = await collection.updateOne(
    { _id: watch._id, status: 'active' },
    {
      $set: {
        status: state === 'FAILED' ? 'failed' : 'completed',
        gowe_state: state,
        completed_at: new Date()
      },
      $unset: { auth_token: '' }
    }
  );
  // Close any other watch on the same job (a duplicate registration), so it
  // can never write a second completion message.
  if (markResult.matchedCount > 0) {
    await collection.updateMany(
      { submission_id, status: 'active', _id: { $ne: watch._id } },
      {
        $set: {
          status: state === 'FAILED' ? 'failed' : 'completed',
          gowe_state: state,
          completed_at: new Date(),
          duplicate_of: watch._id
        },
        $unset: { auth_token: '' }
      }
    );
  }
  if (markResult.matchedCount === 0) {
    logger.info('Watch already handled (other poller or duplicate), skipping', {
      submission_id,
      state
    });
    return true;  // Terminal but already processed
  }

  logger.info('Workflow reached terminal state', {
    submission_id,
    workflow_id: watch.workflow_id,
    state,
    session_id
  });

  // Build the completion payload from the GoWe submission data
  const status = state.toLowerCase();  // "completed", "failed", "cancelled"
  const workflowName = submission.workflow_name || submission.workflow_id || watch.workflow_id || submission_id;

  // Map GoWe step instances to the format expected by the webhook handler.
  // GoWe reports step states as uppercase (COMPLETED, FAILED) — normalize
  // to lowercase and map 'completed' to 'succeeded' for consistency with
  // the BV-BRC convention used by the webhook handler.
  const steps = (submission.step_instances || []).map(si => {
    const rawState = (si.state || '').toLowerCase();
    let stepStatus;
    if (rawState === 'completed' || rawState === 'succeeded') {
      stepStatus = 'succeeded';
    } else if (rawState === 'failed') {
      stepStatus = 'failed';
    } else {
      stepStatus = rawState;
    }
    return {
      step_name: si.step_id || si.name || 'unknown',
      app: si.cwl_step || '',
      status: stepStatus,
      elapsed_time: si.elapsed_time || null,
      error_message: si.error || null
    };
  });

  const outputPaths = resolveOutputPaths(submission);

  const completionMessage = buildCompletionMessage(
    status, workflowName, steps, outputPaths, externalIds, submission.error);

  // Build message document
  const messageId = uuidv4();
  const message = {
    message_id: messageId,
    role: 'assistant',
    content: completionMessage,
    timestamp: new Date(),
    agent_metadata: {
      system_initiated: true,
      trigger: 'workflow_complete',
      workflow_id: watch.workflow_id || submission_id
    },
    workflow: {
      workflow_id: watch.workflow_id || submission_id,
      workflow_name: workflowName,
      status: status,
      output_paths: outputPaths,
      external_ids: externalIds,
      completed_at: submission.completed_at || new Date().toISOString(),
      steps: steps,
      step_count: steps.length,
      succeeded_steps: steps.filter(s => s.status === 'succeeded').length,
      failed_steps: steps.filter(s => s.status === 'failed').length
    },
    // Plan context so the frontend knows which plan step this relates to
    plan_context: {
      plan_id: watch.plan_id || null,
      step_id: watch.step_id || null,
      step_index: watch.step_index
    }
  };

  // Write to MongoDB
  try {
    const session = await getChatSession(session_id);
    if (session) {
      await addMessagesToSession(session_id, [message]);
      logger.info('Workflow completion message written to session', {
        session_id,
        workflow_id: watch.workflow_id,
        submission_id
      });
    } else {
      logger.warn('Session not found for workflow completion', { session_id });
    }
  } catch (err) {
    logger.error('Failed to write workflow completion message', {
      session_id,
      error: err.message
    });
  }

  // Push SSE event to active streams
  const pushed = pushToSession(session_id, 'workflow_complete', {
    // PlanCard matches a waiting step on submission_id (D4 Phase 3, §4.2 F);
    // without it a plan resumed only through its 30 s poll.
    submission_id: submission_id,
    workflow_id: watch.workflow_id || submission_id,
    workflow_name: workflowName,
    status: status,
    output_paths: outputPaths,
    external_ids: externalIds,
    steps: steps,
    message_id: messageId,
    timestamp: new Date().toISOString(),
    plan_id: watch.plan_id || null,
    step_id: watch.step_id || null,
    step_index: watch.step_index
  });

  if (pushed > 0) {
    logger.info(`Pushed workflow_complete SSE to ${pushed} active stream(s)`, { session_id });
  }

  // Watch was already marked completed atomically at the top of this
  // function (the atomic update prevents duplicate messages from both
  // the webhook and poller).

  return true;
}

// ---------------------------------------------------------------------------
// GoWe API helper
// ---------------------------------------------------------------------------

/**
 * Fetch a submission from the GoWe workflow engine.
 *
 * @param {string} submissionId
 * @param {string|null} authToken
 * @returns {object|null} Submission data or null on error
 */
async function fetchGoWeSubmission(submissionId, authToken) {
  try {
    const url = `${GOWE_URL}/api/v1/submissions/${submissionId}`;
    const headers = {};
    if (authToken) {
      headers['Authorization'] = authToken;
    }

    const resp = await axios.get(url, {
      headers,
      timeout: GOWE_TIMEOUT_MS
    });

    // GoWe envelope: { status: "ok", data: { ... } }
    if (resp.data && resp.data.status === 'ok' && resp.data.data) {
      return resp.data.data;
    }

    // Some GoWe versions return data directly
    if (resp.data && resp.data.state) {
      return resp.data;
    }

    logger.warn('Unexpected GoWe response format', {
      submission_id: submissionId,
      status: resp.status,
      keys: Object.keys(resp.data || {})
    });
    return null;
  } catch (err) {
    if (err.response?.status === 404) {
      logger.warn('Submission not found in GoWe', { submission_id: submissionId });
    } else {
      logger.error('GoWe API error', {
        submission_id: submissionId,
        error: err.message,
        status: err.response?.status
      });
    }
    return null;
  }
}

// ---------------------------------------------------------------------------
// Message builder
// ---------------------------------------------------------------------------

/**
 * Where the job's results went.  GoWe never returns output_paths or a
 * top-level output_path on a submission; the folder is the output_path input
 * that submit_gowe_job set (already rewritten under the chat folder).  Before
 * this, every completion message read "available in your workspace at your
 * workspace".
 */
function resolveOutputPaths(submission) {
  if (!submission) return [];
  if (Array.isArray(submission.output_paths) && submission.output_paths.length > 0) {
    return submission.output_paths;
  }
  const configured = submission.output_path
    || (submission.inputs && submission.inputs.output_path);
  return typeof configured === 'string' && configured ? [configured] : [];
}

function workspaceUrl(path) {
  return `https://www.bv-brc.org/workspace${encodeURI(path.startsWith('/') ? path : `/${path}`)}`;
}

/**
 * Keep the readable part of an app's stderr: drop stack frames and the
 * " at /path/File.pm line 123." suffixes, keep the last few lines, cap the
 * length.  Used for both the step error and the submission error, so a raw
 * Perl trace never reaches the chat.
 */
function cleanStderr(text) {
  if (!text || !text.trim()) return null;
  const lines = text
    .split('\n')
    .map(l => l.trim())
    .filter(l => l
      && !l.startsWith('at ')             // Perl/JS stack frames
      && !l.startsWith('\tat ')
      && !/^[A-Za-z:_]+::[A-Za-z_]+\(/.test(l)  // Perl::Sub(...) frames
      && !/\bcalled at \S+ line \d+/.test(l)  // Perl "... called at X line N"
      && !l.startsWith('eval {')
      && !l.startsWith('...(earlier output truncated)'))
    .map(l => l.replace(/ at \/\S+ line \d+\.?$/, '').trim())
    .filter(Boolean);
  const tail = lines.slice(-3).join(' ');
  if (!tail) return null;
  return tail.length > 500 ? tail.slice(0, 500) + '…' : tail;
}

/**
 * Pull a human-readable failure reason out of a GoWe submission error.
 *
 * Shape: { code, message, context: { stderr, exit_code, step_id, task_id } }.
 * The stderr tail is far more useful than the generic message
 * ("step 'run_tool' task failed"), so prefer it.
 */
function extractFailureReason(submissionError) {
  if (!submissionError) return null;
  return cleanStderr(submissionError.context?.stderr) || submissionError.message || null;
}

function buildCompletionMessage(status, workflowName, steps, outputPaths, externalIds, submissionError) {
  // Build a job ID suffix for the message (shows BV-BRC job IDs if available)
  const jobIdSuffix = (externalIds && externalIds.length > 0)
    ? ` Job ID${externalIds.length > 1 ? 's' : ''}: ${externalIds.map(e => e.external_id).join(', ')}.`
    : '';

  if (status === 'completed' || status === 'succeeded') {
    const stepSummaries = steps
      .filter(s => s.status === 'succeeded' || s.status === 'completed')
      .map(s => {
        const elapsed = s.elapsed_time ? ` (${s.elapsed_time})` : '';
        return `${s.step_name}${s.app ? ' [' + s.app + ']' : ''}${elapsed}`;
      })
      .join(', ');

    const where = outputPaths.length > 0
      ? ` Results are in ${outputPaths.map(p => `\`${p}\` ([open in workspace](<${workspaceUrl(p)}>))`).join(', ')}.`
      : ' Results are in your workspace (see the Jobs list).';

    return `Your **${workflowName}** job has completed successfully.${jobIdSuffix}` +
      (stepSummaries ? ` Steps completed: ${stepSummaries}.` : '') +
      where;

  } else if (status === 'failed') {
    const failedStep = steps.find(s => s.status === 'failed');
    const failedName = failedStep ? failedStep.step_name : 'unknown step';

    // Prefer a step-level message, then the submission error's captured
    // stderr, then its generic message. GoWe often reports no step_instances
    // at all for a single-tool workflow, which left this as "unknown step
    // encountered an error: unknown error" even though the real reason was
    // sitting in submission.error.context.stderr. GoWe keeps the TAIL of that
    // stderr, because BV-BRC job output opens with an environment dump and
    // ends with the diagnosis.
    const errorMsg =
      cleanStderr(failedStep?.error_message)
      || extractFailureReason(submissionError)
      || 'unknown error';

    const completedSteps = steps
      .filter(s => s.status === 'succeeded' || s.status === 'completed')
      .map(s => {
        const elapsed = s.elapsed_time ? ` (${s.elapsed_time})` : '';
        return `${s.step_name} [${s.app}]${elapsed}`;
      })
      .join(', ');

    // Only name the step when we actually know it. GoWe reports no
    // step_instances for a single-tool workflow, and "unknown step
    // encountered an error" reads worse than simply stating the reason.
    const where = failedStep ? `${failedName} encountered an error: ` : '';

    return `Your **${workflowName}** job has failed.${jobIdSuffix} ` +
      `${where}${errorMsg}` + (errorMsg.endsWith('.') ? '' : '.') +
      (completedSteps ? ` Successfully completed steps: ${completedSteps}.` : '');

  } else if (status === 'cancelled') {
    return `Your **${workflowName}** job was cancelled.${jobIdSuffix}`;

  } else {
    return `Your **${workflowName}** job finished with status: ${status}.${jobIdSuffix}`;
  }
}

// ---------------------------------------------------------------------------
// Public API — called by orchestratorClient.js to register a watch
// ---------------------------------------------------------------------------

/**
 * Register a workflow watch so the poller will monitor it for completion.
 *
 * @param {object} params
 * @param {string} params.submission_id  GoWe submission ID
 * @param {string} params.workflow_id    GoWe workflow ID
 * @param {string} params.session_id     Chat session ID
 * @param {string} params.plan_id        Planning agent plan ID
 * @param {string} params.step_id        Plan step ID
 * @param {number} params.step_index     Plan step index
 * @param {string} params.user_id        User ID
 * @param {string|null} params.auth_token  BV-BRC auth token for GoWe API
 */
async function registerWorkflowWatch(params) {
  const db = await connectToDatabase();
  const collection = db.collection('workflow_watches');

  // Safe to call twice for one job: creation fields are written only on
  // insert (a second call must not reset a finished watch to active or put a
  // token back), and plan fields are only ever filled in, never blanked.
  const update = {
    $setOnInsert: {
      submission_id: params.submission_id,
      session_id: params.session_id,
      user_id: params.user_id || '',
      auth_token: params.auth_token || null,
      status: 'active',
      gowe_state: 'PENDING',
      created_at: new Date(),
      last_checked: null,
      completed_at: null
    },
    $set: {}
  };
  const optional = {
    workflow_id: params.workflow_id || '',
    plan_id: params.plan_id || '',
    step_id: params.step_id || '',
    step_index: params.step_index ?? null
  };
  for (const [key, value] of Object.entries(optional)) {
    if (value !== '' && value !== null) {
      update.$set[key] = value;
    } else {
      update.$setOnInsert[key] = value;
    }
  }
  if (Object.keys(update.$set).length === 0) delete update.$set;

  await collection.updateOne(
    { submission_id: params.submission_id },
    update,
    { upsert: true }
  );

  logger.info('Workflow watch registered', {
    submission_id: params.submission_id,
    workflow_id: params.workflow_id,
    session_id: params.session_id,
    plan_id: params.plan_id
  });
}

// ---------------------------------------------------------------------------
// Queue event listeners
// ---------------------------------------------------------------------------

workflowMonitorQueue.on('completed', (job, result) => {
  if (result && (result.checked > 0 || result.completed > 0)) {
    logger.debug('Workflow poll job completed', {
      jobId: job.id,
      checked: result.checked,
      completed: result.completed
    });
  }
});

workflowMonitorQueue.on('failed', (job, error) => {
  logger.error('Workflow poll job failed', {
    jobId: job.id,
    error: error.message
  });
});

workflowMonitorQueue.on('error', (error) => {
  logger.error('Workflow monitor queue error', { error: error.message });
});

// ---------------------------------------------------------------------------
// Exports
// ---------------------------------------------------------------------------

module.exports = {
  registerWorkflowWatch,
  workflowMonitorQueue,
  // Exported for tests
  checkAndHandleWorkflow,
  buildCompletionMessage,
  resolveOutputPaths,
  cleanStderr,
};
