import { spawnSync } from 'node:child_process'
import type { OrchestrationDb } from '../../db/orchestration-db'
import type { MessageRow, WorkerReportOutcome } from '../../db/orchestration-records'

/**
 * Independent acceptance gate that runs before a worker_done is settled.
 *
 * The worker's claim is not authoritative: `ORCA_VERIFY_CMD` runs outside the
 * worker, in the Dispatch's own worktree. A rejection is charged to the
 * Attempt's retry budget, so repeated bad reports trip the circuit breaker.
 * Leaving `ORCA_VERIFY_CMD` unset keeps Orca's stock behaviour.
 */
export type VerifyGateVerdict = {
  outcome: 'succeeded' | 'failed'
  note: string | null
}

export type VerificationGateResult =
  | { kind: 'accepted' }
  | { kind: 'dispatch_gone' }
  | { kind: 'verification_failed'; autoReleaseAt: string | undefined }

const DEFAULT_TIMEOUT_MS = 120_000
const MAX_NOTE = 2_000

function worktreePathOf(worktreeId: string | null): string | null {
  if (!worktreeId) {
    return null
  }
  const separator = worktreeId.indexOf('::')
  const path = separator === -1 ? '' : worktreeId.slice(separator + 2)
  return path.length > 0 ? path : null
}

export function runWorkerVerifyGate(args: {
  db: OrchestrationDb
  taskId: string
  dispatchId: string
  runId: string
  outcome: 'succeeded' | 'failed'
  onLog: (line: string) => void
}): VerifyGateVerdict {
  if (args.outcome !== 'succeeded') {
    return { outcome: args.outcome, note: null }
  }
  const command = process.env.ORCA_VERIFY_CMD?.trim()
  if (!command) {
    return { outcome: args.outcome, note: null }
  }

  const workspace = worktreePathOf(args.db.getWorkerDispatch(args.dispatchId)?.worktree_id ?? null)
  if (!workspace) {
    args.onLog(`Verify gate rejected ${args.dispatchId}: no worktree recorded for the Dispatch`)
    return { outcome: 'failed', note: 'verify_gate: no worktree recorded for the Dispatch' }
  }

  const configuredTimeout = Number(process.env.ORCA_VERIFY_TIMEOUT_MS ?? '')
  const timeout =
    Number.isFinite(configuredTimeout) && configuredTimeout > 0
      ? configuredTimeout
      : DEFAULT_TIMEOUT_MS
  const startedAt = Date.now()
  const run = spawnSync(command, {
    cwd: workspace,
    shell: true,
    timeout,
    encoding: 'utf8',
    env: {
      ...process.env,
      ORCA_VERIFY_WORKSPACE: workspace,
      ORCA_VERIFY_TASK_ID: args.taskId,
      ORCA_VERIFY_DISPATCH_ID: args.dispatchId,
      ORCA_VERIFY_RUN_ID: args.runId
    }
  })
  const output = `${run.stdout ?? ''}${run.stderr ?? ''}`.trim()
  const passed = run.status === 0
  args.onLog(
    `Verify gate ${passed ? 'passed' : 'failed'} for ${args.dispatchId} in ${Date.now() - startedAt}ms`
  )
  if (passed) {
    return { outcome: 'succeeded', note: null }
  }
  const reason =
    run.error?.message ?? (run.signal ? `killed by ${run.signal}` : `exit ${run.status}`)
  return {
    outcome: 'failed',
    note: `verify_gate (${reason}): ${output.slice(-MAX_NOTE) || 'no output'}`
  }
}

/** Gate a report, charging a rejected claim to the Attempt instead of the Task. */
export function applyVerifyGate(args: {
  db: OrchestrationDb
  taskId: string
  dispatchId: string
  runId: string
  outcome: WorkerReportOutcome
  onLog: (line: string) => void
}): VerificationGateResult {
  const gate = runWorkerVerifyGate(args)
  if (gate.outcome !== 'failed' || args.outcome !== 'succeeded') {
    return { kind: 'accepted' }
  }
  const failed = args.db.failDispatch(
    args.dispatchId,
    gate.note ?? 'verify gate rejected the worker report',
    { workerProcessExited: true, workerStage: 'verify_rejected' }
  )
  if (!failed) {
    return { kind: 'dispatch_gone' }
  }
  args.onLog(
    `Task ${args.taskId} dispatch ${args.dispatchId} failed verification ` +
      `(${failed.failure_count} strike(s), dispatch ${failed.status})`
  )
  return {
    kind: 'verification_failed',
    autoReleaseAt: args.db.getLiveWorkerTerminalAutoReleaseAt(args.dispatchId) ?? undefined
  }
}

export function buildWorkerReportResult(args: {
  msg: MessageRow
  outcome: WorkerReportOutcome
  filesModified: string[]
  reportPath: string | null
}): string {
  return JSON.stringify({
    provenance: 'worker_report',
    outcome: args.outcome,
    messageId: args.msg.id,
    reportedBy: args.msg.from_handle,
    subject: args.msg.subject,
    body: args.msg.body,
    completedBy: args.msg.from_handle,
    filesModified: args.filesModified,
    reportPath: args.reportPath,
    verifyGate: null,
    completedAt: new Date().toISOString()
  })
}
