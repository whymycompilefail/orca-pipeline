import { runProcess } from '@orca/process-host'
import { windowsSystem32Binary } from '@orca/process-host/windows-system-binary'
import type { OrchestrationDb } from '../../db/orchestration-db'
import type { MessageRow, WorkerReportOutcome } from '../../db/orchestration-records'
import { parseObjectPayload } from '../../../rpc/methods/orchestration/messaging/message-payload'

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

/** A report the gate does not decide settles as the worker reported it. */
export function acceptedVerdict(): VerifyGateVerdict {
  return { outcome: 'succeeded', note: null }
}

function worktreePathOf(worktreeId: string | null): string | null {
  if (!worktreeId) {
    return null
  }
  const separator = worktreeId.indexOf('::')
  const path = separator === -1 ? '' : worktreeId.slice(separator + 2)
  return path.length > 0 ? path : null
}

function verifyTimeoutMs(): number {
  const configured = Number(process.env.ORCA_VERIFY_TIMEOUT_MS ?? '')
  return Number.isFinite(configured) && configured > 0 ? configured : DEFAULT_TIMEOUT_MS
}

type ShellCommand = { program: string; args: string[]; windowsVerbatimArguments: boolean }

// Node's own `shell: true` command line; cmd does not undo Node's quoting, so it is passed verbatim.
function shellCommandFor(command: string): ShellCommand {
  if (process.platform === 'win32') {
    return {
      program: windowsSystem32Binary('cmd.exe'),
      args: ['/d', '/s', '/c', `"${command}"`],
      windowsVerbatimArguments: true
    }
  }
  return { program: '/bin/sh', args: ['-c', command], windowsVerbatimArguments: false }
}

type GateRun = { passed: boolean; reason: string; output: string }

async function runGateCommand(args: {
  command: string
  workspace: string
  timeoutMs: number
  childEnv: NodeJS.ProcessEnv
}): Promise<GateRun> {
  const shell = shellCommandFor(args.command)
  try {
    const result = await runProcess(
      {
        program: shell.program,
        args: shell.args,
        cwd: args.workspace,
        env: args.childEnv,
        timeoutMs: args.timeoutMs,
        windowsVerbatimArguments: shell.windowsVerbatimArguments
      },
      'tail'
    )
    const output = `${result.stdout}${result.stderr}`.trim()
    if (!result.timedOut && result.code === 0) {
      return { passed: true, reason: '', output }
    }
    const reason = result.timedOut
      ? `timed out after ${args.timeoutMs}ms`
      : result.signal
        ? `killed by ${result.signal}`
        : `exit ${result.code}`
    return { passed: false, reason, output }
  } catch (error) {
    // A failed launch is a rejected claim, never an exception in the settlement path.
    return {
      passed: false,
      reason: error instanceof Error ? error.message : String(error),
      output: ''
    }
  }
}

/** Runs the gate for one report; the only part of the gate that waits on real I/O. */
export async function runWorkerVerifyGate(args: {
  db: OrchestrationDb
  taskId: string
  dispatchId: string
  runId: string
  outcome: WorkerReportOutcome
  onLog: (line: string) => void
}): Promise<VerifyGateVerdict> {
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

  const timeoutMs = verifyTimeoutMs()
  const startedAt = Date.now()
  const run = await runGateCommand({
    command,
    workspace,
    timeoutMs,
    childEnv: {
      ...process.env,
      ORCA_VERIFY_WORKSPACE: workspace,
      ORCA_VERIFY_TASK_ID: args.taskId,
      ORCA_VERIFY_DISPATCH_ID: args.dispatchId,
      ORCA_VERIFY_RUN_ID: args.runId
    }
  })
  args.onLog(
    `Verify gate ${run.passed ? 'passed' : 'failed'} for ${args.dispatchId} in ${Date.now() - startedAt}ms`
  )
  if (run.passed) {
    return { outcome: 'succeeded', note: null }
  }
  return {
    outcome: 'failed',
    note: `verify_gate (${run.reason}): ${run.output.slice(-MAX_NOTE) || 'no output'}`
  }
}

/** Reads a worker_done body into gate facts and runs it, so a caller's write transaction stays synchronous. */
export async function prepareWorkerVerifyGate(args: {
  db: OrchestrationDb
  payload: string | null | undefined
  onLog?: (line: string) => void
}): Promise<VerifyGateVerdict> {
  const payload = parseObjectPayload(args.payload ?? null)
  const { taskId, dispatchId, outcome } = payload
  if (outcome !== 'succeeded' || typeof taskId !== 'string' || typeof dispatchId !== 'string') {
    return acceptedVerdict()
  }
  const dispatch = args.db.getDispatchContextById(dispatchId)
  if (!dispatch) {
    return acceptedVerdict()
  }
  return runWorkerVerifyGate({
    db: args.db,
    taskId,
    dispatchId,
    runId: dispatch.run_id,
    outcome,
    onLog: args.onLog ?? (() => {})
  })
}

/** One gate verdict per unread message, read before a caller's write transaction, which cannot await. */
export async function prepareVerifyGateVerdicts(
  db: OrchestrationDb,
  ids: readonly string[]
): Promise<(messageId: string) => VerifyGateVerdict> {
  const verdicts = new Map<string, VerifyGateVerdict>()
  for (const id of ids) {
    const message = db.getMessageById(id)
    if (message && !message.read) {
      verdicts.set(id, await prepareWorkerVerifyGate({ db, payload: message.payload }))
    }
  }
  return (messageId) => verdicts.get(messageId) ?? acceptedVerdict()
}

/** Gate a report, charging a rejected claim to the Attempt instead of the Task. */
export function applyVerifyGate(args: {
  db: OrchestrationDb
  taskId: string
  dispatchId: string
  outcome: WorkerReportOutcome
  verdict: VerifyGateVerdict
  onLog: (line: string) => void
}): VerificationGateResult {
  if (args.verdict.outcome !== 'failed' || args.outcome !== 'succeeded') {
    return { kind: 'accepted' }
  }
  const failed = args.db.failDispatch(
    args.dispatchId,
    args.verdict.note ?? 'verify gate rejected the worker report',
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
