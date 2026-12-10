/** Which parked distros a trigger other than the user's may move again (Stage 2). */
import type { WslMoveOrchestratorState } from '../../../../shared/wsl-move/wsl-move-orchestrator-types'

export function parkedMayStart(
  state: Extract<WslMoveOrchestratorState, { kind: 'parked' }>,
  newBuild: boolean
): boolean {
  switch (state.reason) {
    // A new build may carry the fix for whatever kept failing, or the host's update. An export
    // refusal can be passing state too (a run in flight before builds that wait on it, a slept
    // pane's history unreadable once): park it, but try once more on the next build.
    case 'attempts-exhausted':
    case 'host-update-required':
    case 'stuck':
    case 'export-incomplete':
      return newBuild
    // The user answered: a lapsed Not now brings the prompt back, never a move of its own.
    case 'not-now':
    case 'manifest-too-large':
    case 'declined':
    case 'removal-pending':
    case 'finish-pending':
      return false
  }
}
