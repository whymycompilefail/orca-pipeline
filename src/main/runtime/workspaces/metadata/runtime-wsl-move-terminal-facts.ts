import { OrcaRuntimeWithClientTerminalScrollback } from '../../terminal/output/runtime-client-scrollback'
import type { WslMoveLiveTerminal } from '../../../persistence/moving-wsl-projects/quiescence/wsl-move-gate-facts'

// Bounds the census so a silent daemon defers a move's attempt rather than holding it.
const WSL_MOVE_TERMINAL_CENSUS_MS = 10_000

export abstract class OrcaRuntimeWithWslMoveTerminalFacts extends OrcaRuntimeWithClientTerminalScrollback {
  /** The pane a live terminal shows, including one the window has not reopened since a relaunch. */
  wslMovePaneKeyForPty(ptyId: string): string | null {
    const pty = this.ptysById.get(ptyId)
    return pty ? this.paneOfPty(pty).paneKey : null
  }

  /**
   * Records the daemon's running sessions before a move's gate reads them: after a relaunch the
   * window restores panes before they attach, and without this a busy one would go unseen. False
   * when the daemon did not answer within the bound.
   */
  async refreshWslMoveLiveTerminals(): Promise<boolean> {
    const deadline = Date.now() + WSL_MOVE_TERMINAL_CENSUS_MS
    const worktrees = [...(await this.getResolvedWorktreeMap()).values()]
    return (await this.refreshPtyWorktreeRecordsFromController(worktrees, null, deadline)) !== null
  }

  /** This desktop's live terminals in the workspaces, for a WSL move's gate and pause. */
  listWslMoveLiveTerminals(workspaceIds: readonly string[]): WslMoveLiveTerminal[] {
    const terminals = new Map<string, WslMoveLiveTerminal>()
    for (const workspaceId of workspaceIds) {
      // Local only: a same-id SSH twin's terminals are another host's.
      for (const ptyId of this.getLivePtyIdsForWorktree(workspaceId, 'every', undefined, {
        resolvedConnectionId: null
      })) {
        const pty = this.ptysById.get(ptyId)
        terminals.set(ptyId, {
          ptyId,
          workspaceId,
          paneKey: pty ? this.paneOfPty(pty).paneKey : null,
          wslDistro: pty?.wslDistro ?? null,
          foregroundAgent: pty?.foregroundAgent ?? null
        })
      }
    }
    return [...terminals.values()]
  }
}
