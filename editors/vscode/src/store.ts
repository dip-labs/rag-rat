// Shared per-file data lane: one cached fetch per endpoint, consumed by the
// CodeLens providers, sidebar views, hover, overlays, and diagnostics —
// instead of each lane fetching its own copy of the same payload.
import * as vscode from 'vscode';
import type {
  CloneRegion,
  CouplingPartner,
  DecisionRecord,
  FileMemory,
  LensClient,
  PapertrailRef,
  SymbolGraph,
} from './client';

export interface CloneGraphMeta {
  generation?: number;
  eligible?: boolean;
  stale?: boolean;
  finished_at_ms?: number | null;
  hidden_low_value_classes?: number;
}

export interface FileData {
  at: number;
  symbols: SymbolGraph[];
  clones: CloneRegion[];
  cloneGraph: CloneGraphMeta | null;
  memories: FileMemory[];
  coupling: CouplingPartner[];
  refs: PapertrailRef[];
  decisions: DecisionRecord[];
}

const TTL_MS = 10_000;

export class FileStore {
  private cache = new Map<string, FileData>();
  private pending = new Map<string, Promise<FileData | undefined>>();
  private epoch = 0;
  /** Last fetch failure; `undefined` after a successful load or an epoch invalidation. */
  lastFailure: unknown;

  constructor(
    private readonly client: LensClient,
    private readonly theta: () => number,
    private readonly minTokens: () => number,
  ) {}

  invalidate(path?: string): void {
    this.epoch += 1;
    if (path) {
      this.cache.delete(path);
      this.pending.delete(path);
    } else {
      this.cache.clear();
      this.pending.clear();
    }
  }

  pathOf(document: vscode.TextDocument): string | undefined {
    if (
      vscode.workspace.workspaceFolders?.length !== 1 ||
      !vscode.workspace.getWorkspaceFolder(document.uri)
    ) {
      return undefined;
    }
    return vscode.workspace.asRelativePath(document.uri, false);
  }

  async data(path: string): Promise<FileData | undefined> {
    const hit = this.cache.get(path);
    if (hit && Date.now() - hit.at < TTL_MS) {
      return hit;
    }
    const pending = this.pending.get(path);
    if (pending) {
      return pending;
    }
    const epoch = this.epoch;
    const request = this.load(path, epoch);
    this.pending.set(path, request);
    try {
      return await request;
    } finally {
      if (this.pending.get(path) === request) {
        this.pending.delete(path);
      }
    }
  }

  private async load(path: string, epoch: number): Promise<FileData | undefined> {
    try {
      const [symbols, clonesRes, memories, coupling, papertrail] = await Promise.all([
        this.client.fileSymbolGraph(path),
        this.client.fileClonesFull(path, this.theta(), this.minTokens()),
        this.client.fileMemories(path),
        this.client.fileCoupling(path),
        this.client.filePapertrail(path),
      ]);
      const data: FileData = {
        at: Date.now(),
        symbols,
        clones: clonesRes.clone_regions,
        cloneGraph: clonesRes.clone_graph ?? null,
        memories,
        coupling,
        refs: papertrail.refs,
        decisions: papertrail.decisions,
      };
      if (this.epoch !== epoch) {
        return undefined;
      }
      this.lastFailure = undefined;
      this.cache.set(path, data);
      return data;
    } catch (error) {
      this.lastFailure = error;
      return undefined;
    }
  }
}
