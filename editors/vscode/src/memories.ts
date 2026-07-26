// Clickable memory affordance: a CodeLens above each line that carries repo
// memories ("◆ N bound memories") -> QuickPick -> full memory in a read-only doc.
import * as vscode from 'vscode';
import type { FileMemory } from './client';
import type { FileStore } from './store';

export const MEMORY_DOC_SCHEME = 'rag-rat-memory';

export class MemoryCodeLensProvider implements vscode.CodeLensProvider, vscode.Disposable {
  private readonly changed = new vscode.EventEmitter<void>();
  readonly onDidChangeCodeLenses = this.changed.event;

  constructor(private readonly store: FileStore) {}

  refresh(): void {
    this.changed.fire();
  }

  dispose(): void {
    this.changed.dispose();
  }

  async provideCodeLenses(document: vscode.TextDocument): Promise<vscode.CodeLens[]> {
    const path = this.store.pathOf(document);
    if (!path) {
      return [];
    }
    const d = await this.store.data(path);
    const memories = d?.memories;
    if (!memories) {
      return [];
    }
    const byLine = new Map<number, FileMemory[]>();
    for (const m of memories) {
      const line = Math.min(Math.max(0, (m.line ?? 1) - 1), document.lineCount - 1);
      const list = byLine.get(line) ?? [];
      list.push(m);
      byLine.set(line, list);
    }
    const lenses: vscode.CodeLens[] = [];
    for (const [line, list] of byLine) {
      lenses.push(
        new vscode.CodeLens(new vscode.Range(line, 0, line, 0), {
          title: `◆ ${list.length} bound ${list.length === 1 ? 'memory' : 'memories'}`,
          command: 'rag-rat-lens.showMemories',
          arguments: [list],
        }),
      );
    }
    return lenses;
  }
}

export async function showMemoriesQuickPick(memories: FileMemory[]): Promise<void> {
  const picked = await vscode.window.showQuickPick(
    memories.map((m) => ({
      label: `$(bookmark) ${m.kind}: ${m.title}`,
      description: `${m.confidence} · ${m.anchor_status} · ${m.binding_kind}`,
      memory: m,
    })),
    { placeHolder: 'repo memories on this line' },
  );
  if (!picked) {
    return;
  }
  const m = picked.memory;
  MemoryDocProvider.contents.set(m.id, renderMemoryDoc(m));
  const doc = await vscode.workspace.openTextDocument(
    vscode.Uri.parse(`${MEMORY_DOC_SCHEME}:/${encodeURIComponent(m.id)}.md`),
  );
  await vscode.window.showTextDocument(doc, vscode.ViewColumn.Beside, true);
}

function renderMemoryDoc(m: FileMemory): string {
  const head = [
    `# ${m.title}`,
    '',
    `**kind** ${m.kind}  ·  **confidence** ${m.confidence}  ·  **anchor** ${m.anchor_status}  ·  **binding** ${m.binding_kind}`,
    '',
  ];
  const verdict = verdictSection(m);
  if (m.summary) {
    return [...head, '## Excerpt', '', m.summary, '', '## Verbatim', '', m.body, '', ...verdict].join('\n');
  }
  return [...head, m.body, '', ...verdict].join('\n');
}

function verdictSection(m: FileMemory): string[] {
  if (!m.verdict) {
    return [];
  }
  const lines = [
    '## Verdict',
    '',
    `**${m.verdict}**${m.verdict_direction ? ` (${m.verdict_direction === 'code_ahead' ? 'code moved ahead of this note' : 'note moved ahead of code'})` : ''}${m.checked_against_commit ? ` · checked against \`${m.checked_against_commit.slice(0, 8)}\`` : ''}`,
    '',
  ];
  if (m.verdict_evidence) {
    try {
      const checks = JSON.parse(m.verdict_evidence) as string[];
      lines.push(...checks.map((c) => `- ${c}`), '');
    } catch {
      /* evidence_json is informational */
    }
  }
  return lines;
}

export class MemoryDocProvider implements vscode.TextDocumentContentProvider {
  static contents = new Map<string, string>();

  provideTextDocumentContent(uri: vscode.Uri): string {
    const id = decodeURIComponent(uri.path.replace(/^\//, '').replace(/\.md$/, ''));
    return MemoryDocProvider.contents.get(id) ?? 'memory not found';
  }
}
