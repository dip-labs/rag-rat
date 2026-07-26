// Diagnostics: diverged memories as warnings, stale/gone anchors as info.
// Refreshed alongside the overlays on the same file-memories data lane.
import * as vscode from 'vscode';
import type { FileMemory } from './client';

export class LensDiagnostics implements vscode.Disposable {
  private collection = vscode.languages.createDiagnosticCollection('rag-rat-lens');

  apply(editor: vscode.TextEditor, memories: FileMemory[]): void {
    const diagnostics: vscode.Diagnostic[] = [];
    for (const m of memories) {
      const line = Math.min(Math.max(0, (m.line ?? 1) - 1), editor.document.lineCount - 1);
      const range = new vscode.Range(line, 0, line, editor.document.lineAt(line).text.length);
      if (m.verdict === 'diverged') {
        const direction =
          m.verdict_direction === 'code_ahead'
            ? 'the code moved ahead of this note'
            : 'the note moved ahead of the code';
        diagnostics.push(
          new vscode.Diagnostic(
            range,
            `rag-rat memory diverged: ${m.title} (${direction})`,
            vscode.DiagnosticSeverity.Warning,
          ),
        );
      } else if (m.anchor_status === 'stale' || m.anchor_status === 'gone') {
        diagnostics.push(
          new vscode.Diagnostic(
            range,
            `rag-rat memory anchor ${m.anchor_status}: ${m.title}`,
            vscode.DiagnosticSeverity.Information,
          ),
        );
      }
    }
    this.collection.set(editor.document.uri, diagnostics);
  }

  clearUri(uri: vscode.Uri): void {
    this.collection.delete(uri);
  }

  dispose(): void {
    this.collection.dispose();
  }
}
