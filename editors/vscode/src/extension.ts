// Shared entry point for BOTH extension hosts (Node desktop + web worker).
// Everything here must stay runtime-neutral: vscode API + fetch only.
import * as vscode from 'vscode';
import { LensClient } from './client';
import { LensEndpointResolver, normalizeServerUrl, serverTokenSecret } from './discovery';
import { LensDiagnostics } from './diagnostics';
import { GraphHoverProvider } from './hover';
import { registerSignalCommands, SignalLensProvider } from './lenses';
import { MEMORY_DOC_SCHEME, MemoryCodeLensProvider, MemoryDocProvider, showMemoriesQuickPick } from './memories';
import { logError, logInfo, showLog } from './output';
import { LensOverlays } from './overlays';
import { registerSidebar } from './sidebar';
import { FileStore } from './store';

const RECONNECT_MIN_MS = 1_000;
const RECONNECT_MAX_MS = 30_000;
const WORKSPACE_DOCUMENTS: vscode.DocumentSelector = [{ pattern: '**/*' }];

export function activate(context: vscode.ExtensionContext): void {
  const config = vscode.workspace.getConfiguration('rag-rat-lens');
  const resolver = new LensEndpointResolver(config, context.secrets);
  const client = new LensClient(resolver);
  const store = new FileStore(
    client,
    () => config.get<number>('cloneTheta', 0.9),
    () => config.get<number>('cloneMinTokens', 100),
  );
  const overlays = new LensOverlays();
  const diagnostics = new LensDiagnostics();
  const codeLens = new MemoryCodeLensProvider(store);
  const signalLens = new SignalLensProvider(store);
  registerSignalCommands(context, client);
  const hover = new GraphHoverProvider(store);
  const sidebar = registerSidebar(context, store);

  const status = vscode.window.createStatusBarItem(vscode.StatusBarAlignment.Left, 10);
  status.command = 'rag-rat-lens.refresh';
  status.text = '$(pulse) rag-rat: …';
  status.show();

  async function refreshStatus(): Promise<boolean> {
    try {
      const s = await client.status();
      status.text = `$(pulse) rag-rat: ${s.live_file_count} files`;
      status.tooltip = `rag-rat lens — gen ${s.live_files_generation}, head ${(s.indexed_head ?? '').slice(0, 8)}`;
      return true;
    } catch (e) {
      status.text = '$(pulse) rag-rat: offline';
      status.tooltip = 'Lens server unavailable; start `rag-rat mcp` or configure a server URL';
      logError('status', e);
      return false;
    }
  }

  async function refreshEditor(editor: vscode.TextEditor | undefined): Promise<void> {
    if (!editor) {
      return;
    }
    const path = store.pathOf(editor.document);
    if (!path) {
      return;
    }
    const d = await store.data(path);
    if (!d) {
      // Only a genuine fetch failure warrants an error line; epoch invalidation (SSE refresh
      // racing an in-flight load) is routine and resolves on the next request.
      if (store.lastFailure) {
        logError(`overlays ${path}`, store.lastFailure);
      }
      return;
    }
    if (overlays.isEnabled) {
      overlays.apply(editor, d.clones);
    }
    diagnostics.apply(editor, d.memories);
  }

  async function refreshVisibleEditors(): Promise<void> {
    await Promise.all(vscode.window.visibleTextEditors.map((editor) => refreshEditor(editor)));
  }

  function invalidateViews(): void {
    store.invalidate();
    sidebar.refresh();
    codeLens.refresh();
    signalLens.refresh();
  }

  let streamController = new AbortController();
  let lastVersion = '';
  let eventsOnline = false;
  let eventFailureLogged = false;
  async function watchVersions(signal: AbortSignal): Promise<void> {
    let reconnectMs = RECONNECT_MIN_MS;
    while (!signal.aborted) {
      try {
        await client.watchVersions(signal, (version) => {
          reconnectMs = RECONNECT_MIN_MS;
          if (!eventsOnline) {
            eventsOnline = true;
            eventFailureLogged = false;
            void refreshStatus();
          }
          const token = JSON.stringify(version);
          if (lastVersion && token !== lastVersion) {
            invalidateViews();
            void refreshVisibleEditors();
          }
          lastVersion = token;
        });
      } catch (error) {
        if (!signal.aborted) {
          eventsOnline = false;
          resolver.invalidate();
          if (!eventFailureLogged) {
            logError('events', error);
            eventFailureLogged = true;
          }
          await delay(reconnectMs, signal);
          reconnectMs = Math.min(reconnectMs * 2, RECONNECT_MAX_MS);
        }
      }
    }
  }

  function restartEvents(): void {
    streamController.abort();
    streamController = new AbortController();
    lastVersion = '';
    eventsOnline = false;
    void watchVersions(streamController.signal);
  }

  context.subscriptions.push(
    status,
    overlays,
    diagnostics,
    codeLens,
    signalLens,
    vscode.commands.registerCommand('rag-rat-lens.toggleOverlays', async () => {
      const on = overlays.toggle();
      void vscode.window.showInformationMessage(`rag-rat lens overlays ${on ? 'on' : 'off'}`);
      await refreshVisibleEditors();
    }),
    vscode.commands.registerCommand('rag-rat-lens.refresh', async () => {
      resolver.invalidate();
      invalidateViews();
      restartEvents();
      await Promise.all([refreshStatus(), refreshVisibleEditors()]);
    }),
    vscode.commands.registerCommand('rag-rat-lens.configureServer', async () => {
      const previousUrl = config.inspect<string>('serverUrl')?.globalValue?.trim() ?? '';
      const serverUrl = await vscode.window.showInputBox({
        prompt: 'Hosted rag-rat Lens server URL (leave empty to use workspace discovery)',
        value: previousUrl,
        ignoreFocusOut: true,
      });
      if (serverUrl === undefined) {
        return;
      }
      const token = serverUrl.trim()
        ? await vscode.window.showInputBox({
            prompt: 'Bearer token',
            password: true,
            ignoreFocusOut: true,
          })
        : '';
      if (token === undefined) {
        return;
      }
      let normalizedUrl = '';
      try {
        normalizedUrl = serverUrl.trim() ? normalizeServerUrl(serverUrl) : '';
      } catch (error) {
        void vscode.window.showErrorMessage(
          `Invalid Lens server URL: ${error instanceof Error ? error.message : String(error)}`,
        );
        return;
      }
      if (normalizedUrl) {
        const secretKey = serverTokenSecret(normalizedUrl);
        if (token.trim()) {
          await context.secrets.store(secretKey, token.trim());
        } else {
          await context.secrets.delete(secretKey);
        }
      }
      await config.update('serverUrl', normalizedUrl, vscode.ConfigurationTarget.Global);
      // Never leave the previous origin's credential behind after a URL change — a stale secret
      // must not follow the extension to a new server.
      if (previousUrl && previousUrl !== normalizedUrl) {
        await context.secrets.delete(serverTokenSecret(previousUrl));
      }
      resolver.invalidate();
      invalidateViews();
      restartEvents();
      await refreshStatus();
    }),
    vscode.commands.registerCommand(
      'rag-rat-lens.openLocation',
      async ({ path, line }: { path: string; line: number }) => {
        const folder = vscode.workspace.workspaceFolders?.[0];
        if (!folder || !isSafeRepoPath(path)) {
          return;
        }
        const doc = await vscode.workspace.openTextDocument(vscode.Uri.joinPath(folder.uri, path));
        const editor = await vscode.window.showTextDocument(doc);
        const pos = new vscode.Position(Math.max(0, line - 1), 0);
        editor.selection = new vscode.Selection(pos, pos);
        editor.revealRange(new vscode.Range(pos, pos), vscode.TextEditorRevealType.InCenter);
      },
    ),
    vscode.commands.registerCommand('rag-rat-lens.showLog', () => showLog()),
    vscode.commands.registerCommand('rag-rat-lens.showMemories', (memories: Parameters<typeof showMemoriesQuickPick>[0]) =>
      showMemoriesQuickPick(memories),
    ),
    vscode.languages.registerCodeLensProvider(WORKSPACE_DOCUMENTS, codeLens),
    vscode.languages.registerCodeLensProvider(WORKSPACE_DOCUMENTS, signalLens),
    vscode.languages.registerHoverProvider(WORKSPACE_DOCUMENTS, hover),
    vscode.workspace.registerTextDocumentContentProvider(MEMORY_DOC_SCHEME, new MemoryDocProvider()),
    vscode.window.onDidChangeActiveTextEditor((editor) => refreshEditor(editor)),
    vscode.workspace.onDidCloseTextDocument((doc) => diagnostics.clearUri(doc.uri)),
    vscode.workspace.onDidChangeConfiguration((event) => {
      if (event.affectsConfiguration('rag-rat-lens')) {
        resolver.invalidate();
        invalidateViews();
        restartEvents();
      }
    }),
    { dispose: () => streamController.abort() },
  );

  void refreshStatus().then((ok) => logInfo(ok ? 'lens server connected' : 'lens server offline at startup'));
  void watchVersions(streamController.signal);
}

export function deactivate(): void {}

function delay(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

// Server responses are repository-intelligence data, not filesystem authority: a hosted server
// must never steer the extension outside the workspace root.
function isSafeRepoPath(path: string): boolean {
  if (!path || path.startsWith('/') || /^[A-Za-z]:[\\/]/.test(path)) {
    return false;
  }
  return !path.split(/[\\/]+/).some((segment) => segment === '..');
}
