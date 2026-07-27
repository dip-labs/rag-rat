import * as vscode from 'vscode';

export interface LensEndpoint {
  baseUrl: string;
  token?: string;
}

interface LensDiscovery {
  schema: string;
  version: number;
  url: string;
  ownership_token: string;
}

const DISCOVERY_TTL_MS = 2_000;

/** A discovery file pointing off-loopback is a hard boundary violation, never "try next folder". */
class NonLoopbackDiscoveryError extends Error {}

export class LensEndpointResolver {
  private cached: { endpoint: LensEndpoint; at: number } | undefined;

  constructor(
    private readonly config: vscode.WorkspaceConfiguration,
    private readonly secrets: vscode.SecretStorage,
  ) {}

  invalidate(): void {
    this.cached = undefined;
  }

  async resolve(): Promise<LensEndpoint> {
    if (this.cached && Date.now() - this.cached.at < DISCOVERY_TTL_MS) {
      return this.cached.endpoint;
    }
    const endpoint = await this.resolveUncached();
    this.cached = { endpoint, at: Date.now() };
    return endpoint;
  }

  private async resolveUncached(): Promise<LensEndpoint> {
    requireSingleRootWorkspace();
    // Only the user-level value may select a remote host: a checked-out repository must never be
    // able to redirect the SecretStorage bearer token through workspace settings.
    const configuredUrl = this.config.inspect<string>('serverUrl')?.globalValue?.trim() ?? '';
    if (configuredUrl) {
      const baseUrl = normalizeServerUrl(configuredUrl);
      return {
        baseUrl,
        token: (await this.secrets.get(serverTokenSecret(baseUrl)))?.trim() || undefined,
      };
    }
    if (!vscode.workspace.isTrusted) {
      throw new Error('workspace trust is required for automatic Lens server discovery');
    }

    for (const folder of discoveryFolders()) {
      // On web/virtual workspaces the fs is virtual, so a committed
      // `.rag-rat/sockets/lens.json` would be repository content — an attacker-controlled
      // redirect target for a browser-issued loopback request. Web hosts must use the
      // explicitly configured global server URL instead.
      if (folder.uri.scheme !== 'file') {
        continue;
      }
      const uri = vscode.Uri.joinPath(folder.uri, '.rag-rat', 'sockets', 'lens.json');
      try {
        const bytes = await vscode.workspace.fs.readFile(uri);
        const discovery = JSON.parse(new TextDecoder().decode(bytes)) as Partial<LensDiscovery>;
        if (
          discovery.schema !== 'rag-rat-lens-discovery' ||
          discovery.version !== 1 ||
          typeof discovery.url !== 'string' ||
          typeof discovery.ownership_token !== 'string' ||
          !discovery.ownership_token
        ) {
          continue;
        }
        const baseUrl = normalizeServerUrl(discovery.url);
        const host = new URL(baseUrl).hostname;
        if (!['127.0.0.1', 'localhost', '[::1]'].includes(host)) {
          throw new NonLoopbackDiscoveryError(`refusing non-loopback Lens discovery URL ${baseUrl}`);
        }
        return { baseUrl, token: discovery.ownership_token };
      } catch (error) {
        if (error instanceof NonLoopbackDiscoveryError) {
          throw error;
        }
      }
    }
    throw new Error(
      'no Lens discovery file found; start `rag-rat mcp` in a local workspace or run "rag-rat Lens: Configure Server"',
    );
  }
}

function discoveryFolders(): readonly vscode.WorkspaceFolder[] {
  return vscode.workspace.workspaceFolders ?? [];
}

function requireSingleRootWorkspace(): void {
  const folders = vscode.workspace.workspaceFolders ?? [];
  if (folders.length > 1) {
    throw new Error('rag-rat Lens currently requires a single-root workspace');
  }
}

export function normalizeServerUrl(raw: string): string {
  const url = new URL(raw);
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    throw new Error('Lens server URL must use http or https');
  }
  if (url.protocol === 'http:' && !isLoopbackHost(url.hostname)) {
    throw new Error('non-loopback Lens server URLs must use https');
  }
  return url.origin;
}

export function serverTokenSecret(baseUrl: string): string {
  return `rag-rat-lens.serverToken:${encodeURIComponent(normalizeServerUrl(baseUrl))}`;
}

function isLoopbackHost(host: string): boolean {
  return ['127.0.0.1', 'localhost', '[::1]'].includes(host);
}
