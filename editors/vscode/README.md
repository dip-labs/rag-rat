# rag-rat Lens (VS Code / Cursor extension)

Read-only editor lens over the rag-rat repo index — issue #216. One shared
TypeScript source builds to both extension hosts: Node (desktop VS Code /
Cursor) and web worker (vscode.dev, Codespaces, Cursor web).

## Develop

```bash
npm install
npm run watch          # esbuild: dist/node + dist/web, rebuilds on change
```

Start the authenticated backend from the repository root:

```bash
rag-rat mcp
```

Then F5 ("Run Web Extension (webworker host)") opens an Extension Development Host; extension
code changes need a debug restart / Reload Window (no hot-swap in the host).

## Features (MVP)

- Status bar with live indexed-file count
- Clone-class overlays and extraction previews
- Memory CodeLens, hovers, diagnostics, and detail documents
- Call-graph, coupling, issue, and decision lenses
- Sidebar views for clone classes, memories, and tracker rationale
- SSE-driven refresh when the index or enrichment data changes

The extension discovers the loopback URL and bearer token from
`.rag-rat/sockets/lens.json` (local file-system workspaces only). For a hosted server, run
**rag-rat Lens: Configure Server**; the URL is stored in settings and the bearer token in VS Code
SecretStorage. Browser extension hosts (vscode.dev, Codespaces web UI) also require their exact
Origin in the server's `--allow-origin` / `RAG_RAT_LENS_ORIGINS` allowlist, and Chrome requires
the server to opt into Private Network Access — the Rust server emits that header on preflights
from allowed origins.

Lens currently requires a single-root workspace. Desktop, remote, and virtual
workspace document schemes are supported; multi-root windows fail closed so
data from two repository servers cannot be mixed.
