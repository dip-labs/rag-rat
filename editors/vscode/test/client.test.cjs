const assert = require('node:assert/strict');
const http = require('node:http');
const path = require('node:path');
const test = require('node:test');

const esbuild = require('esbuild');

async function loadClientModule() {
  const result = await esbuild.build({
    entryPoints: [path.join(__dirname, '..', 'src', 'client.ts')],
    bundle: true,
    format: 'cjs',
    platform: 'node',
    write: false,
  });
  const module = { exports: {} };
  new Function('module', 'exports', 'require', result.outputFiles[0].text)(
    module,
    module.exports,
    require,
  );
  return module.exports;
}

async function loadClient() {
  return (await loadClientModule()).LensClient;
}

test('clone payload validation tolerates nullable and unknown fields', async () => {
  const { validateFileClones } = await loadClientModule();
  // The Rust contract shape: nullable max_similarity, unknown refine JSON, null partner symbol.
  const payload = {
    clone_regions: [
      {
        start_line: 1,
        end_line: 3,
        byte_offset: 0,
        class_id: 7,
        class_key: 'deadbeefcafebabe',
        symbol: 'load_user',
        max_similarity: null,
        partners: [
          { path: 'src/b.rs', start_line: 1, end_line: 3, similarity: 0.91, symbol: null },
        ],
        refine: {
          template: 'fn extracted() { ⟨m0⟩ }',
          variation_points: [],
          proposed_signature: null,
          confidence: 'high',
          anti_unify_coverage: 1,
          lcs_ratio: 1,
          refactorability: 1,
        },
      },
    ],
    clone_graph: { generation: 3, eligible: true, stale: false },
  };
  const validated = validateFileClones(payload);
  assert.equal(validated.clone_regions.length, 1);
  const region = validated.clone_regions[0];
  assert.equal(region.max_similarity, null);
  assert.equal(region.partners[0].symbol, null);
  assert.equal(region.refine.refactorability, 1);
  assert.equal(validated.clone_graph.generation, 3);

  // Drift (missing/null numerics, wrong shapes) must coerce instead of crashing providers.
  const drift = validateFileClones({ clone_regions: [{}], clone_graph: null });
  assert.equal(drift.clone_regions.length, 1);
  assert.equal(drift.clone_regions[0].max_similarity, null);
  assert.deepEqual(drift.clone_regions[0].partners, []);
  assert.equal(drift.clone_regions[0].refine, undefined);
  assert.equal(drift.clone_graph, undefined);
});

test('client authenticates JSON and SSE requests', async (t) => {
  const requests = [];
  const server = http.createServer((request, response) => {
    requests.push({ url: request.url, authorization: request.headers.authorization });
    if (request.url === '/api/health') {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end('{"status":"ok"}');
      return;
    }
    if (request.url === '/api/events') {
      response.writeHead(200, { 'content-type': 'text/event-stream' });
      response.write('event: version\r');
      setTimeout(
        () =>
          response.end(
            '\ndata: {"generation":7,"max_indexed_at_ms":11,"git_dirty":null,"revision":"r1"}\r\n\r\n',
          ),
        5,
      );
      return;
    }
    response.writeHead(404).end();
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());

  const LensClient = await loadClient();
  const address = server.address();
  const resolver = {
    invalidate() {},
    async resolve() {
      return { baseUrl: `http://127.0.0.1:${address.port}`, token: 'secret-token' };
    },
  };
  const client = new LensClient(resolver);
  assert.deepEqual(await client.health(), { status: 'ok' });

  let version;
  await assert.rejects(
    client.watchVersions(new AbortController().signal, (event) => {
      version = event;
    }),
    /disconnected/,
  );
  assert.equal(version.revision, 'r1');
  assert.deepEqual(
    requests.map((request) => request.authorization),
    ['Bearer secret-token', 'Bearer secret-token'],
  );
});
