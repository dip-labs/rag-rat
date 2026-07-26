const assert = require('node:assert/strict');
const http = require('node:http');
const path = require('node:path');
const test = require('node:test');

const esbuild = require('esbuild');

async function loadClient() {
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
  return module.exports.LensClient;
}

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
