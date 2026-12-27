import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { text } from 'node:stream/consumers';
import { RUNTIME_FILES } from '../build.mjs';

const executable = process.argv[2] ?? 'google-chrome';
const page = '/test/publish.browser.html';
const assets = new Map(await Promise.all(
  [page, '/config.js', ...RUNTIME_FILES.map(file => `/${file}`)].map(async path => [
    path, await readFile(new URL(`..${path}`, import.meta.url)),
  ]),
));
const result = Promise.withResolvers();
const server = createServer(async (req, res) => {
  const { pathname, searchParams } = new URL(req.url, 'http://127.0.0.1');
  if (req.method === 'GET' && assets.has(pathname)) {
    const type = pathname.endsWith('.html') ? 'text/html' : pathname.endsWith('.css') ? 'text/css' : 'text/javascript';
    res.setHeader('Content-Security-Policy', "img-src 'self' blob:; connect-src 'self'");
    res.writeHead(200, { 'content-type': `${type}; charset=utf-8` }).end(assets.get(pathname));
  } else if (req.method === 'POST' && pathname === page) {
    const message = await text(req);
    res.writeHead(204).end();
    result.resolve({ passed: searchParams.get('result') === 'pass', message });
  } else {
    res.writeHead(404).end();
  }
});

const profile = await mkdtemp(join(tmpdir(), 'pastebin-browser-'));
let browser;
let timeout;
try {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  browser = spawn(executable, [
    '--headless', '--disable-background-networking', '--no-first-run', '--disable-extensions', '--disable-sync',
    // Track the browser itself rather than Edge's short-lived Windows launcher.
    ...(basename(executable).toLowerCase() === 'msedge.exe' ? ['--edge-skip-compat-layer-relaunch'] : []),
    `--user-data-dir=${profile}`,
    `http://127.0.0.1:${server.address().port}${page}?report`,
  ], { stdio: ['ignore', 'ignore', 'inherit'] });
  const exited = once(browser, 'exit').then(([code, signal]) => {
    throw new Error(`Browser exited before reporting a test result (${code ?? signal})`);
  });
  const deadline = new Promise((_, reject) => {
    timeout = setTimeout(() => reject(new Error('Browser did not report a test result within 30 seconds')), 30_000);
  });
  const { passed, message } = await Promise.race([result.promise, exited, deadline]);
  if (!passed) throw new Error(message);
  console.log(message);
} finally {
  clearTimeout(timeout);
  server.close();
  server.closeAllConnections();
  if (browser?.pid && browser.exitCode === null && browser.signalCode === null) {
    const exited = once(browser, 'exit');
    browser.kill();
    await exited;
  }
  await rm(profile, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
}
