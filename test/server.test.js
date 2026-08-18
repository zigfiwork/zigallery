'use strict';

const { test, before, after } = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const fsp = require('node:fs/promises');
const path = require('node:path');
const os = require('node:os');
const crypto = require('node:crypto');
const sharp = require('sharp');

const { createApp, normalizeConfig, createLimiter } = require('../images.js');

const TMP_ROOT = path.join(__dirname, '..', '.testtmp');

function makeFixtureDir(label) {
  const dir = path.join(TMP_ROOT, `${label}-${crypto.randomBytes(4).toString('hex')}`);
  fs.mkdirSync(dir, { recursive: true });
  return dir;
}

async function writeImage(filePath, tint) {
  await fsp.mkdir(path.dirname(filePath), { recursive: true });
  await sharp({
    create: { width: 24, height: 16, channels: 3, background: { r: tint, g: 40, b: 90 } },
  }).png().toFile(filePath);
}

function startServer(rawConfig) {
  const app = createApp(rawConfig);
  return new Promise((resolve) => {
    const server = app.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      resolve({
        base: `http://127.0.0.1:${port}`,
        close: () => new Promise((done) => server.close(done)),
      });
    });
  });
}

/**
 * NTFS flushes file metadata slightly after a writer closes the handle, so a
 * fixture written a millisecond ago can still change its ctime. Wait until the
 * whole fixture tree is stable before asserting anything about versions.
 */
function fixtureSnapshot(dir) {
  const out = [];
  const walk = (current) => {
    let entries;
    try {
      entries = fs.readdirSync(current, { withFileTypes: true });
    } catch {
      return;
    }
    for (const entry of entries) {
      const full = path.join(current, entry.name);
      let st;
      try {
        st = fs.statSync(full, { bigint: true });
      } catch {
        out.push(`missing ${full}`);
        continue;
      }
      if (entry.isSymbolicLink()) {
        out.push(`link ${full}`);
        continue; // never descend through links: fixtures contain cycles on purpose
      }
      if (st.isDirectory()) {
        out.push(`dir ${full}`);
        walk(full);
      } else {
        const changeNs = process.platform === 'win32' ? st.birthtimeNs : st.ctimeNs;
        out.push(`${full}:${st.size}:${st.mtimeNs}:${changeNs}`);
      }
    }
  };
  walk(dir);
  return out.join('\n');
}

async function settleFixture(dir) {
  let previous = fixtureSnapshot(dir);
  for (let i = 0; i < 40; i++) {
    await new Promise((resolve) => setTimeout(resolve, 50));
    const next = fixtureSnapshot(dir);
    if (next === previous) return;
    previous = next;
  }
}

async function startSettledServer(rawConfig) {
  await settleFixture(rawConfig.imageFolder);
  return startServer(rawConfig);
}

function baseConfig(dir, extra) {
  return Object.assign({
    title: 'Test Gallery',
    imageFolder: dir,
    imageExtensions: ['.jpg', '.jpeg', '.png', '.webp', '.gif'],
    max_thumb_size: 32,
    page_size: 10,
    thumbnail_concurrency: 2,
    hash_concurrency: 2,
    work_queue_limit: 8,
  }, extra || {});
}

async function readScan(base) {
  const res = await fetch(`${base}/api/scan`);
  assert.match(res.headers.get('content-type') || '', /application\/x-ndjson/);
  const text = await res.text();
  return text.split('\n').filter(Boolean).map((line) => JSON.parse(line));
}

function fileEvents(events) {
  return events.filter((e) => e.type === 'file');
}

function endEvent(events) {
  return events.find((e) => e.type === 'end');
}

function snapshotTree(dir) {
  const out = [];
  const walk = (current, prefix) => {
    for (const entry of fs.readdirSync(current, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
      const rel = prefix ? `${prefix}/${entry.name}` : entry.name;
      if (entry.isDirectory()) {
        out.push(`d ${rel}`);
        walk(path.join(current, entry.name), rel);
      } else {
        out.push(`f ${rel} ${fs.statSync(path.join(current, entry.name)).size}`);
      }
    }
  };
  walk(dir, '');
  return out;
}

/** Directory symlinks: junctions on Windows need no elevation. */
function trySymlinkDir(target, linkPath) {
  try {
    fs.symlinkSync(target, linkPath, os.platform() === 'win32' ? 'junction' : 'dir');
    return true;
  } catch {
    return false;
  }
}

before(() => { fs.mkdirSync(TMP_ROOT, { recursive: true }); });

after(async () => {
  await fsp.rm(TMP_ROOT, { recursive: true, force: true, maxRetries: 5 });
});

// ---------------------------------------------------------------- config plumbing

test('normalizeConfig applies defaults, lowercases extensions and drops pug', () => {
  const cfg = normalizeConfig({ imageExtensions: ['.JPG', '.PNG'], max_thumb_size: 0, pug: 'gallery5' });
  assert.deepStrictEqual(cfg.imageExtensions, ['.jpg', '.png']);
  assert.strictEqual(cfg.maxThumbSize, 250);
  assert.strictEqual(cfg.pageSize, 60);
  assert.strictEqual(cfg.pug, undefined);
});

test('/api/config exposes controls without leaking the root path', async () => {
  const dir = makeFixtureDir('config');
  await writeImage(path.join(dir, 'a.png'), 10);
  const srv = await startSettledServer(baseConfig(dir));
  try {
    const res = await fetch(`${srv.base}/api/config`);
    const body = await res.json();
    assert.strictEqual(res.headers.get('cache-control'), 'no-store');
    assert.strictEqual(body.title, 'Test Gallery');
    assert.strictEqual(body.pageSize, 10);
    assert.strictEqual(body.hashConcurrency, 2);
    assert.match(body.libraryId, /^[0-9a-f]{32}$/);
    const serialized = JSON.stringify(body);
    assert.ok(!serialized.includes(dir), 'library root must not be exposed');
    assert.ok(!serialized.includes(path.basename(dir)), 'library root must not be exposed');
    assert.strictEqual(res.headers.get('x-powered-by'), null);
  } finally {
    await srv.close();
  }
});

// -------------------------------------------------------------------- scan stream

test('scan emits NDJSON file events before completion and reports every file', async () => {
  const dir = makeFixtureDir('scan');
  for (let i = 0; i < 120; i++) {
    await writeImage(path.join(dir, `sub${i % 4}`, `img${i}.png`), i % 200);
  }
  const srv = await startSettledServer(baseConfig(dir));
  try {
    const res = await fetch(`${srv.base}/api/scan`);
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    let sawFileWhileStreaming = false;
    let files = 0;
    let end = null;
    for (;;) {
      const chunk = await reader.read();
      if (chunk.done) break;
      buffer += decoder.decode(chunk.value, { stream: true });
      let nl;
      while ((nl = buffer.indexOf('\n')) !== -1) {
        const line = buffer.slice(0, nl);
        buffer = buffer.slice(nl + 1);
        if (!line.trim()) continue;
        const event = JSON.parse(line);
        if (event.type === 'file') {
          files += 1;
          if (!end) sawFileWhileStreaming = true;
        }
        if (event.type === 'end') end = event;
      }
    }
    assert.ok(sawFileWhileStreaming, 'file events must arrive before the stream finishes');
    assert.strictEqual(files, 120);
    assert.strictEqual(end.count, 120);
    assert.strictEqual(end.errors, 0);
    assert.strictEqual(end.complete, true);
    assert.ok(typeof end.durationMs === 'number');
  } finally {
    await srv.close();
  }
});

test('scan events carry stable ids, normalized virtual paths and metadata versions', async () => {
  const dir = makeFixtureDir('events');
  await writeImage(path.join(dir, 'nested', 'deep', 'one.png'), 12);
  const srv = await startSettledServer(baseConfig(dir));
  try {
    const first = fileEvents(await readScan(srv.base));
    const second = fileEvents(await readScan(srv.base));
    assert.strictEqual(first.length, 1);
    assert.strictEqual(first[0].path, 'nested/deep/one.png');
    assert.strictEqual(first[0].name, 'one.png');
    assert.ok(first[0].size > 0);
    assert.match(first[0].version, /^[0-9a-f]{24}$/);
    assert.strictEqual(first[0].locationId, second[0].locationId);
    assert.strictEqual(first[0].version, second[0].version, 'version is stable while metadata is stable');
  } finally {
    await srv.close();
  }
});

test('extensions match case-insensitively', async () => {
  const dir = makeFixtureDir('ext');
  await writeImage(path.join(dir, 'Upper.PNG'), 33);
  await writeImage(path.join(dir, 'lower.png'), 34);
  await fsp.writeFile(path.join(dir, 'notes.TXT'), 'ignore me');
  const srv = await startSettledServer(baseConfig(dir));
  try {
    const events = fileEvents(await readScan(srv.base));
    const files = events.map((e) => e.path).sort();
    assert.deepStrictEqual(files, ['Upper.PNG', 'lower.png']);

    const upper = events.find((e) => e.path === 'Upper.PNG');
    const thumb = await fetch(
      `${srv.base}/api/thumbnail?path=${encodeURIComponent('Upper.PNG')}&v=${upper.version}`
    );
    assert.strictEqual(thumb.status, 200);
    assert.strictEqual(thumb.headers.get('content-type'), 'image/jpeg');
    await thumb.arrayBuffer();
  } finally {
    await srv.close();
  }
});

// ------------------------------------------------------------------- content ids

test('byte-identical files at different locations share one content id', async () => {
  const dir = makeFixtureDir('dupes');
  const original = path.join(dir, 'a', 'photo.png');
  await writeImage(original, 77);
  await fsp.mkdir(path.join(dir, 'b'), { recursive: true });
  const copy = path.join(dir, 'b', 'copy.png');
  await fsp.copyFile(original, copy);
  const different = path.join(dir, 'b', 'other.png');
  await writeImage(different, 200);

  const srv = await startSettledServer(baseConfig(dir));
  try {
    const events = fileEvents(await readScan(srv.base));
    assert.strictEqual(events.length, 3);
    const ids = {};
    for (const event of events) {
      const res = await fetch(`${srv.base}/api/content-id?path=${encodeURIComponent(event.path)}&v=${event.version}`);
      assert.strictEqual(res.status, 200);
      const body = await res.json();
      assert.match(body.contentId, /^sha256:[0-9a-f]{64}$/);
      assert.strictEqual(body.version, event.version);
      ids[event.path] = body.contentId;
    }
    assert.strictEqual(ids['a/photo.png'], ids['b/copy.png'], 'identical bytes must share a content id');
    assert.notStrictEqual(ids['a/photo.png'], ids['b/other.png']);
    assert.notStrictEqual(
      events.find((e) => e.path === 'a/photo.png').version,
      events.find((e) => e.path === 'b/copy.png').version,
      'distinct locations keep distinct metadata versions'
    );
  } finally {
    await srv.close();
  }
});

// ------------------------------------------------------- fingerprint invalidation

test('metadata change produces a new version and stale versions are rejected with 409', async () => {
  const dir = makeFixtureDir('version');
  const file = path.join(dir, 'shot.png');
  await writeImage(file, 44);
  const srv = await startSettledServer(baseConfig(dir));
  try {
    const before = fileEvents(await readScan(srv.base))[0];

    const okThumb = await fetch(`${srv.base}/api/thumbnail?path=shot.png&v=${before.version}`);
    assert.strictEqual(okThumb.status, 200);
    await okThumb.arrayBuffer();

    await writeImage(file, 210);
    const past = new Date(Date.now() - 60000);
    await fsp.utimes(file, past, past);
    await settleFixture(dir);

    const after = fileEvents(await readScan(srv.base))[0];
    assert.notStrictEqual(after.version, before.version, 'changed metadata must change the version');

    for (const endpoint of ['thumbnail', 'image', 'content-id']) {
      const stale = await fetch(`${srv.base}/api/${endpoint}?path=shot.png&v=${before.version}`);
      assert.strictEqual(stale.status, 409, `${endpoint} must reject a stale version`);
      assert.strictEqual(stale.headers.get('cache-control'), 'no-store');
      await stale.text();
    }

    const fresh = await fetch(`${srv.base}/api/content-id?path=shot.png&v=${after.version}`);
    assert.strictEqual(fresh.status, 200);
    await fresh.json();
  } finally {
    await srv.close();
  }
});

test('the version survives reading the file, so immutable URLs stay valid', async () => {
  const dir = makeFixtureDir('stable');
  await writeImage(path.join(dir, 'stable.png'), 55);
  const srv = await startSettledServer(baseConfig(dir));
  try {
    const before = fileEvents(await readScan(srv.base))[0];
    for (const endpoint of ['thumbnail', 'image', 'content-id']) {
      const res = await fetch(`${srv.base}/api/${endpoint}?path=stable.png&v=${before.version}`);
      assert.strictEqual(res.status, 200, `${endpoint} must accept the current version`);
      await res.arrayBuffer();
    }
    const after = fileEvents(await readScan(srv.base))[0];
    assert.strictEqual(after.version, before.version,
      'serving a file must not invalidate its own immutable URL');
  } finally {
    await srv.close();
  }
});

// -------------------------------------------------------------- image endpoints

test('thumbnail streams JPEG with immutable versioned caching and an ETag', async () => {
  const dir = makeFixtureDir('thumb');
  await writeImage(path.join(dir, 'pic.png'), 90);
  const srv = await startSettledServer(baseConfig(dir));
  try {
    const event = fileEvents(await readScan(srv.base))[0];
    const res = await fetch(`${srv.base}/api/thumbnail?path=pic.png&v=${event.version}`);
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.headers.get('content-type'), 'image/jpeg');
    assert.strictEqual(res.headers.get('cache-control'), 'public, max-age=31536000, immutable');
    const etag = res.headers.get('etag');
    assert.ok(etag && etag.includes(event.version), 'ETag must derive from the version');
    const bytes = Buffer.from(await res.arrayBuffer());
    assert.strictEqual(bytes[0], 0xff);
    assert.strictEqual(bytes[1], 0xd8, 'JPEG SOI marker expected');

    const revalidate = await fetch(`${srv.base}/api/thumbnail?path=pic.png&v=${event.version}`, {
      headers: { 'If-None-Match': etag },
    });
    assert.strictEqual(revalidate.status, 304);
    await revalidate.arrayBuffer();
  } finally {
    await srv.close();
  }
});

test('original image endpoint returns the correct MIME type, bytes and immutable header', async () => {
  const dir = makeFixtureDir('orig');
  const file = path.join(dir, 'full.png');
  await writeImage(file, 120);
  const srv = await startSettledServer(baseConfig(dir));
  try {
    const event = fileEvents(await readScan(srv.base))[0];
    const res = await fetch(`${srv.base}/api/image?path=full.png&v=${event.version}`);
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.headers.get('content-type'), 'image/png');
    assert.strictEqual(res.headers.get('cache-control'), 'public, max-age=31536000, immutable');
    assert.ok((res.headers.get('etag') || '').includes(event.version));
    const bytes = Buffer.from(await res.arrayBuffer());
    assert.deepStrictEqual(bytes, await fsp.readFile(file), 'original bytes must be served verbatim');
  } finally {
    await srv.close();
  }
});

// ------------------------------------------------------------- path validation

test('traversal, absolute, drive, UNC, NUL and unsupported paths are rejected', async () => {
  const dir = makeFixtureDir('paths');
  await writeImage(path.join(dir, 'inside.png'), 5);
  const outside = path.join(TMP_ROOT, `outside-${crypto.randomBytes(3).toString('hex')}.png`);
  await writeImage(outside, 6);
  const srv = await startSettledServer(baseConfig(dir));
  try {
    const bad = [
      '../' + path.basename(outside),
      '..\\' + path.basename(outside),
      'sub/../../escape.png',
      './inside.png',
      '/etc/passwd.png',
      '\\\\server\\share\\x.png',
      'C:\\Windows\\win.png',
      'C:/Windows/win.png',
      outside,
      'inside\u0000.png',
      'notes.txt',
      '',
    ];
    for (const candidate of bad) {
      for (const endpoint of ['thumbnail', 'image', 'content-id']) {
        // A syntactically valid version proves the path itself is what is rejected.
        const res = await fetch(
          `${srv.base}/api/${endpoint}?path=${encodeURIComponent(candidate)}&v=abc123`
        );
        assert.strictEqual(res.status, 400, `${endpoint} must reject ${JSON.stringify(candidate)}`);
        const body = await res.text();
        assert.ok(!body.includes(dir), 'errors must not leak absolute paths');
      }
    }
    const missing = await fetch(`${srv.base}/api/image?path=nope.png&v=abc123`);
    assert.strictEqual(missing.status, 404);
    await missing.text();

    const inside = fileEvents(await readScan(srv.base)).find((e) => e.path === 'inside.png');
    for (const endpoint of ['thumbnail', 'image', 'content-id']) {
      const noVersion = await fetch(`${srv.base}/api/${endpoint}?path=inside.png`);
      assert.strictEqual(noVersion.status, 400, `${endpoint} must require a version`);
      await noVersion.text();
    }

    const good = await fetch(`${srv.base}/api/image?path=inside.png&v=${inside.version}`);
    assert.strictEqual(good.status, 200);
    await good.arrayBuffer();
  } finally {
    await srv.close();
  }
});

// -------------------------------------------------------------------- symlinks

test('symlink cycles terminate and one target reached through two locations stays listed', async (t) => {
  const dir = makeFixtureDir('symlink');
  const shared = path.join(dir, 'shared');
  await writeImage(path.join(shared, 'shared.png'), 60);
  if (!trySymlinkDir(shared, path.join(dir, 'linkA'))) {
    t.skip('directory symlinks are not permitted on this system');
    return;
  }
  trySymlinkDir(shared, path.join(dir, 'linkB'));
  trySymlinkDir(dir, path.join(shared, 'loop'));

  const srv = await startSettledServer(baseConfig(dir));
  try {
    const events = await Promise.race([
      readScan(srv.base),
      new Promise((_, reject) => setTimeout(() => reject(new Error('scan did not terminate')), 20000)),
    ]);
    const paths = fileEvents(events).map((e) => e.path).sort();
    assert.ok(paths.includes('shared/shared.png'));
    assert.ok(paths.includes('linkA/shared.png'), 'first symlinked location must be listed');
    assert.ok(paths.includes('linkB/shared.png'), 'second symlinked location must be listed too');
    assert.strictEqual(endEvent(events).complete, true);

    const viaLink = fileEvents(events).find((e) => e.path === 'linkA/shared.png');
    const res = await fetch(`${srv.base}/api/image?path=${encodeURIComponent(viaLink.path)}&v=${viaLink.version}`);
    assert.strictEqual(res.status, 200, 'a configured symlinked location must remain readable');
    await res.arrayBuffer();
  } finally {
    await srv.close();
  }
});

test('a broken directory link marks the scan incomplete', async (t) => {
  const dir = makeFixtureDir('incomplete');
  await writeImage(path.join(dir, 'ok.png'), 15);
  const victim = path.join(TMP_ROOT, `victim-${crypto.randomBytes(3).toString('hex')}`);
  await fsp.mkdir(victim, { recursive: true });
  if (!trySymlinkDir(victim, path.join(dir, 'dangling'))) {
    t.skip('directory symlinks are not permitted on this system');
    return;
  }
  await fsp.rm(victim, { recursive: true, force: true });

  const srv = await startSettledServer(baseConfig(dir));
  try {
    const events = await readScan(srv.base);
    const end = endEvent(events);
    assert.strictEqual(end.complete, false, 'unreadable entries must mark the scan incomplete');
    assert.ok(end.errors >= 1);
    assert.strictEqual(fileEvents(events).length, 1, 'readable files are still reported');
  } finally {
    await srv.close();
  }
});

// --------------------------------------------------------------- bounded work

test('bounded limiter rejects overflow explicitly instead of dropping work', async () => {
  const limiter = createLimiter(1, 1);
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const running = limiter.run(() => gate);
  const queued = limiter.run(async () => 'queued');
  await assert.rejects(limiter.run(async () => 'overflow'), (err) => err.code === 'QUEUE_FULL');
  release('running');
  assert.strictEqual(await running, 'running');
  assert.strictEqual(await queued, 'queued');
  await new Promise((resolve) => setImmediate(resolve));
  assert.strictEqual(limiter.active, 0);
  assert.strictEqual(limiter.pending, 0);
});

test('aborted queued requests free their queue slot immediately', async () => {
  const limiter = createLimiter(1, 1);
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const busy = limiter.run(() => gate);
  const controller = new AbortController();
  const pending = limiter.run(async () => 'never', controller.signal);
  controller.abort();
  await assert.rejects(pending, (err) => err.code === 'ABORTED');
  assert.strictEqual(limiter.pending, 0, 'an aborted waiter must leave the bounded queue immediately');
  const replacement = limiter.run(async () => 'replacement');
  release('done');
  assert.strictEqual(await busy, 'done');
  assert.strictEqual(await replacement, 'replacement');
});

// ----------------------------------------------------------- no cache artifacts

test('serving thumbnails, originals and hashes creates no server-side files', async () => {
  const dir = makeFixtureDir('nocache');
  await writeImage(path.join(dir, 'one.png'), 20);
  await writeImage(path.join(dir, 'deep', 'two.png'), 21);
  const before = snapshotTree(dir);
  const repoBefore = fs.readdirSync(path.join(__dirname, '..')).sort();

  const srv = await startSettledServer(baseConfig(dir));
  try {
    for (const event of fileEvents(await readScan(srv.base))) {
      const q = `path=${encodeURIComponent(event.path)}&v=${event.version}`;
      await (await fetch(`${srv.base}/api/thumbnail?${q}`)).arrayBuffer();
      await (await fetch(`${srv.base}/api/image?${q}`)).arrayBuffer();
      await (await fetch(`${srv.base}/api/content-id?${q}`)).json();
    }
  } finally {
    await srv.close();
  }

  assert.deepStrictEqual(snapshotTree(dir), before, 'no derivative may be written into the library');
  assert.deepStrictEqual(fs.readdirSync(path.join(__dirname, '..')).sort(), repoBefore,
    'no cache/index file may be written next to the app');
});

// ------------------------------------------------------------------ static site

test('static client is served and revalidates instead of being immutable', async () => {
  const dir = makeFixtureDir('static');
  await writeImage(path.join(dir, 'x.png'), 8);
  const srv = await startSettledServer(baseConfig(dir));
  try {
    const html = await fetch(`${srv.base}/`);
    assert.strictEqual(html.status, 200);
    assert.match(html.headers.get('content-type') || '', /text\/html/);
    assert.strictEqual(html.headers.get('cache-control'), 'no-cache');
    const body = await html.text();
    assert.ok(body.includes('app.js'));
    assert.ok(!body.includes('pug'));

    const script = await fetch(`${srv.base}/app.js`);
    assert.strictEqual(script.status, 200);
    assert.strictEqual(script.headers.get('cache-control'), 'no-cache');
    await script.text();

    const missing = await fetch(`${srv.base}/does-not-exist`);
    assert.strictEqual(missing.status, 404);
    await missing.text();
  } finally {
    await srv.close();
  }
});
