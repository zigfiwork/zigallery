'use strict';

/**
 * Zigallery server.
 *
 * Design rules (see README.md):
 *  - The server never writes a cache, index, thumbnail or database file.
 *  - The server never materialises the whole collection in memory: the scan is a
 *    streaming NDJSON walk and every derivative endpoint is stateless.
 *  - The only server state is small, bounded, ephemeral concurrency bookkeeping.
 */

const express = require('express');
const fs = require('fs');
const fsp = fs.promises;
const path = require('path');
const crypto = require('crypto');
const { once } = require('events');
const { pipeline } = require('stream/promises');
const sharp = require('sharp');

const DEFAULT_CONFIG = {
  title: 'ZiGallery',
  port: 3000,
  imageFolder: 'img/',
  date_subfolder: false,
  imageExtensions: ['.jpg', '.jpeg', '.png', '.webp', '.gif'],
  max_thumb_size: 250,
  page_size: 60,
  thumbnail_concurrency: 4,
  hash_concurrency: 2,
  work_queue_limit: 64,
};

const MIME_BY_EXT = {
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.png': 'image/png',
  '.webp': 'image/webp',
  '.gif': 'image/gif',
  '.avif': 'image/avif',
  '.bmp': 'image/bmp',
  '.tif': 'image/tiff',
  '.tiff': 'image/tiff',
  '.svg': 'image/svg+xml',
};

const IMMUTABLE_CACHE = 'public, max-age=31536000, immutable';

function positiveInt(value, fallback) {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  const i = Math.floor(n);
  return i > 0 ? i : fallback;
}

function normalizeConfig(raw) {
  const source = raw || {};
  const extensions = Array.isArray(source.imageExtensions) && source.imageExtensions.length
    ? source.imageExtensions
    : DEFAULT_CONFIG.imageExtensions;
  return {
    title: source.title ?? DEFAULT_CONFIG.title,
    port: positiveInt(source.port, DEFAULT_CONFIG.port),
    imageFolder: source.imageFolder ?? DEFAULT_CONFIG.imageFolder,
    dateSubfolder: source.date_subfolder ?? DEFAULT_CONFIG.date_subfolder,
    imageExtensions: extensions.map(function (e) { return String(e).toLowerCase(); }),
    maxThumbSize: positiveInt(source.max_thumb_size, DEFAULT_CONFIG.max_thumb_size),
    pageSize: positiveInt(source.page_size, DEFAULT_CONFIG.page_size),
    thumbnailConcurrency: positiveInt(source.thumbnail_concurrency, DEFAULT_CONFIG.thumbnail_concurrency),
    hashConcurrency: positiveInt(source.hash_concurrency, DEFAULT_CONFIG.hash_concurrency),
    workQueueLimit: positiveInt(source.work_queue_limit, DEFAULT_CONFIG.work_queue_limit),
  };
}

/** Reads config.json from the current working directory, applying defaults. */
function loadConfig(cwd) {
  const dir = cwd || process.cwd();
  let raw = {};
  try {
    raw = JSON.parse(fs.readFileSync(path.join(dir, 'config.json'), 'utf8'));
  } catch (err) {
    if (err.code !== 'ENOENT') console.error('config.json could not be read:', err.message);
  }
  return normalizeConfig(raw);
}

function sha256Hex(input) {
  return crypto.createHash('sha256').update(input).digest('hex');
}

function abortError() {
  const err = new Error('Client disconnected');
  err.code = 'ABORTED';
  return err;
}

function httpError(code, status, message) {
  const err = new Error(message);
  err.code = code;
  err.status = status;
  return err;
}

/**
 * Bounded work limiter: at most `concurrency` running tasks and `queueLimit`
 * waiting tasks. Overflow is rejected explicitly, never silently dropped.
 */
function createLimiter(concurrency, queueLimit) {
  let active = 0;
  const queue = [];

  function settle(item, callback, value) {
    if (item.signal && item.onAbort) {
      item.signal.removeEventListener('abort', item.onAbort);
    }
    callback(value);
  }

  function pump() {
    while (active < concurrency && queue.length > 0) {
      const item = queue.shift();
      if (item.signal && item.signal.aborted) {
        settle(item, item.reject, abortError());
        continue;
      }
      active += 1;
      Promise.resolve()
        .then(item.fn)
        .then(
          function (value) { settle(item, item.resolve, value); },
          function (err) { settle(item, item.reject, err); }
        )
        .finally(function () {
          active -= 1;
          pump();
        });
    }
  }

  return {
    get active() { return active; },
    get pending() { return queue.length; },
    run(fn, signal) {
      if (signal && signal.aborted) return Promise.reject(abortError());
      if (active >= concurrency && queue.length >= queueLimit) {
        const err = new Error('Server is busy, retry shortly');
        err.code = 'QUEUE_FULL';
        return Promise.reject(err);
      }
      return new Promise(function (resolve, reject) {
        const item = {
          fn: fn,
          resolve: resolve,
          reject: reject,
          signal: signal,
          onAbort: null,
        };
        if (signal) {
          item.onAbort = function () {
            const index = queue.indexOf(item);
            if (index === -1) return;
            queue.splice(index, 1);
            settle(item, reject, abortError());
          };
          signal.addEventListener('abort', item.onAbort, { once: true });
        }
        queue.push(item);
        pump();
      });
    },
  };
}

function createApp(userConfig) {
  const config = normalizeConfig(
    userConfig && userConfig.maxThumbSize !== undefined ? denormalize(userConfig) : userConfig
  );

  const app = express();
  app.disable('x-powered-by');
  app.set('etag', false);

  const thumbLimiter = createLimiter(config.thumbnailConcurrency, config.workQueueLimit);
  const hashLimiter = createLimiter(config.hashConcurrency, config.workQueueLimit);

  /** Absolute root for the current request (date_subfolder is evaluated live). */
  function imageRoot() {
    const base = path.resolve(String(config.imageFolder));
    if (!config.dateSubfolder) return base;
    const d = new Date();
    const stamp = d.getFullYear()
      + '-' + String(d.getMonth() + 1).padStart(2, '0')
      + '-' + String(d.getDate()).padStart(2, '0');
    return path.join(base, stamp);
  }

  function libraryId() {
    // Keep one browser database when date_subfolder rotates at midnight. A
    // successful scan removes the previous day's records from that database.
    const base = path.resolve(String(config.imageFolder));
    return sha256Hex('zigallery:' + base + ':date=' + config.dateSubfolder).slice(0, 32);
  }

  function extensionAllowed(name) {
    return config.imageExtensions.indexOf(path.extname(name).toLowerCase()) !== -1;
  }

  /**
   * Robust metadata fingerprint. Not content identity - see README limitations.
   *
   * On NTFS an access-time update bumps ctime, so reading a file would otherwise
   * invalidate its own immutable URL. Windows therefore contributes the stable
   * creation time instead; every other platform uses ctime as intended.
   */
  function fingerprint(bigStat) {
    const changeNs = process.platform === 'win32' ? bigStat.birthtimeNs : bigStat.ctimeNs;
    const tuple = [
      bigStat.size,
      bigStat.mtimeNs,
      changeNs,
      bigStat.dev,
      bigStat.ino,
    ].join('|');
    return sha256Hex(tuple).slice(0, 24);
  }

  function locationIdFor(virtualPath) {
    return sha256Hex('loc:' + virtualPath).slice(0, 24);
  }

  function physicalIdFor(bigStat) {
    return sha256Hex('phy:' + bigStat.dev + ':' + bigStat.ino).slice(0, 16);
  }

  /**
   * Stateless validation of a raw virtual path. Performed independently on every
   * request; nothing is remembered between requests.
   */
  function validateVirtualPath(rawPath) {
    if (typeof rawPath !== 'string' || rawPath.length === 0) {
      throw httpError('INVALID_PATH', 400, 'Missing path');
    }
    if (rawPath.indexOf('\u0000') !== -1) {
      throw httpError('INVALID_PATH', 400, 'Invalid path');
    }
    if (rawPath.charAt(0) === '/' || rawPath.charAt(0) === '\\') {
      throw httpError('INVALID_PATH', 400, 'Absolute paths are not allowed');
    }
    if (/^[A-Za-z]:/.test(rawPath)) {
      throw httpError('INVALID_PATH', 400, 'Drive paths are not allowed');
    }
    if (path.isAbsolute(rawPath) || path.win32.isAbsolute(rawPath) || path.posix.isAbsolute(rawPath)) {
      throw httpError('INVALID_PATH', 400, 'Absolute paths are not allowed');
    }
    const segments = rawPath.split(/[/\\]+/);
    for (const segment of segments) {
      if (segment === '' || segment === '.' || segment === '..') {
        throw httpError('INVALID_PATH', 400, 'Invalid path segment');
      }
    }
    if (!extensionAllowed(segments[segments.length - 1])) {
      throw httpError('INVALID_PATH', 400, 'Unsupported file extension');
    }

    const root = imageRoot();
    // Lexical resolution only: an existing symlink configured beneath the root may
    // still resolve outside of it, while "..", absolute and UNC input is blocked.
    const absolute = path.resolve(root, segments.join(path.sep));
    const rootWithSep = root.endsWith(path.sep) ? root : root + path.sep;
    if (absolute !== root && absolute.indexOf(rootWithSep) !== 0) {
      throw httpError('INVALID_PATH', 400, 'Path escapes the library root');
    }
    return { absolute: absolute, virtualPath: segments.join('/') };
  }

  /** Validate + stat + version check. Throws INVALID_PATH / NOT_FOUND / STALE. */
  async function resolveRequest(req) {
    const resolved = validateVirtualPath(req.query.path);
    const requested = req.query.v;
    // The version is mandatory: an unversioned URL must never receive an
    // immutable response, or a stale derivative would be cached forever.
    if (typeof requested !== 'string' || requested.length === 0) {
      throw httpError('INVALID_PATH', 400, 'Missing version');
    }
    let bigStat;
    try {
      bigStat = await fsp.stat(resolved.absolute, { bigint: true });
    } catch {
      throw httpError('NOT_FOUND', 404, 'File not found');
    }
    if (!bigStat.isFile()) {
      throw httpError('NOT_FOUND', 404, 'Not a file');
    }
    const version = fingerprint(bigStat);
    if (requested !== version) {
      throw httpError('STALE', 409, 'Stale version');
    }
    return {
      absolute: resolved.absolute,
      virtualPath: resolved.virtualPath,
      version: version,
      size: Number(bigStat.size),
    };
  }

  function sendError(res, err) {
    if (res.headersSent) {
      res.destroy();
      return;
    }
    res.setHeader('Cache-Control', 'no-store');
    res.removeHeader('ETag');
    if (err.code === 'ABORTED' || err.code === 'ECONNABORTED') {
      res.destroy();
      return;
    }
    if (err.code === 'QUEUE_FULL') {
      res.setHeader('Retry-After', '1');
      res.status(503).type('text/plain').send('Server is busy, retry shortly');
      return;
    }
    const status = err.status || err.statusCode || 500;
    // Never expose absolute server paths.
    const message = status >= 500 ? 'Internal error' : err.message;
    res.status(status).type('text/plain').send(message);
  }

  function requestAbortController(req, res) {
    const controller = new AbortController();
    const abort = function () { controller.abort(); };
    req.on('aborted', abort);
    res.on('close', abort);
    return controller;
  }

  // ---------------------------------------------------------------- /api/config

  app.get('/api/config', function (req, res) {
    res.setHeader('Cache-Control', 'no-store');
    res.json({
      title: config.title,
      libraryId: libraryId(),
      pageSize: config.pageSize,
      maxThumbSize: config.maxThumbSize,
      hashConcurrency: config.hashConcurrency,
      thumbnailConcurrency: config.thumbnailConcurrency,
      workQueueLimit: config.workQueueLimit,
      imageExtensions: config.imageExtensions,
    });
  });

  // ------------------------------------------------------------------ /api/scan

  /**
   * Streaming traversal. Yields one file at a time; never accumulates a list.
   * `ancestryReal` holds the realpaths of the current branch only (depth bounded)
   * so a symlink cycle terminates, while the same target reached through two
   * distinct locations stays listed as two separate locations.
   */
  async function* walk(absDir, virtualDir, ancestryReal, state) {
    if (state.aborted) return;
    let dir;
    try {
      dir = await fsp.opendir(absDir);
    } catch {
      state.errors += 1;
      state.complete = false;
      return;
    }
    let iterated = false;
    try {
      for await (const entry of dir) {
        iterated = true; // the async iterator now owns closing the handle
        if (state.aborted) return;
        const childAbs = path.join(absDir, entry.name);
        const childVirtual = virtualDir ? virtualDir + '/' + entry.name : entry.name;

        let isDirectory = entry.isDirectory();
        let isFile = entry.isFile();
        if (entry.isSymbolicLink()) {
          try {
            const target = await fsp.stat(childAbs);
            isDirectory = target.isDirectory();
            isFile = target.isFile();
          } catch {
            state.errors += 1;
            state.complete = false;
            continue;
          }
        }

        if (isDirectory) {
          let real;
          try {
            real = await fsp.realpath(childAbs);
          } catch {
            state.errors += 1;
            state.complete = false;
            continue;
          }
          if (ancestryReal.has(real)) continue; // cycle within this branch
          const nextAncestry = new Set(ancestryReal);
          nextAncestry.add(real);
          yield* walk(childAbs, childVirtual, nextAncestry, state);
        } else if (isFile && extensionAllowed(entry.name)) {
          yield { absolute: childAbs, virtualPath: childVirtual, name: entry.name };
        }
      }
      iterated = true;
    } finally {
      if (!iterated) {
        try { await dir.close(); } catch { /* already closed */ }
      }
    }
  }

  app.get('/api/scan', async function (req, res) {
    const controller = requestAbortController(req, res);
    const signal = controller.signal;
    const state = { aborted: false, errors: 0, complete: true };
    signal.addEventListener('abort', function () { state.aborted = true; }, { once: true });

    res.setHeader('Content-Type', 'application/x-ndjson; charset=utf-8');
    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('X-Accel-Buffering', 'no');

    const started = Date.now();
    const scanId = started + '-' + crypto.randomBytes(4).toString('hex');
    let count = 0;

    async function writeLine(obj) {
      if (state.aborted) return false;
      const ok = res.write(JSON.stringify(obj) + '\n');
      if (!ok) {
        try {
          await once(res, 'drain', { signal: signal });
        } catch {
          state.aborted = true;
          return false;
        }
      }
      return !state.aborted;
    }

    const startOk = await writeLine({
      type: 'start',
      scanId: scanId,
      libraryId: libraryId(),
      pageSize: config.pageSize,
    });
    if (!startOk) { res.end(); return; }

    const root = imageRoot();
    let rootReal = root;
    try {
      rootReal = await fsp.realpath(root);
    } catch {
      state.errors += 1;
      state.complete = false;
    }

    const walker = walk(root, '', new Set([rootReal]), state);
    try {
      for await (const file of walker) {
        if (state.aborted) break;
        let bigStat;
        try {
          bigStat = await fsp.stat(file.absolute, { bigint: true });
        } catch {
          state.errors += 1;
          state.complete = false;
          continue;
        }
        count += 1;
        const ok = await writeLine({
          type: 'file',
          locationId: locationIdFor(file.virtualPath),
          path: file.virtualPath,
          name: file.name,
          size: Number(bigStat.size),
          mtimeMs: Number(bigStat.mtimeMs),
          version: fingerprint(bigStat),
          physicalId: physicalIdFor(bigStat),
        });
        if (!ok) break;
      }
    } catch {
      state.errors += 1;
      state.complete = false;
    } finally {
      // Stops the generator promptly and closes any open directory handles.
      try { await walker.return(undefined); } catch { /* ignore */ }
    }

    if (state.aborted) {
      res.end();
      return;
    }
    await writeLine({
      type: 'end',
      scanId: scanId,
      count: count,
      durationMs: Date.now() - started,
      errors: state.errors,
      complete: state.complete && !state.aborted,
    });
    res.end();
  });

  // ------------------------------------------------------------- /api/thumbnail

  app.get('/api/thumbnail', async function (req, res) {
    const controller = requestAbortController(req, res);
    try {
      const target = await resolveRequest(req);
      const etag = '"t' + config.maxThumbSize + '-' + target.version + '"';
      if (req.headers['if-none-match'] === etag) {
        res.setHeader('ETag', etag);
        res.setHeader('Cache-Control', IMMUTABLE_CACHE);
        res.status(304).end();
        return;
      }
      await thumbLimiter.run(async function () {
        if (controller.signal.aborted) throw abortError();
        res.setHeader('Content-Type', 'image/jpeg');
        res.setHeader('Cache-Control', IMMUTABLE_CACHE);
        res.setHeader('ETag', etag);
        // Streams straight from disk through sharp to the socket: no buffer, no file.
        const transformer = sharp(target.absolute)
          .rotate()
          .resize({ width: config.maxThumbSize, withoutEnlargement: true })
          .jpeg();
        await pipeline(transformer, res, { signal: controller.signal });
      }, controller.signal);
    } catch (err) {
      sendError(res, err);
    }
  });

  // ----------------------------------------------------------------- /api/image

  app.get('/api/image', async function (req, res) {
    let target;
    try {
      target = await resolveRequest(req);
    } catch (err) {
      sendError(res, err);
      return;
    }
    const ext = path.extname(target.absolute).toLowerCase();
    res.setHeader('Content-Type', MIME_BY_EXT[ext] || 'application/octet-stream');
    res.setHeader('Cache-Control', IMMUTABLE_CACHE);
    res.setHeader('ETag', '"o-' + target.version + '"');
    res.sendFile(target.absolute, {
      etag: false,
      lastModified: false,
      cacheControl: false,
      acceptRanges: true,
      dotfiles: 'allow',
    }, function (err) {
      if (err) sendError(res, err);
    });
  });

  // ------------------------------------------------------------ /api/content-id

  app.get('/api/content-id', async function (req, res) {
    const controller = requestAbortController(req, res);
    try {
      const target = await resolveRequest(req);
      const contentId = await hashLimiter.run(async function () {
        if (controller.signal.aborted) throw abortError();
        const hash = crypto.createHash('sha256');
        await pipeline(fs.createReadStream(target.absolute), hash, { signal: controller.signal });
        let after;
        try {
          after = fingerprint(await fsp.stat(target.absolute, { bigint: true }));
        } catch {
          throw httpError('STALE', 409, 'File changed while hashing');
        }
        if (after !== target.version) {
          throw httpError('STALE', 409, 'File changed while hashing');
        }
        return 'sha256:' + hash.digest('hex');
      }, controller.signal);

      res.setHeader('Cache-Control', IMMUTABLE_CACHE);
      res.setHeader('ETag', '"c-' + target.version + '"');
      res.json({
        path: target.virtualPath,
        version: target.version,
        size: target.size,
        contentId: contentId,
      });
    } catch (err) {
      sendError(res, err);
    }
  });

  // ---------------------------------------------------------------- static site

  app.use(express.static(path.join(__dirname, 'public'), {
    index: 'index.html',
    etag: true,
    lastModified: true,
    maxAge: 0,
    setHeaders: function (res) {
      // Static code revalidates normally; only versioned derivatives are immutable.
      res.setHeader('Cache-Control', 'no-cache');
    },
  }));

  app.use(function (req, res) {
    res.setHeader('Cache-Control', 'no-store');
    res.status(404).type('text/plain').send('Not found');
  });

  app.locals.zigalleryConfig = config;
  return app;
}

/** Accepts an already-normalized config object back into raw shape. */
function denormalize(cfg) {
  return {
    title: cfg.title,
    port: cfg.port,
    imageFolder: cfg.imageFolder,
    date_subfolder: cfg.dateSubfolder,
    imageExtensions: cfg.imageExtensions,
    max_thumb_size: cfg.maxThumbSize,
    page_size: cfg.pageSize,
    thumbnail_concurrency: cfg.thumbnailConcurrency,
    hash_concurrency: cfg.hashConcurrency,
    work_queue_limit: cfg.workQueueLimit,
  };
}

module.exports = {
  createApp: createApp,
  loadConfig: loadConfig,
  normalizeConfig: normalizeConfig,
  createLimiter: createLimiter,
  DEFAULT_CONFIG: DEFAULT_CONFIG,
};

if (require.main === module) {
  const config = loadConfig();
  const app = createApp(denormalize(config));
  app.listen(config.port, function () {
    console.log('Zigallery listening on port ' + config.port);
  });
}
