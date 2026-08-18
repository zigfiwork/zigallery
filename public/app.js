/*
 * Zigallery browser client.
 *
 * All persistence lives here: an IndexedDB index of locations + content groups,
 * plus the browser's native HTTP cache for versioned image derivatives.
 * The server keeps no cache of any kind.
 *
 * Hard rules enforced below:
 *  - never hold an IndexedDB transaction open across a network await;
 *  - never build a whole-library array/Set/Map, in JS or in the DOM;
 *  - only a complete scan may delete stale records.
 */
(function () {
  'use strict';

  var LOCATION_WRITE_BATCH = 128;  // scan records buffered before one IDB write
  var DEDUPE_READ_BATCH = 256;     // records read per short read transaction
  var DELETE_BATCH = 200;          // stale records deleted per transaction
  var GROUP_WRITE_BATCH = 128;     // group records written per transaction
  var HASH_WRITE_BATCH = 64;       // content ids written per transaction
  var HASH_CANDIDATE_BATCH = 128;  // equal-size candidates held for hashing
  var PATH_KEY_MAX = '\uffff';

  var els = {
    title: document.getElementById('title'),
    status: document.getElementById('status'),
    grid: document.getElementById('grid'),
    prev: document.getElementById('prev'),
    next: document.getElementById('next'),
    refresh: document.getElementById('refresh'),
    pageInfo: document.getElementById('pageInfo')
  };

  var config = null;
  var db = null;
  var scanController = null;
  var scanRunning = false;
  var activeGroupGen = null;
  var page = { firstKey: null, lastKey: null, index: 0, hasNext: false, rendered: false };

  // ------------------------------------------------------------- IndexedDB glue

  function req(request) {
    return new Promise(function (resolve, reject) {
      request.onsuccess = function () { resolve(request.result); };
      request.onerror = function () { reject(request.error); };
    });
  }

  function txDone(tx) {
    return new Promise(function (resolve, reject) {
      tx.oncomplete = function () { resolve(); };
      tx.onerror = function () { reject(tx.error); };
      tx.onabort = function () { reject(tx.error || new Error('Transaction aborted')); };
    });
  }

  function openDb(libraryId) {
    return new Promise(function (resolve, reject) {
      var open = indexedDB.open('zigallery:' + libraryId, 1);
      open.onupgradeneeded = function () {
        var idb = open.result;
        var locations = idb.createObjectStore('locations', { keyPath: 'locationId' });
        locations.createIndex('byPath', 'path', { unique: true });
        locations.createIndex('byScanSizePath', ['scanGen', 'size', 'path'], { unique: false });
        locations.createIndex('byContentId', 'contentId', { unique: false });
        locations.createIndex('byScanGen', 'scanGen', { unique: false });

        var groups = idb.createObjectStore('groups', { keyPath: 'storageKey' });
        groups.createIndex('byGenerationPath', ['groupGen', 'canonicalPath'], { unique: true });
        groups.createIndex('byGeneration', 'groupGen', { unique: false });

        idb.createObjectStore('meta', { keyPath: 'key' });
      };
      open.onsuccess = function () { resolve(open.result); };
      open.onerror = function () { reject(open.error); };
    });
  }

  async function metaGet(key, fallback) {
    var tx = db.transaction('meta', 'readonly');
    var value = await req(tx.objectStore('meta').get(key));
    await txDone(tx);
    return value === undefined ? fallback : value.value;
  }

  function groupGenerationRange(generation) {
    return IDBKeyRange.bound(
      [generation, ''],
      [generation, PATH_KEY_MAX]
    );
  }

  async function countGroups(generation) {
    if (generation === null || generation === undefined) return 0;
    var tx = db.transaction('groups', 'readonly');
    var index = tx.objectStore('groups').index('byGeneration');
    var n = await req(index.count(IDBKeyRange.only(generation)));
    await txDone(tx);
    return n;
  }

  // ------------------------------------------------------------------- helpers

  function setStatus(text, kind) {
    els.status.textContent = text;
    els.status.className = 'status' + (kind ? ' ' + kind : '');
  }

  function thumbUrl(item) {
    return '/api/thumbnail?path=' + encodeURIComponent(item.path) + '&v=' + encodeURIComponent(item.version);
  }

  function imageUrl(item) {
    return '/api/image?path=' + encodeURIComponent(item.path) + '&v=' + encodeURIComponent(item.version);
  }

  function baseName(p) {
    var i = p.lastIndexOf('/');
    return i === -1 ? p : p.slice(i + 1);
  }

  async function mapWithConcurrency(items, limit, worker) {
    var index = 0;
    var results = new Array(items.length);
    var lanes = [];
    var laneCount = Math.max(1, Math.min(limit, items.length));
    for (var i = 0; i < laneCount; i++) {
      lanes.push((async function () {
        while (index < items.length) {
          var mine = index++;
          results[mine] = await worker(items[mine]);
        }
      })());
    }
    await Promise.all(lanes);
    return results;
  }

  // --------------------------------------------------------------- DOM rendering

  function makeTile(item) {
    var fig = document.createElement('figure');
    fig.className = 'tile';

    var link = document.createElement('a');
    link.href = imageUrl(item);
    link.target = '_blank';
    link.rel = 'noopener';

    var img = document.createElement('img');
    img.loading = 'lazy';
    img.decoding = 'async';
    img.alt = baseName(item.path);
    img.src = thumbUrl(item);
    img.addEventListener('error', function () { img.alt = baseName(item.path) + ' (unavailable)'; });
    link.appendChild(img);

    var cap = document.createElement('figcaption');
    cap.textContent = baseName(item.path);
    cap.title = item.path;
    if (item.locationCount > 1) {
      var dup = document.createElement('span');
      dup.className = 'dupes';
      dup.textContent = ' \u00d7' + item.locationCount;
      dup.title = (item.locations || []).map(function (l) { return l.path; }).join('\n');
      cap.appendChild(dup);
    }

    fig.appendChild(link);
    fig.appendChild(cap);
    return fig;
  }

  /** Replaces the DOM wholesale: only the current page ever exists. */
  function renderTiles(items) {
    var nodes = items.map(makeTile);
    if (nodes.length === 0) {
      var empty = document.createElement('p');
      empty.className = 'empty';
      empty.textContent = 'No images yet.';
      nodes = [empty];
    }
    els.grid.replaceChildren.apply(els.grid, nodes);
  }

  /**
   * Reads one bounded page of groups through the canonical-path index.
   * direction: 'first' | 'next' | 'prev'
   */
  async function readGroupPage(direction) {
    if (activeGroupGen === null || activeGroupGen === undefined) {
      return { rows: [], hasMore: false };
    }
    var size = config.pageSize;
    var tx = db.transaction('groups', 'readonly');
    var index = tx.objectStore('groups').index('byGenerationPath');
    var range = groupGenerationRange(activeGroupGen);
    var cursorDir = 'next';
    if (direction === 'next' && page.lastKey !== null) {
      range = IDBKeyRange.bound(
        [activeGroupGen, page.lastKey],
        [activeGroupGen, PATH_KEY_MAX],
        true,
        false
      );
    } else if (direction === 'prev' && page.firstKey !== null) {
      range = IDBKeyRange.bound(
        [activeGroupGen, ''],
        [activeGroupGen, page.firstKey],
        false,
        true
      );
      cursorDir = 'prev';
    }

    var rows = await new Promise(function (resolve, reject) {
      var out = [];
      var request = index.openCursor(range, cursorDir);
      request.onerror = function () { reject(request.error); };
      request.onsuccess = function () {
        var cursor = request.result;
        if (!cursor || out.length >= size + 1) { resolve(out); return; }
        out.push({ key: cursor.key[1], value: cursor.value });
        cursor.continue();
      };
    });
    await txDone(tx);

    var hasMore = rows.length > size;
    if (hasMore) rows.length = size;
    if (cursorDir === 'prev') rows.reverse();
    return { rows: rows, hasMore: hasMore };
  }

  async function showPage(direction) {
    var result = await readGroupPage(direction);
    if (result.rows.length === 0) {
      if (direction === 'first') {
        page.firstKey = null;
        page.lastKey = null;
        page.index = 0;
        page.hasNext = false;
        renderTiles([]);
        updateControls(0);
      }
      return;
    }
    page.firstKey = result.rows[0].key;
    page.lastKey = result.rows[result.rows.length - 1].key;
    if (direction === 'first') page.index = 0;
    else if (direction === 'next') page.index += 1;
    else if (direction === 'prev') page.index = Math.max(0, page.index - 1);

    if (direction === 'prev') {
      // Coming backwards: there is always a page ahead of us.
      page.hasNext = true;
    } else {
      page.hasNext = result.hasMore;
    }
    page.rendered = true;

    renderTiles(result.rows.map(function (r) {
      return {
        path: r.value.canonicalPath,
        version: r.value.canonicalVersion,
        locationCount: r.value.locationCount,
        locations: r.value.locations
      };
    }));
    updateControls(result.rows.length);
  }

  function updateControls(shown) {
    els.prev.disabled = page.index === 0 || !page.rendered;
    els.next.disabled = !page.hasNext;
    els.pageInfo.textContent = shown ? 'Page ' + (page.index + 1) : '-';
  }

  // ------------------------------------------------------------------- scanning

  async function writeLocationBatch(records, generation) {
    if (records.length === 0) return;
    var tx = db.transaction('locations', 'readwrite');
    var store = tx.objectStore('locations');
    var done = txDone(tx);
    records.forEach(function (rec) {
      var lookup = store.get(rec.locationId);
      lookup.onsuccess = function () {
        var prev = lookup.result;
        // A superseded scan must never overwrite a newer generation.
        if (prev && Number(prev.scanGen) > generation) return;
        var contentId = (prev && prev.version === rec.version) ? prev.contentId : undefined;
        var row = {
          locationId: rec.locationId,
          path: rec.path,
          name: rec.name,
          size: rec.size,
          mtimeMs: rec.mtimeMs,
          version: rec.version,
          physicalId: rec.physicalId,
          scanGen: generation
        };
        if (contentId) row.contentId = contentId;
        store.put(row);
      };
    });
    await done;
  }

  async function deleteStaleLocations(generation) {
    var removed = 0;
    for (;;) {
      var tx = db.transaction('locations', 'readwrite');
      var index = tx.objectStore('locations').index('byScanGen');
      var deleted = await new Promise(function (resolve, reject) {
        var n = 0;
        var request = index.openCursor(IDBKeyRange.upperBound(generation, true));
        request.onerror = function () { reject(request.error); };
        request.onsuccess = function () {
          var cursor = request.result;
          if (!cursor || n >= DELETE_BATCH) { resolve(n); return; }
          cursor.delete();
          n += 1;
          cursor.continue();
        };
      });
      await txDone(tx);
      removed += deleted;
      if (deleted < DELETE_BATCH) break;
    }
    return removed;
  }

  /** One short read transaction over one scan generation. */
  async function readScanSizePathBatch(generation, afterKey, limit) {
    var tx = db.transaction('locations', 'readonly');
    var index = tx.objectStore('locations').index('byScanSizePath');
    var lower = afterKey || [generation, 0, ''];
    var upper = [generation, Number.MAX_VALUE, PATH_KEY_MAX];
    var range = IDBKeyRange.bound(lower, upper, Boolean(afterKey), false);
    var rows = await new Promise(function (resolve, reject) {
      var out = [];
      var request = index.openCursor(range, 'next');
      request.onerror = function () { reject(request.error); };
      request.onsuccess = function () {
        var cursor = request.result;
        if (!cursor || out.length >= limit) { resolve(out); return; }
        out.push({ key: cursor.key, value: cursor.value });
        cursor.continue();
      };
    });
    await txDone(tx);
    return rows;
  }

  async function fetchContentId(record, signal) {
    var url = '/api/content-id?path=' + encodeURIComponent(record.path) + '&v=' + encodeURIComponent(record.version);
    var res = await fetch(url, { signal: signal });
    if (!res.ok) {
      throw new Error('Content hash failed for ' + record.path + ' (' + res.status + ')');
    }
    var body = await res.json();
    if (body.version !== record.version) {
      throw new Error('Content changed while hashing ' + record.path);
    }
    return {
      locationId: record.locationId,
      version: record.version,
      scanGen: record.scanGen,
      contentId: body.contentId
    };
  }

  /** Writes hashed ids back, verifying the version has not changed meanwhile. */
  async function persistContentIds(results) {
    for (var offset = 0; offset < results.length; offset += HASH_WRITE_BATCH) {
      var slice = results.slice(offset, offset + HASH_WRITE_BATCH);
      var tx = db.transaction('locations', 'readwrite');
      var store = tx.objectStore('locations');
      var done = txDone(tx);
      slice.forEach(function (result) {
        var lookup = store.get(result.locationId);
        lookup.onsuccess = function () {
          var row = lookup.result;
          if (!row || row.version !== result.version || row.scanGen !== result.scanGen) return;
          row.contentId = result.contentId;
          store.put(row);
        };
      });
      await done;
    }
  }

  /**
   * Hashes only size buckets holding at least two records: identical content
   * implies identical size, so unique sizes can never be duplicates.
   * All network work happens with no transaction open.
   */
  async function processHashCandidates(candidates, signal) {
    var pending = candidates.filter(function (r) { return !r.contentId; });
    if (pending.length === 0) return { hashed: 0, failed: 0 };
    var outcomes = await mapWithConcurrency(pending, config.hashConcurrency, function (rec) {
      return fetchContentId(rec, signal).then(
        function (result) { return { result: result, error: null }; },
        function (error) { return { result: null, error: error }; }
      );
    });
    var ok = outcomes.filter(function (outcome) {
      return outcome.result !== null;
    }).map(function (outcome) {
      return outcome.result;
    });
    await persistContentIds(ok);
    return { hashed: ok.length, failed: outcomes.length - ok.length };
  }

  async function dedupe(generation, signal) {
    var afterKey = null;
    var currentSize = null;
    var firstOfSize = null;
    var duplicateSize = false;
    var candidates = [];
    var hashed = 0;
    var failed = 0;

    async function flushCandidates() {
      if (candidates.length === 0) return;
      var current = candidates;
      candidates = [];
      var result = await processHashCandidates(current, signal);
      hashed += result.hashed;
      failed += result.failed;
    }

    for (;;) {
      if (signal.aborted) return { hashed: hashed, failed: failed };
      var rows = await readScanSizePathBatch(generation, afterKey, DEDUPE_READ_BATCH);
      if (rows.length === 0) break;
      afterKey = rows[rows.length - 1].key;
      for (var i = 0; i < rows.length; i++) {
        var rec = rows[i].value;
        if (currentSize === null || rec.size !== currentSize) {
          currentSize = rec.size;
          firstOfSize = rec;
          duplicateSize = false;
        } else if (!duplicateSize) {
          candidates.push(firstOfSize, rec);
          firstOfSize = null;
          duplicateSize = true;
        } else {
          candidates.push(rec);
        }
        if (candidates.length >= HASH_CANDIDATE_BATCH) {
          await flushCandidates();
          if (signal.aborted) return { hashed: hashed, failed: failed };
        }
      }
      if (rows.length < DEDUPE_READ_BATCH) break;
    }
    await flushCandidates();
    return { hashed: hashed, failed: failed };
  }

  function mergeLocationPreviews(left, right) {
    var combined = left.concat(right).sort(function (a, b) {
      return a.path.localeCompare(b.path);
    });
    var out = [];
    for (var i = 0; i < combined.length && out.length < 5; i++) {
      if (out.length === 0 || out[out.length - 1].path !== combined[i].path) {
        out.push(combined[i]);
      }
    }
    return out;
  }

  function aggregateGroupBatch(records, generation) {
    var byGroup = new Map(); // bounded by DEDUPE_READ_BATCH
    for (var i = 0; i < records.length; i++) {
      var rec = records[i];
      var groupId = rec.contentId ? 'c:' + rec.contentId : 'l:' + rec.locationId;
      var group = byGroup.get(groupId);
      if (!group) {
        group = {
          storageKey: generation + ':' + groupId,
          groupGen: generation,
          groupId: groupId,
          canonicalPath: rec.path,
          canonicalVersion: rec.version,
          contentId: rec.contentId || null,
          size: rec.size,
          locationCount: 0,
          locations: []
        };
        byGroup.set(groupId, group);
      }
      group.locationCount += 1;
      if (rec.path < group.canonicalPath) {
        group.canonicalPath = rec.path;
        group.canonicalVersion = rec.version;
      }
      if (group.locations.length < 5) {
        group.locations.push({ path: rec.path, version: rec.version });
      }
    }
    return Array.from(byGroup.values());
  }

  async function mergeGroupBatch(records, generation) {
    if (records.length === 0) return;
    var aggregates = aggregateGroupBatch(records, generation);
    for (var offset = 0; offset < aggregates.length; offset += GROUP_WRITE_BATCH) {
      var slice = aggregates.slice(offset, offset + GROUP_WRITE_BATCH);
      var tx = db.transaction('groups', 'readwrite');
      var store = tx.objectStore('groups');
      var done = txDone(tx);
      slice.forEach(function (incoming) {
        var lookup = store.get(incoming.storageKey);
        lookup.onsuccess = function () {
          var existing = lookup.result;
          if (existing) {
            incoming.locationCount += existing.locationCount;
            if (existing.canonicalPath < incoming.canonicalPath) {
              incoming.canonicalPath = existing.canonicalPath;
              incoming.canonicalVersion = existing.canonicalVersion;
            }
            incoming.locations = mergeLocationPreviews(existing.locations, incoming.locations);
          }
          store.put(incoming);
        };
      });
      await done;
    }
  }

  async function rebuildGroups(generation, signal) {
    var afterKey = null;
    for (;;) {
      if (signal.aborted) return null;
      var rows = await readScanSizePathBatch(generation, afterKey, DEDUPE_READ_BATCH);
      if (rows.length === 0) break;
      afterKey = rows[rows.length - 1].key;
      await mergeGroupBatch(rows.map(function (row) { return row.value; }), generation);
      if (signal.aborted) return null;
      if (rows.length < DEDUPE_READ_BATCH) break;
    }
    return countGroups(generation);
  }

  async function nextGeneration() {
    var tx = db.transaction('meta', 'readwrite');
    var store = tx.objectStore('meta');
    var done = txDone(tx);
    var next;
    var lookup = store.get('scanGen');
    lookup.onsuccess = function () {
      var current = lookup.result ? Number(lookup.result.value) : 0;
      next = Math.max(current + 1, Date.now());
      store.put({ key: 'scanGen', value: next });
    };
    await done;
    return next;
  }

  async function activateGroupGeneration(generation, controller) {
    if (!owns(controller) || controller.signal.aborted) return false;
    var tx = db.transaction('meta', 'readwrite');
    var store = tx.objectStore('meta');
    var done = txDone(tx);
    var abort = function () {
      try { tx.abort(); } catch { /* transaction already completed */ }
    };
    controller.signal.addEventListener('abort', abort, { once: true });
    store.put({ key: 'activeGroupGen', value: generation });
    store.put({ key: 'lastCompleteScanGen', value: generation });
    try {
      await done;
    } catch (err) {
      if (controller.signal.aborted) return false;
      throw err;
    } finally {
      controller.signal.removeEventListener('abort', abort);
    }
    activeGroupGen = generation;
    return true;
  }

  async function deleteGroupRange(range) {
    var removed = 0;
    for (;;) {
      var tx = db.transaction('groups', 'readwrite');
      var index = tx.objectStore('groups').index('byGeneration');
      var deleted = await new Promise(function (resolve, reject) {
        var n = 0;
        var request = index.openCursor(range);
        request.onerror = function () { reject(request.error); };
        request.onsuccess = function () {
          var cursor = request.result;
          if (!cursor || n >= DELETE_BATCH) { resolve(n); return; }
          cursor.delete();
          n += 1;
          cursor.continue();
        };
      });
      await txDone(tx);
      removed += deleted;
      if (deleted < DELETE_BATCH) return removed;
    }
  }

  function deleteOldGroups(generation) {
    return deleteGroupRange(IDBKeyRange.upperBound(generation, true));
  }

  function deleteGroupGeneration(generation) {
    return deleteGroupRange(IDBKeyRange.only(generation));
  }

  /** True while `controller` still owns the UI; a newer scan supersedes it. */
  function owns(controller) {
    return scanController === controller;
  }

  async function runScan() {
    if (scanController) scanController.abort();
    var controller = new AbortController();
    scanController = controller;
    scanRunning = true;

    var generation = null;
    var seen = 0;
    var previewShown = page.rendered;
    var preview = [];
    var batch = [];
    var endEvent = null;
    var stagingGroupsStarted = false;
    var groupsActivated = false;

    function showPreview() {
      if (!owns(controller) || controller.signal.aborted || previewShown || preview.length === 0) return;
      renderTiles(preview.map(function (e) {
        return { path: e.path, version: e.version, locationCount: 1 };
      }));
      previewShown = true;
    }

    try {
      generation = await nextGeneration();
      if (!owns(controller) || controller.signal.aborted) return;
      setStatus('Scanning…');
      var response = await fetch('/api/scan', { signal: controller.signal, cache: 'no-store' });
      if (!response.ok || !response.body) throw new Error('Scan request failed (' + response.status + ')');

      var reader = response.body.getReader();
      var decoder = new TextDecoder();
      var buffer = '';

      for (;;) {
        var chunk = await reader.read();
        if (chunk.done) break;
        buffer += decoder.decode(chunk.value, { stream: true });
        var newline;
        while ((newline = buffer.indexOf('\n')) !== -1) {
          var line = buffer.slice(0, newline).trim();
          buffer = buffer.slice(newline + 1);
          if (!line) continue;
          var event = JSON.parse(line);
          if (event.type === 'file') {
            seen += 1;
            batch.push(event);
            if (!previewShown && preview.length < config.pageSize) {
              preview.push(event);
              // Bounded first-page preview: thumbnails appear as soon as one
              // page worth of files is known, not after the whole walk.
              if (preview.length === config.pageSize) showPreview();
            }
            if (batch.length >= LOCATION_WRITE_BATCH) {
              var flush = batch;
              batch = [];
              await writeLocationBatch(flush, generation);
              if (!owns(controller) || controller.signal.aborted) return;
              setStatus('Scanning… ' + seen + ' files');
            }
          } else if (event.type === 'end') {
            endEvent = event;
          }
        }
      }

      if (batch.length) await writeLocationBatch(batch, generation);
      if (!owns(controller) || controller.signal.aborted) return;
      showPreview();

      if (!endEvent) throw new Error('Scan stream ended without a completion event');

      if (!endEvent.complete) {
        // Stale records are deliberately kept: an incomplete walk proves nothing.
        if (owns(controller)) {
          setStatus('Scan incomplete (' + endEvent.errors + ' error(s), ' + endEvent.count
            + ' files seen). Existing entries kept; duplicates not recomputed.', 'warn');
        }
        return;
      }

      setStatus('Scanned ' + endEvent.count + ' files in ' + endEvent.durationMs + ' ms. Hashing duplicates…');
      var dedupeResult = await dedupe(generation, controller.signal);
      if (controller.signal.aborted || !owns(controller)) return;
      setStatus('Building content groups…');
      stagingGroupsStarted = true;
      var groupCount = await rebuildGroups(generation, controller.signal);
      if (groupCount === null || controller.signal.aborted || !owns(controller)) return;
      groupsActivated = await activateGroupGeneration(generation, controller);
      if (!groupsActivated) return;
      if (!owns(controller) || controller.signal.aborted) return;
      await showPage('first');
      if (!owns(controller)) return;
      var removed = 0;
      var oldGroupsRemoved = 0;
      var cleanupError = null;
      try {
        removed = await deleteStaleLocations(generation);
        oldGroupsRemoved = await deleteOldGroups(generation);
      } catch (err) {
        cleanupError = err;
      }
      if (!owns(controller)) return;
      var warning = cleanupError || dedupeResult.failed > 0;
      setStatus(endEvent.count + ' files, ' + groupCount + ' unique items'
        + (removed ? ', ' + removed + ' stale removed' : '')
        + (oldGroupsRemoved ? ', ' + oldGroupsRemoved + ' old groups removed' : '')
        + (dedupeResult.hashed ? ', ' + dedupeResult.hashed + ' hashed' : '')
        + (dedupeResult.failed ? ', ' + dedupeResult.failed + ' hash failures (left unmerged)' : '')
        + (cleanupError ? ', browser cleanup failed: ' + cleanupError.message : '')
        + '.', warning ? 'warn' : undefined);
    } catch (err) {
      if (!owns(controller)) return;
      if (controller.signal.aborted) {
        setStatus('Scan aborted. Existing entries kept.', 'warn');
      } else {
        setStatus('Scan failed: ' + err.message + '. Existing entries kept.', 'error');
      }
    } finally {
      if (generation !== null && stagingGroupsStarted && !groupsActivated) {
        try { await deleteGroupGeneration(generation); } catch { /* retried after the next complete scan */ }
      }
      if (owns(controller)) {
        scanRunning = false;
        scanController = null;
      }
    }
  }

  // ----------------------------------------------------------------------- init

  async function init() {
    try {
      var res = await fetch('/api/config', { cache: 'no-store' });
      if (!res.ok) throw new Error('config request failed (' + res.status + ')');
      config = await res.json();
    } catch (err) {
      setStatus('Cannot reach the server: ' + err.message, 'error');
      return;
    }

    document.title = config.title;
    els.title.textContent = config.title;

    try {
      db = await openDb(config.libraryId);
    } catch (err) {
      setStatus('IndexedDB unavailable: ' + err.message, 'error');
      return;
    }

    activeGroupGen = await metaGet('activeGroupGen', null);
    var cached = await countGroups(activeGroupGen);
    if (cached > 0) {
      await showPage('first');
      setStatus(cached + ' cached items shown. Scanning in background…');
    } else {
      setStatus('Empty index. Scanning…');
    }

    els.prev.addEventListener('click', function () { if (!els.prev.disabled) showPage('prev'); });
    els.next.addEventListener('click', function () { if (!els.next.disabled) showPage('next'); });
    els.refresh.addEventListener('click', function () {
      // Stays enabled during a scan on purpose: a refresh aborts the running one.
      runScan();
    });
    window.addEventListener('beforeunload', function () {
      if (scanRunning && scanController) scanController.abort();
    });

    await runScan();
  }

  init();
})();
