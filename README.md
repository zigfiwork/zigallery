# zigallery

A simple, fast image gallery for browsing very large personal photo collections.

Zigallery is built around one hard constraint: **the server never writes anything**. No
thumbnail cache, no index file, no database, no temp files. The collection on disk stays
exactly as you left it, and a fresh checkout behaves identically to one that has been
running for a year.

Everything that needs to be remembered is remembered by the *browser*: an IndexedDB index
of file locations and content groups, plus the browser's own HTTP cache for the versioned
image URLs the server hands out.

## Architecture

```
browser                                   server (stateless)
--------                                  ------------------
IndexedDB "zigallery:<libraryId>"   <---  GET /api/config      opaque library id + limits
  locations  (one per virtual path)  <--  GET /api/scan        NDJSON stream, one file at a time
  groups     (staged generations)    --> GET /api/content-id  streaming SHA-256
  meta       (scan generation)       -->  GET /api/thumbnail   sharp -> socket, never a file
native HTTP cache (immutable URLs)   -->  GET /api/image       original bytes, ranges supported
```

* **Streaming scan.** `/api/scan` walks the library with `fs.promises.opendir` and writes one
  NDJSON line per file as it finds it. The server never builds a list of the collection. The
  client parses the stream incrementally and writes it to IndexedDB in bounded batches of 128.
* **Bounded everywhere.** The server keeps only small ephemeral concurrency bookkeeping. The
  client never builds a whole-library array, `Set` or `Map`, and the DOM only ever contains the
  images of the current page.
* **Atomic browser generations.** A completed scan builds groups under a new IndexedDB
  generation. Only after that build finishes does one small metadata write make it active.
  An interrupted refresh cannot clear or partially replace the last complete view.
* **No frontend framework, no template engine.** `public/index.html`, `public/app.js` and
  `public/styles.css` are plain, dependency-free browser code. Pug and `serve-index` are gone.

### Scan protocol (`application/x-ndjson`)

```jsonc
{"type":"start","scanId":"...","libraryId":"...","pageSize":60}
{"type":"file","locationId":"...","path":"holiday/2021/img.jpg","name":"img.jpg",
 "size":123456,"mtimeMs":1690000000000,"version":"...","physicalId":"..."}
{"type":"end","scanId":"...","count":12345,"durationMs":812,"errors":0,"complete":true}
```

* `path` is the **virtual** path: slash separated and relative to the configured root.
* `complete:false` means at least one directory or file could not be read. The browser then
  keeps every existing record, never deletes and never claims success. Stale entries are only
  removed after a scan that finished with `complete:true` and activated its complete group
  generation.
* If the client disconnects, the walk is aborted immediately, directory handles are closed and
  no further filesystem work is done.

### Versions and caching

Every derivative URL carries a `v=` metadata **version**: a SHA-256 of the tuple
`size | mtimeNs | changeNs | dev | ino`. `changeNs` is `ctimeNs` on POSIX. On Windows it is
`birthtimeNs` instead, because Sharp/libvips reads can bump NTFS `ctime`: including it there
would make merely serving a thumbnail invalidate that thumbnail's own URL, and the browser
would loop on `409`s forever.

Because the URL changes whenever the file changes, responses are served with
`Cache-Control: public, max-age=31536000, immutable` and an `ETag` derived from the version.
A request for a version that no longer matches the file is rejected with `409` and
`Cache-Control: no-store`, so the browser refreshes instead of showing something stale.

*Residual limitation:* the version is metadata, not content identity. A replacement written
with the exact same size, inode, device, mtime and change/creation timestamp would reuse the
cached URL. In practice any normal write, copy, restore or edit changes at least one of those
fields. Duplicate detection never relies on this — it uses SHA-256 of the bytes only.

### Duplicate ("content group") semantics

Two files are considered the same picture only when their bytes hash identically with
SHA-256. Nothing else counts: not the name, not the timestamp, not the dimensions.

The client is careful about how it finds them:

1. Locations are indexed by the compound key `[size, path]`.
2. Only size buckets containing **two or more** records are hashed. Identical content implies
   identical size, so a unique file size can never be a duplicate and is never hashed.
3. A cached `contentId` is reused as long as the location's version is unchanged. A changed
   version invalidates the cached `contentId` immediately.
4. Hashing happens **outside** any IndexedDB transaction: a short read transaction collects a
   bounded batch of candidates and closes, the network requests run with a client concurrency
   no higher than `hash_concurrency`, and a fresh short write transaction stores the results
   after re-checking that the version still matches.
5. Equal-size runs are consumed in bounded candidate batches. Even a library where every file
   has exactly the same size cannot create an unbounded browser array or map.

Files with the same `contentId` are collapsed into one group with a deterministic canonical
path (lexicographically smallest), the number of locations, and a short preview of them. The
grid shows `×N` on a tile that exists at N places. Hash failures are reported and those files
remain safely unmerged; they are never silently treated as a successful deduplication pass.

### Path handling and security

The thumbnail, image and content-id endpoints take a **raw virtual path** plus a version. They
never take a `locationId`, and the server holds no path map that could be replayed. Each
request is validated independently and completely:

non-empty string, no NUL byte, not absolute, no drive letter or UNC prefix, no `.` or `..`
segment, lexically resolves beneath the currently configured root, allowed extension
(compared case-insensitively), and `stat()` says it is a regular file.

The `v=` version is **required** on all three endpoints: an unversioned URL is rejected with
`400`, so an immutable response can never be attached to a URL that would not change when the
file does.

Resolution is deliberately **lexical**. A symlink you placed under the root may point outside
of it and keeps working, because that is a location you configured; arbitrary traversal from a
URL does not, because `..` never survives validation. Errors are returned as plain status codes
and never contain absolute server paths. `x-powered-by` is disabled.

Directory symlinks are followed, but a symlink whose realpath is already an ancestor of the
current branch is skipped, so cycles terminate. The same target reached through two *different*
symlinked locations remains two locations — that is exactly what duplicate detection is for.

### Limits

Thumbnail generation and content hashing each have their own bounded concurrency and their own
bounded pending queue. When both are full the server answers `503` with `Retry-After: 1`
instead of silently dropping or queueing without limit. Queued work belonging to a
disconnected client is discarded before it starts. The server does not depend on the browser
behaving well.

## Configuration

Copy `config.json.example` to `config.json` (read from the working directory at startup):

| key | default | meaning |
| --- | --- | --- |
| `title` | `ZiGallery` | page title |
| `port` | `3000` | listen port |
| `imageFolder` | `img/` | library root |
| `date_subfolder` | `false` | serve `<imageFolder>/YYYY-MM-DD` instead |
| `imageExtensions` | `.jpg .jpeg .png .webp .gif` | matched case-insensitively |
| `max_thumb_size` | `250` | thumbnail width in pixels |
| `page_size` | `60` | images per page in the browser |
| `thumbnail_concurrency` | `4` | concurrent thumbnail renders |
| `hash_concurrency` | `2` | concurrent SHA-256 reads |
| `work_queue_limit` | `64` | pending requests per work type before `503` |

None of these caps how many files the library may contain.

`date_subfolder` keeps one stable browser database for the configured base folder. Midnight
rotates the scanned root, and the next complete generation removes yesterday's records instead
of orphaning a new IndexedDB database every day.

The `pug` option was removed together with the template engine.

## Running

```sh
npm install
cp config.json.example config.json   # then edit imageFolder / port
npm start                            # or: node images.js
```

Node.js 18.17 or newer is required.

`images.js` only calls `listen()` when it is the entry point; `require('./images.js')` exposes
`createApp(config)`, `loadConfig()` and `normalizeConfig()` so tests can start an ephemeral
server on port 0.

A systemd unit is provided in `images.service`.

## Tests

```sh
npm test     # node:test, no test dependencies
npm run check
```

The suite covers the NDJSON scan (streaming before completion, counts, incomplete-scan
semantics), case-insensitive extensions, duplicate content ids, version invalidation and stale
`409` rejection, version stability across reads, thumbnail JPEG streaming with immutable
caching and `ETag`, original MIME and bytes, traversal/absolute/NUL/UNC rejection, symlink
cycles and two symlinked locations, the bounded work limiter, and a before/after filesystem
snapshot proving that serving thumbnails, originals and hashes writes nothing to disk.

Symlink tests skip themselves if the operating system refuses to create directory links.
