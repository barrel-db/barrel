# Changelog

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed
- Requires erlang_wasm 0.13.0 (OTP 29).

### Added
- Design manifests: named, versioned designs whose views select documents with a BQL predicate and build rows with a native projection or a Wasm map, totalled with `_sum` or `_count`. Manifests are checked before anything is stored; a view's signature ignores captions, so renaming a column keeps its index.
- Wasm maps under the `barrel_v1` ABI: a module is admitted only with the two Barrel imports, a bounded 32-bit memory and no start function, SIMD, atomics, exceptions or GC. Every document runs in a fresh instance with finite fuel, a wall-clock deadline, and limits on memory pages, call depth, host calls, field size and emitted rows; a failed call contributes no rows.
- `barrel_design:preview/3` runs a view over sample documents from inline WAT or a `.wasm` binary without installing it.
- A Wasm map can be installed as WAT text, with no toolchain: it is stored as its canonical encoding, so comments, layout and identifiers do not change its digest. `barrel_design:module/1` gives the digest and bytes a design names a module by.
- `install/3` stores a design and its module bytes with the database, as local documents that are backed up with it and never replicated, and starts building its views over the existing documents. Views then follow every write, including bulk, replicated and conflict-resolution writes and deletes, even when nobody reads them, and resume from a durable checkpoint after a restart. Installing a higher version keeps the rows of unchanged views and rebuilds the others in a new generation while the old one keeps serving.
- `query/3` reads a view by key, key range or leading key components, in pages, or totals it with `_sum` or `_count` per category. A read can wait for a given database write first. Expired documents leave rows and totals at once. A map that fails on a document removes that document's rows and is counted in `status/2` until the document is fixed.
- `refresh/2,3` catches a view up with the database's last write as of the call, shared between concurrent callers; a view already current answers at once. `rebuild/2` builds a view again from scratch.
- Views are a BQL source: `FROM view('design', 'view', group_level => 1) AS v`, with conditions on `v.key` narrowing the scan, through `barrel_docdb:query`, `barrel:query` and the HTTP and MCP query routes.
- barrel_design reserves its data directory with docdb, so no database name, per-database `data_dir`, restore or branch can land on it. It refuses to start, and deletes nothing, when a database already uses it or when it sits inside docdb's data directory. Each index directory is marked with its database and instance, and cleanup removes only marked directories of that database.
- A view can wait for its first reader: with `build => on_first_read` it is not built at install and costs nothing (no feed reads, no guest calls) until its first query, refresh or freshness wait. The first query answers `building` and starts it; a refresh or wait starts it and waits. Once started it keeps following the database across restarts. `status/2` reports `dormant` until then.
- Designs installed by the previous release keep working unchanged: they are normalized again when read, so reinstalling the same manifest still answers `unchanged`.
- Every guest call now counts against one node-wide budget, previews included: `node_jobs` (default half the schedulers) caps the guest jobs running at once and `db_jobs` those of one database. A request cancelled during a guest call frees its capacity only once the guest has been stopped, so cancelled reads can no longer push the node over its cap. `preview/4` takes a `timeout_ms` for the wait.
- A paged read now sees one moment of its view from the first page to the last: its first page pins a snapshot, so later pages keep the same checkpoint and generation while documents change or the view switches to a new generation. Continuations are signed, resume only the read they came from, and expire after 30 seconds unused (`cursor_ttl_ms`) or when a database holds more than 256 (`max_cursors`). `pin => true` and `release_cursor/2` control a cursor's life explicitly.
- `max_scan` now bounds row reads as well as grouped reads, and counts expired rows, so a range of expired rows is crossed in bounded pages.
- Databases are followed without a call: barrel_design looks at the open databases every second (`discover_ms`) and picks up any that has a design, including one that receives its first design while running.
- A view of an encrypted database stores its rows encrypted with the database key. A database deleted and recreated under the same name, restored or branched starts from an empty index.
