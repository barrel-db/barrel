# Changelog

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed
- With barrel_vectordb 2.7, a `filter` on vector, keyword or hybrid search applies before the result limit, so a search returns up to `k` matching documents, and a filter that fails answers `{error, invalid_filter}`.

## [1.16.0] - 2026-11-29

### Added
- Queries read registered BQL sources, such as barrel_design views. Federated context queries refuse them.
- `query_fold/5` returns a continuation at its deadline, and its callback can stop with `stop_before`.

### Changed
- Requires barrel_docdb 3.4.

## [1.15.0] - 2026-11-16

### Added
- `backup/3` and `restore/3` back up and restore a whole database while it stays open. A plain database's backup carries its vector store. A record-mode backup carries no vectors: the restore rebuilds the index from the embeddings stored in the documents, without calling the embedder, and documents not yet indexed at the backup are indexed after it. A restored database is a new author, under the same name or a new one.

### Changed
- Requires barrel_docdb 3.2 and barrel_vectordb 2.6.

## [1.14.0] - 2026-11-14

### Added
- Reading a past version of a document can return the vector supplied with that version. Requires barrel_docdb 3.0.

### Fixed
- A context query whose remote member was cut off in the middle of a line reported the member as answering with an error (`bad_line`), as if the data were wrong. It now reports the answer as cut short (`missing_meta`), as when the cut falls between lines.

## [1.13.1] - 2026-11-10

### Fixed
- The 1.13.0 package on Hex was published without its barrel_crypto, barrel_docdb, barrel_embed and barrel_vectordb requirements, so it did not build from Hex. Same code as 1.13.0.

## [1.13.0] - 2026-11-09

### Changed
- Without a `db_path`, a database's vector store now lives next to its documents, as `<data_dir>/<name>.vectordb`, instead of `priv/barrel_vectordb_<name>` under the working directory. Backing up or moving the data directory now carries the vectors too. A store already in the old place keeps being used there, with a notice in the log; set `vectordb => #{db_path => ...}` to choose where it lives.

## [1.12.0] - 2026-11-07

### Changed
- Requires barrel_docdb `~> 2.0`, whose replication keeps every concurrent write. See the barrel_docdb changelog for its breaking changes.

## [1.11.1] - 2026-10-26

### Changed
- Requires hackney `~> 4.9`. The previous `~> 4.8.2` excluded 4.9, so barrel could not be built next to livery 0.10.7 or barrel_mcp 4.4.1.

## [1.11.0] - 2026-10-02

### Added
- `open/2` takes `vectordb => none`: a plain database with the document store only, no vector store and no RocksDB for it. Vector calls and the `vector_top_k`, `bm25_top_k` and `hybrid_top_k` table functions answer `{error, no_vector_store}`; `info/1` reports no embedder; a branch has no vector store either; a context export refuses such a database and a slice of it holds documents only. Record mode with `vectordb => none` answers `{error, {invalid_option, vectordb}}`. barrel_dbs keeps such a handle open like any other.
- `embedding_fingerprint/3`: the fingerprint `embedder_info/1` would report for a record-mode database opened with a policy, a dimension and a distance, computed without starting the embedder. barrel_spaces checks it before reopening a space.

### Changed
- Record mode releases its embedder on `close/1`, `delete/1` and a failed open, so a local model process shared by several databases stops with the last of them.
- Requires barrel_embed `~> 2.6`.

## [1.10.1] - 2026-09-26

### Changed
- Requires hackney `~> 4.8.2`, where a direct connection is owned by the process that opened it. `barrel_ctx_remote` no longer hands its connection over with `hackney_conn:set_owner/2`.
- A remote member whose stream is cut after its 200 fails with `missing_meta` (status `error`), as before hackney 4.8, which reports the cut as `closed`.

## [1.10.0] - 2026-09-26

The first release since 1.3.1: versions 1.4.0 to 1.9.0 were never published and their changes are listed here.

### Added
- `query/2,3` and `query_fold/5` results carry the observed version in their meta (`instance_id`, `last_seq`), for collection queries and table functions (`vector_top_k`, `bm25_top_k`, `hybrid_top_k`) alike.
- `barrel_bql_query:row_bound/1`: the most rows a compiled plan can return (its `LIMIT`, or `k` capped by `LIMIT`).
- `embedder_info/1` returns the embedder's identity: `provider`, `model`, `revision`, `dimensions`, `distance`, `preprocessing` (the policy's fields and join) and a `fingerprint` (`sha256:` of their canonical JSON, see `barrel_embed_fingerprint`). Two databases with the same fingerprint produce comparable vector scores. No fingerprint without a configured embedder.
- `info/1` carries the same identity under `embedder`.
- `open/2` takes `read_only => true`: both stores open read only, every write answers `{error, read_only}`, record mode persists no policy and starts no indexer. The handle carries `read_only => true`. BM25 needs no refill: the vector store rebuilds a memory index from the documents at open, and a disk index is durable.
- `open/2` takes `embedding => stored`: record mode with the policy the database persisted (`{error, no_stored_policy}` on a plain database), for copies that carry their source's policy.
- `barrel_dbs:lease/2`, `release/1`, `leases/0`: counted, monitored holds that keep a database open against idle close and eviction until released or until the holder exits.
- `barrel_dbs:hold/2`, `unhold/1`: exclusive file access. A hold closes the database and refuses every `ensure` until `unhold`; it is refused on a pinned or leased database, one owned by another tag, or one open outside the manager.
- `barrel_dbs:lookup/1`: pinned flag, owner tag and the options a database was opened with.
- `barrel_dbs:ensure/2` takes `must_exist => true`: a cold open of a database that is not there answers `{error, not_found}` instead of creating it.
- `barrel_ctx_export:export/3`: quiesced export of a composed database to a directory. It holds the database (`barrel_dbs:hold/2`), copies the docdb and vector store files, and writes a manifest with a sha256 per file, the source identity (keyspace, instance id, last seq) and the portable vector config. Encrypted databases export as ciphertext. A record-mode policy that names a secret (`api_key`, `token`, `password`, ...) at any depth is refused with `{policy_holds_secret, Key}` and nothing is copied.
- `barrel_ctx_export:import/2`: copies and verifies every file into a partial directory, resumes from files already verified, writes an import sidecar (source keyspace, a fresh source id minted into the sidecar) and renames into place only when complete. `open/1`, `open_opts/1`, `import_info/1`, `list_imports/0`, `remove_import/1` serve and manage imported generations, always read only: opening, querying and closing an import creates or rewrites no file, so every file keeps the checksum of the manifest and several nodes can serve one directory. The import keeps the source's BM25 backend: a disk index is copied as written, a memory one is rebuilt at open.
- A source that an older version wrote (a column family added since, a disk BM25 index from before the durable format or with an interrupted compaction) fails a read-only open with `read_only_upgrade_needed`. Export then opens it once writable and closes it under the hold before copying, so the exported files open read only and match their checksums; a source opened read only by its owner is not upgraded and the export fails with the error.
- `barrel_ctx_manifest`: manifest read, write, scan and per-file verification.
- `barrel_ctx_catalog`: context cards stored in a local catalog database (`_barrel_catalog` by default). A card names a context and where it lives (local database, remote endpoint, imported copy), with title, description, topics and an optional `embedding` block. Cards are validated (size, name, locations) and refused when they carry a secret. `register/1`, `get/1`, `list/1`, `discover/2` (every word of the query matches name, title, description or topics), `update/2`, `unregister/1`, `resolve_name/1`.
- `barrel_ctx_remote`: client for another node's `POST /db/:db/query` (NDJSON stream), `_bulk_get` and a one-row observation of its version. Each call runs under a caller deadline, caps response bytes (16 MiB by default) and closes its connection on every path; remote calls share a node-wide slot pool (`ctx_node_remote_max`). Failures come back as one map (`status`, `reason`, `rows_received`, ...). Credentials resolve from an explicit option, a `credential_ref` looked up in `ctx_credentials`, or the endpoint entry.
- `barrel_ctx_ws`: working sets, the contexts an agent works with, stored one document each in `_barrel_worksets`, with byte and member budgets. Attach and detach are logical (nothing opens or downloads); `members/1` resolves each member's mode, local copy, generation and coverage for an executor; `open_member/1` opens a local copy; `import_snapshot/3` imports an exported generation into the set.
- `barrel_ctx_slice`: a retrieved-set slice, the documents (and their vectors) a query returned from a local or remote context, copied into a local read-only database with its provenance (source, observed version, ids hash). Remote documents come through `_bulk_get` under the remote client's limits; the slice counts against the working set's byte budget. A slice keeps a memory BM25 index rebuilt at open.
- `barrel_ctx_coverage`: what a member can answer offline (`live`, `complete_generation`, `retrieved_set`, `skipped_offline`) and how a query's sources summarize.
- `barrel_ctx`: the contexts facade. `capabilities/0` (query shapes with examples, merges, limits, budgets, offline state), `discover/2`, `inspect/1`, `list/1`, `register/1`, `update/2`, `unregister/1`, `resolve/1` (names wherever ids are accepted, close matches on a typo), `query/1`, working sets (`create_ws/1`, `get_ws/1`, `list_ws/0`, `delete_ws/1`, `attach/3`, `detach/2`, `materialize/2`, `import/3`) and `offline/0`, `set_offline/1`.
- `barrel_ctx_query`: federated BQL over local, imported, sliced and remote contexts. Each member is decided before any work (offline members that need the network are skipped, missing local copies fail); local members run under a lease, remote ones under the request deadline and a parallelism bound. Every source reports its status, version and membership; answers are `succeeded`, `partial` or `failed`.
- Merges (`barrel_ctx_merge`, `barrel_ctx_shape`): `ordered` rows are merged by the statement's `ORDER BY` and cut at its `LIMIT`; retrieval is `grouped` by context by default; `score` merges `vector_top_k` hits only when every member reports the same embedding fingerprint and cosine distance, otherwise it falls back to `grouped` and says why; `interleave` answers with `relevance: false`; `rrf` and `rerank` are refused.
- `barrel_ctx_error`: one error catalog, `{error, {Code, Details}}` with a message, a hint and an HTTP status per code. `barrel_ctx_explain`: a `summary` on every answer, names on sources, groups, members and rows, a message and hint on every source that did not answer.

### Changed
- Idle close and eviction skip leased databases as well as pinned ones.
- Requires `barrel_docdb ~> 1.7` (observed version, read-only opens), `barrel_vectordb ~> 2.5` (read-only stores, durable disk BM25) and `barrel_embed ~> 2.5` (model identity), and starts `crypto`.
- Depends on `hackney ~> 4.4` (the remote client calls it directly).

## [1.3.1] - 2026-08-23

### Changed
- Requires `barrel_vectordb` 2.3 (the store server without gen_batch_server)
  and OTP 26 or later, so a dependency on `barrel` resolves to a build that is
  warning-free on OTP 29.

## [1.3.0] - 2026-08-23

### Added
- `embed/2`, `embed_batch/2` and `embedder_info/1` on the database handle:
  embed text with the database's own embedder (the policy's on a record-mode
  database, the vector store's on a plain one), so consumers no longer need to
  reach into the handle's `embed` field.

## [1.2.0] - 2026-08-09

### Added
- `put_attachment/5`: store a document attachment with options
  (`create_only`, `expected_etag`, `content_type`, ...).

## [1.1.0] - 2026-07-18

### Added
- `barrel:open` `store_supervised` option: parent the vector store to a
  supervisor instead of linking it to the caller, so a store opened on behalf of
  a long-lived owner outlives the process that opened it.

### Changed
- `barrel_dbs` opens databases in a short-lived worker off its message loop, so a
  cold or wedged open no longer blocks every other ensure/close/list call
  node-wide; concurrent opens of the same database coalesce onto one open, and
  close/destroy/branch/pin defer while their target is mid-open.

### Fixed
- The docdb-crash reopen path stops the surviving vector store instead of leaking
  its RocksDB handles.

## [1.0.1] - 2026-07-11

### Fixed
- Repoint the barrel_vectordb dependency to 2.1.2 (2.1.1 shipped without its barrel_embed requirement) and use `~>` pins so a sibling patch does not force a re-release here.

## [1.0.0] - 2026-07-10

First tagged release of the embeddable database. Composes `barrel_docdb`,
`barrel_vectordb`, and `barrel_crypto` under one id, adding record mode, the
timeline (branch/PITR/merge), and BQL. See the umbrella
[CHANGELOG](../../CHANGELOG.md) for the coordinated release notes.
