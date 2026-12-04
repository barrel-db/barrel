# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [2.7.1] - 2026-12-04

### Fixed
- The NIF now builds on FreeBSD. The build ran only on Linux and macOS, so a FreeBSD build shipped without it, and BSD make rejected the job flag of the parallel build.

## [2.7.0] - 2026-11-30

### Changed
- A search filter now applies before the result limit in vector, BM25 and hybrid search, so a search returns up to `k` matching documents. In 2.6.0 BM25 ignored the filter and vector search filtered the `k` nearest, so filtered results can differ.
- A filter that raises, or returns something other than a boolean, makes the search answer `{error, invalid_filter}` instead of crashing the store. A document without metadata reaches the filter as `#{}`.
- A filtered search that has to scan the whole store scans in a separate process, so the store keeps answering meanwhile. At most `max_scans` scans run at once per store.

### Removed
- The single-instance `barrel_vectordb_store` module. Start a store with `barrel_vectordb:start_link/1`.

### Fixed
- A DiskANN index always keeps its id mapping in its own directory, and opening one no longer waits on another process. An index created while the removed module was running must be rebuilt.

## [2.6.0] - 2026-11-16

### Added
- `backup/2` copies a running store into a new directory: its vectors, the persisted index, the disk BM25 and DiskANN indexes, and the encryption marker. Writes wait while it copies. The copy opens as a store of its own, with the same config.

## [2.5.4] - 2026-11-10

### Fixed
- The 2.5.3 package on Hex was published without its barrel_crypto requirement, so it did not build from Hex. Same code as 2.5.3.

## [2.5.3] - 2026-11-09

### Fixed
- A failed re-embed no longer removes the entry. `update/4` and `upsert` deleted the old entry before embedding the new text, so an embedder error left the document out of the index; the old entry now stays until the new vector exists.

## [2.5.2] - 2026-11-08

### Changed
- Requires rocksdb 3.2.1 (RocksDB 11.13). The build no longer downloads anything, so it works offline and behind a proxy, and it fixes rocksdb crashes, for example when a database handle is closed while another process still uses it, or when a handle is used after it was released.

## [2.5.1] - 2026-10-02

### Fixed
- A store releases the embedder it initialised when it stops, so a shared local model process stops with its last user. Requires barrel_embed `~> 2.6`.

## [2.5.0] - 2026-09-25

### Added
- `read_only => true` store option. Adds, updates, upserts, deletes, `persist_index` and `bm25_compact` answer `{error, read_only}`; `checkpoint` is a no-op and close persists neither the index metadata nor the graph. Searches work, BM25 included: a memory index is rebuilt at open (2.4.1) and a disk index is read as is.
- A read-only store opens its RocksDB stores (vector store, `bm25.ids`, DiskANN `diskann_ids`) with `OpenForReadOnly` and its BM25 and DiskANN flat files without write access: nothing in the store directory is created, rewritten or removed, and several nodes can open it at once. A missing store fails with `{read_only_store_missing, Path}`; a store that needs an upgrade (a column family added by a later version, a disk BM25 index from before the durable format or with an interrupted compaction, a DiskANN V1 index) fails with `{read_only_upgrade_needed, _}` until one writable open upgrades it.

## [2.4.1] - 2026-09-24

### Fixed
- The disk BM25 backend (the record-mode default) lost documents on close/reopen: the uncompacted hot layer was never written, each compaction replaced the previous segment instead of merging with it, and removals of compacted documents were ignored. Every add and remove is now written to the `bm25.ids` RocksDB (forward index, document frequencies, stats) before the call returns, so hits and scores are identical after a close, a kill, or an interrupted compaction. Compaction rewrites the segment from that forward index.
- The memory BM25 backend started empty after a restart. It is now rebuilt at open from the stored text (text column family or docstore).
- On first open with 2.4.1, a disk BM25 index written by an earlier version is detected and rebuilt from the stored text before the store serves requests; documents added with `add_index_only` on the default docstore keep no text and are logged as missing. Files stay compatible; the ids RocksDB gains three column families, so 2.4.0 cannot reopen a store after 2.4.1 has.

## [2.4.0] - 2026-08-25

### Added
- The HNSW/FAISS index graph persists to the store's RocksDB (`hnsw_graph` column family) at close and checkpoint, and `barrel_vectordb:persist_index/1` forces it. On open, a graph that provably matches the vectors column family (write-sequence, config fingerprint, checksum) loads directly instead of being rebuilt vector by vector; anything doubtful falls back to the rebuild. `stats/1` reports `index_origin` (`new` | `loaded` | `rebuilt`).
- HNSW serializer format v3 records the quantization method (v2/v1 still deserialize).

### Fixed
- A store killed before its first checkpoint reopened with an empty index: the rebuild was gated on the persisted meta blob, which only close and checkpoint wrote. The index now always rebuilds from the vectors column family when no loadable graph exists.
- `delete/2` updated the in-RAM index after the RocksDB commit and skipped it on docstore errors; `update`/`upsert` dropped the new index on post-commit errors. Both now mutate before commit and keep the index on post-commit failures, like the batched write path.

### Changed
- Store supervisor shutdown raised to 30s so a large index persist can finish on close.

## [2.3.0] - 2026-08-23

### Changed
- The store server is a plain `gen_server`. Write coalescing is kept: a write
  call pulls the other calls already queued (up to `batch.max_batch_size`,
  default 256) so the queued writes share one atomic RocksDB batch, while the
  reads in between are answered in arrival order. `batch.min_batch_size` is
  accepted and ignored.

### Removed
- The `gen_batch_server` dependency, whose prefix `catch` uses warn on every
  OTP 29 build. Requires OTP 26 or later (`init/1` returning `{error, _}`).

## [2.2.1] - 2026-08-23

### Fixed
- The store server no longer crashes on a message that is not a call. `init`
  traps exits, so an `'EXIT'` from a port or linked helper ended in the store's
  context (the managed-venv pip install of `barrel_embed` did exactly that), or
  any message sent with `!` or `cast`, reached `handle_batch` as an
  `{info, _}`/`{cast, _}` op with no matching clause and killed the store.
  Such ops are now routed explicitly and ignored (`'EXIT' normal` silently,
  the rest logged).
- `iommap` is declared in the application's `applications`. It is a hard
  runtime dependency of the disk BM25 and DiskANN files but was only listed as
  a rebar dep, so a release that derives its app list from `applications`
  shipped without it.

## [2.2.0] - 2026-07-18

### Added
- `barrel_vectordb:start_supervised/1` and `barrel_vectordb_store_sup`: start a
  store parented to a supervisor (not the caller), reusing a store already
  running for the name, so it outlives the process that opened it.

### Fixed
- The batch subspace-ADC NIF bounds-checks the tables and code binaries before
  reading, so a truncated or mismatched input is rejected instead of read out of
  bounds; radii are read through an aligned buffer; the list conversions run on a
  dirty scheduler; non-finite distances map to a defined value.
- The RocksDB write batch is released on every add/delete path; the name registry
  drops a monitor on unregister; a failed BM25 index open deletes the ETS tables
  it created.

## [2.1.2] - 2026-07-11

### Fixed
- Declare barrel_embed as a Hex dependency. It is a hard runtime dependency (in the app's `applications`), but the previous release put the sibling deps in a `hex` profile, which rebar3_hex drops from the package. Moved to the default profile.

## [2.1.1] - 2026-07-10

### Fixed
- `barrel_vectordb_docdb_backend` raised `badarg` at init on every start. It
  called `atom_to_binary/2` on a store name the store had already normalised to
  a binary, and `maps:get/3` evaluates its default eagerly, so it crashed even
  when `db` was supplied. The `docstore` seam was unusable.

### Changed
- The `barrel_vectordb_docstore` `init/2` callback accepts an atom or a binary
  name, which is what the store passes.

### Added
- `docstore` is documented in `docs/features.md`, and the docdb-backed backend
  has tests.

## [2.1.0] - 2026-07-08

Coordinated umbrella release. See the umbrella [CHANGELOG](../../CHANGELOG.md).

## [2.0.0] - 2026-06-14

### Removed

- **Clustering**: removed the Ra/Raft mesh, sharding, scatter-gather, and the
  cluster API (`start_cluster`, `cluster_join`, `cluster_status`,
  `create_collection`, `cluster_add`, `cluster_search`, and related functions).
- **HTTP API**: removed the cowboy-based HTTP server, routes, and handlers.
- **Multi-tenant gateway**: removed the gateway, API keys, quotas, and rate limiting.
- Dropped the `ra` and `cowboy` dependencies.

barrel_vectordb is now an embedded-only library. The cluster and HTTP code is
preserved on the `backup/cluster-http-api` branch.

## [1.5.0] - 2026-02-03

### Added

- **BM25 Disk Backend**: RocksDB-based persistent BM25 index with Block-Max MaxScore algorithm
  - Disk-native storage using RocksDB column families for term posting lists
  - Block-Max indexing for faster query evaluation with early termination
  - MaxScore optimization that skips low-scoring documents
  - Configurable block size (default: 128 documents per block)
  - Full persistence with automatic recovery on restart
  - New module: `barrel_vectordb_bm25_disk`

- **BM25 Cluster Integration**: Distributed BM25 search with scatter-gather
  - Scatter queries across shards, gather and merge results
  - IDF synchronization across cluster for consistent scoring
  - Global document statistics for accurate term weighting
  - Works with both memory and disk backends

- **BM25 HTTP Endpoints**: REST API for BM25 and hybrid search
  - `POST /vectordb/collections/:collection/search/bm25` - Keyword search
  - `POST /vectordb/collections/:collection/search/hybrid` - Combined BM25 + vector search
  - Fusion algorithms: RRF (Reciprocal Rank Fusion) and linear combination
  - Configurable weights for BM25 and vector components

- **BM25 Formula Correctness Tests**: Verification suite with hand-calculated expected scores
  - 11 formula tests covering TF/IDF impact, parameter effects, edge cases
  - 100-document test corpus across 5 topic clusters
  - 20 test queries with relevance judgments
  - IR evaluation metrics: Precision@K, Recall@K, nDCG@10

- **BM25 Performance Benchmarks**: Benchmark suite for BM25 backends
  - Memory vs disk backend comparison
  - Index build, search, and update performance metrics

### Fixed

- Fix hybrid_search benchmark to handle missing embedder gracefully

## [1.4.0] - 2026-01-18

### Added

- **Multi-Tenant HTTP Gateway**: REST API with complete multi-tenancy support
  - Tenant isolation via API key authentication (`X-Api-Key` header)
  - Transparent collection name prefixing (`{hash}_{tenant}_{collection}`)
  - Token bucket rate limiting per tenant (configurable RPM)
  - Quota enforcement for vectors, collections, and storage per tenant
  - Backend abstraction supporting both standalone and clustered deployments
  - Admin endpoints for tenant management, API key rotation, and usage monitoring
  - New modules: `barrel_vectordb_gateway`, `barrel_vectordb_gateway_keys`,
    `barrel_vectordb_gateway_quotas`, `barrel_vectordb_gateway_rate`,
    `barrel_vectordb_gateway_stores`, `barrel_vectordb_system_db`
  - Docker support with `docker-compose.gateway.yml` and environment variables
  - Gateway documentation (the gateway was later removed; see 2.0.0)

## [1.3.1] - 2026-01-10

### Fixed

- Fix cluster collection creation timeout with retry logic:
  - Increase DEFAULT_TIMEOUT from 5000ms to 10000ms
  - Add LONG_TIMEOUT (30000ms) for create_collection operations
  - Add retry logic with exponential backoff for node registration
  - Nodes now retry up to 5 times when registering in the Ra state machine
  - Fixes bug where nodes join Ra Raft cluster but fail to register in application-level state machine

## [1.3.0] - 2026-01-09

### Changed

- **Remove jsx dependency**: Replace `jsx` library with Erlang's built-in `json` module (OTP 27+)
  - `jsx:encode/1` → `iolist_to_binary(json:encode/1)`
  - `jsx:decode/2` → `json:decode/1`

### Fixed

- Fix 49 dialyzer warnings across cluster and embedding modules:
  - Add `aten`, `gen_batch_server` to plt_extra_apps
  - Fix unmatched return values in Ra, cluster events, discovery, health, mesh modules
  - Fix typo: `barrel_vectordb_embedder` → `barrel_vectordb_embed` in scatter module
  - Fix key name: `dimension` → `dimensions` in shard_manager
  - Fix unreachable patterns in http_handlers and reshard modules
  - Replace `lager:error` with `logger:error` in embed_local
  - Update `create_collection` spec to match Ra state machine return type

### Added

- Comprehensive test coverage for scatter module (19 new tests)
  - Tests for `search/4`, `search_vector/3`, `search_local_shard/3`
  - Tests for embedder configuration, local/remote shards, RPC handling
  - Tests for result gathering, deduplication, and score ordering

## [1.2.5] - 2026-01-05

### Fixed

- Fix dimension config propagation: pass `dimensions` key to embed provider init in `barrel_vectordb_store`
- Add error handling for empty embeddings in `barrel_vectordb_embed_local:embed/2`
- Handle edge cases: empty vector `[[]]`, no embeddings `[]`, and unexpected result formats

### Added

- Unit tests for embed error handling in `barrel_vectordb_embed_local_tests`

## [1.2.4] - 2026-01-05

### Changed

- Update `rocksdb` dependency from 2.2.0 to 2.4.1

## [1.2.3] - 2026-01-04

### Fixed

- Fix CI cache configuration: invalidate old cache and use proper path expansion

## [1.2.2] - 2026-01-04

### Fixed

- Fix dialyzer warnings in `barrel_vectordb_models` (dead code removal, type spec update)
- Fix dialyzer warnings in `barrel_vectordb_python_queue` (unmatched return values)
- Exclude optional `barrel_vectordb_index_faiss` module from dialyzer checks

## [1.2.1] - 2026-01-04

### Fixed

- Add missing `gen_batch_server` to application dependencies in app.src

## [1.2.0] - 2026-01-04

### Added

- **FAISS backend**: Optional high-performance vector indexing via [barrel_faiss](https://gitlab.enki.io/barrel-db/barrel_faiss)
- **Pluggable backend architecture**: New `barrel_vectordb_index` behaviour for index backends
- **Backend selection**: Choose backend at store initialization with `#{backend => hnsw | faiss}`
- **FAISS features**:
  - HNSW32 index type (fast approximate search)
  - Soft delete with compact/rebuild support
  - Cosine and Euclidean distance functions
  - Full serialization/deserialization support
- **Backend benchmarks**: New `barrel_vectordb_backend_bench` module for comparing backends
- **Benchmark script**: `scripts/run_backend_bench.sh` for easy performance testing

### Performance

FAISS vs HNSW benchmark results (64 dimensions, 500 vectors):

| Operation | HNSW | FAISS | Winner |
|-----------|------|-------|--------|
| insert_single | 14.5K ops/s | 23.8K ops/s | FAISS 1.6x |
| insert_batch_100 | 3.6K ops/s | 11.0K ops/s | FAISS 3.1x |
| search_k10 | 2.2K ops/s | 5.0K ops/s | FAISS 2.2x |
| index_build_1k | 729 ops/s | 4.7K ops/s | FAISS 6.5x |
| delete_single | 34.7K ops/s | 19.4K ops/s | HNSW 1.8x |

### Changed

- **State record**: `hnsw_index` renamed to `index` in server state
- **Stats output**: Index info now under `index` key instead of `hnsw`

## [1.1.0] - 2026-01-01

### Added

- **Search options**: `include_text` and `include_metadata` options to skip unnecessary RocksDB lookups
- **Search option**: `ef_search` option to control search width at query time
- **Batch vector API**: `add_vector_batch/2` for efficient bulk vector insertion
- **Checkpoint API**: `checkpoint/1` for manual HNSW index persistence
- **gen_batch_server integration**: Automatic write batching for improved throughput
- **Benchmark framework**: Performance benchmark suite in `bench/` directory
- **Multi-writer tests**: Concurrent writer stress tests
- **Improved documentation**: Comprehensive README with all API functions and options

### Changed

- **HNSW search optimization**: Replaced `lists:sort/1` with `gb_trees` for O(log N) candidate management instead of O(N log N)
- **Batch RocksDB lookups**: Search now uses `rocksdb:multi_get/4` instead of sequential `rocksdb:get/3` calls
- **Vector storage**: Use float32 for vector storage (50% size reduction)
- **HNSW persistence**: Deferred HNSW persistence for faster inserts
- **Dependencies**: Updated `rocksdb` from 2.0.0 to 2.2.0 for `multi_get` support

### Fixed

- **Benchmark warmup**: Fixed store reset between warmup and actual benchmark runs
- **Search latency variance**: Reduced max search latency from 670ms to sub-10ms by fixing cold-start and optimizing lookups

### Performance

These changes significantly reduced search latency variance:

| Metric | Before | After |
|--------|--------|-------|
| P50 | 1.3ms | ~1ms |
| Max | 670ms | <10ms |
| Variance | 500x | <10x |

Key optimizations:
1. Fixed benchmark warmup keeping HNSW index warm
2. Batch RocksDB lookups with `multi_get` (2 calls per result -> 2 total)
3. Skip text/metadata lookups with `include_text => false`
4. O(log N) HNSW candidate management with `gb_trees`

## [1.0.0] - 2025-12-01

### Added

- Initial release
- RocksDB-backed vector storage with column families
- HNSW approximate nearest neighbor search
- 8-bit vector quantization with norm caching
- Pluggable embedding providers:
  - Local (Python sentence-transformers)
  - Ollama
  - OpenAI
- Provider chain for fallback
- Metadata filtering on search
- GitLab CI configuration
- HexDocs integration

### Features

- `barrel_vectordb:add/4` - Add document with text embedding
- `barrel_vectordb:add_vector/5` - Add document with pre-computed vector
- `barrel_vectordb:search/3` - Text-based semantic search
- `barrel_vectordb:search_vector/3` - Vector-based search
- `barrel_vectordb:get/2` - Retrieve document by ID
- `barrel_vectordb:update/4` - Update existing document
- `barrel_vectordb:upsert/4` - Insert or update document
- `barrel_vectordb:delete/2` - Delete document
- `barrel_vectordb:peek/2` - Sample random documents
- `barrel_vectordb:count/1` - Count total documents
