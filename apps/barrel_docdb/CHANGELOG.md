# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- `restore(open => false)` into a per-database `data_dir` did not record that directory, so `delete_db/1` could not find the restored database while it stayed closed.

### Added

- `read_feed/3` reads one page of the changes feed for an index that follows a database. The page and its end point come from one storage snapshot, and each change carries the body stored with it, so a document rewritten during the read can no longer pair one version's sequence with another version's body. A short page ends at the database's last write, so a follower can tell it has caught up even when that write's row was later replaced or purged. Changes also carry the document's expiry.
- `store_env/1` returns the storage environment of an open database, so a store derived from it can be encrypted with the same key.
- `reserve_path/1` reserves a directory for an application's own files. No database can then be created, opened, restored or branched into it, deleted from it, or placed in a directory containing it. A database already there makes the reservation fail, which also covers closed databases with a per-database `data_dir` and docdb's own data directory. The check is the same whichever comes first, holds while a database's files are deleted, and survives a restart. A `reserved_paths` setting reserves directories from startup.
- `reserve_path_watched/1,2` reserves a directory like `reserve_path/1` and returns a monitor on the registry process that granted it, so the holder learns when the reservation is lost. A refused or failed request leaves no monitor, and one that times out is cancelled. `path_reservation/1` tells who holds a reservation.
- A database keeps its directory claimed when the path registry restarts at any moment, including right after it granted the claim: the claim is tied to the registry process that granted it, and the database claims again at the new one without stopping its writes. If a `reserved_paths` setting now covers the database, it closes instead of running unclaimed. A database that cannot reach the registry within 2 seconds fails to open with `{error, paths_registry_unavailable}` instead of waiting forever.
- A BQL query over a registered source now has one deadline for the whole call (`deadline`, `timeout_ms`, or the source's own default), passed to every page it reads. A fold stops at it before handing over the next row and returns `timeout` with a continuation when the query can resume; `barrel_docdb:query/3` returns the rows it read with that continuation. A continuation carries no deadline, so a call resuming one has its own.
- A fold over a registered source that stops in the middle of a page now resumes at the first row it did not deliver, when the source can replay its pages exactly. A fold callback can stop with `stop_before` to say the row it was given was not used.
- BQL can read from sources that other applications register (`barrel_bql:register_source/2`, the `barrel_bql_source` behaviour), as `FROM name(args) AS v`. A source may narrow its own reads with the query's conditions; BQL still filters, orders, limits and projects its rows, streams them in chunks when the order allows, and refuses to buffer more than `max_rows` rows for a sort.

## [3.3.0] - 2026-11-16

### Added
- `barrel-backup` can back up and restore through another module, set in the `backup_module` option. barrel_server uses it so its backups carry the vector stores of its databases.

## [3.2.0] - 2026-11-15

### Fixed
- A write that arrived while a database's writer was restarting exited the calling process. It now returns `{error, unavailable}`, or `{error, timeout}` when the writer does not answer. The write may or may not have been applied: retry it with the revision you read, and a write that already went through answers `conflict`.
- A replication task whose endpoint was a map without a URL crashed when its process died, and could take the task manager down with it.

### Added
- Online backups. `backup_db` copies a database's documents and attachments at one instant while it keeps taking writes, with a manifest of checksums. `restore_db` brings a backup back under the same name or a new one, as a new author, so it never writes under the identity of the database it came from. Databases with S3 attachments are refused.
- A `barrel-backup` command in the barrel_server release (`barrel backup` in the Docker image) creates, lists, restores and prunes the backups of a running node. It works when the node runs TCP, TLS or QUIC distribution.
- Replication between the nodes of one Erlang cluster over distributed Erlang, with a `#{node, db}` endpoint: one-shot or continuous, attachments included, over TCP, TLS or QUIC distribution.

### Changed
- Code that caught exits around writes now gets error tuples instead.

## [3.1.0] - 2026-11-14

### Fixed
- A document whose id is another id followed by `:` (`session:42` and `session:42:data:k`, `a` and `a:b`) mixed its version history with the other one. The conflicts of `a` listed versions of `a:b`, replication carried them to the peers as versions of `a`, and the longer one's deletion could make `a` read as deleted on every node. Removing the history of `a` also removed the history of `a:b`. Each document now keeps its own history.
- A peer still on 3.0 keeps sending versions it took from another document. A 3.1 database refuses them and logs it.
- Versions 3.0 already stored this way are repaired when 3.1 converts the database: a document whose winner came from another document shows its own newest version again, and conflict counts are corrected.

### Added
- A `conflict_resolver` receives the id of the document in each version (`doc_id`), so one resolver can treat documents differently by id, a deleted version included.

### Changed
- The version history is stored in a new layout. A database moves to it once, the first time this version opens it writable, and logs how many rows it moved and documents it repaired; a read-only database keeps reading the old layout correctly. A database opened by 3.1 cannot be opened by 3.0 again without losing its conflicts and past versions. You can upgrade the nodes of a mesh one at a time.

## [3.0.0] - 2026-11-14

### Breaking
- Metric names follow Prometheus conventions (instrument 2.0). Labels were folded into the metric name, so document operations exported as `barrel_doc_operations_db_operation_total{db,operation}`; they now export as `barrel_doc_operations_total{db,operation}`, and the same goes for every labeled metric. Counters end in `_total`. Update dashboards and alerts that use the old names; the metrics guide lists the current ones.

### Added
- Every version keeps the vector you supplied with it, not only the current one. A version that loses to a concurrent edit, or that you replace, keeps its vector until retention removes the version, and replication carries the vectors of every live version. When such a version becomes current again, through a conflict resolution or a point-in-time branch, it is indexed with its own vector instead of an embedding of its text. This closes the case where an encrypted memory, edited on two nodes at once, ended up indexed by its ciphertext.
- Reading a past version can return its vector, as reading a document does.
- A conflict resolution that merges bodies can carry a vector of its own.

### Fixed
- Resolving a conflict by choosing a version kept the text but dropped the vector of that version.
- Resolving a conflict in a record database left the vector index on the version it replaced; the index now follows the resolution.
- A point-in-time branch dropped the vector you supplied for the version it restored.

### Changed
- Requires instrument 2.0 and hackney 4.11.

## [2.5.0] - 2026-11-11

### Fixed
- A vector you supply with a document now replicates with it. Replicas used to receive the document without its vector and index an embedding of its text instead, so vector search on those replicas missed documents whose text differs from what the vector describes, such as encrypted text. Computed vectors are still recomputed on each replica.
- Replicating a version that does not change a document's current body no longer drops its stored vector.
- An automatic conflict resolution that keeps one version's body keeps that version's supplied vector. A resolution that produces a new body still has none.

## [2.4.1] - 2026-11-10

### Fixed
- The 2.4.0 package on Hex was published without its barrel_crypto requirement, so it did not build from Hex. Same code as 2.4.0.

## [2.4.0] - 2026-11-09

### Added
- Exact document and attachment counts. `barrel_db_documents_total` counts live documents and `barrel_db_attachments_total` counts attachments, and `db_info` reports both under `storage`. Every write that adds or removes a document or an attachment updates the count in the same atomic write, so it never drifts from the data, including for replicated writes, conflict resolution, branch merges and both attachment backends. A branch starts with its parent's counts; a branch of a past instant counts itself. A database written before this release is counted once in the background after it opens, and its counts read as undefined until then.

## [2.3.1] - 2026-11-09

### Fixed
- An encrypted database now hands its key to an attachment backend that stores outside RocksDB, so barrel_att_s3 0.2.0 can encrypt attachments in the bucket. Plaintext databases pass no key.

## [2.3.0] - 2026-11-09

### Fixed
- The replication gauges report real values. `barrel_replication_active` is 1 while a task runs and 0 once it is paused, failed, completed or deleted; `barrel_replication_lag_seconds` is how long ago the last copied change was written on the source, 0 once the task has caught up. Both used to read 0 always.
- Replication over HTTP reports a 409 as clock skew only when the server says so. Any other 409, from another route or a proxy, now keeps its status and body in the error instead of being logged as a clock problem.

### Removed
- `barrel_db_documents_total` and `barrel_db_attachments_total`. Nothing ever set them, so they always read 0. A correct document count needs a counter kept on every write path; until then the database size gauges are the measure.

## [2.2.1] - 2026-11-09

### Fixed
- A database no longer fails to open when rocksdb was built on a machine without the Snappy library ("blob compression type Snappy is not available"). Stores now compress with zstd, which rocksdb always includes, using its own copy when the system has none. Existing data stays readable: rocksdb records the compression of each block, and new writes and compactions use zstd. Blocks already written with Snappy or LZ4 still need a rocksdb built with that library to be read. Set `compression` back to `snappy` in `store_opts` if you prefer it and your build has it.
- The store tuning now takes effect. The block cache, bloom filter, write buffer and level 0 settings were set where rocksdb ignores them, so every database ran on rocksdb's defaults: no bloom filter, and a private cache per column family instead of the shared 512 MB one. They now apply to every column family. In a benchmark, reading an existing document went from 4.6 to 7.7 µs down to 2.9 µs, and looking up a missing one from about 4 µs to 1.4 µs. With many databases on a node, the memory used for cached blocks is now bounded by the shared cache instead of growing with each database. `compression`, `bottommost_compression`, `bloom_bits`, `block_size`, `write_buffer_size`, `max_write_buffer_number` and the level 0 triggers in `store_opts` also take effect now. `max_write_buffer_number` defaults to 2, what stores already used.

## [2.2.0] - 2026-11-08

### Added
- `use_direct_io_for_compaction_reads` in `store_opts` and `att_opts`: compactions read their input with direct I/O, so a large compaction no longer pushes the data your reads use out of the page cache. Off by default; it needs a file system that supports direct I/O.
- The database size metric is now filled in, and three new metrics show the compaction backlog: bytes still to compact, compactions running and compactions queued. They refresh every minute (`stats_interval`), and `db_info` returns the same numbers under `storage`. A backlog that keeps growing means compaction is falling behind the writes.

### Changed
- New stores no longer create the `bitmap` column family, which nothing ever wrote. An existing store drops it, when empty, the next time it opens for writing; read-only opens leave it in place. The `bitmap_size` store option is gone.
- Reading past a long run of deleted entries is much faster. Retention, TTL and stub purge delete long runs of consecutive keys; a run of 64 or more now becomes a single range delete when it is flushed, so the changes feed and history no longer step over each deleted key. In a benchmark, finding the first live key after 90,000 deletes went from about 8.5 ms to 0.1 ms. Set `min_tombstones_for_range_conversion` in `store_opts` to tune it, 0 to turn it off.
- A database no longer recompacts all of its data every hour once it passes 1 GiB. That forced compaction existed to run a revision filter that no longer removes anything, so it only cost disk I/O. RocksDB still compacts on its own. The `compaction_interval`, `compaction_size_threshold` and `prune_depth` options have no effect any more; a database given them logs a warning.
- Requires rocksdb 3.2.1 (RocksDB 11.13). The build no longer downloads anything, so it works offline and behind a proxy, and it fixes rocksdb crashes, for example when a database handle is closed while another process still uses it, or when a handle is used after it was released.

## [2.1.0] - 2026-11-07

### Fixed
- A filtered replication could skip matching documents: with a small batch size only the first pages arrived, and a channel filter with a query stopped at the first page where nothing matched. Every matching document is now copied.
- A channel filter with a query did not send deletes or documents whose only match was a conflicting version, so replicas kept documents deleted on the source. Channel filters now follow the same replication rules as other filters.
- A replicated document state that named a version without sending its body stored an empty document, and sending the body later changed nothing. Such a state is now refused and nothing is written.
- A replicated version too far ahead of the local clock was accepted anyway, and the next local write on that document hung. It is now refused with a clock skew error, nothing is written, and the database keeps serving writes.
- An invalid query filter was ignored, so changes feeds and replications sent every document. It is now an error and nothing is copied.
- A database whose writer crashed stayed down until something reopened it by hand. It now restarts on its own, up to 3 times in 60 seconds; past that it is reported as failed instead of missing, and other databases are not affected.
- A database killed while a caller held an attachment stream could not reopen: its attachment store stayed locked. Reopening now always works.
- A crash of a database's compaction filter went unnoticed. It is now logged and the database keeps running.
- A replication task lost its credentials and timeouts on pause, resume or restart, so it ran unauthenticated. Credentials now come from the app env every time, and timeouts are kept.
- A malformed task config crashed the task manager and stopped every running task. It is now refused with an error, and a saved config that is no longer valid (such as a filter that no longer decodes) fails that task instead of running it unfiltered.
- An HTTP replication request kept running after its caller died, and attachment downloads and uploads ignored the request timeout. Requests now stop with their caller, every request including attachments ends at its timeout, and a download the target refused is closed.
- A task with `wait_for` treated a downstream holding an older version of a document as up to date. It now waits until the downstream has the version that was sent, deletes included.
- Reading an attachment while it was being replaced returned a mix of old and new bytes, and an aborted or stale upload (one answered `{ok, ignored}`) corrupted the stored attachment. An upload is now invisible until it finishes, and an aborted or refused one leaves the stored attachment as it was.
- Deleting an attachment while an upload of it was in progress broke that upload: it finished but its data could not be read. The upload now finishes normally.
- Reading an attachment while another caller replaced or deleted it could fail with a missing chunk. Reads and streams now always see one complete version. Close a stream you stop reading early: it holds that version until then.
- Two writes to the same attachment at the same time could let an older replicated write replace a newer one, and left two change feed rows for one attachment. Attachment writes are now applied one at a time by the database, so the newest write wins and the feed keeps one row.
- After the clock went back, for example a restarted clock process or a node clock reset, new attachment changes could be placed before a replication checkpoint and never sync. Feed positions now always move forward, and a database whose clock cannot catch up refuses writes with a clock skew error instead, keeping its data.
- An attachment stream or upload kept open across a database restart crashed the caller. It now returns `{error, db_restarted}` and the upload publishes nothing.
- A small attachment whose bytes looked like the store's internal chunk metadata read back empty. It now reads back exactly as written.
- A failed attachment transfer during replication was counted and then skipped: the checkpoint moved past it and later runs never retried it. A failure now stops the attachment phase with an error, the checkpoint stays before it, and the next run sends it again. An attachment missing at the source is skipped only when a later delete or write replaced it.
- An unreadable attachment checkpoint restarted the attachment feed from the beginning, and a failed checkpoint write crashed the run. Both now end the run with an error before or after the transfers, and a retry converges.
- Replicating an attachment the target already held with the same bytes kept the target's older timestamp, so an older delete could later remove it. The target now records the newer timestamp, without the bytes being sent again.
- A bidirectional replication task shared one attachment position between its two directions and could skip attachments from either side. Each direction now keeps its own position, and existing tasks restart their attachment sync once.
- Attachment deletes were dropped from the change feed after the retention period, so a replica resyncing from the start kept attachments deleted on the source. Deletes now stay until `tombstone_purge_after`, like document deletes, and are kept for good when it is 0.
- A filtered replication copied every attachment, including those of documents the filter excluded. Attachments now follow the document filter (paths, query, channel), a document that enters the filter brings its existing attachments, and an unknown channel or a filter error stops the run.
- Signed replication requests did not cover the headers that decide an attachment write or delete (its timestamp, digest, content type and touch marker) nor the clock header, so someone able to alter requests in transit could change their effect without breaking the signature. Signed requests now cover these headers too.

### Changed
- Breaking: replication tasks refuse inline credentials (`auth`, `signing`, `ssl_options`, `headers`, or a user and password in the URL). Configure them in the app env instead. A one-shot replication also refuses a URL with a user and password.
- Breaking: attachment replication now waits for the target to make its writes durable before each checkpoint (`att_durability => required`, the default), so a power loss on the target can no longer lose attachments a run reported as copied. A target that cannot do this fails the run with `att_flush_unsupported`; set `att_durability => best_effort` to replicate to it anyway, without that guarantee.
- A filtered replication from a server that cannot filter attachments now fails with `att_filter_unsupported` instead of copying them all.
- Breaking: signed replication requests use signature v3, which older servers refuse. Upgrade servers before clients.
- Filtered document checkpoints, every attachment checkpoint and the matching task positions written by 2.0.0 may sit past documents or attachments that were never copied. The first run after upgrading resets them once and walks the feed from the start; what the target already holds is compared, not sent again. Unfiltered document checkpoints are kept. Upgrading alone does not repair damaged replicas: see `barrel_rep:reconcile/3`.

### Added
- `barrel_docdb:reopen_db/1` restarts a failed database with its last config.
- `barrel_rep:reconcile/3` repairs a replica once from a healthy copy, locally or over HTTP: it restores bodies stored wrong or empty for live versions, copies missing documents and resends missing or different attachments. `barrel_docdb:repair_doc_bodies/3` is the call it uses on the target. The replication guide has an "Upgrading from 2.0" section.
- The `att_upload_timeout` database option (seconds, default 3600): uploads left unfinished for longer are removed when the database opens and every `retention_check_interval`, also when retention is off. Finishing one afterwards returns `{error, upload_expired}`.
- The `sync_auth`, `sync_signing` and `sync_ssl` settings accept a database URL as key, in addition to an origin, so each remote database can have its own credentials.
- The `att_durability` replication and task option (`required` or `best_effort`).
- `barrel_docdb:flush_attachments/1` makes a database's attachment writes durable; `barrel_docdb:att_capabilities/1`, `att_state/3`, `att_list/2` and `touch_attachment/4` support attachment replication, and `att_changes/3` takes a `filter`.

## [2.0.0] - 2026-11-07

### Fixed
- A continuous replication task whose target lost power never sent again what the target had lost. The task now notices and sends it again.
- A replication task created just before a power cut could disappear. Creating a task and changing its status now wait for the disk.
- A continuous replication task restored after a restart stayed paused until something else opened its database. An application can now give the task manager a way to open it (`task_db_opener`), and the task resumes on its own.
- A deleted version read from history, or sent to a peer, carried the body it had deleted. It now has no body.
- Replication lost conflicts. Only a document's winner was sent, so a concurrent version stayed on the replica that noticed the conflict, and after 8 later edits it was deleted from the only replica that held it. Replication now sends each document's whole state: every concurrent version reaches every replica and stays until someone resolves it, and a version that was replaced never comes back.
- A document that failed to replicate was skipped for good: the checkpoint moved past it. Failed documents are now retried by id on the next run (and while a continuous task is idle). A run with more than 1000 failures stops with `too_many_failed_docs` without moving its checkpoint.
- A checkpoint that could not be read made replication silently start over; the run now fails instead.
- A delete older than the retention period was forgotten, so a replica that had been offline, or a peer joining later, never received it and could bring the document back. Deletes now stay as small stubs and keep reaching every peer.
- A filtered replication did not send the delete of a document the peer held, and skipped a document whose winner did not match even when one of its conflicts did. Deletes now pass every filter, and any live version that matches sends the document.
- A `both` replication task shared one position for both directions, which could skip changes, and reported itself done before its push side finished.
- The TTL sweep deleted documents outside the database's writer, so it could race a concurrent edit.
- A restored backup or copied database kept writing under its old id, which could make its new edits disappear. A database now gets a new writer id every time it opens.
- After a restart with a clock that had gone back, new changes could sort before a peer's checkpoint and never replicate. They now always sort after every earlier change; a clock that cannot catch up fails the write with `clock_skew`.

### Added
- `put_local_doc/4` with `sync => true` writes a local document that survives a power cut.
- Reads with `conflicts => true` return `_observed`, the versions the read showed. A write or a `resolve_conflict` given that list replaces exactly those versions; a version that arrived after the read stays as a conflict.
- `resolve_conflict/4` accepts the observed list, and a `delete` resolution.
- `conflict_resolver`: a function the database runs whenever a document has conflicts. Given an order-independent function, every replica writes the same resolution, so a conflict ends in one version everywhere.
- `tombstone_purge_after`: remove delete stubs older than this many seconds. Off by default; a replica offline longer can bring a purged document back.
- `get_doc_state/2`, `put_doc_state/4` and `diff_states/2` to read and merge whole document states.
- `barrel_db_stubs_total` and `barrel_db_stubs_bytes` gauges, refreshed after each retention sweep, and `stub_stats/1` to read them on demand. A stub costs about 270 bytes, plus about 60 per writer and 40 per older peer's version in its history.

### Changed
- Breaking: `conflict_merger` is replaced by `conflict_resolver`. A database still configured with `conflict_merger` logs a warning and no longer merges.
- Breaking: an edit with `_rev` replaces only the winner; the document's other conflicts stay listed until resolved. Writing over a deleted document replaces every delete.
- Breaking: resolving the same conflict on two replicas at once leaves the two resolutions in conflict.
- A conflict resolution whose body cannot be stored returns an error instead of crashing the database process.
- Peers that send one version at a time (servers and clients from before this release) never remove anything: their edits show as conflicts until resolved. Upgrade them to stop that.
- Documents written by an earlier version are converted the first time they are touched; a version whose history was already pruned can show up once as a conflict.

## [1.9.0] - 2026-10-23

### Added
- `open_attachment_stream/4` takes `#{offset, length}` and streams only that byte range; `read_attachment_range/5` returns it as a binary. A range past the end returns what exists, or `<<>>`.
- Optional `barrel_att_backend` callback `seek_stream/2`. The blob backend jumps to the chunk holding the offset; backends without it (S3, custom) read from the start and drop the leading bytes.

## [1.8.1] - 2026-10-03

### Fixed
- An attachment call that races its database closing answers `{error, not_found}` instead of crashing with `badarg` on the closed store (the read runs in the caller with the store handle the database gave out). A replication task in its attachment phase no longer logs a crash report when its source closes. A `badarg` on an open database still propagates.
- A changes stream ends with its owner (`normal`), linked or not. A continuous replication task unlinks its stream, so a stream that ends leaves the task polling instead of killing it; a closed source still pauses the task.

## [1.8.0] - 2026-10-01

### Added
- `barrel_docdb_codec_cbor:encode_wire/1`: CBOR for the wire. A binary that is not valid UTF-8 is a byte string; everything else encodes as `encode_cbor/1` does. `decode_cbor/1` reads both back to the same binary.

### Changed
- The HTTP replication transport sends a request body as JSON when JSON can carry it, else as `application/cbor` with the same fields and the version vector as a byte string (base64 in JSON). A document holding a non-UTF-8 binary (a raw hash) now replicates instead of failing the task with `{invalid_byte, _}`. `get_doc` asks for CBOR and reads either answer, so an older server still works for JSON-safe documents.

### Fixed
- A continuous replication task whose local database closed was recorded as `failed` and never restarted, or, when it polled, retried the closed database forever. It is now `paused` with `paused_reason => <<"db_closed">>` (whether the close ends its changes stream, fails a read, or answers `not_found` to a poll), and the task manager resumes it from its checkpoint within 5 s of its local databases opening again. A task paused by `pause_task/1` or `stop_task/1` is never resumed this way; any status change clears the reason.
- A database unregisters before closing its attachment store too, not only its document store, so a read that fails on a closed store always finds the database gone.

## [1.7.1] - 2026-09-28

### Fixed
- A changes stream ends with `{shutdown, db_closed}` when its database closes, instead of crashing with `badarg` on the closed RocksDB handle and logging an error and a crash report. A subscriber linked to the stream receives that exit reason; an iterate-mode `next/1` pending at the close answers `{error, db_closed}`.

## [1.7.0] - 2026-09-25

### Added
- `read_only => true` open option (runtime config, pass it on every open). Document, local document, attachment and replication writes answer `{error, read_only}`, a group commit never forms, and no compaction, retention or TTL timer runs. `db_info/1` reports `read_only`. Used to serve an imported or exported copy without changing its files.
- A read-only open uses RocksDB `OpenForReadOnly` for the document store and the blob attachment store: open, reads and close create, rewrite or remove no file in the database directory (no WAL flush, info LOG, MANIFEST or OPTIONS file), and several nodes can open the same directory at once. A missing store fails with `{read_only_store_missing, Path}` (nothing is created, the CRYPTO marker included); a store written by an older version that lacks a column family fails with `{read_only_upgrade_needed, #{store, missing_cfs}}` until one writable open adds it.
- A TIMELINE sidecar with `kind => import` marks a copy restored under a new name: keys keep the source keyspace, the copy has no timeline parent. Its source id is the one stored in the copy, else the sidecar's `source_id`, else a fresh in-memory one. Branch sidecars read back as before.
- `db_exists/2`: whether a database is open or has files under a data dir, without creating it.
- `db_observed_version/1` (instance id and last change HLC). BQL results from `barrel_bql_exec:run/3` and `fold/5` carry both in their meta, read after the rows, so a reader can tell which state of which database answered.
- `put_docs` entries can be `{Doc, DocOpts}` with the document's own `outbox` tags (they replace the call's) and `sync` flag, so a block and its companion documents commit in one request, each with the options it needs. The documents share one batch: it is synced when the call or any document asks for `sync`, and every document is answered after that sync. Another per-document option answers `{error, {invalid_doc_opts, DocOpts}}` for that document.
- `write_chunk` database option (default 16): documents after which an unsynced group is handed to the committer.

### Changed
- A faster writer per database. `put_doc` and `put_docs` prepare each document in the calling process (both CBOR encodings, path analysis, the path index of a fresh document, the key heads of its feed rows); the writer reads the current state of a group's documents in two calls, checks, stamps the HLC and assembles the same batch as before; a committer process linked to the writer writes each group and answers its callers while the writer builds the next one. A synced group is still written in one batch with one sync, and nothing of it is visible before that sync. On a 14-core Mac, 64 concurrent writers of new documents go from about 6,900 to 14,300 unsynced writes per second on one database (2.1x), and 64 synced writers from about 4,500 to 6,250 (1.4x, the sync bounds them). The profile and the measurements are in `docs/benchmarks.md`.
- With no `barrel_sub` or query subscription on a database, a write no longer analyses the document's paths for notification, calls `barrel_sub` or casts to `barrel_query_sub`. With subscribers, each commit sends one cast per subscription manager (`barrel_sub:notify/2`, `barrel_query_sub:notify_changes/2`), which match and deliver; `barrel_sub:match/2` is no longer called per document.
- A request other than a document write (a read through the server, a checkpoint, a replication write) first waits for the groups being written, so it sees every answered write.

## [1.6.0] - 2026-09-24

### Changed
- Concurrent writes to one database share one batch and one sync. When the database takes a write (`put_doc`, `put_docs`, `delete_doc`, `outbox_ack`), it also takes the writes already waiting behind it, up to `max_group` (a database option, default 256), and commits them in one `write_batch`, synced when any of them asked for `sync`. Each request keeps its own options, conflict check and answer, and is answered after the batch holding its write is written. 64 synced writers go from about 180 to about 6,600 writes per second on one database.
- A failed batch write answers `{error, Reason}` to each request of the group, and the database keeps running. It used to crash.
- `db_info/1` reports `write_groups => #{groups, requests, max_size}`, and the `barrel_write_group_size` histogram records the requests committed per batch.

### Fixed
- `put_docs` with the same id twice: both documents answered ok, and the first one's change row, outbox entry and index rows were left orphaned. The repeated id is now written after the first one, like a separate call, so without its `_rev` it answers `{error, conflict}`.

## [1.5.0] - 2026-09-14

### Added
- `att_opts => #{backend => none}`: an attachment backend that stores nothing and opens no RocksDB instance. Attachment writes and deletes return `{error, attachments_disabled}`; reads behave like a document with no attachments. `purge_existing => true` removes an `attachments/` directory left by a previous backend on open.

### Changed
- `_barrel_system` and `_replication_tasks` open with the `none` backend and a 4MB write buffer, dropping about 140MB of preallocated RocksDB files per database. Existing nodes reclaim their old `attachments/` directories on the next start.

## [1.4.0] - 2026-08-26

### Added
- Signed sync requests are v2: the `Authorization: Signature` header carries a per-request `nonce`, and the signed string is `ts|keyId|nonce|METHOD|target|sha256`, where `target` is the path plus `?` and the raw query string when there is one. `barrel_sync_sig:sign/7,8`, `verify/7`, `canonical_v2/6`, `target/2`, `new_nonce/0`; `sign/6` and `verify/6` keep the v1 semantics. The HTTP transport sends v2 only.

### Fixed
- Two identical signed requests inside one millisecond produced byte-identical signatures, and the server refused the second as a replay; replication repeats identical requests back to back, so runs over `accept => [signed]` failed about half the time. The nonce makes every request distinct.
- The query string was outside the signed scope (`?since=`, `?limit=` on attachment changes were unauthenticated); the v2 target signs it.
- `barrel_rep_checkpoint` raised `case_clause` when a checkpoint read failed with anything but not_found (an `unauthorized` transport error, for instance); checkpoint failures are now returned as `{error, {checkpoint_failed, source | target, Reason}}` and end the replication run with that error, after the documents are committed.

### Rollover
- Servers accept v1 and v2 (barrel_server 1.6.0+). Upgrade every server first, then the clients (this app, including embedded users); a 1.4.0 client against a 1.5.x barrel_server gets 401 on every signed request. Once no client sends v1, set `require_nonce => true` on the server. Reverse proxies in front of the sync endpoint must forward path and query unmodified.

## [1.3.1] - 2026-08-23

### Fixed
- `mimerl` is declared in the application's `applications`: the attachment
  store calls it unconditionally, but it was only a rebar dep, so a release
  that derives its app list from `applications` shipped without it.

## [1.3.0] - 2026-08-15

### Added
- `db_instance_id/1`: a stable per-database-INSTANCE identifier, not
  per-name -- deleting a database and recreating one under the same name
  mints a fresh id. Wraps the already-computed, already-persisted
  `source_id` (now exported from `barrel_db_server` as `source_id/1`).
  Added for `barrel_ngram`'s corpus lifecycle, which needs to detect a
  database recreated under the same name while a corpus stays bound to
  it; no new persisted state.

## [1.2.0] - 2026-08-09

### Added
- `barrel_att_store:backend_module/1` and `is_available/1`: pluggable
  attachment-backend resolution -- an unavailable or unloaded backend
  (e.g. `barrel_att_s3` in a build without the `s3` profile) fails
  `open/2` cleanly instead of crashing on a missing module. `open/2`'s
  `att_opts` now also gets `db_name` (the resolved keyspace), so a
  backend needing a stable identity at open time can derive one without
  its own convention for it.

### Fixed
- Continuous/persistent replication tasks (`barrel_rep_tasks`) now run
  the attachment phase: attachments live on their own feed, independent
  of the doc changes feed, so a task subscribed only to the doc feed
  never woke up for an attachment-only write. `barrel_changes_stream:await/1,2`
  distinguishes a genuine timeout from the stream process dying, which is
  what lets the task's stream wait be bounded instead of blocking
  forever, giving it a periodic chance to check. Adds
  `attachments`/`att_batch_size` task config and a persisted `att_seq`
  watermark.
- `barrel_timeline`'s internal fork step returns a clean error instead of crashing when
  branching a backend without `checkpoint/2` (any feedless attachment
  backend).

## [1.1.1] - 2026-07-18

### Fixed
- Replication drain stops with `{error, no_progress}` when a source returns a
  non-empty batch without advancing its sequence, instead of spinning at 100% CPU.
- Replication tasks are linked to the trap-exit manager (no orphan doubling on a
  manager restart), and per-batch checkpointing runs off the manager loop.
- Compaction, retention and TTL sweeps run in a worker off the writer loop, so a
  long sweep no longer makes concurrent writes time out.
- `fold_docs` honors `id_prefix` (it was scanning the whole database) and reads
  under a caller-side snapshot instead of blocking the writer.
- Replication-changes wire-filter regex is bounded by a match limit and filter
  nesting is capped (ReDoS); a resumed chunked query hands its snapshot to the
  successor cursor.

## [1.1.0] - 2026-07-17

### Added
- `barrel_sync_sig`: Ed25519 signing helpers for the replication wire (canonical
  string, sign/verify, `Authorization: Signature` parsing), shared by the server
  verifier and the client.
- `barrel_rep_transport_http` endpoints gain optional `signing` (Ed25519 signed
  requests) and `ssl_options` (mTLS client cert), plus the `sync_signing` and
  `sync_ssl` app-env equivalents. Bearer auth is unchanged when neither is set.
- BQL infix array membership: `tags CONTAINS 'x'` and `'x' IN tags`, both
  equivalent to the existing `CONTAINS(tags, 'x')` function form.

### Fixed
- `delete_db/1` on a closed database created with a per-db `data_dir` no longer
  silently returns `ok` while leaking the files: the `data_dir` is remembered so
  the files are located and removed after close (#3). Default-`data_dir` deletes
  stay idempotent.
- `subscribe/2,3`, `subscribe_query/2,3`, `branch_db/3`, `list_branches/1`, and
  `merge_branch/2` now accept the pid returned by `create_db/2` (resolved to the
  name), like the document functions, and return `{error, invalid_db_ref}` for a
  dead or non-database pid instead of silently doing nothing (#4).
- `find/2` with `{path, [field], V}` against a list-valued field now means
  membership (V is an element of the list) and returns well-formed rows instead
  of a mangled `#{id => <<" ...">>, deleted => true}` row. Lists are indexed by
  membership path (`[field, element]`, no positional index); positional access
  (`{path, [field, N], V}`) still works via scan. Documents written before the
  upgrade keep stale positional index entries and are not matched by membership
  until reindexed; such entries no longer corrupt query results (#5).

## [1.0.0] - 2026-07-10

First stable release. The `barrel_docdb` API is frozen: it will not break
without a major version.

### Changed (breaking)
- `barrel_docdb:query/2,3` rejects a table-function source with
  `{error, {table_fn_requires_barrel, Fn}}`. The atom was
  `table_fn_requires_facade`; it was never in a published release.

### Changed
- Documentation refresh: the doc set now describes the HLC version-vector model
  (dropping the removed rev-tree functions `put_rev`/`revsdiff`), and the HTTP
  API pages point to `barrel_server` since barrel_docdb is embedded-only. See
  the umbrella [CHANGELOG](../../CHANGELOG.md).

## [0.8.0] - 2026-06-14

### Removed (breaking)
- The HTTP server and its REST/SSE/admin API are gone. barrel_docdb is now
  embedded-only: use it as an Erlang library via the `barrel_docdb` module.
  This drops the `livery` dependency, the API-key store, the signed-peer
  registry, and the HTTP replication transport. Replicate in-process with
  `barrel_rep_transport_local` or your own `barrel_rep_transport` behaviour
  (URL replication targets now raise `{http_transport_removed, _}`).

### Fixed
- `find/2,3`: an AND of two or more `{compare, ...}` conditions no longer
  returns the empty set.
- `find/2,3`: `{prefix, Path, Prefix}` works as a sole condition.
- Documents re-created over a tombstone are re-indexed, so `find` returns them.

### Added
- `find/2,3` id scans: `#{id_prefix => P}` and `#{id_range => {Start, End}}`
  ordered primary-key range scans over the document id.
- `find/2,3` `flat => true` returns flat documents (`Doc#{<<"id">>}`) instead of
  the `#{<<"id">>, <<"doc">>}` wrapper.

### Changed
- OTP 29: dropped the deprecated prefix-`catch` operator reliance; added
  `barrel_lib` with reusable `safe_*` helpers.
- Bumped `rocksdb` to 3.0.0 and `instrument` to 1.1.4.

### Notes
- Top-level fields whose key begins with `_` are reserved metadata: they are
  not stored or indexed, so they cannot be queried.

## [0.7.7] - 2026-06-11

### Changed (breaking)
- `/_replicate` now refuses to call out to anything not in the new
  peer registry. The request body must carry either `peer_id` (a
  registered peer's id, URL pulled from the registry) or a `target`
  URL that matches a registered peer's canonical URL. Anything else
  is rejected with **403 `unregistered_peer`**. Closes the SSRF
  surface (security-review #6): an authenticated key holder can no
  longer aim outbound replication at `127.0.0.1`,
  `169.254.169.254`, RFC1918, or any unregistered host.
- The inbound replication-receiving endpoints (`_revsdiff`,
  `_put_rev`, `_sync_hlc`) now require a valid Ed25519 signature
  from a registered peer (`X-Peer-Id`, `X-Peer-Timestamp`,
  `X-Peer-Signature` headers) in addition to the existing API key.
  Missing or invalid signatures return **401**
  `peer_signature_required` / `unregistered_peer` /
  `invalid_peer_signature`.
- Outbound replication calls now always include `peer_auth => true`,
  i.e. every request between registered peers is signed.

### Added
- New module `barrel_peer_registry` (DETS-backed, file
  `<data_dir>/peers.dets`). Schema: `peer_id`, `name`, canonical
  `url`, `public_key`, `databases`, `created_at`, `last_used`.
- Admin HTTP routes:
  - `GET /peers` — list registered peers.
  - `POST /peers` — register a peer. Body: `{"name": "...",
    "url": "...", "public_key": "<base64>", "peer_id": "..."}` for an
    explicit registration, or `{"name": "...", "url": "...",
    "discover": true}` to TOFU-fetch the remote's
    `/.well-known/barrel` pubkey.
  - `GET /peers/:peer_id` — fetch one entry.
  - `DELETE /peers/:peer_id` — revoke.
  All four routes require an admin API key.
- Config knob `replication_require_registered_peer` (default
  `true`), `BARREL_REPLICATION_REQUIRE_REGISTERED_PEER`. Setting it
  to `false` re-enables the legacy free-form target URL behaviour as
  a migration escape hatch — scheduled for removal in 0.8.0.

### Migration
- Existing replication clients that call `/_replicate` with a raw
  `target` URL must register the target first
  (`POST /peers {..., "discover": true}` is the easy path on
  trusted networks), then either continue calling `/_replicate`
  with the same URL or switch to `peer_id`.
- Inbound endpoints will start returning 401 to any caller that
  isn't a registered peer. Make sure both ends of every replication
  link register each other before deploying this version.

## [0.7.6] - 2026-06-05

### Changed (breaking)
- Query timeout now hard-fails instead of silently truncating.
  When the document-fetch pipeline (or the `barrel_parallel` worker
  pool) does not finish within `query_timeout_ms` (default 30000ms,
  override via `BARREL_QUERY_TIMEOUT_MS`), the call raises
  `error({query_timeout, Info})`. The HTTP `/_find` endpoint maps
  this to **504 Gateway Timeout** with a JSON/CBOR body of
  `{"error":"query_timeout","completed":N,"total":T,
  "missing_batches":M,"timeout_ms":Ms}`. Callers that previously
  received a partial `{ok, Results, Meta}` with no signal must now
  handle the 504.

### Added
- `barrel_query_timeouts` counter (Prometheus / OTel) records every
  pipeline or pool deadline expiry.
- Configurable global deadline `query_timeout_ms` shared by
  `barrel_query` and `barrel_parallel`. Replaces the previous
  hardcoded 30s and 60s splits.

### Fixed
- `barrel_parallel:pmap/2,3` spawn-fallback path used a bare
  `receive` with no deadline, so a stuck worker would hang the
  caller forever. Now bounded by the same `query_timeout_ms`.

## [0.7.5] - 2026-06-04

### Added
- HTTP request body size cap and in-flight request cap via livery's
  middleware stack. Buffered bodies above `http_max_body_bytes`
  (default 4 MiB) return 413; concurrent requests above
  `http_max_in_flight` (default 1000) shed with 503. Both tunable via
  `BARREL_HTTP_MAX_BODY_BYTES` / `BARREL_HTTP_MAX_IN_FLIGHT`.
  Streamed attachment uploads bypass the body cap by design.

### Changed
- `barrel_http_api_keys` now reads the canonical `data_dir` config
  key, with a deprecation-warning fallback to legacy `data_path`.
  The fallback is scheduled for removal in 0.8.0.

### Removed
- Dead cowboy-era config keys `http_acceptors`,
  `http_max_connections`, and `http_protocols`. Livery's defaults
  (60s request timeout, 300s idle timeout) replace them; per-request
  caps are enforced by middleware.

## [0.7.4] - 2026-06-04

### Changed
- The OpenAPI 3.1 document is now generated at boot from the route
  table in `barrel_http_server` and served live at
  `GET /openapi.json`. A Redoc UI is at `GET /docs`. Both are public
  (no API key required) so SDK generators and importers can pull
  the spec without credentials.
- Per-route OpenAPI metadata (`operation_id`, `summary`, `tags`,
  optional `parameters` / `request_body` / `responses`) lives next
  to each route in `barrel_http_server:routes/0`. To update the doc,
  edit the route metadata; the next service start picks it up.

### Removed
- `docs/api/openapi.yaml` (hand-maintained spec) and the stale
  `openapi.yaml` at the repo root (0.5.0, referenced the JWT
  scheme we removed in 0.6.2). Replaced by the live endpoint.
- `docs/api/openapi.md` rewritten to point at `/openapi.json` and
  `/docs` instead of the deleted YAML file.

## [0.7.3] - 2026-06-04

### Changed
- Authentication and authorisation moved into a livery middleware. New module `barrel_docdb_auth` is a service-level middleware (one entry in `barrel_http_server`'s middleware stack) that classifies every request by `(path, method)` into `public` / `admin` / `{data, DbName, ReadOrWrite}`, runs the API-key check, and 401/403s before the handler ever runs. Handlers no longer call `maybe_authenticate` / `authorize` / `required_perm` — those lived inside `barrel_http_handler` and have been removed.
- Routes stay 3-tuples; there's no per-route auth decoration. The middleware parses the database name and required permission from the raw path (service-level middleware runs before livery's router sets path bindings, so we can't rely on `livery_req:binding/2` there).
- `barrel_http_api_keys` (DETS-backed key store) and `barrel_peer_auth` (replication Ed25519 signing) are unchanged. The validated key map is attached to the request via `livery_req:set_meta(auth_ctx, _, _)` for handlers that want to inspect the caller.

## [0.7.2] - 2026-06-04

### Changed
- **HTTP observability moves into livery middleware.** `barrel_http_server` now wires `livery_request_id`, `livery_instrument_trace`, `livery_instrument_metrics`, and `livery_access_log` into the service stack. Every request gets a W3C `traceparent` propagation, an OpenTelemetry server span with semantic-convention attributes, the standard `http.server.active_requests` + `http.server.request.duration` metrics, and an access log line.
- `/metrics` is now served by `livery_metrics:handler/0`. The Prometheus exposition format is unchanged; both livery's HTTP middleware and `barrel_metrics`'s domain registrations feed the same `instrument` registry.
- `barrel_http_handler:handle/2` no longer wraps requests in `barrel_trace:with_extracted_context/2` + `with_http_span/3` — the middleware does it.

### Removed
- HTTP-shaped entries from `barrel_metrics`: `barrel_http_requests` (counter), `barrel_http_request_duration_seconds` (histogram), and the `inc_http_requests/3` + `observe_http_latency/3` helpers. Replaced by livery's OTel-semantic-convention names (`http.server.active_requests`, `http.server.request.duration`). **Dashboards or alerts referencing the old names need updating.**

### Kept
- Domain metrics (doc ops, query ops, replication, db gauges) and the `barrel_trace:*` helpers — they're used by domain code, not HTTP plumbing.

## [0.7.1] - 2026-06-04

### Changed
- Switch `livery` from a git pin against `main` to the hex package
  `0.2.0`.
- **Replace `hackney` with `livery_client` for outbound replication
  HTTP**. `barrel_rep_transport_http` now uses
  `livery_client:request/4` for the `_changes`/`_put_rev`/
  `_revsdiff`/`_sync_hlc` calls, giving outbound replication the
  same composable middleware stack the server side has. The
  underlying transport remains hackney (via livery's
  `livery_client_hackney` adapter), but is no longer a direct
  barrel dep.
- Drop `hackney` from `rebar.config` deps, `barrel_docdb.app.src`
  applications, and the relx release list. It still arrives as a
  transitive dependency of livery.

## [0.7.0] - 2026-06-04

### Changed
- **HTTP layer migrated from cowboy to [livery](https://github.com/benoitc/livery).** All HTTP endpoints, headers, and response shapes are unchanged; the framework swap is internal. The dep graph drops `cowboy` / `cowlib` / `ranch` and adds `livery` (and its transitive `h1` / `h2` / `quic` / `ws` / `webtransport` / `barrel_mcp`). Consumers building a release from source need `livery` in their build environment.
- HTTP/2 is supported out of the box (livery serves H1 and H2 from one listener via h2c upgrade or prior knowledge). HTTP/3 is available via livery and can be enabled in a follow-up.
- HTTP modules are now grouped under `src/web/` (rebar3 `src_dirs` extended).
- `instrument` is now consumed from hex (`1.1.3`) instead of the git pin, matching livery.

### Internal
- `barrel_http_server` calls `livery:start_service/1` + `livery_router:compile/1` instead of cowboy's listener / dispatch APIs.
- `barrel_http_handler` returns value-based responses via `livery_resp:new/3`, `livery_resp:stream/3`. Per-action `handle_action/3` clauses keep the same internal tuple shape; conversion is centralized in `handle/2`.
- `barrel_http_changes_stream` uses `livery_resp:sse/3` with a producer closure that owns the poll/heartbeat loop.

## [0.6.4] - 2026-06-02

### Security
- **API key permissions are now enforced.** Before 0.6.4 the `permissions` field on an `#api_key` record was stored and returned but discarded by the HTTP handler, so a key declared as `[<<"read">>]` could still write, delete, replicate, or bulk-update. A new `authorize/3` step in `barrel_http_handler` maps each `(action, method)` pair to a required permission (`read` / `write` / `admin`) and returns 403 when missing. `is_admin = true` and the "no keys configured yet" mode short-circuit. Admin-gated endpoints (`/keys/*`, `/admin/*`) are unchanged.
- **Chunked attachment metadata no longer goes through `binary_to_term`.** The writer now stores chunked metadata as `<<"BARREL_CHUNK_V1:", json:encode(Meta)/binary>>`; the reader pattern-matches on the tag and falls back to the legacy `term_to_binary` blob via `binary_to_term/2` with `[safe]` for one release (with a warning log). Removes a path that decoded user-controlled bytes as Erlang terms.
- **Query-op whitelist.** `convert_op/1` in the HTTP handler used to call `binary_to_atom/1` on any unrecognized binary, which could exhaust the atom table. The function now accepts only the documented set (`eq`/`==`, `ne`/`!=`/`=/=`, `gt`/`>`, `gte`/`>=`, `lt`/`<`, `lte`/`<=`/`=<`) and rejects everything else with HTTP 400.

### Deprecated
- Legacy `term_to_binary` chunked-attachment metadata. Attachments created on 0.6.3 or earlier are still readable in 0.6.4 with a warning; the fallback will be removed in 0.7.0.

## [0.6.3] - 2026-06-02

### Security
- **MVCC: stale or missing `_rev` on update is now rejected with `{error, conflict}` (HTTP 409).** Previously, `barrel_docdb:put_doc/2,3` and the bulk path silently overwrote the stored body and reported a different winning rev — a classic lost-update bug. The replication path (`put_rev`, bulk entries carrying explicit `history`) is unchanged: the revtree merge handles conflict detection there.
- **Database names are validated.** `barrel_docdb:create_db/1,2` and `delete_db/1` reject anything that does not match `[a-z0-9_-]{1,63}` (system databases keep their leading `_`). HTTP 400 is returned for invalid names at `PUT /db/:db` and `DELETE /db/:db`. Prevents filesystem traversal via the data directory.
- **`delete_db/1` no longer shells out.** Replaces `os:cmd("rm -rf " ++ DbPath)` with `file:del_dir_r/1`. Removes the shell-injection surface that depended on whatever ended up in `DbPath`.

## [0.6.2] - 2026-06-02

### Removed
- JWT authentication (`barrel_docdb_jwt`, `console_public_key` config, `bdb_` token branches in the HTTP handler) and the `jose` dependency. API key auth (`ak_*`) is the only bearer-token scheme.
- Dead VDB benchmark code (`bench/src/workloads/barrel_bench_vdb.erl`, `barrel_bench:run_vdb*`, VDB portions of the HTTP bench) referencing the long-removed `barrel_vdb` module.
- Stale `test/docker/CHECKPOINT.md` referencing removed `barrel_rep_policy` work.

### Changed
- Bumped `instrument` to v1.1.3 for Erlang/OTP 29 compatibility (replaces deprecated `catch Expr` with `try ... catch`).
- Replaced deprecated `catch Expr` patterns in `barrel_docdb`, `barrel_db_server`, `barrel_query`, `barrel_query_cursor`, and the affected test suites; added `barrel_store_rocksdb:safe_release_snapshot/1` helper.
- Updated docs to drop references to removed modules (`run_vdb` benchmark; "Sharding Strategy" renamed to "Bucketing Strategy" for the time-bucketed posting list).

## [0.6.1] - 2026-06-01

### Changed
- Moved to Erlang/OTP 28 (CI containers, Dockerfile builder, and docs).

### Fixed
- Docker image now boots on OTP 28: the runtime stage uses `debian:trixie-slim` to match the `erlang:28` builder's glibc (it was left on `bookworm-slim`, so ERTS failed with `GLIBC_2.38 not found`).
- Release CI job builds in the `erlang` container instead of installing Erlang from `packages.erlang-solutions.com`, which had failed the v0.6.0 release.
- The relx release version was hardcoded `0.4.2`; it now matches the application version.

## [0.6.0] - 2026-05-26

### Added
- `GET /.well-known/barrel` node identity endpoint returning `node_id`, `version`, and (when peer auth is initialized) `public_key`, with no dependency on discovery or federation
- Public `barrel_docdb:node_id/0` seam (persistent `_node_id` system document) for an external discovery or cluster layer

### Removed
- **Virtual Database (VDB) and sharding**: removed `barrel_vdb*`, `barrel_shard_map`, and `barrel_shard_rebalance` with the `/vdb` HTTP endpoints
- **Federation and peer discovery**: removed `barrel_federation` and `barrel_discovery` with the `/_federation`, `/_peers`, and `/.well-known/barrel` endpoints
- **Replication policies**: removed `barrel_rep_policy` (chain/group/fanout/tiered patterns) and the `/_policies` endpoints; the replication engine (`barrel_rep`, `barrel_rep_tasks`, transports) is unchanged
- **Tiered storage**: removed `barrel_tier` and the `/db/:db/_tier/*` endpoints; the `created_at`/`expires_at`/`tier` entity columns are kept as reserved fields so the on-disk format is unchanged
- **Materialized views**: removed `barrel_view`, `barrel_view_index`, `barrel_view_sup`, the `register_view`/`unregister_view`/`query_view`/`list_views`/`refresh_view` API, and the `/db/:db/_views/*` endpoints

### Changed
- Reduced scope to a document-database core: CRUD with MVCC, declarative queries, changes feed, attachments, pub/sub, and the replication engine. Sharding, tiering, and clustering can be built on top via the public API (changes feed, revision primitives, HLC, system and local documents, store/index introspection, and metrics).
- `barrel_peer_auth` is retained (used by the HTTP replication transport); its node id now persists in a `_node_id` system document.
- Upgraded the instrument dependency to v1.1.2.

### Fixed
- Metrics exemplar reservoir table is no longer lost on an application stop/start. It is initialized in `barrel_metrics:setup/0`, which previously caused `barrel_rep_tasks` to crash on restart when the first histogram value was recorded.

## [0.5.0] - 2026-04-04

### Added
- **Views with Map/Reduce**: Secondary indexes with map/reduce support
  - Module-based views with `map/1` and optional `reduce/3` callbacks
  - Query-based views with declarative key/value extraction
  - Built-in reduce functions: `_count`, `_sum`, `_stats`
  - Rereduce support for merging results from sharded queries via `merge_reduced_results/2`
  - Manual and automatic refresh modes
- **OpenAPI 3.0 Specification**: Full API documentation with Swagger UI at `/api-docs`
- `barrel_docdb:fold_docs/4` with options support (limit, skip, start_key, end_key)
- `barrel_query:matches/2` for simple condition matching outside of queries

### Changed
- Migrated from legacy `{Epoch, Counter}` sequence format to HLC timestamps throughout
- Removed `barrel_sequence` module (functionality consolidated in `barrel_hlc`)
- Upgraded hlc to 3.0.3 and match_trie to 1.0.0
- Upgraded rocksdb to 2.6.2
- Removed unused bitmap dependency

### Fixed
- Multiple dialyzer warnings across modules
- Dead code removal in fold_range functions
- Unmatched return values in shard rebalancing

## [0.4.1] - 2026-03-08

### Fixed
- Snapshot handle leak in chunked exists/prefix query paths where temporary
  snapshots were never released
- Streaming attachment uploads now clean up orphaned chunks on failure via
  new `abort_stream/1` function

### Added
- `abort_attachment_writer/1` API to clean up partial attachment uploads
- Snapshot support for pure compare queries ensuring read consistency
- `fold_compare_docids_with_snapshot/8` in barrel_ars_index
- `fold_range_posting_compare_with_snapshot/6` in barrel_store_rocksdb

## [0.4.0] - 2026-03-05

### Added
- Authentication support for federation queries with `bearer_token` and `basic_auth` formats
- Federation-level auth stored with config, per-query auth override in find options
- `doc_ids` filtering for changes feed to subscribe to specific documents
- Query-based filtering for changes feed with `where` conditions
- GitHub Actions CI/CD workflows for automated testing and releases

### Fixed
- VDB replication setup by adding `sync` option to peer registration
- JSON encoding of peer public keys in HTTP API responses

### Changed
- Upgraded hackney to 3.2.1

## [0.3.2] - 2026-02-13

### Fixed
- SSE changes stream now correctly includes document bodies when `include_docs=true`
- Fixed `get_changes_full_scan` to route to filtered path when `include_docs` is requested
- Fixed `get_changes_filtered` to set `NeedsDoc` flag when `include_docs=true`

### Added
- `changes_stream_include_docs` test to verify document bodies in SSE events

## [0.3.1] - 2026-02-13

### Verified
- SSE changes stream stability confirmed with all tests passing
- `since=now` parameter handling working correctly
- Heartbeat mechanism keeping connections alive

## [0.3.0] - 2026-02-12

### Added

#### JWT Authentication
- ES256 (ECDSA P-256) JWT token validation for API authentication
- Token format: `bdb_<base64-encoded-JWT>` prefix for barrel_docdb tokens
- Required claims validation: `sub`, `typ`, `oid`, `prm`, `exp`
- Workspace isolation via optional `wid` claim
- Permission-based access control with `is_admin` flag
- File-based or inline PEM key configuration

#### Usage Reporting
- New `barrel_docdb_usage` module for database statistics
- `GET /admin/usage` - Get usage stats for all databases
- `GET /admin/databases/:db/usage` - Get stats for specific database
- Stats include: document_count, storage_bytes, memtable_size, sst_files_size

#### Ed25519 Peer Authentication for P2P Replication
- `barrel_peer_auth` gen_server for Ed25519 key management
- Automatic keypair generation on startup
- Request signing with canonical format: `timestamp|peer_id|method|path|body_hash`
- 5-minute timestamp window for replay protection
- HTTP headers: `X-Peer-Id`, `X-Peer-Timestamp`, `X-Peer-Signature`
- Public key exposed via `/.well-known/barrel` discovery endpoint
- Optional `peer_auth` option in HTTP transport (disabled by default)

### Fixed

#### SSE Changes Stream Reliability
- Reduced heartbeat interval from 60s to 30s (below Cowboy's idle_timeout)
- Added `idle_timeout => 120000` to Cowboy protocol options
- Added `request_timeout => infinity` for long-running SSE streams
- Fixed `since=now` parameter crash (was calling `barrel_hlc:encode(now)`)
- Simplified `parse_since/1` to only accept valid base64-encoded HLC binaries

#### API Compatibility
- Fixed `barrel_docdb_usage` to use `db_pid/1` + `get_store_ref/1` API
- Updated all HTTP tests for hackney 3.x API (body in 4th tuple element)

### Changed
- Upgraded hackney to 3.0.2
- Default heartbeat for SSE streams changed from 60s to 30s

### Tests Added
- `barrel_docdb_usage_SUITE` - 6 tests for usage statistics module
- `barrel_docdb_jwt_SUITE` - 10 tests for JWT authentication
- `barrel_peer_auth_tests` - 11 EUnit tests for peer authentication
- HTTP usage endpoint tests (4 tests in barrel_http_SUITE)
- SSE stream tests: `changes_stream_since_now`, `changes_stream_heartbeat`

## [0.2.0] - 2025-01-12

### Added

#### Virtual Databases (VDB) - Automatic Sharding
- New VDB layer for horizontal scalability with automatic document sharding
- Consistent hashing of document IDs for even distribution across shards
- Scatter-gather queries across all shards with merged results
- HTTP API endpoints for VDB operations (`/vdb/:vdb/*`)
- Shard split and merge operations for rebalancing
- Multi-datacenter sharding with zone-aware placement
- Cross-node VDB configuration synchronization
- VDB shard replication with automatic failover
- Import from regular database to VDB (`POST /vdb/:vdb/_import`)
- VDB benchmarks and comprehensive documentation

#### HTTP/2 Support
- HTTP/2 cleartext (h2c) via HTTP Upgrade mechanism
- HTTP/2 over TLS (h2) with ALPN negotiation
- Graceful degradation to HTTP/1.1 for legacy clients
- Environment variable configuration for TLS/HTTP2 in releases

#### Docker & CI
- Multi-architecture Docker builds (amd64 + arm64)
- GitLab CI pipeline with buildx for container builds
- Docker multi-region VDB test suite

#### Documentation
- VDB overview and sharding guide
- Multi-datacenter deployment documentation
- Advanced features guide with curl examples
- HTTP API reference for VDB endpoints

### Fixed
- HTTP test suite isolation by unlinking server process
- VDB cross-node sync authentication
- Replication policy auth and checkpoint error handling
- HTTP benchmarks and documentation links

### Changed
- Upgraded hackney to 2.0.0-beta.1
- Added LZ4 and Snappy libraries for RocksDB native build

## [0.1.0] - 2024-12-01

### Added
- Initial release
- Document CRUD with MVCC revision trees
- Declarative queries with automatic path indexing
- Real-time subscriptions via MQTT-style path patterns
- HTTP API with REST endpoints
- Peer-to-peer replication with configurable patterns (chain, group, fanout)
- Federated queries across multiple databases
- Tiered storage with automatic TTL/capacity-based migration
- Prometheus metrics for monitoring
- HLC ordering for distributed event coordination
