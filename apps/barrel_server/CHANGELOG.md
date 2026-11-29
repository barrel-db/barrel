# Changelog

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added
- Design routes under `/db/:db/_design`: install, publish, read and manage barrel_design designs and query their views, when barrel_design is in the release (a new `design_server` build profile); 501 otherwise. Installing Wasm is reserved to global principals by default, management needs `admin` and authentication, and install bodies are capped before they are read. A view read whose `wait_for` runs out, and a refresh that times out, answer 503 `timeout` with the checkpoint reached, `building`, or no `reached` when the view's worker did not answer; a worker too busy to answer no longer turns into a 400.

### Changed
- Requires barrel 1.16 and barrel_docdb 3.4.
- barrel_design's catalog can no longer be written through the replication wire by anyone, and its publication records need `admin` from a capability token, over REST, the replication wire, `_bulk_docs` and MCP alike.
- A query without `deadline_ms` no longer runs without limit when it reads a registered source such as a view: the source's own read timeout applies. A deadline reported in-band, and a stop at `max_rows`, now come with a continuation that resumes at the first row not sent.

## [1.16.1] - 2026-11-16

### Fixed
- `barrel-backup` copied only the documents of the server's databases: a database with vectors came back from a restore without them. Backups now carry the vector store, and a record-mode database rebuilds its index from its stored embeddings when restored.

### Changed
- Requires barrel 1.15 and barrel_docdb 3.3.

## [1.16.0] - 2026-11-15

### Added
- A Docker image runs the HTTP node with no Erlang install. You set the port, data directory, tokens and log level through environment variables, or mount your own configuration. It is published for amd64 and arm64 with each Barrel bundle.
- The release ships `barrel-backup` (`barrel backup` in the Docker image) to back up, list, restore and prune the databases of a running node, over TCP, TLS or QUIC distribution (barrel_docdb 3.2).

### Changed
- Moves to livery 0.14 and barrel_mcp 4.5.3, with h2 0.18, hackney 4.12.1 and quic 3.1. Over HTTP/3, a client certificate whose key usage does not allow TLS client authentication is now refused; check the certificates of HTTP/3 clients before upgrading. A graceful HTTP/2 shutdown now finishes the requests it already accepted.

## [1.15.1] - 2026-11-14

### Fixed
- Spaces, tokens and handoffs replicated between servers no longer lose writes: a revoked token stays revoked, session data and pins written on two servers are both kept, and a completed handoff stays completed. Every server of a mesh must be upgraded before any of them writes; the spaces guide gives the order.
- A document whose id extends another id with `:` no longer mixes its history with the other one (barrel_docdb 3.1).

### Changed
- A session read over REST or MCP no longer carries `_rev`, and carries `counters`.
- Requires barrel_docdb 3.1 and barrel_spaces 2.0.

## [1.15.0] - 2026-11-14

### Added
- `GET /db/:db/doc/:id/_versions/:rev` takes `include_embedding=true`, like the document route, and returns the vector supplied with that version.
- Replication between servers carries the vectors of every live version of a document, so a version that becomes current again keeps its own vector on every node.

### Fixed
- A browser request that followed a CORS preflight on the same connection could fail with an invalid response. The preflight's empty `204` was sent with a stray end-of-body marker that the browser read as the start of the next answer. barrel-lite saw it as intermittent "Failed to fetch" errors.

### Changed
- Requires barrel_docdb 3.0, barrel 1.14, livery 0.13 and barrel_mcp 4.5.1. barrel_docdb 3.0 renames the exported metrics; see its changelog.

## [1.14.2] - 2026-11-11

### Fixed
- Server to server replication carries a document's supplied vector, so the replica indexes the same vector instead of an embedding of the text.

## [1.14.1] - 2026-11-09

### Fixed
- The OpenAPI file said `GET /` is public. Like every route except `/health` and `/ready`, it needs a token when auth is configured.

## [1.14.0] - 2026-11-09

### Breaking
- `/db/:db` routes no longer create the database. A mistyped name used to leave an empty database behind while the request seemed to work. Data routes, MCP tools and resources now answer 404 `db_not_found` for a database that does not exist; create it first with `PUT /db/:db` (or the `db_create` MCP tool).

### Added
- `GET /ready`: 200 when the database and replication processes run, 503 with the failed checks otherwise, for load balancers and orchestrators. Like `/health` it needs no token.

### Fixed
- `POST /db/:db/find` accepts the continuation it returns, so you can read past the first page.
- A database name the store refuses answers 400 `invalid_name` instead of 500. Names follow the store's rule (lowercase letters, digits, `_` and `-`, 1 to 63 bytes) and may not start with `_`, which also keeps the internal `_barrel_system` database out of reach over REST.
- The OpenAPI file lists the contexts and worksets routes, `/ready`, the find continuation and the `db_not_found` answer; a test now fails when it and the server's routes differ.

## [1.13.0] - 2026-11-07

### Fixed
- Merging a document state that names a version without its body now answers 400 instead of storing an empty document.
- A changes request whose query filter does not compile now answers 400 instead of returning every document.
- Filtered replication from a server copied every attachment, including those of excluded documents. `_sync/att_changes` now applies the filter.
- Replicating an attachment the server already held with the same bytes kept its older timestamp, so an older delete could remove it later. The server now records the newer timestamp without receiving the bytes again.
- A signed request did not cover the headers that decide what a write does, such as an attachment's timestamp, digest, content type and touch marker, the replication clock or document preconditions. Someone able to alter requests in transit could change their effect, for example turn an ignored attachment delete into one that removes the attachment. The server now acts only on signed values and answers 401 when one was changed.
- Signed requests outside replication were not checked against their signed body hash, so a document, bulk, attachment or context write could have its body replaced in transit. Every signed request with a body is now checked before it is handled and answers 401 `content_hash_mismatch` when the body does not match.
- When client certificates were accepted, a request whose signature failed still got in through its certificate, and the server then acted on its unsigned headers. A request that presents a signature is now judged by that signature only.
- `POST /db/:db/find` answered 500 for every request: the JSON query was never decoded, so even a valid one failed as missing its `where` clause. The route now reads `where` (conditions in the replication-filter form), `limit`, `offset`, `include_docs` and `id_prefix`, and answers 400 `invalid_query` naming the problem when the query is invalid.

### Changed
- Breaking: requests signed with signature v1 or v2 can no longer write attachments or carry the headers above; they are refused with 401 `signature_v3_required`. They still replicate documents, but their clock header is ignored. Upgrade servers first, then clients. Bearer-token requests are unchanged; they rely on HTTPS for integrity.
- Breaking: a request with a failing signature now answers 401 even when it also carries a valid bearer token or an accepted client certificate. A signed replication request whose body does not match its hash now answers 401 instead of 400. Clients that sign correctly are not affected.
- Breaking: a request with a failing bearer or capability token, or an `Authorization` scheme the server does not understand, no longer falls back to its client certificate and answers 401. The certificate alone authenticates only requests that carry no `Authorization` header.

### Added
- `PUT /db/:db/_sync/repair/:id` restores the stored bodies of a document's live versions from a healthy copy, without changing its state (write grant). `barrel_rep:reconcile/3` uses it. `_sync/info` reports `read_only` for a read-only database.
- `GET /db/:db/_sync/att_state/:id/:name` and `POST /db/:db/_sync/att_list` report attachment states (read grant); `POST /db/:db/_sync/att_flush` answers once attachment writes are durable (write grant). `_sync/info` reports `att_flush` and `att_filter`, `_sync/att_changes` takes a `filter`, and `_sync/att_diff` compares timestamps when the client sends them.

## [1.12.0] - 2026-11-07

### Added
- `GET` and `PUT /db/:db/_sync/state/:id` send and merge a document's whole state, so replication between servers keeps every conflict and never brings a replaced version back. `_sync/info` reports `full_state`; replicators fall back to one version at a time with older servers. JSON clients get the state in base64, as version vectors. Fetching a state needs a read grant, merging one a write grant.
- `GET /db/:db/doc/:id?conflicts=true` lists a document's conflicts and the versions to send back as `_observed` to resolve them.

### Changed
- Built on barrel_docdb 2.0: replication keeps every concurrent write and never brings a replaced version back. See its changelog for the breaking changes.
- `_sync/changes` with a filter now includes deletes and documents whose conflicts match, so a filtered peer receives the delete of a document it holds.

### Fixed
- Continuous replication tasks resume after a server restart. They used to stay paused until their database was used.

## [1.11.1] - 2026-10-26

### Changed
- Built on livery 0.10.7 and barrel_mcp 4.4.1, which bring hackney 4.9.

## [1.11.0] - 2026-10-01

### Changed
- The `/db/:db/_sync/*` routes read a request body as CBOR when its content type is `application/cbor`, and answer in CBOR when the request accepts it. Replication from barrel_docdb 1.8.0 uses it for documents JSON cannot carry. In CBOR the version vector is a byte string; JSON keeps base64. A client that accepts only JSON gets a 406 for a document JSON cannot carry (it was a 500). JSON requests and answers are otherwise unchanged. Requires barrel_docdb `~> 1.8`.
- The `/db/:db/_sync/*` routes no longer create a database: one that does not exist answers 404 `not_found`, and a replication to it fails. Create the database on the server first (`PUT /db/:db`). The other `/db/:db` routes are unchanged.
- An active space reached through the server (the `/db/:db` and sync routes) opens through `barrel_spaces:open_space/2`, with its recorded mode and vector path, instead of the server's open options; whichever route opens a space first no longer decides its mode. Requires barrel_spaces `~> 1.3`.

## [1.10.1] - 2026-09-27

### Changed
- livery 0.10.3 and barrel_mcp 4.1.1, for quic 2 and hackney 4.8, where a direct connection is owned by the process that opened it.

### Fixed
- The `http3` listener reads `certfile` and `keyfile` and hands quic the DER certificate and decoded key. quic 2 checks them at start, so a path no longer boots.

## [1.10.0] - 2026-09-26

The first release since 1.7.2: versions 1.7.3 to 1.9.0 were never published and their changes are listed here.

### Added
- `POST /db/:db/query` (and `GET ?q=`) accepts `max_rows` (capped at 1000) and `deadline_ms` (capped at 300000). The stream stops at the row cap, or answers an in-band `{"error":"deadline"}` line and no meta once the deadline passed.
- The final meta line carries `bound` (`limit_reached` or `exhausted`) and the observed version (`instance_id`, `last_seq`, base64url), so a caller knows whether rows were cut and which state of the database answered.
- A `vector_top_k` answer on the query route ends with `embedding: {fingerprint, distance, dimensions}` in its meta line, so a node merging answers from several databases can check that their scores compare.
- Contexts over REST (`contexts` route group): `POST|GET /contexts` (register, list, `?q=` discover), `GET|DELETE /contexts/:id`, `POST /contexts/_query`, `GET /contexts/_capabilities`, `GET|PUT /contexts/_offline`. Names are accepted wherever ids are.
- Working sets over REST: `POST|GET /worksets`, `GET|DELETE /worksets/:ws`, `POST /worksets/:ws/members`, `DELETE /worksets/:ws/members/:ctx`, `POST /worksets/:ws/_materialize`, `POST /worksets/:ws/_import`.
- MCP tools in `barrel_server_mcp_contexts`: `context_capabilities`, `context_list`, `context_discover`, `context_inspect`, `context_query`, `context_attach`, `context_detach`, `context_materialize`, `context_import`, `context_working_sets`, `context_working_set_delete`, `context_offline`, with their own argument checks. A query no context answered is an MCP error result.
- Errors from contexts routes and tools share one shape: `error`, `message`, `hint`, `details`, with an HTTP status per code.
- `barrel_server_auth:member_authorizer/1`, `is_global/1`, `barrel_server_mcp_auth:global/1`, `barrel_server_dbs:ensure_opts/0`, `barrel_server_http:read_json/1`.

### Changed
- Capability tokens may read context cards and run context queries (each local member is checked as its own `POST /db/:db/query`); registering cards, working sets, imports and offline mode need a global principal.
- Requires `barrel ~> 1.10` (contexts) and `barrel_ngram ~> 0.11.1`. barrel_ngram 0.11 writes manifest version 3; this release rebuilds older corpora on open, 1.7.2 does not, so upgrade barrel_server and barrel_ngram together.

### Fixed
- `ngram_search` rebuilds a corpus in any older on-disk format (it opens with `on_legacy => reindex`). Before, only a corpus without `corpus.meta` was rebuilt, and the barrel_ngram 0.11.0 manifest bump would have left search answering `corpus_not_open`.
- MCP resource reads no longer depend on template registration order: a trailing `{db}` template also matched doc and live URIs and answered them as database info.

## [1.7.2] - 2026-09-14

### Changed
- Requires `barrel ~> 1.3`, `barrel_spaces ~> 1.2` and `barrel_ngram ~> 0.10`. The old `barrel ~> 1.0` floor still resolved barrel 1.0 with barrel_vectordb 2.1 and its `gen_batch_server` dependency.

## [1.7.1] - 2026-09-14

### Fixed
- An attachment write, delete, or sync push to a database using the `none` attachment backend (barrel_docdb 1.5.0 internal databases) answers `501 attachments_disabled` instead of `500`.

## [1.7.0] - 2026-08-30

### Changed
- livery 0.6.1 to 0.9.2 and barrel_mcp 2.3.0 to 3.0.1: the standalone server now serves MCP protocol 2026-07-28, and h1 0.9.1 (via livery 0.9.2) fixes chunked uploads that were answered `400 Chunk size is not valid hex` when a socket read split a chunk-size line between its CR and LF, which large attachment pushes hit under load. Nothing in the server's own API changes; consumers that embed the suites note that `livery:which_listeners/1` reports a list of ports per protocol since livery 0.8.0 (the suites go through `barrel_server_test:h1_port/1`), and that MCP 2026-07-28 removed `ping`: the 3.0 client refuses it on a modern session, so the suites probe readiness with `list_tools/1` instead.

### Added
- Live queries on a 2026-07-28 MCP connection (which carries no session) belong to the authenticated principal: `max_per_session` bounds each owner, and a principal-owned query is swept after `orphan_ttl_ms` (default 600000) without a read. Session-owned queries still go with their session.
- `{barrel_server, mcp, #{request_state_key => Key | {file, Path}}}` seeds barrel_mcp's HMAC key for multi round-trip request state at start. Every node of a fleet must carry the same key or a retry landing on another node fails; without it barrel_mcp uses an ephemeral key and warns at start.

## [1.6.0] - 2026-08-26

### Added
- Signed-request verification accepts signature v2 (per-request nonce, path plus raw query string signed) next to v1. New auth option `require_nonce => true` rejects v1 once the fleet has rolled; v1 acceptances log at debug level so you can tell when that is. Upgrade servers before clients: a v2 client against a 1.5.x server is refused.

### Changed
- mTLS is documented for what it is: a transport gate that authenticates the CA a client certificate chains to, not the peer. Identity and per-database rights come from bearer or signed auth layered on top.

## [1.5.0] - 2026-08-15

### Fixed
- `ngram_search` no longer silently stops returning results for a
  database whose corpus was indexed before `barrel_ngram` 0.9.0 (which
  now rejects a corpus with no `corpus.meta` on open). It now reindexes
  automatically on first use after the upgrade instead of leaving every
  subsequent search permanently returning nothing.

## [1.4.0] - 2026-08-09

### Added
- `PUT /db/:name` accepts an `att_opts` JSON body to select the
  attachment backend (e.g. S3) at creation time.
- The attachment `PUT` route wires `If-Match`/`If-None-Match` headers to
  `create_only`/`expected_etag` write-conflict detection.

## [1.3.0] - 2026-07-19

### Added
- `ngram_search` MCP tool: exact substring or regex (mode literal or regex)
  search over a database's documents via the barrel_ngram trigram index, each
  hit carrying the document id and match spans. Read-only; the corpus is opened
  lazily per database.

## [1.2.1] - 2026-07-18

### Fixed
- A signed attachment upload binds the body to the signed
  `x-barrel-content-sha256` header (not the unsigned `x-barrel-digest`), so an
  on-path body swap on a signed upload is rejected.
- mTLS is dropped from the accepted auth set unless the listener sets
  `verify_peer`, so a certless client is never authenticated by a config gap.
- The replication changes wire filter bounds regex work and nesting depth
  (ReDoS), and vector search `k` is clamped.
- The live-query bridge opens databases in the caller, so a cold open no longer
  blocks other subscribe/snapshot/unsubscribe calls; a snapshot reuses a cached
  id-sorted view instead of re-sorting in the loop.

## [1.2.0] - 2026-07-17

### Added
- Signed-request auth for the sync wire: Ed25519 signatures over
  `ts|keyId|method|path|sha256(body)`, with replay protection and a skew window.
  Enabled by `auth => #{accept => [..., signed], signers => #{KeyId => PubKey}}`.
- mTLS transport gate: TLS listeners with `verify => verify_peer` refuse a client
  without a CA-signed certificate (`accept => [mtls]`).
- Multi-protocol serving: `listeners => #{http, https, http3}` serves HTTP/1.1,
  HTTP/2, and HTTP/3; a shared `tls` config drives the TLS listeners. See the
  [synchronization guide](https://github.com/barrel-db/barrel/blob/main/docs/guides/synchronization.md).

### Changed
- The `auth` key is unchanged without an `accept` list (bearer-only, as before);
  the new methods are opt-in and additive. H3 is TLS-serving but not yet a
  client-cert gate; mapping a client cert to an identity needs a livery change.

## [1.1.0] - 2026-07-14

### Added
- `barrel_server_api`: exposes the REST/sync routes as a grouped livery route
  list (`routes/0,1`) and compiled router (`router/0,1`) so a host livery
  application can mount them, optionally under a sub-path, and own auth. Groups:
  `meta`, `db`, `sync`, `timeline`, `search`, `spaces`, `mcp`; the default is the
  DB surface (`db`, `sync`, `timeline`, `search`). See the
  [embedding guide](https://github.com/barrel-db/barrel/blob/main/docs/guides/embedding-barrel-server.md).

### Changed
- `barrel_server_http` assembles its route table from `barrel_server_api`
  (`groups => all`); the standalone service behaves as before.

## [1.0.1] - 2026-07-11

### Fixed
- Declare the sibling Hex dependencies (barrel, barrel_spaces). 1.0.0 omitted them (they were in a `hex` profile, which rebar3_hex drops).

## [1.0.0] - 2026-07-10

First tagged release of the network server: REST/JSON and MCP over `barrel`
and `barrel_spaces` using `livery`. The full server test suite set now runs in
CI. See the umbrella [CHANGELOG](../../CHANGELOG.md).
