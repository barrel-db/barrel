# How barrel_design works

barrel_design keeps lists and totals over a Barrel database current as documents change: open invoices by customer, sales by month, tasks by assignee. This note explains how it builds and maintains those lists, how reads stay consistent, how user code runs safely, and how a design moves between nodes. Read it to understand why the system behaves as it does, or before changing it. To use it, start with the [guide](../guides/design-views.md). barrel_design is an optional application, built with the `design` profile on Erlang/OTP 29.

## The whole picture

```mermaid
flowchart LR
  app["Your application"]
  subgraph barrelnode["One Barrel node"]
    db[("Database<br/>documents, change feed,<br/>designs as local documents")]
    workers["View workers<br/>one per view"]
    guests["Guest jobs<br/>Wasm maps and reducers<br/>under a node-wide budget"]
    store[("View store<br/>rows and checkpoints<br/>one per database")]
    api["barrel_design API<br/>query, refresh, status"]
  end
  app -->|"writes documents"| db
  db -->|"changes"| workers
  workers -->|"documents"| guests
  guests -->|"rows"| workers
  workers -->|"rows with their checkpoint"| store
  app -->|"reads from Erlang, BQL or HTTP"| api
  api -->|"saved rows"| store
```

1. You install a **design** in a database: a named, versioned package of **views**. A view says which documents it wants and how to turn each one into rows.
2. Each view has a **worker**. It builds rows for the documents already there, then follows the database's change feed, and saves rows together with a **checkpoint**: the last write it has fully applied.
3. A background worker turns each matching document into saved rows. Reading those rows does not rerun the map. If a query asks for a total, Barrel combines their values at read time. A custom WebAssembly reducer runs during that query and uses a guest slot.
4. When paths into a document are not enough, a view's rows come from a small **WebAssembly** program. It runs in a sandbox, one document at a time, within limits the node sets.
5. To use a design on other nodes, you **publish** it: a signed copy replicates with the database, and each node decides for itself whether it trusts it.

## Words used here

| Word | Meaning |
|---|---|
| Design | A named, versioned package of views, installed in one database. |
| View | One maintained list: which documents (a BQL condition), the key and value of their rows, and how to total them. |
| Map | What turns one document into zero or more rows: paths into the document, or a Wasm function. |
| Row | A key, which orders and groups rows, and a value. A key can have several parts, such as `[customer, due date]`. |
| Category | A leading part of the key that a read can group by, such as the customer. |
| Reducer | What totals the values of a group: `_sum`, `_count`, or a Wasm function. |
| Checkpoint | The last database write a view has fully applied. |
| Generation | One complete build of a view's rows. A changed definition builds the next one. |
| Guest | Wasm code that comes with a design. |
| Instance | One life of a database. Recreating, restoring or branching a database gives it a new instance id. |
| Statement | A signed publication or withdrawal of a design, stored as a document that replicates. |

## Where it sits in Barrel

```mermaid
flowchart TB
  server["barrel_server<br/>design routes, write guard"]
  facade["barrel<br/>BQL query facade"]
  design["barrel_design"]
  docdb["barrel_docdb<br/>feed reader, BQL sources,<br/>path registry, storage environment"]
  wasm["erlang_wasm<br/>Wasm interpreter"]
  server --> design
  server --> facade
  facade --> docdb
  design --> docdb
  design --> wasm
```

barrel_design depends on barrel_docdb and on erlang_wasm, and nothing in barrel_docdb depends on it. The Wasm runtime needs OTP 29, so the default build (OTP 28) leaves barrel_design out; the `design` profile adds it, and the `design_server` profile builds the server with it.

barrel_docdb provides four things for it:

- `read_feed/3` returns a page of the change feed with the document bodies stored with each change, and the database's last write, all from one snapshot. A worker therefore never pairs one version's sequence with another version's body, and can tell when it has caught up.
- `store_env/1` returns the database's storage environment, so an encrypted database gets encrypted view rows.
- A registry of BQL sources lets barrel_design serve `FROM view(...)` without docdb knowing about it.
- A path registry keeps databases out of barrel_design's directory ([Storage](#storage-and-its-protection)).

## Installing a design

A design for the receivables example, with its map written in Zig:

```erlang
#{name => <<"receivables">>, version => 2,
  views => #{<<"open_by_customer">> => #{
      select => <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>,
      map => #{module => Digest,
               fields => [{[<<"customer">>], text}, {[<<"due_on">>], text},
                          {[<<"line_cents">>], {array, i64}}]},
      key => [#{type => text, category => true}, #{type => text}],
      value => #{type => i64},
      reduce => '_sum'}}}
```

For Ada's open invoice due on 2026-12-01, with lines of 1,250 and 750 cents and a credit of 200, the map emits the row `(["Ada", "2026-12-01"], 1800)`. Ada's category total is the sum of her rows. The same view can also be written without code: the key from the paths `customer` and `due_on`, and the value as the sum of `line_cents`. [Runnable example](examples/receivables/README.md)

Installing checks everything before storing anything:

1. **Sizes**, before any text is encoded or hashed: at most 16 modules, 4 MiB each and 16 MiB in all, and a manifest of at most 256 KiB.
2. **The manifest**: names, BQL selector, key and value types, reducer, limits.
3. **Each module**, for the role it plays ([Guest code](#running-guest-code)).

The design and its module bytes are then stored as local documents of the database, under `barrel_design/`. They are part of the database's backups, they never replicate, and they are not in the change feed, so no map ever sees them.

**What makes a view rebuild.** Each view has a signature: a hash of what decides its rows. Installing a higher version keeps the rows of every view whose signature is unchanged.

| Part of a view | In the signature |
|---|---|
| Selector, key, value, reducer, map (module digest, export, fields), map limits | yes: a change builds a new generation |
| Captions (`title`), `build`, read-time limits (`read_timeout_ms`, `max_reduce_values`, `max_reduce_bytes`) | no: the rows are kept |

A design changes only through a higher version. Installing the same version with the same content answers `unchanged`.

## Keeping a view current

### The indexing loop

```mermaid
sequenceDiagram
  participant W as View worker
  participant D as Database
  participant G as Guest job
  participant S as View store
  loop every batch of up to 64 changes
    W->>D: read the feed after the checkpoint
    D-->>W: changes with their bodies, from one snapshot
    W->>S: rows these documents wrote before
    W->>G: the selected documents (Wasm maps only)
    G-->>W: rows, or an error, per document
    W->>S: one write: old rows out, new rows in, new checkpoint
  end
```

- A change whose revision the view already indexed is skipped. A deleted document, or one the selector no longer selects, loses its rows. That is how paying an invoice takes it off the open list.
- Every kind of write reaches the feed: single, bulk, replicated, deletes and conflict resolution.
- Rows and checkpoint are written together, so a crash or restart never leaves rows without their checkpoint, or the reverse. The worker continues from its checkpoint.
- A full batch is followed at once by the next one. When the feed is drained, the worker checks every 25 ms, then every 250 ms after a second with nothing new. A refresh or a waiting read wakes it.
- The first build is complete once a batch comes back short: the view has caught up with the database.

### What a view stores

| Entry | Keyed by | Holds |
|---|---|---|
| Row | view, generation, encoded key, document id, emission order | the value and the document's expiry time |
| Reverse entry | view, generation, document id | the indexed revision and the keys of its rows |
| Error | view, generation, document id | the revision and why its map failed |
| View state | view | the generations, their checkpoints, whether the view has started |

**Key order.** Keys sort null, false, true, integers (signed 64-bit), texts (by their UTF-8 bytes, not a locale) and arrays, each part self-delimiting, so `["Ada", ...]` keys sit together and a prefix selects a category. Floats are not keys. Test vectors fix the bytes. [Key encoding](../../apps/barrel_design/src/barrel_design_key.erl)

**Expiry.** Rows keep their document's expiry time, and reads skip expired rows before counting or summing, so an expired document leaves totals at once, before any TTL sweep.

**Identity.** The view store belongs to one database instance. A database that is recreated, restored or branched has a new instance and starts from an empty index, rebuilt from its documents. A worker resuming from a checkpoint older than the database's tombstone purge window rebuilds too, since deletes it never saw may be gone from the feed.

### Changing a definition

```mermaid
flowchart LR
  subgraph during["While generation 2 builds"]
    g1["Generation 1<br/>answers reads<br/>and follows the feed"]
    g2["Generation 2<br/>builds from the start of the feed"]
  end
  subgraph later["When generation 2 has caught up"]
    g2b["Generation 2<br/>answers reads"]
  end
  during -->|"one write switches them<br/>and drops generation 1"| later
```

A read already paging through generation 1 keeps it, and its modules, to its last page. A module's bytes are dropped once no installed design, no generation in use and no open read needs them. `rebuild/2` builds a view again from scratch the same way.

### When a view updates

| Mode | What happens | Use it for |
|---|---|---|
| Eager (default) | Built at install, then follows every write, read or not | Lists that people open often |
| On first read (`build => on_first_read`) | No feed reads and no guest calls until its first query, refresh or freshness wait; then eager, across restarts too | Reports that may never be opened |
| Refresh | Catches up with the database's last write as of the call; concurrent refreshes share the work | Before printing a statement |
| Wait for a write | A read waits until a given write is applied | Right after saving a payment |

Indexing inside the write itself is not offered: a slow or failing map would then slow or fail writes and replication.

### When something fails

| Event | What the view does |
|---|---|
| A map traps, runs out of fuel or exceeds a limit | The document's rows are removed and the error is recorded with its revision; `status/2` counts it until the document or the design changes. |
| A guest job dies | Retried twice, then recorded like a failed map. |
| A guest call runs past `timeout_ms` | Retried twice, then the batch is held: nothing from it is applied, it is retried after 100 ms, then 200 ms and so on up to 5 s, and `status/2` reports `stalled`. Fuel already bounds a map's work, so a timeout means the node was slow, not that the document is wrong. Only that generation waits: the stalled current generation keeps serving its last complete rows, and a corrected version builds beside it and becomes current once it has caught up. Each generation backs off on its own. |
| A worker or the node crashes | It resumes from its checkpoint. A worker restarted while a replacement already runs, after an upgrade or a reconnect, is never started a second time: a view has one writer. |
| An old generation is retired | Its rows go in the same write that stops naming it; a view that opens deletes any generation its state no longer names. A caught-up view writes nothing while idle. |
| The database gets a new instance | The old index is dropped and a new one is built for the new instance. |

## Reading a view

```mermaid
sequenceDiagram
  participant C as Caller
  participant A as barrel_design
  participant V as View worker
  participant S as View store
  C->>A: query(view, options)
  Note over A: fix one deadline for the whole call
  opt the caller waits for a write
    A->>V: wait until that write is applied
    V-->>A: checkpoint
  end
  A->>S: pin a snapshot if more pages may follow
  A->>S: scan rows in key order, total each group
  A-->>C: rows, checkpoint, continuation token
```

**What a read selects.** An exact key, a key range, or the leading parts of the key (`key_prefix`, whole parts only). With the view's reducer, rows are totalled for the whole range (`group_level => 0`), per first N parts of the key, or per exact key. A page holds 100 rows by default (at most 10,000), and one call scans at most `max_scan` rows (100,000 by default). Before the first build completes, a read answers `{error, {building, Checkpoint}}`.

**Pages see one moment.** When a page has more to come, the read pins a snapshot of the view store, held by the database's barrel_design process. Every following page reads that same snapshot, so subtotals add up even while invoices move between customers, and a read keeps its generation through a switch.

**Continuation tokens.**

- A token names a position in a pinned snapshot. It is deterministic CBOR signed with a per-node HMAC-SHA256 key, at most 8 KiB.
- It is bound to the database instance, the view, its generation and the options that choose rows (`key`, `start_key`, `end_key`, `key_prefix`, `inclusive_end`, `where`, `reduce`, `group_level`). A token changed, from another node or for other rows answers `invalid_continuation`.
- Options of one request (`deadline`, `timeout_ms`, `freshness`, `max_scan`, `limit`, `pin`) are not part of it, so a retry with the token alone works, with a new time budget.
- A snapshot unused for 30 seconds (`cursor_ttl_ms`), or past 256 per database (`max_cursors`, oldest first), is released, and its tokens answer `stale_cursor`.
- A token is returned only when it is ahead of where its request started, so following tokens never loops. `pin => true` also keeps a one-page read's snapshot and returns `page_start`, a token that replays the page; `release_cursor/2` frees a snapshot early.

**One deadline per request.** A request fixes its deadline once, at entry: `deadline`, else `timeout_ms`, else the view's `read_timeout_ms` (5 seconds). The freshness wait, slot waits, scanning, reducer calls and every page BQL reads on its behalf share it. A read cut by its deadline returns the rows it finished and, when it moved forward, a token for the rest. A freshness wait that runs out answers `{error, {timeout, #{reached => Reached}}}` with no token, since nothing was read: `Reached` is the checkpoint, or `building`, and the map is empty when the worker did not answer in time.

**Freshness.** A read returns the last saved state and the checkpoint it covers. To see a write you just made, pass `freshness => {wait_for, Target}`, where `Target` is the database instance and its last write, taken after your write. `refresh` captures the database's last write when it is called, wakes the worker and waits (1 second by default); on timeout you get the checkpoint reached, and indexing goes on.

**From BQL, HTTP and MCP.** A view is the BQL source `view('receivables', 'open_by_customer', group_level => 1) AS v`. Equalities on `v.key[0]`, `v.key[1]` and so on, and one range on the next part, narrow the scan; BQL still checks every condition. Because views are a BQL source, the HTTP and MCP query routes reach them with their usual read check. A BQL fold that stops in the middle of a page resumes at the first row it did not deliver: the callback answers `stop` when it used the row and `stop_before` when it did not, and the page replays from the same snapshot. Only queries that stream (no `ORDER BY` other than `v.key`, no `LIMIT`, `OFFSET` or `UNNEST`) return a continuation.

## Running guest code

### What a guest may do

A module is admitted only if it imports nothing but the four `barrel_v1` functions, declares one bounded 32-bit memory, and uses no start function, SIMD, atomics, exceptions or garbage-collected types. One binary may hold a map and a reducer.

| Import | Called by | What it does |
|---|---|---|
| `field(slot, dest, capacity)` | a map | copies one declared field into guest memory as CBOR; `-1` when missing or of the wrong type |
| `emit(key_ptr, key_len, value_ptr, value_len)` | a map | stages one row; Barrel adds the document id and emission order |
| `input(dest, capacity)` | a reducer | copies its batch of values, or of partial totals, as a CBOR array |
| `output(ptr, len)` | a reducer | gives its result, exactly once |

A map that calls `input` or `output`, or a reducer that calls `field` or `emit`, traps.

### One document, one fresh instance

```mermaid
flowchart TD
  slot["The worker takes a slot<br/>from the node's guest budget"]
  job["It starts a job process<br/>and binds the slot to it"]
  run["For each document: a fresh instance,<br/>one call, then the instance is destroyed"]
  check["Rows checked:<br/>types, sizes, count"]
  done["The job ends and frees its slot"]
  kill["The job is killed and its slot<br/>is freed once the job is gone"]
  slot --> job --> run --> check --> done
  run -->|"timeout, crash or cancelled caller"| kill
```

Every call starts from a fresh instance, so nothing a guest keeps in memory or globals reaches the next document. The limits, which a view's `limits` map can change:

| Limit | Default | Range |
|---|---:|---:|
| `fuel` (units of work per call) | 50,000 | 1 to 10,000,000 |
| `timeout_ms` (wall clock per call, a backstop) | 1,000 | 1 to 5,000 |
| `max_memory_pages` (64 KiB each) | 1 | 1 to 16 |
| `max_rows` per document | 16 | 1 to 1,024 |
| `max_key_bytes`, `max_value_bytes` | 512, 256 | up to 1,024, 4,096 |
| `max_field_bytes` | 4,096 | up to 65,536 |
| `max_host_calls`, `max_depth`, `max_heap_words` | 256, 64, 262,144 | |

Guests run in erlang_wasm's interpreter. The node loads each module once, by its SHA-256 digest, and shares it between every view that uses it; the bytes stored with the design reload it after a restart. A WAT module is installed as the bytes erlang_wasm's encoder writes for it, which carry no names, so editing comments, layout or `$identifiers` keeps its digest and the view's rows. A compiler's binary keeps its own bytes and digest. Zig, Rust (the `barrel-v1` crate) and handwritten WAT all target the same four imports. [Rust guests](../../apps/barrel_design/guests/rust/README.md)

### The node's guest budget

Every guest job runs under a slot. An indexing batch takes one for the batch, and a preview one per batch. A read with a Wasm reducer takes one slot, in the reading process, before its first reducer call, holds it across every reducer call of its page (each call a job bound to that slot) and releases it when the page ends. `node_jobs` caps the slots held at once on the node (half the schedulers by default, at least one) and `db_jobs` caps them per database (2). A per-database cap limits how much one database runs; it does not reserve capacity for another, so with `node_jobs` equal to `db_jobs` one busy database can hold every slot. When a caller goes away, its job is killed, and the slot is free only once the job is gone, so a cancelled request never leaves code running beyond the budget. A read waiting for a slot spends its own deadline; an indexer that finds no slot tries again 10 ms later.

**Stopping a design's code.** Each running life of a design name in a database is an activation, and every slot of the design's jobs carries it. The slot manager admits a slot, when it is taken and when a job is bound to it, only while that activation is current. What a caller can rely on:

- When an uninstall, a withdrawal or a narrowed trust policy (after `reconcile/1`) returns, no guest job of that activation is running and none starts afterwards: jobs bound at that moment are killed and waited for, and reads waiting for a slot or between two reducer calls are refused. A read cut this way answers what a new call would, `unknown_view`, or `stale_cursor` when it was resuming.
- When a database closes, before its view store closes, every bound guest job of its activations has exited, and those activations admit nothing new. The worker learns of the close from the database process going away, so an application cannot assume this is done when `close_db/1` returns.
- After the database's process crashes, its replacement waits for the old guest jobs to exit before it reports recovery complete.
- After a slot manager restart, admission resumes only once every job bound before the restart is gone: jobs are linked to the manager and listed in a table its supervisor owns.
- A read that started before a withdrawal and pins its snapshot after it is refused, even when the same name was installed again in the same database.

### Totals with a Wasm reducer

A Wasm reducer runs when a view is read, on the rows of each group, never on writes. It gets bounded batches: leaf calls combine values, and rereduce calls combine the partial totals of earlier calls.

```mermaid
flowchart BT
  b1["values 1 to 64"] --> p1["partial total"]
  b2["values 65 to 128"] --> p2["partial total"]
  b3["values 129 to 150"] --> p3["partial total"]
  p1 --> rr["rereduce"]
  p2 --> rr
  p3 --> rr
  rr --> total["the group's total"]
```

| Bound | Value |
|---|---|
| A leaf call | 1 to `max_reduce_values` values (64) within `max_reduce_bytes` (16 KiB) |
| A rereduce call | 2 to `max_reduce_values` partials within `max_reduce_bytes` |
| Values and partials | at most `max_value_bytes`, values from a native map included |
| Rule checked at install | `max_reduce_bytes >= 2 * max_value_bytes + 16`, so two partials always fit |
| Memory of one read | one open group (its pending batch and partials, twice `max_reduce_bytes`), one carried partial, the page's finished groups |
| A token | the position and at most one partial |
| Guest calls per request | at most twice `max_scan` |
| Empty input | never: a group exists only when it has a live row |

Values reach a reducer in index order: key, then document id, then emission order. When a read stops at its scan budget inside a group, it combines what it has into one partial and carries it in the token. When it stops at its deadline, it makes no further guest call: it carries the last partial and the key it covers, and the rows after that key are scanned again. A reducer that fails, or answers something outside the key and value types, fails the read for that group with `{error, {reduce_failed, Group, Why}}`.

### Trying a view first

`preview` runs a view over sample documents without installing anything: a native or Wasm map, with any reducer, through the same checks as install, at most 1,000 documents, in batches, under slots and a deadline. With a Wasm reducer it computes each group several ways (batches of 1, 7 and `max_reduce_values` values, combined two at a time and `max_reduce_values` at a time) and answers `{error, {inconsistent_reduce, Group, Results}}` when they differ, which catches an average of averages or a count of partial results. It does not test whether a result depends on the order of values; it does not need to, since values always arrive in index order.

## Storage and its protection

```text
<barrel_design data_dir>               reserved in barrel_docdb's path registry
└── <database name>/
    └── <instance id>/                 one RocksDB store: rows, reverse entries,
        │                              errors and view states of every view
        └── BARREL_DESIGN_INSTANCE     marker: database name and instance id
```

**Nothing else can land in this directory.** barrel_docdb decides every database path and every reserved path in one registry process:

- barrel_design reserves its directory when it starts, before touching a file. A reservation overlapping a database's directory (open, closed with a remembered location, or mid-operation) or barrel_docdb's own data directory is refused, and barrel_design then refuses to start and deletes nothing.
- A database created, opened, restored or branched into the reserved directory is refused. One process answers both questions, so the outcome is the same whichever starts first.
- Deleting a database keeps its claim on the path until its files are gone.
- If the registry restarts, running databases claim their paths again before any reservation is answered, and barrel_design reserves again. A release can also reserve the directory from startup (`reserved_paths`).

**Cleanup removes only what barrel_design made.** Each store directory carries a marker naming its database and instance. When a database's instance changes, barrel_design removes only directories whose marker names that database and another instance; anything unmarked is left in place and logged.

**Encryption.** The store uses the database's storage environment, so the rows of an encrypted database are encrypted with its key.

**Finding databases.** barrel_design checks the open databases every second (`discover_ms`) and attaches those with designs, so a database that receives its first design by a restore or a publication is followed without a call.

## Sharing designs between nodes

```mermaid
flowchart LR
  subgraph publisher["Publishing node"]
    install["install with publish => true"] --> statement["Signed statement:<br/>a document, modules attached"]
  end
  statement -->|"replicates with the database"| trust
  subgraph receiver["Each receiving node"]
    trust{"Key trusted for this name<br/>and this source database?"}
    trust -->|"yes, and the newest"| active["Design installed,<br/>its views build"]
    trust -->|"no"| refused["Reported,<br/>no code runs"]
  end
```

Without publication, a design stays on the node where it was installed. Publishing writes a statement that replicates like any document, and nothing is installed on a receiver by hand. Each node decides from its own trust list.

### The statement

A publication or a withdrawal is written once, as its own document.

- **Payload:** a CBOR map in deterministic encoding (RFC 8949 section 4.2.1) with text keys `ctx` (`barrel_design/statement/v1`), `action` (`publish` or `withdraw`), `name`, `version` (1 to 2^63 - 1), `db` (the publishing database), `manifest` (32-byte SHA-256 of the manifest's canonical form, null for a withdrawal), `modules` (sorted 32-byte digests, empty for a withdrawal) and `key_id`.
- **Signature:** Ed25519 (RFC 8032, pure) over the payload. Signing the same payload twice gives the same bytes, so a retried publish writes the same document.
- **Document:** id `barrel_design:<name>:<version>:<action>:<hex SHA-256 of the payload>`. The body holds the payload fields as JSON values (digests in lowercase hex), the manifest's JSON form for a publication and the signature in hex. Module bytes are attachments named `sha256-<hex>`.
- **Test vector:** RFC 8032 test key 1 with one publication and one withdrawal, their payloads, digests, signatures and ids. [statement_v1.json](../../apps/barrel_design/test/vectors/statement_v1.json)

A receiver accepts a statement only if the rebuilt payload hashes to the id, the signature verifies under a trusted `key_id`, the manifest normalizes to the statement's name and version, hashes to its digest and runs exactly its modules, and every attachment is present and matches its name. Until the attachments arrive, the statement waits.

### Trust

- A publishing node has a key and a list of the names it may sign for each database (`publisher`, with `may_sign`). Signing outside it is refused.
- A receiving node lists the keys it trusts, each for some names and some source databases, and which of its own databases accept publications (`published`). A node trusts its own key for statements of the same database.
- Trust is checked again, from the accepted record alone, at every start and reconcile. Narrowing the trust and calling `reconcile/1` stops a published design: its views stop, its reads' snapshots close, and its guest jobs are stopped as [described above](#the-nodes-guest-budget), so none of its code runs once the call returns.
- A name installed locally and a published one never mix: a statement for a locally installed name is reported `local_install`, and a local install or uninstall of a published name is refused.

### Versions, conflicts and recovery

```mermaid
stateDiagram-v2
  [*] --> active: trusted publication
  active --> active: higher version
  active --> withdrawn: withdrawal of the running version
  active --> conflict: two different publications of one version
  withdrawn --> active: higher version
  conflict --> active: higher version
  conflict --> withdrawn: withdrawal of that version
```

- Statements rank by version, and within one version a publication ranks below a conflict, which ranks below a withdrawal.
- Each node keeps, per name, the highest rank it has accepted (its mark), and follows the highest of its mark and every trusted, valid statement it has received. It never goes back: an older publication arriving after a withdrawal is ignored, also after a restart.
- Two trusted publications of one version with different contents put the name in conflict at that version, with the design stopped. Every node that sees both reaches the same state, whatever the order of arrival. Only a statement ranked higher recovers it: a higher version, or a withdrawal of that version. Deleting one of the two does not.
- A node that has not yet received a withdrawal keeps running the older publication until it does.
- Editing or deleting a statement document removes it for nodes that join later; nodes that accepted it keep their state. Both are admin acts.

**Crash safety.** Each decision is one record per name, written durably: the design or none, its origin (local or published), the mark and where it came from (statement, key, source database). That write is the commit point. Starting or stopping views, dropping rows and releasing modules follow it, and a start finishes any of them left undone, from the index state on disk. A receiver looks again when a statement or attachment arrives, at start, and every 5 seconds while something waits.

## Over HTTP

With barrel_design in the server (`design_server` profile), these routes manage designs and read views; without it they answer 501.

| Route | Right | Use |
|---|---|---|
| `GET /db/:db/_design` | read | installed designs |
| `GET /db/:db/_design/_published` | read | publication states |
| `GET /db/:db/_design/:name` | read | a manifest as JSON |
| `PUT /db/:db/_design/:name` | admin; Wasm needs a global principal | install, optionally publish |
| `DELETE /db/:db/_design/:name` | admin | uninstall; `?withdraw=true` signs a withdrawal |
| `GET .../_view/:view` | read | query |
| `POST .../_view/:view/_refresh` | read | refresh |
| `GET .../_view/:view/_status` | read | status |
| `POST .../_view/:view/_rebuild` | admin | rebuild |

**Who may run code in the node.** Installing a design that runs Wasm needs a global principal (global bearer, signed request or mTLS), unless the server lets database admins do it (`designs => #{wasm_installers => db_admins}`). A capability token with `admin` installs native designs, uninstalls and rebuilds. Without authentication, management answers 403 unless explicitly allowed. An install body is capped (24 MiB by default) before it is read, also when the request is signed.

**One guard on every write path.** The same check runs on the document routes, `_bulk_docs`, the replication wire and MCP: barrel_design's own records (local documents under `barrel_design/`) can never be written from outside, by any principal in any mode, and statement documents (ids starting with `barrel_design:`) need `admin` from a capability token.

## Compatibility with the first version

Data written by the branch's first version opens unchanged. Stored designs are normalized again when read, and normalizing twice gives the same result. Signatures keep their original form for the fields that existed then, so reinstalling the same manifest answers `unchanged`. A view state saved before first-read builds existed counts as started, and the current store directory gets its marker while older unmarked ones are left alone. A fixture made by that version checks all of it. [Upgrade suite](../../apps/barrel_design/test/barrel_design_upgrade_SUITE.erl)

## Measured performance

**What the numbers support.** On the test machine, one view keeps up with 500 mixed writes per second with room to spare. The Zig view indexes about 7,000 documents per second and the native one about 12,000 to 13,000, so at that rate a single Zig view has about 14 times headroom and a native one 24 to 27 times, and that budget divides between the views of one database. The cost to writers is small at p95 (tens of µs per write) but shows at p99 under sustained load, and a second database backfilling a Wasm view raised its neighbour's write p99 2.5 to 13 times in one run. A view's rows took under 6% of the source database's bytes. Deployment objectives (peak write rate per database, views per database, latency targets, memory per node) are not set. Until they are, this is the measured envelope, and the open question is how many views per database, and what backfill share, a node should accept before guest jobs need their own OS process with CPU and memory limits.

### The indexing and read paths, 28 November

On 28 November 2026, the public paths backfilled **11,873–13,404 invoices/s with the native projection and 6,771–7,358/s with the Zig guest**, against 5,550–7,016 and 3,642–4,135 for the [prototype](examples/receivables/README.md#the-prototype) rerun on the same machine. At a sustained 500 mixed writes/s with four concurrent readers, the Zig view covered a fixed write within **13–17 ms at p95** (native 5 ms). Reads and already-current refreshes made **zero** guest calls, every Wasm run made **one** module load, and no run entered generated code. This run used the branch's first version, before snapshots across pages, the guest budget and reducers were added. [Per-trial views CSV](examples/receivables/design-benchmark-2026-11-28-views.csv) · [Harness](../../apps/barrel_design/bench/barrel_design_bench.erl) · [Prototype rerun CSV](examples/receivables/benchmark-2026-11-27-rerun.csv)

| Measurement | Views disabled | Native projection | Zig/Wasm | WAT fan-out |
|---|---:|---:|---:|---:|
| Install call, ms | n/a | 57.5–58.9 | 63.4–67.0 | 57.3–62.3 |
| Install to first queryable generation, 1,000 invoices, ms | n/a | 74.6–84.2 | 135.9–147.7 | 111.8–122.4 |
| Backfill, source documents/s | n/a | 11,873–13,404 | 6,771–7,358 | 8,170–8,942 |
| Backfill, emitted rows/s | n/a | 9,498–10,723 | 5,417–5,886 | 19,608–21,462 |
| Foreground write p95 / p99, µs | 161–213 / 217–430 | 203–240 / 293–468 | 212–259 / 287–441 | 194–231 / 238–307 |
| Catch-up after 1,000 writes, ms | n/a | 7.4–10.0 | 4.3–23.9 | 6.8–24.7 |
| Category rows p50 / p95 / p99, µs | n/a | 59–216 / 145–379 / 184–463 | 60–199 / 141–363 / 182–398 | 48–228 / 125–276 / 145–300 |
| Category subtotal p95, µs | n/a | 132–369 | 316–378 | 50,138–55,269 (every group) |
| Already-current refresh p95, µs | n/a | 5–13 | 11–31 | 18–25 |
| Refresh after a 1,000-invoice burst, ms | n/a | 3.5–5.2 | 15.0–18.3 | 42.3–48.2 |
| Sustained writes p95 / p99, µs | 432–523 / 897–1,230 | 566–629 / 721–1,142 | 611–625 / 896–2,816 | 586–658 / 1,118–1,130 |
| Lag to a fixed write p50 / p95 / max, ms | n/a | 3 / 5 / 5–7 | 11 / 13–17 / 15–31 | 8–9 / 11–12 / 11–28 |
| Concurrent reader p50 / p95 / p99, µs | n/a | 615–667 / 850–965 / 992–1,235 | 611–644 / 853–1,039 / 1,087–1,369 | 491–564 / 698–930 / 867–1,246 |
| Module loads, guest calls, calls during reads, compiled entries | 0, 0, n/a, 0 | 0, 0, 0, 0 | 1, 3,734, 0, 0 | 1, 3,734, 0, 0 |
| Peak VM resident memory, MiB | 114–116 | 145–154 | 147–152 | 116–117 |
| Peak guest pages | 0 | 0 | 1 | 1 |
| Index bytes, share of the source database's bytes | n/a | 1.06 MB, 3.6% | 1.07 MB, 3.7% | 1.66 MB, 5.7% |

**Cold start and warm calls.** Zig 0.17.1 built the guest from a cold cache in 0.93–1.27 s, always to SHA-256 `e0eed529…dbda`. erlang_wasm encoded the WAT example to its 152 canonical bytes in 7.0–8.7 ms on first use (mostly loading the encoder's code) and in 27–40 µs afterwards. In a fresh VM the first load of the 1,382-byte guest took 6.8–7.1 ms. After 500 warm-up documents, a map in a fresh instance cost 46.1–48.3 µs per document at p50 and 50.3–56.1 µs at p95, in batches of 64, including field encoding, instantiation, the call, row checks and the job round trip. [Cold CSV](examples/receivables/design-benchmark-2026-11-28-cold.csv)

**Two databases.** A light database with a native view ran 300 interleaved writes and category reads alone, then again while a second database backfilled 5,000 invoices through the Zig view (done in 423–456 ms). Its write p95 went from 217–273 µs to 291–400 µs and p99 from 316–699 µs to 1,439–4,241 µs; its read p95 from 85–375 µs to 227–310 µs and p99 from 131–473 µs to 304–1,078 µs. Guest jobs were capped at two per database and one per scheduler on the node. [Tenants CSV](examples/receivables/design-benchmark-2026-11-28-tenants.csv)

**Limits and recovery.** A guest looping with 10,000,000 fuel against a 20 ms deadline returned `timeout` after 21.15–21.31 ms, its job process killed and its guest pages back to zero. 50,000 fuel ran out in 530–587 µs. With barrel_design's top supervisor killed after 763–822 of 3,000 backfill maps, the restarted app caught up with the database in 162–174 ms from its checkpoint, and the rows equalled a clean computation in every trial. [Limits CSV](examples/receivables/design-benchmark-2026-11-28-limits.csv)

**Method.** Apple M4 Pro, 14 cores, 48 GB RAM, macOS 27.2 arm64, Erlang/OTP 29.1.2 (ERTS 17.1.1), two online schedulers (`+S 2:2`), erlang_wasm 0.13.0, Zig 0.17.1. Guests: Zig `open_by_customer.wasm` (SHA-256 `e0eed529a02f81ffb18e4f7c7f3c60a3459ca18eb1fb858167ad7f69ee23dbda`) and WAT `fanout.wasm` (`732e9414be1951085d60761a064e3cf698a4bfae68f01ef0a43f931c1574349a`), with the default limits. Indexers read 64 changes per batch, polled every 25 ms and backed off to 250 ms after a second idle. Each trial seeded 1,000 invoices (64 customers, every fifth paid), timed install and the first build, then 1,000 individual writes, a catch-up, 200 warm category reads and totals, 100 already-current refreshes, a 1,000-invoice burst written with `put_docs` and caught up with `refresh`, and 4 s of writes at 500/s (70% updates that move invoices between statuses and customers, 20% inserts, 10% deletes) with four readers and a lag sample every 100 ms. Before timings were kept, every row and per-customer total was compared with a computation over the live documents, after the first build and again after the sustained phase. Writes used Barrel's default `sync => false`. Each trial and mode ran in a fresh VM with a fresh data directory, the mode order rotated across the three trials, each trial followed by its two-database, limits and cold runs. The OS file cache was shared. Ranges are the minimum and maximum of the three trials; percentiles use nearest rank. Two earlier runs on erlang_wasm 0.11.2 (27 November) overlap these ranges; in the first trial of one, write p95 rose to 3.3–4.9 ms in the three modes run during one stretch, views disabled included, so the host was slow there. [0.11.2 runs](examples/receivables/design-benchmark-2026-11-27-views.csv) · [Command](examples/receivables/README.md#measure-the-public-paths)

### The final code, 29 November

The same harness on the final code, Erlang/OTP 29.1.3 (ERTS 17.1.2), same machine and `+S 2:2`, with two modes added. Other Erlang nodes ran on the host during the run, and trial 2 was slow throughout: with views disabled its sustained-write p95 was 5.6 ms, against 0.44 and 0.55 ms in trials 1 and 3. Every row and total still matched a clean computation. [Views](examples/receivables/design-benchmark-2026-11-29-views.csv) · [Tenants](examples/receivables/design-benchmark-2026-11-29-tenants.csv) · [Limits](examples/receivables/design-benchmark-2026-11-29-limits.csv) · [Cold](examples/receivables/design-benchmark-2026-11-29-cold.csv)

- **Backfill:** native 9,677–11,717 invoices/s, Zig 4,365–6,421/s, WAT fan-out 4,106–7,880/s, below the 28 November ranges; one view runs one batch at a time, so the guest budget does not limit it.
- **Lag to a fixed write at 500 writes/s, p95:** native 11–20 ms, Zig 25–65 ms.
- **Reads:** zero guest calls for `_sum` reads; one module load per Wasm run; no generated code.
- **Limits:** a 20 ms deadline stopped a looping guest in 20.9–21.2 ms; recovery after a crash took 170–192 ms and was valid in every trial.

**Guest budget.** Two databases backfilled 3,000 invoices each through the Zig view while a third took a write every 5 ms. The most jobs running at once equalled `node_jobs` in every trial, so the `node_jobs=2` runs did run two guest jobs together. With two schedulers, a second slot raised throughput a little in two trials and the foreground p95 in two. Half the schedulers, the default, keeps the foreground quieter on a small node. [Slots CSV](examples/receivables/design-benchmark-2026-11-29-slots.csv)

| Trial | `node_jobs` | Peak running jobs | Backfill a / b, docs/s | Foreground write p50 / p95 / p99, µs |
|---|---:|---:|---|---|
| 1 | 1 | 1 | 5,094 / 4,926 | 278 / 2,875 / 12,893 |
| 1 | 2 | 2 | 5,230 / 4,346 | 538 / 3,602 / 21,099 |
| 2 | 2 | 2 | 8,463 / 7,445 | 284 / 673 / 710 |
| 2 | 1 | 1 | 8,602 / 5,856 | 255 / 398 / 694 |
| 3 | 1 | 1 | 6,911 / 6,333 | 229 / 325 / 761 |
| 3 | 2 | 2 | 7,995 / 7,507 | 314 / 3,887 / 5,719 |

**Wasm reducer.** 5,000 invoices (4,000 open, 64 customers) totalled per customer by `_sum` and by the WAT sum reducer of `reducers.wat`, over the same native rows, gave equal totals. A grouped read made 64 guest calls, one per group, since each group fits one batch. [Reduce CSV](examples/receivables/design-benchmark-2026-11-29-reduce.csv)

| Read | `_sum` p50 / p95, ms | Wasm reducer p50 / p95, ms |
|---|---|---|
| 64 groups | 9.8–34.4 / 39.5–48.0 | 24.2–31.2 / 45.5–71.1 |
| One total | n/a / 43.2–96.6 | n/a / 50.5–194.3 |

## Tests

barrel_design runs 191 common test cases and 75 unit tests, and its test directory passed three times with all 14 cores saturated. They cover the receivables sequence with the Zig guest, the native projection and BQL; indexing with no readers; repeated keys and moves between categories; TTL before and after a sweep; bulk, replicated and winner changes; writes during a backfill; failed maps and held batches; definition changes with readers paging through them; crashes around a write, application restarts, recreations, restores and branches; the reserved directory in both start orders and after a registry restart; snapshots across pages and generation switches; slots released on cancellation; first-read views; reducers and their bounds; deadlines and resuming through BQL; previews; data from the first version; Rust guests matching the Zig one; and publication between nodes over TCP and QUIC distribution, including conflicts in opposite arrival orders, withdrawals, interrupted decisions and revocation during a read. The lifecycle cases drive each race at its boundary: a delayed indexer restart against an upgrade or a rebind, an indexer that dies or stalls during an upgrade, a stalled generation replaced by a corrected one, an interrupted generation switch, withdrawals while a read waits for a slot, sits between reducer calls or has a job bound, a database process or the slot manager dying with jobs running, a database close during a drain or a reconcile, a late cursor pin after a same-name reinstall, and the path registry replaced right after it granted a claim. Every recovered index is compared with a clean computation. barrel_docdb adds suites for the path registry and BQL source deadlines; barrel_server for the design routes and the write guard. [Tests](../../apps/barrel_design/test)

## Not included, and why

| Not included | Why | What would change it |
|---|---|---|
| Guests in separate OS processes | Guest work is bounded inside the node by fuel, limits and the guest budget, and only operators install Wasm by default. | Letting other principals install Wasm, or needing a hard memory ceiling per tenant |
| Read rules per document | Barrel has no document-level access control; a view is readable by whoever can read the whole database. | Document-level access in Barrel; categories, counts and sums would then have to leave out what a reader cannot see |
| Compiled Wasm | erlang_wasm compiles only calls with unlimited fuel, and views need fuel: it bounds a map's work the same way on every node. The native projection, which runs no guest, backfills about 1.6 to 2 times faster than the Zig map, which is roughly the most compiling could gain. | Fuel metering in compiled code, or maps doing heavy work per document |
| Indexing inside the write | A slow or failing map would slow or fail writes and replication. | Nothing planned: wait for a write or refresh instead |
| Managing designs over MCP | MCP reads views through the BQL source; management goes through HTTP. | Agents that need to install designs |

## Possible extensions

- **BQL functions**: a named, pure Wasm function applied to rows an index has already narrowed, reusing the guest runner, admission and limits.
- **Text extraction for record mode**: turning declared fields into text or metadata before embedding, with the module's digest in the indexing policy so an upgrade schedules a backfill.
- **Folders**: membership rows that a person adds or removes, independent of a document's fields.
- **Agents**: guest code reacting to changes, with each proposed write authorized by the host and keyed so a replay is harmless.
- **Export transforms and replication filters**: a projection of outgoing records, with a checkpoint per transform version.
- **Write validation and conflict resolution**: these touch write availability and stored state, so they need their own policy for local, bulk and replicated writes.

## Where the ideas come from

The view model follows CouchDB: a map sees one document and emits rows, a reduce combines values and a rereduce combines partial results, and each replica builds its own index from a portable definition. Design templates and categorized views come from Lotus Notes, as does offering a first-use indexing policy next to always-on indexing. Databases that run user Wasm, such as ScyllaDB and SingleStore, share the pattern this design keeps: a registered artifact, a narrow contract for inputs and outputs, and the host in control of every effect. [CouchDB views](https://docs.couchdb.org/en/stable/ddocs/views/intro.html) · [Notes views](https://help.hcl-software.com/dom_designer/14.5.1/basic/H_ABOUT_DESIGNING_VIEWS.html)
