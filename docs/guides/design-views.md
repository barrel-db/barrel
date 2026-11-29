# Maintained views with barrel_design

`barrel_design` keeps views of a database current as documents change. You install a named, versioned design; each of its views selects documents with a BQL predicate and builds ordered key/value rows, either from document paths or with a Wasm map you supply, and can total them per category with `_sum` or `_count`. Use it when an application lists and totals the same documents over and over: open invoices by customer with a balance per customer, sales by month, tasks by assignee. Reads come from the saved rows and never run your map.

## How it works

**The pieces.** A design is a named, versioned package you install in a database, and it holds views. A view says which documents it wants (a BQL condition) and how to turn each one into rows: a key that orders and groups them, and a value. The rule that makes rows is the map: either document paths, with no code, or a small WebAssembly program for logic paths cannot express. A reducer totals the values of a group: `_sum`, `_count`, or one you write in Wasm.

**Keeping a view current.** Each view has a worker. It first builds rows for the documents already there, then follows the database's change feed: every write, delete, bulk load and replicated change, whether or not anyone reads the view. It saves a batch of rows and its checkpoint in one write, in a store beside the database (encrypted with the database key when the database is encrypted), so after a crash or a restart it continues where it stopped. When a new version changes how a view computes its rows, the new rows are built beside the old ones, which keep answering until the new ones have caught up. A view with `build => on_first_read` does nothing until its first read.

**Reading.** You choose rows by key, by key range or by the first parts of the key, and total them per category. Reads use the saved rows and never run your map. All pages of one read see the same moment, so subtotals add up while documents change. A read gives the last saved state; to see a write you just made, ask it to wait for that write, or refresh the view. Each request has one time limit for everything it does, and when it runs out you get what was finished and a token to continue. The same views are a BQL source, so the HTTP and MCP query routes reach them too. [Read](#read-a-category-and-its-total) · [Freshness](#wait-for-a-write-or-refresh) · [BQL](#query-a-view-from-bql)

**Running your code safely.** A Wasm map runs once per changed document, in a fresh instance, with a fuel budget that caps its work, a time limit, a small fixed memory and two Barrel functions: read a field and emit a row. The node caps how many guest jobs run at once across all its databases. When a map fails on a document (a trap, its fuel, a limit), that document's rows go away and the error is counted until the document or the design changes. When a call only runs out of time, the node was slow rather than the document wrong: the view keeps that batch, retries it and reports itself `stalled` meanwhile. `preview` shows the rows and totals a view would give on sample documents before you install it. [Wasm maps](#map-documents-with-wasm) · [Reducers](#total-with-a-wasm-reducer) · [Rust](#write-guests-in-rust)

**Sharing a design.** A design you install stays on that node. To offer it to other nodes, publish it: your node signs it and stores the signed copy as a document that replicates with the database. A receiving node installs it only when its own trust list accepts that key for that name and source database. A node never goes back to an older version, a withdrawal stays withdrawn, and two different publications of one version stop the design on every node until a higher version is published. [Publish](#publish-a-design-to-other-nodes)

**Guard rails.** barrel_design's directory is reserved in barrel_docdb, so no database, restore or branch can be placed on it. Its records cannot be written through the document API, replication or MCP. Over HTTP, installing a design that runs Wasm needs a global principal. [Over HTTP](#over-http)

**Not in this release.** Guests run inside the node, not in separate OS processes. Reads have no per-document permissions: a view is readable by whoever can read the database. MCP reads views through BQL but does not manage designs. Wasm runs in erlang_wasm's interpreter, not as compiled BEAM code: the runtime runs a call with a finite fuel budget only in its interpreter, and views need that budget, since it bounds a map's work the same way on every node.

## Build it

The app is optional and needs Erlang/OTP 29 (its Wasm runtime, `erlang_wasm` 0.13.0, requires it).

```sh
rebar3 as design compile
```

```erlang
{ok, _} = application:ensure_all_started(barrel_design).
```

Its `data_dir` must not be inside barrel_docdb's: barrel_design reserves it with docdb at start, so no database, restore or branch can use it, and it does not start when a database already does. To serve views over HTTP, build the server with it: `rebar3 as design_server release -n barrel_server` (see [Over HTTP](#over-http)).

## Install a design

A view takes its key and value from document paths. Leading key components marked `category` are the groups a reader expands.

```erlang
Db = <<"invoices">>,
Design = #{name => <<"receivables">>, version => 1,
           views => #{<<"open_by_customer">> => #{
               select => <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>,
               key => [#{path => [<<"customer">>], type => text, category => true},
                       #{path => [<<"due_on">>], type => text}],
               value => #{sum => [<<"line_cents">>]},
               reduce => '_sum'}}},
{ok, #{outcome := installed}} = barrel_design:install(Db, Design, #{}).
```

The view builds over the documents already there, then follows every write: single, bulk and replicated writes, conflict resolutions and deletes. It keeps following with nobody reading it, and resumes from its checkpoint after a restart. Key types are `text`, `i64`, `bool` and `any`; a value is a `path` with a type, the `sum` of an integer array, or nothing.

## Read a category and its total

```erlang
View = {<<"receivables">>, <<"open_by_customer">>},
{ok, Rows, _} = barrel_design:query(Db, View,
    #{key_prefix => [<<"Ada">>], reduce => false, limit => 20}),
%% [#{id := <<"inv-102">>, key := [<<"Ada">>, <<"2026-12-01">>], value := 1800}, ...]
{ok, [#{key := [<<"Ada">>], value := 2550}], _} =
    barrel_design:query(Db, View, #{key_prefix => [<<"Ada">>], group_level => 1}).
```

- `key`, `key_prefix` (whole leading components), and `start_key`/`end_key` with `inclusive_end` select rows; `limit` and the returned `continuation` page through them.
- `reduce` totals the selected rows, per group of the first `group_level` components (`0` for one total, `exact` for whole keys). It is on by default when the view has a reducer.
- Every answer names the generation and the database checkpoint it covers.

Pages of one read come from the same moment. The first page that has more to come pins a snapshot, and every `continuation` reads it, so subtotals add up even while documents move between categories or the view switches generation. A continuation works only for the read it came from, on the node that issued it; after 30 seconds unused (`cursor_ttl_ms`) or when a database holds more than 256 cursors (`max_cursors`) it answers `{error, stale_cursor}`. `pin => true` keeps the cursor for a single page too and returns `page_start`, a token that replays the page; `release_cursor/2` frees one early.

Each call has one deadline for everything it does, freshness wait included: `timeout_ms`, or the view's `read_timeout_ms` (5 seconds). A read cut by it returns what it finished:

```erlang
case barrel_design:query(Db, View, #{group_level => 1, timeout_ms => 50}) of
    {ok, Groups, _} -> Groups;
    {error, {timeout, #{rows := Done, continuation := Next}}} ->
        %% a new call with the token has a budget of its own
        {ok, More, _} = barrel_design:query(Db, View, #{group_level => 1, continuation => Next}),
        Done ++ More
end.
```

A continuation is returned only when the call moved forward, so following them never loops on one position.

## Wait for a write, or refresh

A read answers at once from the saved rows. To read your own write, wait for it:

```erlang
{ok, _} = barrel_docdb:put_doc(Db, Invoice#{<<"status">> => <<"paid">>}),
{ok, Paid} = barrel_docdb:db_observed_version(Db),
{ok, [#{value := 750}], _} = barrel_design:query(Db, View,
    #{key_prefix => [<<"Ada">>], group_level => 1,
      freshness => {wait_for, Paid}, timeout_ms => 1000}).
```

Before exporting a statement, catch the view up with everything written so far:

```erlang
{ok, #{instance_id := _, last_seq := _}} = barrel_design:refresh(Db, View),
{ok, #{last_seq := _}} = barrel_design:refresh(Db, View, #{timeout_ms => 5000}).
```

A refresh targets the last write at the time of the call and wakes the indexer; concurrent refreshes share its work. A view already current answers at once. On timeout you get `{error, {timeout, Reached}}` and indexing goes on. A query whose freshness wait runs out answers `{error, {timeout, #{reached => Reached}}}`, with no continuation since nothing was read yet.

## Build a view on its first read

A view with `build => on_first_read` is not built at install. It costs nothing until its first query, refresh or freshness wait; the first query answers `{error, {building, Checkpoint}}` and starts it, a refresh or wait starts it and waits. Once started it follows its database like any view, across restarts too. `status/2` reports `dormant` until then. `build` is not part of the view's signature.

## Query a view from BQL

Views are a FROM source, so `barrel_docdb:query/3`, `barrel:query/3` and the HTTP and MCP query routes read them:

```erlang
{ok, Rows, _} = barrel_docdb:query(Db,
    <<"SELECT v.id, v.key, v.value FROM view('receivables', 'open_by_customer') AS v "
      "WHERE v.key[0] = 'Ada' ORDER BY v.key">>),
{ok, Totals, _} = barrel_docdb:query(Db,
    <<"SELECT v.key, v.value FROM view('receivables', 'open_by_customer', group_level => 1) AS v">>).
```

Equalities on `v.key[0]`, `v.key[1]`, ... and one range on the next component narrow the scan; BQL still checks every condition. Pass `freshness` and `timeout_ms` (or an absolute `deadline`) in the query options: one deadline covers the whole call, every page it reads included, and the view's `read_timeout_ms` applies when you give none.

A fold (`barrel:query_fold/5`) that stops in the middle of a page resumes at the first row it did not use: return `{stop, Acc}` when you used the row you were given, `{stop_before, Acc}` when you did not. A fold that reaches its deadline returns `{timeout, Acc, Meta}`. `barrel_docdb:query/3` returns `{error, {timeout, #{rows := Rows, continuation := C}}}`. Only queries that stream (no ORDER BY other than `v.key`, no LIMIT, OFFSET or UNNEST) return a continuation.

## Map documents with Wasm

When paths are not enough, write a map. It imports functions from `barrel_v1`: `field(slot, dest, capacity)` copies a declared field, as CBOR, into guest memory and returns its length or `-1` when the document lacks it; `emit(key, key_len, value, value_len)` stages one row (CBOR integers, UTF-8 texts, booleans, null and arrays). Write it in WAT, which installs as it is, or build it with any toolchain that produces a freestanding `wasm32` module:

```sh
zig build-exe open_by_customer.zig -target wasm32-freestanding -O ReleaseSmall \
  -fno-entry --export=map --stack 16384 \
  --initial-memory=65536 --max-memory=65536 -femit-bin=open_by_customer.wasm
```

Try it on sample documents first, from WAT or the binary:

```erlang
Sales = #{select => <<"SELECT * FROM db WHERE type = 'sale'">>,
          map => #{fields => [{[<<"customer">>], text}, {[<<"cents">>], i64}]},
          key => #{type => text}, value => #{type => i64}, reduce => '_sum'},
{ok, Wat} = file:read_file("by_customer.wat"),
{ok, [#{id := <<"a">>, rows := [#{key := <<"Ada">>, value := 1250}]}]} =
    barrel_design:preview({wat, Wat}, Sales,
        [#{<<"id">> => <<"a">>, <<"type">> => <<"sale">>,
           <<"customer">> => <<"Ada">>, <<"cents">> => 1250}]).
```

Then install it, named by the SHA-256 of its bytes. Text is installed through its canonical encoding, so comments, layout and `$identifiers` do not change the digest:

```erlang
{ok, Digest, _Bytes} = barrel_design:module({wat, Wat}),
{ok, _} = barrel_design:install(Db,
    #{name => <<"sales">>, version => 1,
      views => #{<<"by_customer">> => Sales#{map => #{module => Digest,
          fields => [{[<<"customer">>], text}, {[<<"cents">>], i64}]}}}},
    #{Digest => {wat, Wat}}).
```

A compiler's binary keeps its own digest:

```erlang
{ok, Wasm} = file:read_file("open_by_customer.wasm"),
Digest = crypto:hash(sha256, Wasm),
Map = #{abi => 1, module => Digest, export => <<"map">>,
        fields => [{[<<"customer">>], text}, {[<<"due_on">>], text},
                   {[<<"line_cents">>], {array, i64}}]},
Open = #{select => <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>,
         map => Map, key => [#{type => text, category => true}, #{type => text}],
         value => #{type => i64}, reduce => '_sum'},
{ok, _} = barrel_design:install(Db, #{name => <<"receivables">>, version => 2,
                                      views => #{<<"open_by_customer">> => Open}},
                                #{Digest => Wasm}).
```

A module is admitted only with the `barrel_v1` imports (`field` and `emit` for maps, `input` and `output` for reducers), one bounded 32-bit memory and no start function, SIMD, atomics, exceptions or GC. Each document runs in a fresh instance under these limits, which a view's `limits` map can change:

| Limit | Default | Range |
|---|---:|---:|
| `fuel` | 50,000 | 1 to 10,000,000 |
| `timeout_ms` | 1,000 | 1 to 5,000 |
| `max_memory_pages` (64 KiB) | 1 | 1 to 16 |
| `max_rows` per document | 16 | 1 to 1,024 |
| `max_key_bytes`, `max_value_bytes` | 512, 256 | up to 1,024, 4,096 |
| `max_field_bytes` | 4,096 | up to 65,536 |
| `max_host_calls`, `max_depth`, `max_heap_words` | 256, 64, 262,144 | |
| `max_reduce_values`, `max_reduce_bytes` (a Wasm reducer's batch) | 64, 16,384 | 2 to 1,024, up to 65,536 |
| `read_timeout_ms` (one read's deadline) | 5,000 | 1 to 60,000 |

Node-wide, `node_jobs` (default: half the schedulers) and `db_jobs` (default 2) cap the guest jobs running at once, for indexing, previews and reducers alike, and `page_limit` sets the engine's page budget. A request cancelled during a guest call frees its capacity only once the guest is stopped.

`install/3` refuses inputs too large before reading them: at most 16 modules, 4 MiB each and 16 MiB in all, and a manifest of at most 256 KiB.

## Total with a Wasm reducer

When `_sum` and `_count` are not enough, a view can name a reducer, exported by its map's module or another one, and run when the view is read:

```erlang
{ok, R, _} = barrel_design:module({wat, ReducerWat}),
View = #{select => <<"SELECT * FROM db WHERE type = 'sale'">>,
         key => #{path => [<<"customer">>], type => text},
         value => #{path => [<<"cents">>], type => i64},
         reduce => #{module => R, export => <<"reduce">>, value => #{type => i64}}},
{ok, _} = barrel_design:install(Db, #{name => <<"sales">>, version => 1,
                                      views => #{<<"by_customer">> => View}},
                                #{R => {wat, ReducerWat}}).
```

The export takes one `i32`, `rereduce`. It reads its batch with `input(dest, capacity)`, a CBOR array of values (or of partial results when `rereduce` is 1), and gives its result once with `output(ptr, len)`. A leaf call gets 1 to `max_reduce_values` values within `max_reduce_bytes`; a rereduce call 2 to `max_reduce_values` partials. Values reach it in index order (key, document id, emission order), and it is never called with zero values: a range with no rows returns no row. Results and values are at most `max_value_bytes`, and `max_reduce_bytes` must be at least twice that plus 16, so two partials always fit one call. A view with a Wasm reducer bounds the values it reads from documents the same way. A reducer that fails makes the read fail for that group with `{error, {reduce_failed, Group, Why}}`.

Check a reducer with `preview/4`, which takes any view, its modules and sample documents, and reports per-document rows and the groups:

```erlang
{ok, #{docs := _, groups := Groups}} =
    barrel_design:preview(View, #{R => {wat, ReducerWat}}, SampleDocs, #{group_level => exact}).
```

It computes each group with leaf batches of 1, 7 and `max_reduce_values` values and fan-ins of 2 and `max_reduce_values`, and answers `{error, {inconsistent_reduce, Group, Results}}` when they differ: an average of averages, or a count of partials. It does not check that the result is independent of value order, and does not need to: values always arrive in index order, so a reducer such as "first value" is deterministic. Preview takes at most 1,000 documents (`max_preview_docs`) and runs within the node's guest budget.

## Write guests in Rust

The `barrel-v1` crate in [`apps/barrel_design/guests/rust`](../../apps/barrel_design/guests/rust/README.md) writes maps and reducers in Rust without allocating. Its toolchain is pinned and its builds do not depend on where the tree is, so a module keeps its digest. Its `open-by-customer` example emits the same rows as the Zig guest, and `sum-reduce` totals like `_sum`.

## Publish a design to other nodes

Designs live with their database on each node. To offer one to other nodes, publish it: the node signs it with its key and writes a statement that replicates with the database, its modules attached. A receiving node installs it only when its own policy trusts the key for that name and source database.

On the publishing node:

```erlang
application:set_env(barrel_design, publisher,
    #{key_id => <<"ops-2026">>, private_key => {file, "/etc/barrel/design.key"},
      may_sign => #{<<"invoices">> => [<<"receivables">>]}}),
{ok, #{statement := _, state := active}} =
    barrel_design:install(Db, Design, Modules, #{publish => true}).
```

On each receiver:

```erlang
application:set_env(barrel_design, published,
    #{trust => [#{key_id => <<"ops-2026">>, public_key => PublicKey,
                  names => [<<"receivables">>], dbs => [<<"invoices">>]}]}),
{ok, #{<<"receivables">> := #{state := active, mark := #{version := 2}}}} =
    barrel_design:published(Db).
```

- The key file holds the 32-byte Ed25519 private key, raw or as hex. `may_sign` says which names this node signs for which database (`all` for any).
- `published/1` reports each name: `active`, `withdrawn`, `version_conflict`, `refused_by_policy`, `waiting_for_modules` or `local_install`, with its accepted mark, its provenance and each statement's state.
- `uninstall/3` with `#{withdraw => true}` signs a withdrawal of the running version.
- A receiver follows the highest version it trusts and never goes back: an older publication arriving after a withdrawal is ignored, also after a restart.
- Two trusted publications of the same version with different contents stop the design on every node that sees both, whatever order they arrive in. Publish a higher version (or withdraw that one) to recover; deleting one of the two does not.
- A node that has not yet received a withdrawal may run the older publication until the withdrawal arrives, and then applies it.
- A statement is written once. Editing or deleting a statement document removes it from what nodes joining later can see; nodes that already accepted it keep their state. Both are admin acts.
- A name installed locally and a published one never mix: a statement for a locally installed name is reported `local_install`, and a local install or uninstall of a published name answers `{error, {published_design, Name}}`.
- Narrow the trust and call `barrel_design:reconcile/1` to stop a published design; its views stop, its cursors close and none of its guest code runs after that. Trust is checked again from the accepted record alone, so it holds after the statement is gone.

The statement format, with a test vector, is in the [architecture note](../architecture/wasm-views.md#the-statement).

## Over HTTP

With barrel_design in the server, `/db/:db/_design` installs, publishes and reads designs and their views. Installing Wasm needs a global principal, management needs `admin`, and barrel_design's catalog is never writable from outside. See the [REST guide](rest-server.md#designs-and-views).

## Change a design

Install a higher version. A view whose selector, keys, value, reducer, map or map limits are unchanged keeps its rows, so renaming a column (`title`) or changing `build` or a read-time limit costs nothing; any other change builds a new generation while the current one keeps answering, and readers switch when it has caught up. A read already paging through the old generation keeps it, and its reducer, to its last page. `barrel_design:rebuild/2` builds a view again from scratch, and `uninstall/2` removes a design and its rows.

## Check a view

```erlang
{ok, #{generation := 1, status := complete, checkpoint := _, errors := 0,
       guest := #{guest_calls := _}, store_bytes := _}} = barrel_design:status(Db, View).
```

## Notes

- Designs are stored as local documents of the database: they are part of its backups and are never replicated. Install them on each node that serves the views, or publish them.
- Each index directory is marked with its database and instance; cleanup removes only those. Databases are found by polling the open ones every second (`discover_ms`), so a database that receives its first design is followed without a call.
- Designs installed by the previous release keep working unchanged: they are normalized again when read, so reinstalling the same manifest answers `unchanged` and keeps its signature.
- A map that fails on a document (a trap, fuel, a limit) removes that document's rows and counts in `errors` until the document or the design changes.
- A call that runs past `timeout_ms` is not the document's fault, since fuel bounds its work: the view applies nothing from that batch and retries it after a pause that doubles up to 5 seconds, and `status/2` reports `stalled => #{id, attempts, generation}` until it passes. Raise `timeout_ms` if a document needs longer.
- Keys sort null, false, true, integers, texts, arrays; texts by their UTF-8 bytes, not a locale collation.
- An expired document leaves rows and totals as soon as it expires, before any TTL sweep.
- A view of an encrypted database stores its rows encrypted with the database key. A database deleted and recreated under the same name, restored or branched starts from an empty index.
- A view exposes data from every document it indexes. `query/3` and `refresh/3` take an `authorize` fun of the database name; a server must allow the caller to read the whole database.
