# Maintained views with barrel_design

A billing team can use Barrel views to see which invoices are open and how much each customer owes. Barrel updates the list in the background as invoices and payments change. The application can reuse the list whenever someone opens a dashboard.

Each list uses storage and takes processing time to maintain. A dashboard can show the latest available balance immediately, even if a recent payment is still being processed. Before issuing a statement, the application can wait until the balance includes that payment. Views are a good fit when people repeatedly ask the same question and need control over how current the answer is.

For developers, `barrel_design` keeps lists and totals over a Barrel database current as documents change. You register a view once, by installing a design that holds it, and from then on its rows follow every write: open invoices by customer with a balance per customer, sales by month, tasks by assignee. A background worker turns each matching document into saved rows. Reading those rows does not rerun the map. If a query asks for a total, Barrel combines their values at read time. A custom WebAssembly reducer runs during that query and uses a guest slot.

## Your first view

This walkthrough runs a real WebAssembly function on Ada's invoices: an invoice map written in Rust, compiled and included in the Barrel repository. You need Erlang/OTP 29 and the repository. Rebar fetches erlang_wasm, the Wasm runtime, when it builds barrel_design, so you need no Rust or Zig toolchain, signing key or HTTP server.

### Start Barrel with Wasm support

Build once from the repository root, then start a shell in an empty directory. The databases and the view store are written under `data/` in that directory:

```sh
# from the repository root
rebar3 as design compile
export BARREL=$PWD
cd "$(mktemp -d)"
ERL_LIBS=$BARREL/_build/design/lib erl
```

```erlang
{ok, _} = application:ensure_all_started(barrel_design).
```

Starting barrel_design starts barrel_docdb and the Wasm runtime with it. To add barrel_design to your own application instead, see [Add it to your application](#add-it-to-your-application).

### Run the invoice function on one invoice

The invoice map reads three fields of an invoice: the customer, the due date and the line amounts. It emits one row, keyed by customer and due date, whose value is the sum of the lines. Load the compiled module, describe the view it serves, and preview it on Ada's first invoice, whose lines are 1,250, 750 and -200 cents:

```erlang
{ok, Wasm} = file:read_file(os:getenv("BARREL") ++
    "/apps/barrel_design/test/guests/rust_open_by_customer.wasm").
Fields = [{[<<"customer">>], text}, {[<<"due_on">>], text},
          {[<<"line_cents">>], {array, i64}}].
Open = #{select => <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>,
         map => #{fields => Fields},
         key => [#{type => text, category => true}, #{type => text}],
         value => #{type => i64}, reduce => '_sum'}.
Invoice = fun(Id, Due, Lines) ->
    #{<<"id">> => Id, <<"type">> => <<"invoice">>, <<"customer">> => <<"Ada">>,
      <<"status">> => <<"open">>, <<"due_on">> => Due, <<"line_cents">> => Lines}
end.
barrel_design:preview({wasm, Wasm}, Open,
    [Invoice(<<"inv-102">>, <<"2026-12-01">>, [1250, 750, -200])]).
```

```
{ok,[#{id => <<"inv-102">>,selected => true,
       rows => [#{value => 1800,key => [<<"Ada">>,<<"2026-12-01">>]}]}]}
```

`preview` runs the view without installing anything. The invoice gives one row: key `["Ada", "2026-12-01"]`, value 1,800, its balance. The map reads the fields by position, in the order `Fields` lists them. To change what it does, follow [Write your first Wasm map in Rust](wasm-map-rust.md).

### Install it and read the view

Create the database, write Ada's two invoices, and install the same function as a view. The design names the module by its digest, the SHA-256 of its bytes, and `install/3` receives the bytes once:

```erlang
Db = <<"billing">>.
{ok, _} = barrel_docdb:create_db(Db).
{ok, _} = barrel_docdb:put_doc(Db, Invoice(<<"inv-102">>, <<"2026-12-01">>, [1250, 750, -200])).
{ok, _} = barrel_docdb:put_doc(Db, Invoice(<<"inv-101">>, <<"2026-12-15">>, [1000, -250])).
Digest = crypto:hash(sha256, Wasm).
Design = #{name => <<"receivables">>, version => 1,
           views => #{<<"open_by_customer">> =>
                          Open#{map => #{module => Digest, fields => Fields}}}}.
{ok, #{outcome := installed}} = barrel_design:install(Db, Design, #{Digest => Wasm}).
View = {<<"receivables">>, <<"open_by_customer">>}.
```

`select` keeps only open invoices. The first part of `key` groups them by customer, and the second puts each customer's invoices in due-date order. The map's value adds the lines on one invoice. `_sum` adds those invoice amounts when you ask for the customer's balance.

The view builds in the background. Take the database's last write and let the read wait until the view includes it. You get Ada's invoices in due-date order:

```erlang
{ok, BothWritten} = barrel_docdb:db_observed_version(Db).
barrel_design:query(Db, View, #{key_prefix => [<<"Ada">>], reduce => false,
                                freshness => {wait_for, BothWritten}, timeout_ms => 5000}).
```

```
{ok,[#{id => <<"inv-102">>,value => 1800,key => [<<"Ada">>,<<"2026-12-01">>]},
     #{id => <<"inv-101">>,value => 750,key => [<<"Ada">>,<<"2026-12-15">>]}],
    #{status => complete, checkpoint => #{...}, generation => 1}}
```

And her balance:

```erlang
barrel_design:query(Db, View, #{key_prefix => [<<"Ada">>], group_level => 1}).
```

```
{ok,[#{value => 2550,key => [<<"Ada">>]}],
    #{status => complete, checkpoint => #{...}, generation => 1}}
```

Mark the 1,800-cent invoice paid, take the new last write, and read the balance again with a wait for it:

```erlang
{ok, Inv102} = barrel_docdb:get_doc(Db, <<"inv-102">>).
{ok, _} = barrel_docdb:put_doc(Db, Inv102#{<<"status">> => <<"paid">>}).
{ok, Paid} = barrel_docdb:db_observed_version(Db).
barrel_design:query(Db, View, #{key_prefix => [<<"Ada">>], group_level => 1,
                                freshness => {wait_for, Paid}, timeout_ms => 5000}).
```

```
{ok,[#{value => 750,key => [<<"Ada">>]}],
    #{status => complete, checkpoint => #{...}, generation => 1}}
```

Ada now owes 750 cents. For a dashboard, you can show the latest balance Barrel has ready: without `freshness`, a read answers at once from the rows saved so far, so right after the payment it may still show 2,550. For a statement that must include this payment, use `freshness => {wait_for, Paid}`. (The outputs above come from a run of these lines; the checkpoints are elided.)

### Use built-in fields and sums

The same rows need no module. A view can take its key from document paths and add up a list for its value, and Barrel computes the rows itself:

```erlang
PathsView = #{select => <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>,
              key => [#{path => [<<"customer">>], type => text, category => true},
                      #{path => [<<"due_on">>], type => text}],
              value => #{sum => [<<"line_cents">>]},
              reduce => '_sum'}.
{ok, #{outcome := installed}} = barrel_design:install(Db,
    #{name => <<"receivables_paths">>, version => 1,
      views => #{<<"open_by_customer">> => PathsView}}, #{}).
```

Read with the same options, it gives the same rows and balances as the invoice function. Use paths when they describe the rows; write a map when a row needs logic they cannot express, such as an amount computed from several fields.

## How it works

**The pieces.** A design is a named, versioned package you install in a database, and it holds views. A view says which documents it wants (a BQL condition) and how to turn each one into rows: a key that orders and groups them, and a value. The rule that makes rows is the map: either paths into the document, with no code, or a small WebAssembly program for logic paths cannot express. A reducer totals the values of a group: `_sum`, `_count`, or one you write in Wasm.

**Keeping a view current.** Each view has a worker. It first builds rows for the documents already there, then follows the database's change feed: every write, delete, bulk load and replicated change, whether or not anyone reads the view. It saves a batch of rows and its checkpoint, the last write included in the saved rows, in one write, in a store beside the database (encrypted with the database key when the database is encrypted), so after a crash or a restart it continues where it stopped. When a new version changes how a view computes its rows, the new rows are built as a new generation, one built version of the rows, beside the old one, which keeps answering until the new one has caught up. A view with `build => on_first_read` does no indexing until its first read.

**Reading.** You choose rows by key, by key range or by the first parts of the key, and total them per category. Reading those rows does not rerun the map; a total is combined at read time, and a Wasm reducer runs during that read. All pages of one read see the same moment, so subtotals add up while documents change. A read gives the last saved state; to see a write you just made, ask it to wait for that write, or refresh the view. Each request has one time limit for everything it does, and when it runs out you get what was finished and, when it moved forward, a token to continue. The same views are a BQL source, so the HTTP and MCP query routes reach them too.

**Running your code safely.** A guest is the WebAssembly program your application supplies for a view. A Wasm map runs once per changed document, in a fresh instance, with a fuel budget that caps its work, a time limit, a small fixed memory and two Barrel functions: read a field and emit a row. The node caps how many guest jobs run at once across all its databases. When a map fails on a document (a trap, its fuel, a limit), that document's rows go away and the error is counted until the document or the design changes. When a call only runs out of time, the node was slow rather than the document wrong: the view keeps that batch, retries it and reports itself `stalled` meanwhile. A corrected version installed meanwhile builds beside the stalled generation and takes over once it has caught up. When a design is uninstalled or withdrawn, its guest code stops: the call returns once no job of the design runs, and none starts afterwards.

**Sharing a design.** A design you install stays on that node. To offer it to other nodes, publish it: your node signs it and stores the signed copy as a document that replicates with the database. A receiving node installs it only when its own trust list accepts that key for that name and source database.

The [architecture note](../architecture/wasm-views.md) explains each part in depth.

## Add it to your application

barrel_design runs in your Erlang release next to barrel_docdb and needs Erlang/OTP 29 (its Wasm runtime requires it).

```erlang
%% rebar.config
{deps, [
    {barrel_docdb, "~> 3.4"},
    {barrel_design, "~> 0.1"}
]}.
```

Start it with your application, and give it its own directory:

```erlang
%% src/my_app.app.src
{applications, [kernel, stdlib, barrel_docdb, barrel_design]},

%% config/sys.config
[{barrel_docdb, [{data_dir, "data/docdb"},
                 {reserved_paths, ["data/design"]}]},
 {barrel_design, [{data_dir, "data/design"}]}].
```

barrel_design's directory must not be inside barrel_docdb's. It reserves the directory when it starts, so no database, restore or branch can use it, and it refuses to start, deleting nothing, if a database already does. Listing it in `reserved_paths` also keeps databases out of it before barrel_design starts. Inside the Barrel repository, build it with `rebar3 as design compile`.

## Register a view

You register views by installing the design that holds them. A design is plain data:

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

The third argument holds Wasm modules. This view takes everything from document paths, so it needs none: pass `#{}`. [Add custom logic with Wasm](#add-custom-logic-with-wasm) explains modules.

| Design field | Meaning |
|---|---|
| `name` | Lowercase letters, digits and `_`, starting with a letter. |
| `version` | A positive integer. A design changes only through a higher version. |
| `views` | View name to view. |
| `title` | Optional caption. |

| View field | Meaning |
|---|---|
| `select` | Which documents: `SELECT * FROM db WHERE ...`, a condition on one document, with no `ORDER BY`, `LIMIT` or projection. |
| `key` | One key part or a list of them, each `#{path, type}` with type `text`, `i64`, `bool` or `any`. `category => true` on leading parts makes them groups a read can total. |
| `value` | `#{path, type}`, `#{sum => Path}` (the sum of an integer array), or left out. |
| `reduce` | `'_sum'`, `'_count'`, a [Wasm reducer](#total-with-a-wasm-reducer), or left out. |
| `map` | Left out for paths, or a [Wasm map](#add-custom-logic-with-wasm). |
| `limits` | Guest and read [limits](#limits). |
| `build` | `eager` (the default) or `on_first_read`. |
| `title` | Optional caption. |

`install/3` checks everything before it stores anything, then answers:

- `{ok, #{outcome := installed}}` the first time, and for a higher version;
- `{ok, #{outcome := unchanged}}` for the same version with the same content: nothing is stored again and no view rebuilds;
- `{error, {version_conflict, Name, Version}}` for the same version with different content;
- `{error, {stale_version, Name, Installed}}` for a lower version;
- an error naming the field when the manifest is wrong.

The answer also lists each view's generation and status, and `barrel_design:list(Db)` returns the installed designs. The view builds over the documents already there, then follows every write, including bulk and replicated writes, conflict resolutions and deletes, with nobody reading it. It resumes from its checkpoint after a restart.

## Ship designs with your application

Install your designs when your application starts, once its database is open. Installing is idempotent, so the same call is right on the first start, on every restart and on every node:

```erlang
%% for example in your top supervisor's init/1, after opening the database
ensure_designs(Db) ->
    Wasm = read_priv("open_by_customer.wasm"),
    Digest = crypto:hash(sha256, Wasm),
    case barrel_design:install(Db, receivables(Digest), #{Digest => Wasm}) of
        {ok, #{outcome := _}} -> ok;                %% installed or unchanged
        {error, {stale_version, _, _}} -> ok;       %% a newer release got here first
        {error, _} = Error -> Error
    end.

read_priv(File) ->
    {ok, Bin} = file:read_file(filename:join(code:priv_dir(my_app), File)),
    Bin.
```

Keep the design's manifest in your code (here `receivables/1`) and its modules in `priv/`. `install/3` returns once the design is stored; the views build in the background. Every node that serves the views runs the same call, or you install on one node and [publish](#publish-a-design-to-other-nodes) to the others.

## Read a category and its total

```erlang
View = {<<"receivables">>, <<"open_by_customer">>},
{ok, Rows, _} = barrel_design:query(Db, View,
    #{key_prefix => [<<"Ada">>], reduce => false, limit => 20}),
%% [#{id := <<"inv-102">>, key := [<<"Ada">>, <<"2026-12-01">>], value := 1800}, ...]
{ok, [#{key := [<<"Ada">>], value := 2550}], _} =
    barrel_design:query(Db, View, #{key_prefix => [<<"Ada">>], group_level => 1}).
```

- `key`, `key_prefix` (whole leading parts) and `start_key`/`end_key` with `inclusive_end` select rows; `limit` (100 by default) and the returned `continuation` page through them.
- `reduce` totals the selected rows, per group of the first `group_level` parts (`0` for one total, `exact` for whole keys). It is on by default when the view has a reducer.
- Every answer names the generation and the database checkpoint it covers. Before the first build completes, a read answers `{error, {building, Checkpoint}}`.

Pages of one read come from the same moment. The first page that has more to come pins a snapshot, and every `continuation` reads it, so subtotals add up even while documents move between categories. Pass a continuation with the same options that chose the rows (`key`, ranges, `key_prefix`, `reduce`, `group_level`); `limit` and `timeout_ms` may change. A continuation works only on the node that issued it; after 30 seconds unused (`cursor_ttl_ms`) or past 256 per database (`max_cursors`) it answers `{error, stale_cursor}`. `pin => true` keeps the snapshot for a single page too and returns `page_start`, a token that replays the page; `release_cursor/2` frees one early.

Each call has one deadline for everything it does: `timeout_ms`, or the view's `read_timeout_ms` (5 seconds). A call ends in one of these ways:

| Answer | Meaning | What to do |
|---|---|---|
| `{ok, Rows, #{continuation := Next}}` | A page, with more to come. | Keep `Rows`, then call again with `continuation => Next`. |
| `{ok, Rows, Meta}` with no `continuation` | The last page. | Done. |
| `{error, {timeout, #{rows := Rows, continuation := Next}}}` | The deadline cut the call after it moved forward. | Keep `Rows` once, then call again with `continuation => Next`; the new call has its own deadline. |
| `{error, {timeout, #{rows := [], reached := Checkpoint}}}` with no `continuation` | The deadline came before the call moved forward. | Retry the same input (a first call, or the same token), a bounded number of times. |
| `{error, {timeout, #{reached := Reached}}}` | A freshness wait ran out before any row was read. `Reached` is the checkpoint the view reached, `building` before its first build completes, or absent (`#{}`) when its worker did not answer in time. | Retry with a larger `timeout_ms`, or read without the wait. |

This loop reads a whole range, never keeps a row twice and never retries forever:

```erlang
read_all(Db, View, Opts) ->
    read_all(Db, View, Opts, Opts, [], 3).

read_all(Db, View, Opts, Input, Acc, Tries) ->
    case barrel_design:query(Db, View, Input) of
        {ok, Rows, #{continuation := Next}} ->
            read_all(Db, View, Opts, Opts#{continuation => Next}, Acc ++ Rows, 3);
        {ok, Rows, _} ->
            {ok, Acc ++ Rows};
        {error, {timeout, #{rows := Rows, continuation := Next}}} ->
            %% moved forward: keep these rows, go on from the new token
            read_all(Db, View, Opts, Opts#{continuation => Next}, Acc ++ Rows, 3);
        {error, {timeout, _}} when Tries > 1 ->
            %% no progress and no new token: the same input again
            read_all(Db, View, Opts, Input, Acc, Tries - 1);
        {error, _} = Error ->
            Error
    end.
```

A continuation is returned only when the call moved forward, so following them never loops.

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

A refresh targets the last write at the time of the call, wakes the view's worker and waits (1 second by default); concurrent refreshes share the work, and a view already current answers at once. On timeout you get `{error, {timeout, Reached}}` and indexing goes on: `Reached` is the checkpoint reached, `building` before the first build completes, or `unknown` when the worker did not answer in time. A query whose freshness wait runs out answers `{error, {timeout, #{reached => Reached}}}` (`#{}` when the worker did not answer), with no continuation since nothing was read yet.

## Release a new version

Change the manifest, raise its `version` and install it again; with the startup call above, your next release does it.

| Change | Effect |
|---|---|
| `title`, `build`, `read_timeout_ms`, `max_reduce_values`, `max_reduce_bytes` | The view keeps its rows. |
| `select`, `key`, `value`, `reduce`, `map` (its module, export or fields), any other limit | The view builds a new generation while the current one keeps answering; readers switch when it has caught up. |

A read already paging through the old generation keeps it to its last page. Modules already stored need not be passed again; a new module must be. `barrel_design:rebuild(Db, View)` builds a view again from scratch without a new version.

## Remove a design

```erlang
ok = barrel_design:uninstall(Db, <<"receivables">>).
```

This stops the design's views and deletes their rows. A published design is withdrawn instead ([Publish](#publish-a-design-to-other-nodes)).

## Build a view on its first read

A view with `build => on_first_read` is not built at install. Until its first query, refresh or freshness wait it reads no feed and runs no guest code; only its idle worker and its catalog entry exist. The first query answers `{error, {building, Checkpoint}}` and starts it, and a refresh or wait starts it and waits. Once started it follows its database like any view, across restarts too. `status/2` reports `dormant` until then.

## Query a view from BQL

Views are a BQL source, so `barrel_docdb:query/3`, `barrel:query/3` and the HTTP and MCP query routes read them:

```erlang
{ok, Rows, _} = barrel_docdb:query(Db,
    <<"SELECT v.id, v.key, v.value FROM view('receivables', 'open_by_customer') AS v "
      "WHERE v.key[0] = 'Ada' ORDER BY v.key">>),
{ok, Totals, _} = barrel_docdb:query(Db,
    <<"SELECT v.key, v.value FROM view('receivables', 'open_by_customer', group_level => 1) AS v">>).
```

Equalities on `v.key[0]`, `v.key[1]`, ... and one range on the next part narrow the scan; BQL still checks every condition. Pass `freshness` and `timeout_ms` (or an absolute `deadline`) in the query options: one deadline covers the whole call, every page it reads included.

BQL pages a query its own way, with BQL continuations rather than view tokens. A query can stream, and so resume, when it has no `ORDER BY` or orders by `v.key` ascending, and has no `LIMIT`, `OFFSET` or `UNNEST`. Any other query is materialized: BQL reads its rows first, then sorts or cuts them.

| Call | Streaming query cut by its deadline | Materialized query cut by its deadline |
|---|---|---|
| `barrel_docdb:query/3` | `{error, {timeout, #{rows := Rows, continuation := C}}}` when it reached a resumable position; no `continuation` when it made no progress | `{error, {timeout, M}}`, never a continuation |
| `barrel:query_fold/5` | `{timeout, Acc, Meta}`, with `continuation` in `Meta` when it can resume | `{error, {timeout, M}}` |

Pass a continuation back with the same query to read on; a continuation given to a materialized query answers `{error, {unsupported, continuation}}`. A fold that stops in the middle of a page resumes at the first row it did not use: return `{stop, Acc}` when you used the row you were given, `{stop_before, Acc}` when you did not.

## Add custom logic with Wasm

### What a module is, and why a digest names it

When paths into a document are not enough, for a balance computed from line items or a key built from several fields, a view's rows come from a small program you write: a WebAssembly module. It is a file of bytes, a `.wasm` binary built with Zig, Rust or any `wasm32` toolchain, or WAT text that barrel_design encodes for you.

The design does not contain those bytes. It names the module by the SHA-256 of its bytes, its digest (`module => Digest`), and you pass the bytes once, in the third argument of `install/3` (`#{Digest => Bytes}`). The design is still what you register; the digest is how it points at exact code:

- **Rows always match the code that made them.** The digest is part of the view's signature. Change one byte of the module and the view builds a new generation; build the same source to the same bytes and its rows are kept.
- **The design stays small, readable data** that you keep in your code, compare between versions, and send over HTTP as JSON.
- **One copy serves many views.** Several views and designs can name the same module. It is stored once per database and loaded once per node, and a new design version that keeps its module does not resend it.
- **Nothing runs that was not meant to.** When a design is published, every receiver checks each module's bytes against the digest in the signed statement before it runs anything.

A plain name such as `"invoice_balance"` could later point to other code without anyone noticing; a digest cannot.

### Write a map

A map is a function, exported as `map`, that runs once per selected document. The view lists the fields it needs, in order (`fields`), and the map reads them by position:

- `field(slot, dest, capacity)` copies field number `slot` into guest memory as CBOR and returns its length, or `-1` when the document lacks it or it has the wrong type.
- `emit(key, key_len, value, value_len)` adds one row, from CBOR in guest memory (integers, UTF-8 texts, booleans, null and arrays). Barrel adds the document id.

This WAT map emits `(customer, cents)`:

```wat
(module
  (import "barrel_v1" "field" (func $field (param i32 i32 i32) (result i32)))
  (import "barrel_v1" "emit" (func $emit (param i32 i32 i32 i32)))
  (memory (export "memory") 1 1)
  (func (export "map") (local $key i32) (local $value i32)
    ;; field 0 (customer) at offset 0; no customer, no row
    (local.set $key (call $field (i32.const 0) (i32.const 0) (i32.const 1024)))
    (if (i32.lt_s (local.get $key) (i32.const 0)) (then return))
    ;; field 1 (cents) at offset 1024
    (local.set $value (call $field (i32.const 1) (i32.const 1024) (i32.const 16)))
    (if (i32.ge_s (local.get $value) (i32.const 0))
      (then (call $emit (i32.const 0) (local.get $key)
                        (i32.const 1024) (local.get $value))))))
```

A field's CBOR is already a valid key or value, so this map copies the two fields straight into its row.

### Try it

`preview` runs a view over sample documents without installing anything:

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

### Install it

From WAT, `barrel_design:module/1` gives the digest and the bytes it stands for. Comments, layout and `$identifiers` do not change the digest:

```erlang
{ok, Digest, _Bytes} = barrel_design:module({wat, Wat}),
SalesView = Sales#{map => #{module => Digest,
                            fields => [{[<<"customer">>], text}, {[<<"cents">>], i64}]}},
{ok, _} = barrel_design:install(Db,
    #{name => <<"sales">>, version => 1, views => #{<<"by_customer">> => SalesView}},
    #{Digest => {wat, Wat}}).
```

From a binary, the digest is the SHA-256 of the file:

```erlang
{ok, Wasm} = file:read_file("open_by_customer.wasm"),
Digest = crypto:hash(sha256, Wasm),
Open = #{select => <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>,
         map => #{module => Digest,
                  fields => [{[<<"customer">>], text}, {[<<"due_on">>], text},
                             {[<<"line_cents">>], {array, i64}}]},
         key => [#{type => text, category => true}, #{type => text}],
         value => #{type => i64}, reduce => '_sum'},
{ok, _} = barrel_design:install(Db, #{name => <<"receivables">>, version => 2,
                                      views => #{<<"open_by_customer">> => Open}},
                                #{Digest => Wasm}).
```

With a Wasm map, the view's `key` and `value` give only types: the map makes them. Field types are `text`, `i64`, `bool`, `any`, `{array, text}` and `{array, i64}`.

### Build a module with Zig or Rust

Any toolchain that produces a freestanding `wasm32` module with a `map` export works. With Zig:

```sh
zig build-exe open_by_customer.zig -target wasm32-freestanding -O ReleaseSmall \
  -fno-entry --export=map --stack 16384 \
  --initial-memory=65536 --max-memory=65536 -femit-bin=open_by_customer.wasm
```

For Rust, the `barrel-v1` crate in [`apps/barrel_design/guests/rust`](../../apps/barrel_design/guests/rust/README.md) reads fields, emits rows and writes reducers without allocating. Its toolchain is pinned and its builds do not depend on where the tree is, so a module keeps its digest from one build to the next. [Write your first Wasm map in Rust](wasm-map-rust.md) changes and rebuilds the invoice map step by step.

### Limits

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

On the node, `node_jobs` (half the schedulers by default) and `db_jobs` (2 by default) cap the guest jobs running at once, for indexing, previews and reducers alike. `install/3` refuses inputs too large before reading them: at most 16 modules, 4 MiB each and 16 MiB in all, and a manifest of at most 256 KiB.

## Total with a Wasm reducer

When `_sum` and `_count` are not enough, a view can name a reducer, exported by its map's module or another one. It runs when the view is read, on the rows of each group:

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

The export takes one `i32`, `rereduce`. It reads its batch with `input(dest, capacity)`, a CBOR array of values (or of partial results when `rereduce` is 1), and gives its result once with `output(ptr, len)`. A leaf call gets 1 to `max_reduce_values` values within `max_reduce_bytes`; a rereduce call 2 to `max_reduce_values` partials. Values arrive in index order (key, document id, emission order), and a reducer is never called with zero values: a range with no rows returns no row. Results and values are at most `max_value_bytes`, and `max_reduce_bytes` must be at least twice that plus 16, so two partials always fit one call. A reducer that fails makes the read fail for that group with `{error, {reduce_failed, Group, Why}}`.

Check a reducer with `preview/4`, which takes any view, its modules and sample documents, and reports per-document rows and the groups:

```erlang
{ok, #{docs := _, groups := Groups}} =
    barrel_design:preview(View, #{R => {wat, ReducerWat}}, SampleDocs, #{group_level => exact}).
```

It computes each group with batches of 1, 7 and `max_reduce_values` values, combined two and `max_reduce_values` at a time, and answers `{error, {inconsistent_reduce, Group, Results}}` when they differ: an average of averages, or a count of partials. It takes at most 1,000 documents (`max_preview_docs`).

## Publish a design to other nodes

Without publication, each node serves the designs installed on it. Publishing lets one node offer a design to the others: it signs the design and writes a statement document that replicates with the database, its modules attached. Each receiving node installs it only when its own configuration trusts the key for that design name and source database. Nobody installs anything on a receiver by hand.

**1. Create a signing key, once.**

```erlang
{Public, Private} = crypto:generate_key(eddsa, ed25519),
ok = file:write_file("/etc/barrel/design.key", binary:encode_hex(Private)),
binary:encode_hex(Public).   %% give this to every receiving node
```

Keep the key file readable only by the publishing node.

**2. Let the publishing node sign.** `may_sign` lists the design names it may sign for each database (`all` for any):

```erlang
%% sys.config of the publishing node
{barrel_design, [
    {publisher, #{key_id => <<"ops-2026">>,
                  private_key => {file, "/etc/barrel/design.key"},
                  may_sign => #{<<"invoices">> => [<<"receivables">>]}}}
]}
```

**3. Tell each receiver whom to trust.** Each entry names a key, the designs it may publish and the source databases it may publish from:

```erlang
%% sys.config of each receiving node
{barrel_design, [
    {published, #{trust => [#{key_id => <<"ops-2026">>,
                              public_key => <<"<the 64 hex characters from step 1>">>,
                              names => [<<"receivables">>],
                              dbs => [<<"invoices">>]}]}}
]}
```

**4. Publish.** This also installs the design on the publishing node. Retrying the same call is safe: it writes the same statement.

```erlang
{ok, #{statement := _, state := active}} =
    barrel_design:install(Db, Design, Modules, #{publish => true}).
```

**5. Replicate the database** as you already do ([Synchronization](synchronization.md)). The statement and its modules travel with the documents.

**6. Check a receiver.**

```erlang
{ok, #{<<"receivables">> := #{state := active, mark := #{version := 1}}}} =
    barrel_design:published(Db).
```

**7. Release a new version** with the same call and a higher version, or **withdraw** the running one:

```erlang
ok = barrel_design:uninstall(Db, <<"receivables">>, #{withdraw => true}).
```

What to know:

- `published/1` reports each name as `active`, `withdrawn`, `version_conflict`, `refused_by_policy`, `waiting_for_modules` or `local_install`, with its accepted version and where it came from.
- A receiver follows the highest version it trusts and never goes back: an older publication arriving after a withdrawal is ignored, also after a restart.
- Two trusted publications of the same version with different contents stop the design on every node that sees both, whatever order they arrive in. Publish a higher version, or withdraw that one, to recover; deleting one of the two does not.
- A node that has not yet received a withdrawal runs the older publication until it does.
- A name installed locally and a published one never mix. A statement for a locally installed name is reported `local_install`, and a local install or uninstall of a published name answers `{error, {published_design, Name}}`. To publish a name you installed locally, uninstall it first.
- To stop trusting a key, narrow `published` and call `barrel_design:reconcile(Db)`. When it returns, its designs' views have stopped, no guest job of theirs is running and none starts later; a read cut by the decision answers `{error, {unknown_view, Design, View}}`, or `{error, stale_cursor}` when it was resuming. A withdrawal and an uninstall give the same guarantee when they return.
- A statement is written once. Editing or deleting a statement document only hides it from nodes that join later; nodes that accepted it keep their state. Over HTTP, both need `admin`.

The statement format, with a test vector, is in the [architecture note](../architecture/wasm-views.md#the-statement).

## Over HTTP

Build the server with barrel_design (`rebar3 as design_server release -n barrel_server`, on OTP 29) and `/db/:db/_design` installs, publishes and reads designs and their views. The official Barrel image and tarballs are built without barrel_design: their design routes answer 501. Installing Wasm needs a global principal, management needs `admin`, and barrel_design's own records are never writable from outside. See the [REST guide](rest-server.md#designs-and-views).

## Check a view

```erlang
{ok, #{generation := 1, status := complete, checkpoint := _, errors := 0,
       guest := #{guest_calls := _}, store_bytes := _}} = barrel_design:status(Db, View).
```

`status` is `dormant`, `building` or `complete`. `errors` counts documents whose map failed, `rebuilding` appears while a new generation builds, and `stalled => #{id, attempts, generation}` while a batch is held after a timeout (in `rebuilding` too, for the generation being built).

## Settings

All are optional, under `{barrel_design, [...]}` in sys.config.

| Setting | Default | Effect |
|---|---|---|
| `data_dir` | `"data/barrel_design"` | Where view stores live, one directory per database. Not inside barrel_docdb's `data_dir` |
| `node_jobs` | half the schedulers | Guest jobs running at once on the node |
| `db_jobs` | 2 | Guest jobs running at once for one database |
| `page_limit` | erlang_wasm's own | Node-wide budget of Wasm memory pages for guests |
| `batch_size` | 64 | Changes an indexer maps per batch |
| `cursor_ttl_ms` | 30000 | How long an unused paged read keeps its snapshot |
| `max_cursors` | 256 | Paged reads kept per database, oldest released first |
| `max_preview_docs` | 1000 | Documents one preview takes |
| `discover_ms` | 1000 | How often open databases are checked for designs |
| `detach_ms` | 30000 | How long a database with nothing to follow keeps its design process |
| `statement_poll_ms` | 1000 | How often publication statements are checked |
| `reconcile_ms` | 5000 | Retry interval for a publication waiting for its modules |
| `view_restart_ms` | 1000 | Pause before restarting a crashed indexer |
| `view_call_timeout_ms` | 30000 | How long an upgrade waits for an indexer before replacing it |
| `poll_ms`, `idle_poll_ms` | 25, 250 | How often an indexer looks for new changes while catching up, and once idle |
| `publisher`, `published` | none | Signing key and trust list, see [Publish a design to other nodes](#publish-a-design-to-other-nodes) |

## Notes

- Designs are stored as local documents of the database: they are part of its backups and are never replicated. Install them on each node that serves the views, or publish them.
- A map that fails on a document (a trap, fuel, a limit) removes that document's rows and counts in `errors` until the document or the design changes.
- A call that runs past `timeout_ms` is not the document's fault, since fuel bounds its work: the view applies nothing from that batch and retries it after a pause that doubles up to 5 seconds. Raise `timeout_ms` if a document needs longer. Only that generation waits: a new version builds beside it meanwhile and takes over once it has caught up.
- Keys sort null, false, true, integers, texts, arrays; texts by their UTF-8 bytes, not a locale collation.
- An expired document leaves rows and totals as soon as it expires, before any TTL sweep.
- A database deleted and recreated under the same name, restored or branched starts from an empty index.
- A view exposes data from every document it indexes. `query/3` and `refresh/3` take an `authorize` fun of the database name; a server must allow the caller to read the whole database.
