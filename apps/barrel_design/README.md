# barrel_design

Versioned designs with automatically maintained views over barrel_docdb. A design packages named views for a database; each view selects documents with a BQL predicate and builds ordered key/value rows with a native projection or a Wasm map, totalled with `_sum`, `_count` or a Wasm reducer at read time. Use it when an application needs categorized lists and totals (open invoices by customer, sales by month) that stay current as documents change. Designs can be published to other nodes as signed statements that each node admits under its own trust policy.

The app is optional and needs Erlang/OTP 29 (its runtime, erlang_wasm 0.13.0, requires it). Build and test it from the umbrella:

```sh
rebar3 as design compile
rebar3 as design ct --dir apps/barrel_design/test
```

Try a map on sample documents without installing anything:

```erlang
{ok, _} = application:ensure_all_started(barrel_design),
View = #{select => <<"SELECT * FROM db WHERE type = 'sale'">>,
         map => #{fields => [{[<<"customer">>], text}, {[<<"cents">>], i64}]},
         key => #{type => text}, value => #{type => i64}, reduce => '_sum'},
{ok, Wat} = file:read_file("test/guests/by_customer.wat"),
{ok, Rows} = barrel_design:preview({wat, Wat}, View,
    [#{<<"id">> => <<"a">>, <<"type">> => <<"sale">>,
       <<"customer">> => <<"Ada">>, <<"cents">> => 1250}]).
```

Install a design and read a category total:

```erlang
{ok, _} = barrel_design:install(Db, Design, #{Digest => WasmBytes}),
{ok, [#{key := [<<"Ada">>], value := 2550}], _} =
    barrel_design:query(Db, {<<"receivables">>, <<"open_by_customer">>},
                        #{key_prefix => [<<"Ada">>], group_level => 1}).
```

- Guide: [Maintained views](../../docs/guides/design-views.md).
- Design, measurements and limits: [Barrel design templates and WebAssembly views](../../docs/architecture/wasm-views.md).
- Runnable example and benchmark: [receivables](../../docs/architecture/examples/receivables/README.md).

- Rust guests: [`guests/rust`](guests/rust/README.md).
- Over HTTP: the `design_server` profile ([REST guide](../../docs/guides/rest-server.md#designs-and-views)).

The test guests in `test/guests` rebuild with `make -C test/guests` (wasm-tools 1.256.0, Zig 0.17.1, the pinned Rust toolchain for `make -C test/guests rust`).
