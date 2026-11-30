# barrel_design

Ada has two open invoices. A billing dashboard needs to show both, in due-date order, and tell her how much she owes. With barrel_design, you define that list once, as a view. Barrel updates it in the background as invoices change.

In the walkthrough, you'll list Ada's invoices, see that she owes 2,550 cents, and mark the 1,800-cent invoice paid. Then you'll ask Barrel to wait until the view includes that payment and see her new balance of 750 cents.

Start with [Your first view](https://github.com/barrel-db/barrel/blob/main/docs/guides/design-views.md#your-first-view). It runs from an empty shell and needs no Wasm toolchain.

A design is a named, versioned collection of views installed in a barrel_docdb database. Each view selects documents with a BQL condition and turns each one into ordered key/value rows, from document paths or from a WebAssembly map, totalled with `_sum`, `_count` or a Wasm reducer at read time. Use it when an application asks for the same categorized lists and totals over and over. Designs can be published to other nodes as signed statements that each node admits under its own trust policy.

barrel_design needs Erlang/OTP 29 (its runtime, erlang_wasm 0.14.0, requires it). Add it next to barrel_docdb:

```erlang
%% rebar.config
{deps, [{barrel_docdb, "~> 3.4"}, {barrel_design, "~> 0.1"}]}.
```

In the Barrel repository, build and test it from the root:

```sh
# from the repository root
rebar3 as design compile
rebar3 as design ct --dir apps/barrel_design/test
```

Optionally, try a Wasm map on sample documents without installing anything. In a shell started from the repository root:

```erlang
%% from the repository root
{ok, _} = application:ensure_all_started(barrel_design),
View = #{select => <<"SELECT * FROM db WHERE type = 'sale'">>,
         map => #{fields => [{[<<"customer">>], text}, {[<<"cents">>], i64}]},
         key => #{type => text}, value => #{type => i64}, reduce => '_sum'},
{ok, Wat} = file:read_file("apps/barrel_design/test/guests/by_customer.wat"),
{ok, [#{id := <<"a">>, rows := [#{key := <<"Ada">>, value := 1250}]}] = Results} =
    barrel_design:preview({wat, Wat}, View,
        [#{<<"id">> => <<"a">>, <<"type">> => <<"sale">>,
           <<"customer">> => <<"Ada">>, <<"cents">> => 1250}]).
```

- Guide: [Maintained views](https://github.com/barrel-db/barrel/blob/main/docs/guides/design-views.md).
- Design, measurements and limits: [How barrel_design works](https://github.com/barrel-db/barrel/blob/main/docs/architecture/wasm-views.md).
- Runnable example and benchmark: [receivables](https://github.com/barrel-db/barrel/blob/main/docs/architecture/examples/receivables/README.md).

- Rust guests: [`guests/rust`](https://github.com/barrel-db/barrel/blob/main/apps/barrel_design/guests/rust/README.md).
- Over HTTP: the `design_server` profile ([REST guide](https://github.com/barrel-db/barrel/blob/main/docs/guides/rest-server.md#designs-and-views)).

The test guests in `test/guests` rebuild, from the repository root, with `make -C apps/barrel_design/test/guests` (wasm-tools 1.256.0, Zig 0.17.1, the pinned Rust toolchain for `make -C apps/barrel_design/test/guests rust`).
