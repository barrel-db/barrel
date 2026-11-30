# barrel_design

Ada has two open invoices. A billing dashboard needs to show both, in due-date order, and tell her how much she owes. With barrel_design, you define that list once, as a view. Barrel updates it in the background as invoices change.

In the walkthrough, you'll list Ada's invoices, see that she owes 2,550 cents, and mark the 1,800-cent invoice paid. Then you'll ask Barrel to wait until the view includes that payment and see her new balance of 750 cents.

Start with [Your first view](https://github.com/barrel-db/barrel/blob/main/docs/guides/design-views.md#your-first-view).

barrel_design requires Erlang/OTP 29 and uses erlang_wasm to run WebAssembly functions. Rebar fetches the runtime when you build barrel_design, and starting the application starts the runtime too. The first example uses a compiled invoice function included in the repository. You'll need a Rust or Zig toolchain only if you choose to build a function in that language.

A design is a named, versioned collection of views installed in a barrel_docdb database. Each view selects documents with a BQL condition and turns each one into ordered key/value rows, from document paths or from a WebAssembly map, totalled with `_sum`, `_count` or a Wasm reducer at read time. Use it when an application asks for the same categorized lists and totals over and over. Designs can be published to other nodes as signed statements that each node admits under its own trust policy.

Add it next to barrel_docdb:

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

Optionally, run the invoice function on one invoice without installing anything. In a shell started from the repository root:

```erlang
%% from the repository root
{ok, _} = application:ensure_all_started(barrel_design),
{ok, Wasm} = file:read_file("apps/barrel_design/test/guests/rust_open_by_customer.wasm"),
Open = #{select => <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>,
         map => #{fields => [{[<<"customer">>], text}, {[<<"due_on">>], text},
                             {[<<"line_cents">>], {array, i64}}]},
         key => [#{type => text, category => true}, #{type => text}],
         value => #{type => i64}, reduce => '_sum'},
{ok, [#{id := <<"inv-102">>, rows := [#{key := [<<"Ada">>, <<"2026-12-01">>], value := 1800}]}]} =
    barrel_design:preview({wasm, Wasm}, Open,
        [#{<<"id">> => <<"inv-102">>, <<"type">> => <<"invoice">>, <<"status">> => <<"open">>,
           <<"customer">> => <<"Ada">>, <<"due_on">> => <<"2026-12-01">>,
           <<"line_cents">> => [1250, 750, -200]}]).
```

- Guide: [Maintained views](https://github.com/barrel-db/barrel/blob/main/docs/guides/design-views.md).
- Write a map: [Write your first Wasm map in Rust](https://github.com/barrel-db/barrel/blob/main/docs/guides/wasm-map-rust.md).
- Design, measurements and limits: [How barrel_design works](https://github.com/barrel-db/barrel/blob/main/docs/architecture/wasm-views.md).
- Runnable example and benchmark: [receivables](https://github.com/barrel-db/barrel/blob/main/docs/architecture/examples/receivables/README.md).

- Rust guests: [`guests/rust`](https://github.com/barrel-db/barrel/blob/main/apps/barrel_design/guests/rust/README.md).
- Over HTTP: the `design_server` profile ([REST guide](https://github.com/barrel-db/barrel/blob/main/docs/guides/rest-server.md#designs-and-views)).

The test guests in `test/guests` rebuild, from the repository root, with `make -C apps/barrel_design/test/guests` (wasm-tools 1.256.0, Zig 0.17.1, the pinned Rust toolchain for `make -C apps/barrel_design/test/guests rust`).
