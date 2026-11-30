# Write your first Wasm map in Rust

This guide starts from the invoice map of [Your first view](design-views.md#your-first-view), changes one thing it does, rebuilds it, and checks the result with a preview before it reaches a view. Read it when a view needs logic that document paths cannot express and you want to write that logic in Rust. You need the Barrel repository, Erlang/OTP 29 and rustup.

## Set up the Rust workspace

The workspace in `apps/barrel_design/guests/rust` holds `barrel-v1`, the crate that gives a map its two Barrel functions, and the invoice map in `examples/open-by-customer`. Its toolchain is pinned in `rust-toolchain.toml`:

```sh
# from the repository root
cd apps/barrel_design/guests/rust
rustup toolchain install    # Rust 1.97.1 with the wasm32-unknown-unknown target
cargo build --release
```

The invoice map is now at `target/wasm32-unknown-unknown/release/open_by_customer.wasm`. The workspace's `.cargo/config.toml` gives every module one fixed 64 KiB page of memory, the default limit of a view.

## Read the working map

The view's `fields` list decides what the map can read, and in which slot. The map asks for a field by its position in that list:

| Slot | `fields` entry in the view | In `examples/open-by-customer/src/lib.rs` |
|---|---|---|
| 0 | `{[<<"customer">>], text}` | `field(CUSTOMER, ...)` |
| 1 | `{[<<"due_on">>], text}` | `field(DUE_ON, ...)` |
| 2 | `{[<<"line_cents">>], {array, i64}}` | `field(LINE_CENTS, ...)` |

```rust
const CUSTOMER: u32 = 0;
const DUE_ON: u32 = 1;
const LINE_CENTS: u32 = 2;

let Some(customer) = field(CUSTOMER, &mut customer_buf) else { return };
let Some(due_on) = field(DUE_ON, &mut due_buf) else { return };
let Some(lines) = field(LINE_CENTS, &mut lines_buf) else { return };
```

`field` copies the field into the buffer as CBOR. It returns `None` when the document lacks the field or the field has another type than its `fields` entry, and the map then returns without a row. The map adds up the line amounts in `cents`, builds the key `[customer, due_on]` from the two texts, and calls `emit(key, value)` once. A panic traps: the document gets no rows, and the error is counted in `status/2`.

## Change one behavior

A settled invoice, whose lines add up to zero, owes nothing, and its row adds nothing to a balance. Make the map skip it. In `examples/open-by-customer/src/lib.rs`, add three lines right after `cents` is computed:

```rust
    let cents = i64::try_from(balance).unwrap_or_else(|_| trap());
    // a settled invoice owes nothing: emit no row for it
    if cents == 0 {
        return;
    }
```

Then rebuild, in the workspace:

```sh
cargo build --release
```

## Check it with a preview

Keep the Erlang shell of [Your first view](design-views.md#your-first-view) open: this step reuses its `Open` view and its `Invoice` function. Load the module you built and preview it on Ada's first invoice and on a settled one:

```erlang
{ok, Changed} = file:read_file(os:getenv("BARREL") ++
    "/apps/barrel_design/guests/rust/target/wasm32-unknown-unknown/release/open_by_customer.wasm").
barrel_design:preview({wasm, Changed}, Open,
    [Invoice(<<"inv-102">>, <<"2026-12-01">>, [1250, 750, -200]),
     Invoice(<<"inv-103">>, <<"2026-12-20">>, [500, -500])]).
```

```
{ok,[#{id => <<"inv-102">>,selected => true,
       rows => [#{value => 1800,key => [<<"Ada">>,<<"2026-12-01">>]}]},
     #{id => <<"inv-103">>,selected => true,rows => []}]}
```

Ada's first invoice still gives 1,800, and the settled invoice gives no row. The bundled module gives inv-103 a row with value 0, so the empty `rows` shows that your code ran. (The output comes from a run of these lines.)

## Use it in a view

The changed module has other bytes, so another digest. Install it in a new version of the design, in the same shell:

```erlang
NewDigest = crypto:hash(sha256, Changed).
{ok, #{version := 2, outcome := installed}} = barrel_design:install(Db,
    Design#{version => 2,
            views => #{<<"open_by_customer">> =>
                           Open#{map => #{module => NewDigest, fields => Fields}}}},
    #{NewDigest => Changed}).
```

The view's signature includes the digest, so it builds a new generation from the current documents, and the old one keeps answering until the new one has caught up. See [Release a new version](design-views.md#release-a-new-version).

## Notes

- To go back to the bundled example, run `git restore examples/open-by-customer/src/lib.rs` in the workspace.
- For a map of your own, copy `examples/open-by-customer` to a new directory, rename its package, and add it to `members` in the workspace's `Cargo.toml`.
- A reducer exports `reduce` instead of `map`: see `examples/sum-reduce` and [Total with a Wasm reducer](design-views.md#total-with-a-wasm-reducer).
- The functions a module may import, and the fuel, time and memory limits each call runs under, are in [Limits](design-views.md#limits).
