# Rust guests for barrel_design

This workspace holds `barrel-v1`, a `no_std` crate for writing barrel_design maps and reducers in Rust, and two examples. Use it when you want a Wasm guest written in Rust instead of WAT or Zig. [Write your first Wasm map in Rust](../../../../docs/guides/wasm-map-rust.md) walks through changing and rebuilding the invoice example.

## Build

The toolchain is pinned in `rust-toolchain.toml`. `.cargo/config.toml` gives each guest one fixed 64 KiB page and a 16 KiB stack.

```sh
rustup toolchain install          # in this directory
make -C ../../test/guests rust    # builds both examples and refreshes the test fixtures
```

The build remaps the workspace path, so the bytes, and therefore the module digests, do not depend on where the tree is.

## Write a map

```rust
#![no_std]
use barrel_v1::cbor::Writer;
use barrel_v1::{emit, field};

#[no_mangle]
pub extern "C" fn map() {
    let mut buf = [0u8; 256];
    let Some(customer) = field(0, &mut buf) else { return };  // slot 0: a text field
    let mut value = [0u8; 9];
    let mut w = Writer::new(&mut value);
    w.int(1).unwrap();
    emit(customer, w.as_bytes());  // the field's CBOR is already a valid key
}
```

## Write a reducer

A reducer exports `reduce(rereduce: i32)`. It reads its batch with `input` (a CBOR array of values, or of partial results when `rereduce` is 1) and calls `output` once. See `examples/sum-reduce`.

## Notes

- Install the `.wasm` with `barrel_design:install/3`; its digest is the SHA-256 of the file.
- A panic traps: the call's rows or result are discarded.
- `examples/open-by-customer` emits the same rows as the Zig receivables guest.
