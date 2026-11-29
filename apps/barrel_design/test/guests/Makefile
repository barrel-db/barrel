# Rebuilds the committed .wasm fixtures. wasm-tools 1.256.0 for WAT,
# Zig 0.17.1 for the receivables guest (sources in the example), the
# Rust toolchain pinned in guests/rust for the Rust guests (`make rust').
WASM_TOOLS ?= wasm-tools
ZIG ?= zig
EXAMPLE := ../../../../docs/architecture/examples/receivables
WAT := by_customer counter loop fanout dup

all: $(addsuffix .wasm,$(WAT)) open_by_customer.wasm rust

%.wasm: %.wat
	$(WASM_TOOLS) parse $< -o $@

open_by_customer.wasm: $(EXAMPLE)/open_by_customer.zig $(EXAMPLE)/invoice.zig
	$(ZIG) build-exe $(EXAMPLE)/open_by_customer.zig -target wasm32-freestanding -O ReleaseSmall \
	  -fno-entry --export=map --stack 16384 --initial-memory=65536 --max-memory=65536 \
	  --cache-dir /tmp/barrel-design-zig-cache -femit-bin=$@

# Paths are remapped, so the bytes do not depend on where the tree is.
RUST := $(abspath ../../guests/rust)
RUST_OUT := $(RUST)/target/wasm32-unknown-unknown/release

.PHONY: rust
rust:
	cd $(RUST) && cargo build --release \
	  --config 'target.wasm32-unknown-unknown.rustflags=["--remap-path-prefix=$(RUST)=/barrel-v1"]'
	cp $(RUST_OUT)/open_by_customer.wasm rust_open_by_customer.wasm
	cp $(RUST_OUT)/sum_reduce.wasm rust_sum_reduce.wasm
