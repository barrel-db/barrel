//! Guest bindings for barrel_design's `barrel_v1` ABI.
//!
//! A map reads typed fields of the document with [`field`] and stages
//! rows with [`emit`]; a reducer reads its batch with [`input`] and gives
//! its result to [`output`], exactly once. Keys, values and batches are
//! CBOR in the subset [`cbor`] reads and writes: integers, UTF-8 texts,
//! booleans, null and definite arrays. Nothing here allocates.
#![no_std]

pub mod cbor;

mod host {
    #[link(wasm_import_module = "barrel_v1")]
    extern "C" {
        pub fn field(slot: u32, dest: *mut u8, capacity: u32) -> i32;
        pub fn emit(key: *const u8, key_len: u32, value: *const u8, value_len: u32);
        pub fn input(dest: *mut u8, capacity: u32) -> i32;
        pub fn output(ptr: *const u8, len: u32);
    }
}

/// The CBOR of field `slot`, copied into `buf`, or `None` when the
/// document lacks the field or holds another type there. A value larger
/// than `buf` makes the host trap.
pub fn field(slot: u32, buf: &mut [u8]) -> Option<&[u8]> {
    let n = unsafe { host::field(slot, buf.as_mut_ptr(), buf.len() as u32) };
    if n < 0 {
        return None;
    }
    let n = n as usize;
    if n > buf.len() {
        trap()
    }
    Some(&buf[..n])
}

/// Stage one row: a CBOR key and a CBOR value of the view's types.
pub fn emit(key: &[u8], value: &[u8]) {
    unsafe { host::emit(key.as_ptr(), key.len() as u32, value.as_ptr(), value.len() as u32) }
}

/// A reducer's batch, a CBOR array of values (or of partial results when
/// rereducing), copied into `buf`.
pub fn input(buf: &mut [u8]) -> &[u8] {
    let n = unsafe { host::input(buf.as_mut_ptr(), buf.len() as u32) };
    if n < 0 || n as usize > buf.len() {
        trap()
    }
    &buf[..n as usize]
}

/// A reducer's result, CBOR of the reducer's value type.
pub fn output(value: &[u8]) {
    unsafe { host::output(value.as_ptr(), value.len() as u32) }
}

/// Stop the call: its rows or result are discarded.
pub fn trap() -> ! {
    core::arch::wasm32::unreachable()
}

#[cfg(feature = "panic-handler")]
#[panic_handler]
fn panic(_: &core::panic::PanicInfo) -> ! {
    trap()
}
