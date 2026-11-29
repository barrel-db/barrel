//! The receivables map: for an open invoice, the key `[customer,
//! due_on]` and the sum of its line amounts in cents. Field slots: 0 the
//! customer (text), 1 the due date (text), 2 the line amounts (array of
//! integers). A document missing a field emits nothing; a malformed
//! field or a total outside i64 traps. The same rows as the Zig guest.
#![no_std]

use barrel_v1::cbor::{Reader, Writer};
use barrel_v1::{emit, field, trap};

const CUSTOMER: u32 = 0;
const DUE_ON: u32 = 1;
const LINE_CENTS: u32 = 2;
const MAX_LINES: u64 = 64;

#[no_mangle]
pub extern "C" fn map() {
    let mut customer_buf = [0u8; 256];
    let mut due_buf = [0u8; 32];
    // a definite array of up to 64 integers takes at most 2 + 64 * 9 bytes
    let mut lines_buf = [0u8; 2 + 64 * 9];
    let Some(customer) = field(CUSTOMER, &mut customer_buf) else { return };
    let Some(due_on) = field(DUE_ON, &mut due_buf) else { return };
    let Some(lines) = field(LINE_CENTS, &mut lines_buf) else { return };

    let mut r = Reader::new(lines);
    let n = r.array().unwrap_or_else(|| trap());
    if n > MAX_LINES {
        trap()
    }
    let mut balance: i128 = 0;
    for _ in 0..n {
        balance += r.int().unwrap_or_else(|| trap()) as i128;
    }
    if !r.is_empty() {
        trap()
    }
    let cents = i64::try_from(balance).unwrap_or_else(|_| trap());

    // each field is already a complete CBOR text: the array head and the
    // two of them make the composite key
    let mut key_buf = [0u8; 1 + 256 + 32];
    let mut key = Writer::new(&mut key_buf);
    key.array(2).unwrap_or_else(|| trap());
    key.raw(customer).unwrap_or_else(|| trap());
    key.raw(due_on).unwrap_or_else(|| trap());
    let mut value_buf = [0u8; 9];
    let mut value = Writer::new(&mut value_buf);
    value.int(cents).unwrap_or_else(|| trap());
    emit(key.as_bytes(), value.as_bytes());
}
