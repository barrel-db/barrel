//! A reducer that sums its batch: values and partial sums alike, so the
//! same function serves both calls. A total outside i64 traps.
#![no_std]

use barrel_v1::cbor::{Reader, Writer};
use barrel_v1::{input, output, trap};

// max_reduce_bytes' default: the batch never exceeds it
static mut BATCH: [u8; 16384] = [0; 16384];

#[no_mangle]
pub extern "C" fn reduce(_rereduce: i32) {
    let buf = unsafe { &mut *core::ptr::addr_of_mut!(BATCH) };
    let mut r = Reader::new(input(buf));
    let n = r.array().unwrap_or_else(|| trap());
    let mut total: i128 = 0;
    for _ in 0..n {
        total += r.int().unwrap_or_else(|| trap()) as i128;
    }
    let total = i64::try_from(total).unwrap_or_else(|_| trap());
    let mut out_buf = [0u8; 9];
    let mut out = Writer::new(&mut out_buf);
    out.int(total).unwrap_or_else(|| trap());
    output(out.as_bytes());
}
