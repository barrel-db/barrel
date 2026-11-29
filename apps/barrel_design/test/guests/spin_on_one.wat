;; Emits (id, 1) for each document, except the one whose id is "1": its
;; call never returns, so it ends by its timeout_ms long before its fuel.
(module
  (import "barrel_v1" "field" (func $field (param i32 i32 i32) (result i32)))
  (import "barrel_v1" "emit" (func $emit (param i32 i32 i32 i32)))
  (memory (export "memory") 1 1)
  (func (export "map") (local $len i32)
    ;; field 0, the id, as CBOR text at offset 0
    (local.set $len (call $field (i32.const 0) (i32.const 0) (i32.const 64)))
    (if (i32.lt_s (local.get $len) (i32.const 0)) (then return))
    ;; CBOR text "1" is the bytes 0x61 0x31
    (if (i32.and (i32.eq (local.get $len) (i32.const 2))
                 (i32.eq (i32.load16_u (i32.const 0)) (i32.const 0x3161)))
      (then (loop $spin (br $spin))))
    ;; value 1, CBOR 0x01, at offset 100
    (i32.store8 (i32.const 100) (i32.const 1))
    (call $emit (i32.const 0) (local.get $len) (i32.const 100) (i32.const 1))))
