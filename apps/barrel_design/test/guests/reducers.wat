;; One module, both roles. `map' emits (customer, cents) from slot 0
;; (text) and slot 1 (i64). Reducers read their batch, a CBOR array of
;; integers, with `input' and give one CBOR integer to `output':
;;   reduce  the sum;            max     the largest;
;;   first   the first value;    count   how many items it was given
;;                                       (wrong once partials combine).
;; Faulty exports for the traps: map_output (a map calling output),
;; reduce_field (a reducer calling field), no_output, twice.
(module
  (import "barrel_v1" "field" (func $field (param i32 i32 i32) (result i32)))
  (import "barrel_v1" "emit" (func $emit (param i32 i32 i32 i32)))
  (import "barrel_v1" "input" (func $input (param i32 i32) (result i32)))
  (import "barrel_v1" "output" (func $output (param i32 i32)))
  (memory (export "memory") 1 1)
  (global $pos (mut i32) (i32.const 0))

  (func (export "map") (local $key i32) (local $value i32)
    (local.set $key (call $field (i32.const 0) (i32.const 0) (i32.const 1024)))
    (if (i32.lt_s (local.get $key) (i32.const 0)) (then return))
    (local.set $value (call $field (i32.const 1) (i32.const 1024) (i32.const 16)))
    (if (i32.ge_s (local.get $value) (i32.const 0))
      (then (call $emit (i32.const 0) (local.get $key)
                        (i32.const 1024) (local.get $value)))))

  (func (export "map_output")
    (call $output (i32.const 0) (i32.const 1)))

  ;; the byte at $pos, advancing
  (func $byte (result i32) (local $b i32)
    (local.set $b (i32.load8_u (global.get $pos)))
    (global.set $pos (i32.add (global.get $pos) (i32.const 1)))
    (local.get $b))

  ;; the argument of a head whose low five bits are $info
  (func $arg (param $info i32) (result i64) (local $n i32) (local $v i64)
    (if (i32.lt_u (local.get $info) (i32.const 24))
      (then (return (i64.extend_i32_u (local.get $info)))))
    (local.set $n (i32.shl (i32.const 1) (i32.sub (local.get $info) (i32.const 24))))
    (block $done
      (loop $next
        (br_if $done (i32.eqz (local.get $n)))
        (local.set $v (i64.or (i64.shl (local.get $v) (i64.const 8))
                              (i64.extend_i32_u (call $byte))))
        (local.set $n (i32.sub (local.get $n) (i32.const 1)))
        (br $next)))
    (local.get $v))

  ;; the integer item at $pos
  (func $int (result i64) (local $h i32) (local $a i64)
    (local.set $h (call $byte))
    (local.set $a (call $arg (i32.and (local.get $h) (i32.const 31))))
    (if (result i64) (i32.eq (i32.shr_u (local.get $h) (i32.const 5)) (i32.const 1))
      (then (i64.sub (i64.const -1) (local.get $a)))
      (else (local.get $a))))

  ;; copies the batch to offset 0; its item count, $pos at the first item
  (func $open (result i32) (local $h i32)
    (drop (call $input (i32.const 0) (i32.const 32768)))
    (global.set $pos (i32.const 0))
    (local.set $h (call $byte))
    (i32.wrap_i64 (call $arg (i32.and (local.get $h) (i32.const 31)))))

  ;; writes $v as a shortest CBOR integer at 32768 and outputs it
  (func $out (param $v i64) (local $m i32) (local $a i64) (local $n i32) (local $i i32)
    (if (i64.lt_s (local.get $v) (i64.const 0))
      (then (local.set $m (i32.const 32))
            (local.set $a (i64.sub (i64.const -1) (local.get $v))))
      (else (local.set $a (local.get $v))))
    (if (i64.lt_u (local.get $a) (i64.const 24))
      (then
        (i32.store8 (i32.const 32768) (i32.or (local.get $m) (i32.wrap_i64 (local.get $a))))
        (call $output (i32.const 32768) (i32.const 1))
        (return)))
    (local.set $n (i32.const 8))
    (if (i64.lt_u (local.get $a) (i64.const 4294967296)) (then (local.set $n (i32.const 4))))
    (if (i64.lt_u (local.get $a) (i64.const 65536)) (then (local.set $n (i32.const 2))))
    (if (i64.lt_u (local.get $a) (i64.const 256)) (then (local.set $n (i32.const 1))))
    (i32.store8 (i32.const 32768)
                (i32.or (local.get $m) (i32.add (i32.const 24) (i32.ctz (local.get $n)))))
    (local.set $i (local.get $n))
    (block $done
      (loop $next
        (br_if $done (i32.eqz (local.get $i)))
        (i32.store8 (i32.add (i32.const 32768) (local.get $i)) (i32.wrap_i64 (local.get $a)))
        (local.set $a (i64.shr_u (local.get $a) (i64.const 8)))
        (local.set $i (i32.sub (local.get $i) (i32.const 1)))
        (br $next)))
    (call $output (i32.const 32768) (i32.add (local.get $n) (i32.const 1))))

  (func (export "reduce") (param $rereduce i32) (local $n i32) (local $s i64)
    (local.set $n (call $open))
    (block $done
      (loop $next
        (br_if $done (i32.eqz (local.get $n)))
        (local.set $s (i64.add (local.get $s) (call $int)))
        (local.set $n (i32.sub (local.get $n) (i32.const 1)))
        (br $next)))
    (call $out (local.get $s)))

  (func (export "max") (param $rereduce i32) (local $n i32) (local $m i64) (local $v i64)
    (local.set $n (call $open))
    (local.set $m (i64.const -9223372036854775808))
    (block $done
      (loop $next
        (br_if $done (i32.eqz (local.get $n)))
        (local.set $v (call $int))
        (if (i64.gt_s (local.get $v) (local.get $m)) (then (local.set $m (local.get $v))))
        (local.set $n (i32.sub (local.get $n) (i32.const 1)))
        (br $next)))
    (call $out (local.get $m)))

  (func (export "first") (param $rereduce i32)
    (drop (call $open))
    (call $out (call $int)))

  (func (export "count") (param $rereduce i32)
    (call $out (i64.extend_i32_u (call $open))))

  (func (export "reduce_field") (param $rereduce i32)
    (drop (call $field (i32.const 0) (i32.const 0) (i32.const 16))))

  (func (export "no_output") (param $rereduce i32))

  (func (export "twice") (param $rereduce i32)
    (call $out (i64.const 1))
    (call $out (i64.const 2))))
