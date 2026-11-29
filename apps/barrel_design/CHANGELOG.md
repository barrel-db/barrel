# Changelog

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.0] - 2026-11-29

First release: views that follow every write of a barrel_docdb database. Needs OTP 29 and barrel_docdb 3.4.

### Added
- Versioned designs whose views select documents with BQL and map them natively or in Wasm (WAT, Zig, Rust).
- Totals with `_sum`, `_count` or a Wasm reducer.
- Paged reads from one snapshot, freshness waits and one deadline per read; views are also a BQL source.
- Upgrades build beside the serving version, and views resume from a checkpoint after a restart.
- Guest code runs under fuel, time and memory limits, within node and database caps.
- Signed publication of designs to nodes that trust the publisher.
