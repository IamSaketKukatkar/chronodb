# Changelog

## 0.1.0 (2026-12-25)

First release.

* Codec: Gorilla delta-of-delta timestamps and XOR floats, bit-exact, with a
  strict decoder and per-bucket statistics.
* Storage: write-ahead log with CRC-32 records and fsync per commit, in-memory
  head, immutable blocks with a label index (postings), checkpoints,
  three-level compaction that re-packs chunks, retention, recovery that
  tolerates a torn final record, offline `verify`.
* File layer with two implementations: the real disk, and an in-memory disk
  that models un-synced data loss, directory durability and torn writes.
* Queries: label matchers, raw range reads, `rate`, `increase`,
  `sum/avg/min/max/count/last_over_time`, `quantile_over_time`, and
  `sum/avg/min/max/count by (...)`.
* Harnesses: `codectest`, `crashtest`, `difftest`, and eight planted bugs to
  prove each one can fail.
* Command line: `ingest`, `query`, `series`, `stats`, `flush`, `compact`,
  `verify`, `serve` (loopback only), `measure`, `bench`.
