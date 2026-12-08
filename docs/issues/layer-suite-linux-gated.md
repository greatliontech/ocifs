# The layer extraction oracle runs on linux alone

`internal/layer`'s three oracle-free property tests (`property_test.go`:
marker-order independence, single-layer round trip, and escape
rejection) now run on every platform alongside `unify_test.go`. The
filesystem extraction oracle (`oracle_test.go`, including
`TestPropertyOracle`) remains linux-gated because it constructs FIFO
entries with `mkfifo` and relies on linux symlink permission semantics.

Lands: when the oracle builds its FIFO cases without `mkfifo` (or gates
the FIFO/mode sub-cases alone) and runs on darwin and windows, or when
its linux-only platform cap is explicitly accepted.
