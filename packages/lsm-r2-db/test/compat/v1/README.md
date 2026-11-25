# Frozen v1 core (compatibility fixture)

A verbatim copy of `src/core/` at commit 34d8e8e, the last commit before the
D8 sorted-run format. Compatibility tests run this real prior code (writer,
chain loader, decoders, SnapshotReader, compactor) against stores written by
the current code. Do not edit these files: they stand in for already-deployed
binaries that cannot change.
