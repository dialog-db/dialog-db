`writes-while-waiting.rs`: a durable layer of 3,000 notes and an effect that reads it. One block of the layer is dropped from the store at a time, the peer is opened again, and then: a read of every note, 30 commits that fire the effect, a read, a write into the layer, a read, and a write through a stack opened anew.

A test module of dialog-repository: copy it to `src/repository/branch/zzv.rs`, with `#[cfg(test)] mod zzv;` in `branch.rs`, and run `zz_v` with `--nocapture`. On v0.5.0 put `, cause: None, pick: None` in place of `/*PICK*/`.
