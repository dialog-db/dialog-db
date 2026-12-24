# Measuring tools of #1212 and #1387

Not for merging. `dialog-repository`'s `helpers::Counting` here also counts
round trips, blocks fetched and their bytes.

- `cargo run --release --manifest-path tools/trips/Cargo.toml -- 100 1000`:
  round trips/blocks of a commit and of the first read after it, on a fresh
  replica over a remote holding that many rules. `AHEAD=1` leaves read-ahead
  on. To measure another revision, merge or cherry-pick this branch there.
- `tools/race.sh 10000 32`: runs the racing writers test of #1387 that many
  times, 32 at once, and prints how many failed.
