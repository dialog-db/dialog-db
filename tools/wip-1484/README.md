What a second replica knows of a claim written in the notation (#1484,
part 1), on `feat/notation-integration` at c1736e704.

`rust/dialog-notation/tests/zz_claims_1484.rs`: two peers, each with a store
of its own, sync through a local S3 server. It prints a report, each line
starting with `$`, and asserts nothing.

    cargo test -p dialog-notation --features integration-tests \
      --test zz_claims_1484 -- --nocapture --test-threads=1 | grep '\$'

`report.txt` is what it printed.
