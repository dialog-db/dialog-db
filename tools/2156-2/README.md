# The programs of the second review of #2156, at 8d35766af

Not for landing. Nothing here changes what the pull request does: the branch
is its head with test modules (`zz_first.rs`, `zz_second.rs`) and these tools.

## How to run

A device on 0.5.0 is a process of the real release. Build it once:

    git worktree add ../v050 v0.5.0
    git -C ../v050 apply $PWD/tools/2156-2/v0.5.0.patch
    cp tools/2156-2/player_for_v0.5.0.rs ../v050/rust/dialog-remote-fs/tests/player.rs
    (cd ../v050 && cargo test -p dialog-remote-fs --test player --no-run)

Give each checkout a `CARGO_TARGET_DIR` of its own: cargo takes two worktrees
of one version for the same packages, and hands one the other's build.

Then, here, with `OLD_PLAYER` the path of the binary that built:

    export OLD_PLAYER=… RUST_MIN_STACK=16777216
    cargo test -p dialog-repository --lib zz_ -- --nocapture --test-threads 2

On 16 GB the test binary of `dialog-repository` builds with
`CARGO_INCREMENTAL=0`, `-j 2` and
`--config 'profile.dev.debug=0' --config 'profile.dev.package.dialog-repository.opt-level=0'`.
`python3 tools/2156-2/slim.py <checkout>` leaves out the unit tests the
programs do not need, and it builds in two minutes. It changes the checkout.
Without optimisation the four `long_rule_tests` overflow their stack.

| Test | What it plays |
| --- | --- |
| `zz_first::*` | the first review's programs. `ZSTEP=1` for every point a process can end at |
| `zz_real_devices` | R1: random programs of two and three devices, on 0.5.0 until each migrates. `FIRST`, `RUNS`, `THREADS`; `LOOSE=1` edits labels other devices have yet to run their rules over |
| `zz_old_goes_on` | R2: one device migrated, the other goes on on 0.5.0 |
| `zz_waits_are_passed_on` | R3: a local branch made from one that waits |
| `zz_a_commit_races_the_pull` | R4: a commit through one handle beside a pull through another |
| `zz_layers` | R5: the layers of a stack |
| `zz_back_and_forth` | R6: 0.5.0 and this release by turns on one replica; `PERSONA=1` for R11 |
| `zz_taken_back_after`, `_control` | R8: a value taken back on 0.5.0 after the migration |
| `zz_a_reference_under_a_later_value` | R9: what the guard over a carried reference is for |
| `zz_killed` | R10: SIGKILL at `KILLS` moments |

`web/` migrates a store 0.5.0 wrote in a browser; see its README.

## Round trips

`trips.rs` goes to `rust/dialog-remote-fs/tests/` of each checkout, with
`MIGRATE` read as `migrate` here and `upgrade_rules` before #2156, `tempfile`
among the dev-dependencies, and `Pick::Last` read as `Cardinality::One` after
0.5.0. The spaces are what the player leaves in `OUT=<dir>/<rules>`:

    library a <rules>
    write a plain/note id:one first
    push a

## Guards

`mutate.py <checkout>` gives 59 guards a switch, `mutate_tree.py` five more in
the search tree; `ZZ_OUT=<n>` takes guard n out. `reach.py` notes which tests
reach which, `reached.py` runs those with the guard out, `differ.py` compares
what the programs above answer. `guards.txt` is the first pass.

`joined/` holds the programs over `wip/2156-joined` (4caa5ab8a): `zz_third.rs` goes to
`branch/malformed_tests/` and needs `mod zz_third;` in `malformed_tests.rs` and
`Replica::reopen` visible to it; `look_up.rs` goes into the tests of `hitchhiker.rs`.
