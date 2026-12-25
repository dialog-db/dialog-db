# One replica on disk, played by 0.5.0 and then by 0.6

For #1684. `play.rs` plays `SCRIPT`, steps separated by `;`, on replicas kept
under `OUT`, `a` and `b`, which sync through a filesystem remote. Built in a
checkout of each release (`build.sh`), one writes the store and the other goes on
with it. The remote's address is an absolute path, so play at the same `OUT`.

    ./build.sh ../v0.5.0 old play-old; ./build.sh ../dialog-db new play-new
    OUT=$PWD/live SCRIPT="rules a labels echoes alias; write a user/name user:ann Ann; write a out/label user:ann Edited; push a; pull b" ./play-old --nocapture
    OUT=$PWD/live SCRIPT="write a user/name user:dan Dan; upgrade a; show a" ./play-new --nocapture

Steps: `rules`, `layer` (rules into a durable layer), `write`, `stacked` (a write
through a stack), `push`, `pull`, `upgrade`, `show`, `ask`. `ALONE=1` sets up no
remote. Each checkout needs a target directory of its own.
