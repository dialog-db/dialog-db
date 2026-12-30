# Scripts behind the page measurements of #2389, #2539 and #2544

They need node with `playwright` and a Chromium. No account, no real space.

**A tonk to look at**, either:
- a debug one: `./serve.sh TONK_TREE PORT RUN_DIR` (starts `tonk-access-local` and `trunk serve`), or
- a release one: `./build.sh TONK_TREE DIST`, then in the tree `cargo run --bin tonk-access-local --features helpers`,
  which prints `ACCESS_SERVICE_URL=...`, then `node web.mjs PORT[:MBIT:MS][,…] DIST ACCESS_SERVICE_URL`.
  `slow` is 1.6 Mbit/s and 100 ms for every file. `NET=zstd` sends as tonk.network does today, `NET=packed` as a 0.6 deployment does.
  `build.sh` needs wasm-opt of npm's `binaryen` 134; Debian's 108 breaks the programs.

**#2544, letters after Enter:**

    node space.mjs http://localhost:PORT DIR          # a new person makes one space; the browser's state is DIR/state
    node letters.mjs http://localhost:PORT DIR/state 0   # "Harvest", Enter, 0 ms, "First row"; prints what stands after a reload

**First and second visit:** `node firstvisit.mjs http://localhost:PORT STATE` (an empty profile each time), `node window.mjs http://localhost:PORT DIR`.

**What the program's size is made of:** optimize it with `wasm-opt -Oz -g` as `opt/named.opt.wasm`, run `ceil.py`, then `what.py`:
it empties a group of functions and compresses the rest as it is sent.

`three.sh` visits three builds for the first time at three speeds by turns: `web.mjs`
serves build N at `90N1:1.6:100,90N2:10:40,90N3:50:20`. `big.mjs BASE DIR` writes 2,000
issues of five facts into the space that `space.mjs` made in DIR, and opens it four times.
