# Tonk 0.6 beside 0.5: joining, reopening, reloading, first visits

The scripts behind round A of the table in dialog-db/dialog-db#2700. They need node with `playwright` and a Chromium, `trunk`, wasm-opt of npm's `binaryen` 134 and python3. No real account and no real space.

    ./build.sh TONK_MAIN_CHECKOUT main       # about half an hour each
    ./build.sh TONK_0.6_CHECKOUT new
    ./round.sh                               # about 35 minutes

Nothing else may run on the machine meanwhile, a compiler least of all. The two builds are visited by turns, each run with a new browser profile.

`sum.py` prints medians and ranges in ms: `first` is joining by a link, `second` the first reopening of the browser, `again` the ones after it, `warm` a reload; `n` and `trips` are requests and round trips until the page is drawn. In `first.out` the columns are run, build (0 = main, 1 = new) and line (1 = 1.6 Mbit/s, 2 = 10, 3 = 50); `drawn` is the number in the table.

The round of 31 December: tonk `main` 78167eab0; tonk `feat/notation-0.6` cc5d5558f merged with `wip/pin-54529e146` 7184052e6, its dialog crates patched to dialog d22581fe5 (`[patch]` in `.cargo/config.toml`).

**Where the time goes** in the opening that starts the worker:

    ./build.sh TONK_CHECKOUT newg names; ./stack.sh newg 8833; node prep.mjs newg 8833; node both.mjs newg 8833
    python3 split.py bo-newg-start-?.json    # the worker's time, each sample counted once
    python3 page.py bo-newg-start-?.json     # worker and page, busy or idle together
    python3 gaps.py bo-newg-start-1.json 12  # where nothing runs for 12 ms or longer
    python3 commits.py bo-newg-start-1.json  # each commit: when, how long, for whom, how much of it reading rules

The build of `main` is called `maing` there: a name that begins with `main` gets 0.5's notation.

`web.mjs`, `lib.mjs` and `firstvisit.mjs` are from `wip/2389-pages`.

`no-commit-at-start.patch` (on tonk cc5d5558f) leaves out the commit that tonk makes at every start where its two records are there. It wasn't taken: the worker is ready 0.16 s earlier, but the page is drawn no earlier, since the next commits then read the rules that this one read.
