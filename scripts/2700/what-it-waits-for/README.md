# What a page waits for at a reopening

The probes behind the comments of 31 December on #2700 and #2701. They run beside the scripts one directory up, on a server that `stack.sh` started and `prep.mjs` filled.

- `io.py <dist>/service_worker.js` notes every request and storage read of the worker. `time.mjs <version> <port> <runs>` opens the page and writes `tl-*.json`; `mile.py`, `tl.py`, `stat.py` and `ev.py` read those.
- `exp3.mjs <version> <port> <runs>`: the page keeps the files it has loaded, or asks for them together, against neither.
- `flag.mjs <version> <port> <runs>`: Chromium compiles the worker's code beforehand, against at each function's first call.
- `replay.py` and `rep.mjs`: the reads of the opening before are answered once before the page is let in. `repsum.py` sums up.
- `trial-dialog.patch` (on dialog d22581fe5) and `trial-tonk.patch` (on tonk 75d4ff2df), `trial.py` and `trial.mjs`: a second start in the same process that takes over compiled rules, plans or views. `trialsum.py` sums up. For the trial only: never to be merged.
- `covdist.sh <build> <tonk checkout> <out>` makes a copy of a build whose worker marks each function that is called (`cov.py`). `covrun.mjs <version> <port>` opens the page and writes `cov-*.json`; `covsum.py` and `covgrp.py` say how much code that is and whose, given the same build with names (`data-keep-debug data-wasm-opt-params="-g"` on the worker's link).
- `stack5.sh` and `front.mjs`: the server with the files packed and with the headers they ship with (round C).
- `kept-views-dialog.patch` (on Dialog d22581fe5) and `kept-views-tonk.patch` (on tonk 054e37567): a worker that takes its compiled views over from the last start (#2701). A trial, not to be merged. `keep.py <build>` adds the switch, `keep.mjs` and `keepff.mjs` (Firefox, from `./ff/firefox`, with `puppeteer-core` in `./ff/d`) open the page by turns, `keep2.mjs` only with and without, `keepsum.py` and `pair.py` sum up, and `covkeep.mjs` counts the functions called.
- **The budget of an opening:** `budget-round.sh` opens both builds by turns, plain, with a light trace and with the profiler (`trace.mjs`). `budget.py` puts every millisecond into one place, `samples.py` names the functions from a build with names, `table.py` and `rows.py` print the table. `web1.sh` stamps and packs a build whose names `strip.py` took out.
- **All rows of a head:** `r1.sh` is first visits, joining, reopening and reloading; `r2.sh` is spaces made and opened (`prep2.mjs`), a list of 200 tasks, a tick and a notebook (`pages2.mjs`). `P` has to be set.
