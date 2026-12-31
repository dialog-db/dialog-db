# What a first visit needs of tonk's worker (#2579)

Nothing here is built into tonk. The paths are those of the container it ran in.

1. `build-worker.sh TREE NAME` builds the worker as it ships, `mkdist.sh NAME` puts a page around it, `web.mjs` serves it over a link of a given speed.
2. `wasm-split --instrument named.wasm` gives a worker that notes which functions have run. `mkprof.py` has its `worker.js` hand the notes out (`/__prof`), `prof.mjs` visits for the first time and saves the notes at each moment. `used.py` says what they come to as sent.
3. `wasm-split --split named.wasm --profile=…` cuts the file. `mkcut.py` makes a page that starts the first file and fetches the second after a time, or never. `cut.mjs` makes the same visit and says which missing functions were called.
4. `firstvisit.mjs` times a first visit, `space.mjs`, `prep.mjs` and `bench.mjs` reads and writes, and `ci.py` compares them round by round.

For the review of #2592 (compiled code kept between starts): `mkrev.py` makes the pages with and without the patch, `webs.mjs` serves them, `rel2.mjs` releases one after another under open tabs, `disk.sh` runs Chromium on a small disk that is nearly full, `writes.mjs` counts what each start writes, `initfail.mjs` fails a start, `ff.mjs` and `wk.mjs` drive Firefox and WebKitGTK, and `only-if-cached.mjs` serves a page that asks for a file that was never fetched.

Functions compiled more than once: `join2.sh` builds the worker with and without one commit of dialog, `copies.py` lists the source functions with the most copies and bytes, `leave30.py` says what the file is as sent with one copy of each, and `leavesum.py` the same for kinds of functions.

A first visit without what it does not need: `0001-…patch` (fonts and styles) and `0002-…patch` (PostHog) are for tonk 1cb4e5ab1c, `git am` applies them. `three.sh` builds the page without them, with the first and with both. `page6a.sh` builds the page with it and without, `visits.sh` makes the visits by turns, `upg.mjs` updates an open tonk to the patched one. `noconv.sh` builds the worker without the converter's entry, `partsent.py` weighs its parts as sent.

`e2e-build.sh` and `e2e.sh DIST` run tonk's end-to-end suite without Nix: `tonk-ui-test-server` is the launcher of tonk's `flake.nix` with this container's Caddy. `back.mjs` replaces the page during a first visit, `snip.mjs` after it (#2786 and the issue it names).

`0003-…patch` is a fix, not a saving: the page keeps showing the account until a
sign-out or a deletion reloads it. It applies with or without the other two.
