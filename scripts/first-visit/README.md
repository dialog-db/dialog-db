# What a first visit needs of tonk's worker (#2579)

Nothing here is built into tonk. The paths are those of the container it ran in.

1. `build-worker.sh TREE NAME` builds the worker as it ships, `mkdist.sh NAME` puts a page around it, `web.mjs` serves it over a link of a given speed.
2. `wasm-split --instrument named.wasm` gives a worker that notes which functions have run. With a line added to `worker.js` that hands the notes out (`/__prof`), `prof.mjs` visits for the first time and saves the notes at each moment. `used.py` says what they come to as sent.
3. `wasm-split --split named.wasm --profile=…` cuts the file. `mkcut.py` makes a page that starts the first file and fetches the second after a time, or never. `cut.mjs` makes the same visit and says which missing functions were called.
4. `firstvisit.mjs` times a first visit, `space.mjs`, `prep.mjs` and `bench.mjs` reads and writes, and `ci.py` compares them round by round.
