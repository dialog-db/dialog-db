# Steady scrolling: a prototype (#1352)

One web component, `steady-scroll.js`, that shows a window of rows out of a
long list and keeps what the reader sees in place. Not for merging.

- `page.html`, `measure.mjs`: over a made-up list of 10,000 rows, one in
  twenty with a picture that loads late. `node measure.mjs [check…]`;
  `QUERY="&late=60"` answers each window 60 ms late, `&skew=0.05` gives
  counts 5% too high, `&anchor=auto` leaves the browser's own scroll
  anchoring on, and `&rows=1000000` makes the list longer.
- `chat.html`, `chat-measure.mjs`: over a query, the chat of
  `examples/steady_chat`. `node chat-measure.mjs [rows] [worker]`.
- `probe.js`: where the rows are in each painted frame.
- `serve.mjs`: `node serve.mjs 8799`, to look at either page by hand.

The checks need Playwright and its Chromium. The chat needs its wasm:

```sh
cargo build --release -p dialog-html --example steady_chat --features wire \
  --target wasm32-unknown-unknown
wasm-bindgen --target web --out-dir target/steady-chat \
  target/wasm32-unknown-unknown/release/examples/steady_chat.wasm
```

Natively the same example times the steps alone, and any select given to it;
`CHAT_DOC` names another notebook, `chat-four-facts.clj` for one:

```sh
cargo run --release -p dialog-html --example steady_chat --features wire -- 10000
```

## Where the time of a step goes

Written while measuring, not kept in order. Each serves the page itself and
needs the chat built into `target/steady-chat` as above, and `playwright`
where Node finds it.

- `node p95.mjs [rows] [name]`: the parts of the slowest steps.
- `node prof.mjs`: a CPU profile of 200 steps, by crate and function.
- `node gc.mjs`: garbage collection and wasm events in a trace of 100 steps.
- `node control.mjs`: one fixed loop with no Dialog in it, for the noise of
  the machine.
- `BUILDS=<dir> PKG=<repository>/target/steady-chat node frames.mjs`: late
  frames at 60 and 150 pixels a frame, for the builds `<dir>/v-s` and
  `<dir>/v-o3-wopt`, on the page's thread and in a worker. `PKG` is
  replaced by a link to each build.
- `BUILDS=… PKG=… node variant.mjs <rounds> <name>…`: a step by its parts for
  each build named, `<name>+w` in a worker.
