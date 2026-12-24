# The chat demo as a page of its own

`index.html` is the page that was shown as a demo on 2026-12-23: the chat of
`../chat.clj` over 10,000 messages, with the database in a worker and a window
of 64 rows that follows the scroll position. It has no server.

To build it, from the repository's root:

```sh
cargo build -p dialog-html --example steady_chat --release --target wasm32-unknown-unknown
wasm-bindgen --target web --no-typescript --out-dir site-out/pkg \
  target/wasm32-unknown-unknown/release/examples/steady_chat.wasm
cp rust/dialog-html/examples/steady_chat/site/{index.html,chat-worker.js} site-out/
cp rust/dialog-html/src/applier.js rust/dialog-html/spike/steady-scrolling/steady-scroll.js site-out/
```

`wasm-bindgen` has to be the version that `Cargo.lock` names.

Then serve `site-out` over HTTP and open it. The page also links the sources
it was built from; copy `../chat.clj`, `../chat.rs` and `../main.rs` to
`site-out/source/` with `.txt` added to their names.

This branch is a trial merge of #1360 (`perf/moved-window`) with integration
of that day. It is kept for the demo and is not to be merged; what M3 ships
is tracked in #1218 and #1352.
