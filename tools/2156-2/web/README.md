# A store 0.5.0 wrote in a browser, migrated in a browser

0.5.0 itself writes the store: its wasm build and that of the release under
review are served from one origin to one browser profile, and take turns, each
in a page of its own. Run at 4caa5ab8a (`wip/2156-joined`).

## How to run

Take a checkout of `v0.5.0` (`old`) and one of the release (`new`), each with a
target directory of its own, and in each:

1. apply `old.patch` or `new.patch` (dev-dependencies and the example target);
2. copy `device.rs` to `rust/dialog-remote-fs/examples/` and to its `tests/`,
   without the lines that end in `//new` (in `old`) or `//old` (in `new`), and
   without the marker itself: `grep -v '//new$' device.rs | sed 's, *//old$,,'`;
3. `cargo build --target wasm32-unknown-unknown -p dialog-remote-fs --example device`;
4. `wbg-pool codegen <target>/wasm32-unknown-unknown/debug/examples/device.wasm <here>/site/old`
   (or `site/new`).

Then, with Playwright and its Chromium:

    node same.js                 # the story; OLD and NEW name the native test
                                 # binaries (`cargo test … --test device`), and
                                 # each answer is compared with theirs
    node closed.js 400 900 6 30  # a page closed after 400 to 900 ms, then 30
                                 # races of two tabs over one store

`WebSpace` (IndexedDB) is what it keeps stores in. For OPFS read `WebOpfsSpace`,
and `Storage::<Kept>::new()` for `default()`.
