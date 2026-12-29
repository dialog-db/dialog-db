# What a space written by tonk 0.9.5 (dialog 0.5.0) holds

For #2391. Made with the released command line tool, exported with `tonk export`: one fact a row, `the,of,as,is,cause`. Records and bytes are base58.

- `core.csv`: a new space, which has tonk's `core.yaml` in it.
- `library.csv`: that, with the eight other parts of the library (1d7b904).
- `profile.csv`: a new space with `profile.yaml`.
- `views/`: views from tonk's repository outside the library, a space for each document, only the facts `core.csv` does not have.
- `sample.json`: one view (`prose`), its command with its event, and one notebook. Records are decoded beside their base58. `sample-styles.json`: `hub` and `space`, with styles and embeds.
- `python3 dump.py STORE.csv OUT.json NAME…` makes such a sample.
- `rules-earlier-releases.jsonl`: the 35 rules tonk's library had in releases v0.6.16 to v0.9.4 and that no store here has, one a line: the rule's address, the releases, the rule decoded, and as stored (base58). Each release's library was installed with 0.9.5, so they are in 0.5.0's format. For v0.6.16 and v0.6.17 the names after `the:` had to be quoted first, since 0.9.5 reads them as references otherwise. What those two releases themselves stored is in an earlier format.

**Rules tonk builds in Rust: none** (read on tonk's `main` 1d7b904c0). Every rule it installs, in a space, the account's branch or a session, comes from notation text: its library, or what a person or an agent writes. The one other way is the macro `tonk_macros::claim!`, which nothing calls.

A view has no entity of its own: its facets, bindings and styles are facts of the concept it shows.

| Store | From | Concepts with a view |
|---|---|---|
| `002.csv` | bench/scenarios/targeted-edit/seed.notation | 2 |
| `003.csv` | desktop/examples/checklist.notation | 1 |
| `004.csv` | desktop/examples/dinner-checklist.notation | 1 |
| `006.csv` | desktop/examples/direct-build.notation | 2 |
| `009.csv` | mcp/fixtures/authoring/tasks.notation | 1 |
| `023.csv` | rust/tonk-analyzer/src/analyzer.rs | 1 |
| `026.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `027.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `028.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `029.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `030.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `031.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `032.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `034.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `036.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `037.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `038.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `039.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `040.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `041.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `042.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `045.csv` | rust/tonk-analyzer/src/analyzer/view.rs | 1 |
| `046.csv` | rust/tonk-cli/src/guide-events.md | 1 |
| `047.csv` | rust/tonk-cli/src/guide-events.md | 1 |
| `048.csv` | rust/tonk-cli/src/guide-events.md | 1 |
| `049.csv` | rust/tonk-cli/src/guide-events.md | 1 |
| `050.csv` | rust/tonk-cli/src/guide-events.md | 1 |
| `051.csv` | rust/tonk-cli/src/guide-events.md | 1 |
| `052.csv` | rust/tonk-cli/src/guide-routes.md | 3 |
| `054.csv` | rust/tonk-cli/src/guide-views.md | 1 |
| `061.csv` | rust/tonk-worker/src/router/repository.rs | 1 |
| `062.csv` | rust/tonk-worker/src/router/repository.rs | 1 |
| `065.csv` | rust/tonk-worker/tests/fixtures/core-before-v0.6.16.yaml | 11 |
| `066.csv` | rust/tonk-worker/tests/fixtures/discover/view.yaml | 1 |
| `067.csv` | rust/tonk-worker/tests/fixtures/profile-before-account-views.yaml | 10 |
| `068.csv` | tests/e2e/hosted-agent/fixtures/garden.yaml | 2 |
| `sdesktop.csv` | documents of one file, in order | 1 |
| `sguidesrcexamplemd.csv` | documents of one file, in order | 1 |
| `srusttonkclisrcguideviewsmd.csv` | documents of one file, in order | 1 |
