A disposable space for looking at a moved issue (#2389, #2391). Not for merging.

- `issues.sh`, `issues.yaml`: make the space with the released tonk 0.9.5.
- `issues-0.9.5.json.zst`: the space as 0.9.5 left it.
- `issues-moved.json.zst`: the same after the move, by the converter at 74634fbaa
  with tonk's library at e6b549c6 and `patches/names-and-cells.patch` of 8485a5ea7.
  It has one fact more, an `app.example/title` on `id:an-edit`, which the
  tool that moves it writes to time an edit.

Each `.json.zst` is a JSON object of file path to hex, as the stores of
`rust/tonk-migration/tests/stores`: `peer.credential`, a throwaway account that
owns nothing else, and the space's directory under `moved/`.
