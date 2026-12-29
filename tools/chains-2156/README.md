# Spaces two releases of tonk wrote, one after the other

For #2156. Each `*.json.zst` is one device's home directory, as a JSON object of
path to content in hex. No release of Dialog 0.6 has opened them. Names, content
and keys were made for this alone, and the keys are public: use them for nothing.

| File | Written by | Then opened and written by |
|---|---|---|
| `v0.6.17-v0.9.5` | tonk v0.6.17: concepts, rules, three items, and a person's "done" on Alpha | tonk v0.9.5 (Dialog 0.5.0): one more item, Delta |
| `v0.7.0-v0.9.5` | tonk v0.7.0: concepts, rules, three items | tonk v0.9.5: the rule "an item starts open", "done" on Alpha, then Delta |

- **Where things lie:** the space is `.local/share/tonk/spaces/garden/main`, named
  `garden`, branch `main`. The peer's keys are in
  `.local/share/dialog/dialog.credential`; its home space is
  `.local/share/dialog/tonk` in the first and `.local/share/dialog/did:key:…` in
  the second. Tonk's own list of spaces names the home as `/mnt/<file's name>`.
- **`rows.json`:** the rows of four concepts, after the first release and after
  v0.9.5, with the relation each field is stored under.
- **"done" over the rule's "open":** v0.9.5 keeps it in the second. In the first it
  is lost already: v0.9.5's own upgrade puts Alpha back to "open".
- **A rename of Alpha in the second**, made with v0.9.5 on a copy (`rename!:` with
  `item:` Alpha and `name: "Alpha two"`): the title is "Alpha two", and "done" goes
  back to "open".
- `mine.yaml`, `rules.yaml`, `data.yaml` and `st.yaml` are what was written, and
  `mk.sh` with `t.sh` how. Tonk's notebook and table are not in them.
