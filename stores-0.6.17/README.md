# A space tonk v0.6.17 wrote, with its rules in the format of that time

For dialog-db #1630 and #2036: does an older rule still run in tonk 0.9.5 (dialog 0.5.0)?

**Yes, by being rewritten.** The first query or write by 0.9.5 moves the space: "re-installed
27 rule(s) under their current identity". After it the 27 old addresses are gone and 27 new
ones are there, all in format 3. An export alone rewrites nothing. tonk's worker makes the
same call when it opens a space (read, `router/query.rs`, not run here).

A space no 0.9.x has opened still holds the old rules, so a move straight to 0.6 meets them.

- `written.csv`: `tonk export` by v0.6.17. 27 rules, 24 from its notebook, table and core
  library, 3 by a person. A rule's body has no `rule` or `format` key around it, and names its
  types `Text`, `Entity`, not `text:`, `entity:`.
- `written.tar.xz`: the same space as files (blocks and heads), without its keys.
- `opened-by-0.9.5.csv`: the same space after 0.9.5 opened it and ran `rename.yaml`.
- `mine.yaml`, `rules.yaml`, `unless.yaml`, `data.yaml`: what the person's part was made from.

What both releases answer, before `rename.yaml`: `titled` 3 rows, `big-item` 2 (12.5 and 40),
`loud` 1 (Alpha), `task-item` 3. After it, in 0.9.5, Beta is called Renamed: the command's
rule ran.
