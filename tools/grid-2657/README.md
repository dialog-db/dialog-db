# Every order of moving a small space from 0.5.1 to 0.6 (#2657)

A real 0.5.1 writes small spaces on disk, two or three devices and the
directory they share. This release opens them, moves them, edits and syncs.
Every order runs, none is drawn at random. Not to be merged: it needs a program
of each release.

The space holds a view that names the concept a rule concludes (`view/over`),
a list whose first entry names it too, the rule with a name and a comment, and
a plain text. 0.5.1 refuses `dialog.meta/`, so the name and comment are facts an
application writes of the rule, `app.rule/name` and `app.rule/comment`.

A device makes at most one of 14 edits: on 0.5 (never sent, sent after it, or
made after a pull) or on 0.6 (after its move, before or after its sync, or right
after a pull, before the move that is due then). Then all sync in rounds until
one changes nothing. A sync is a pull, the move where one is due, and a push.

Two devices: all 14 edits on both, 45,482 rows. The other order of the last
rounds is the row with the two devices changed about. Three devices: four edits
on two of them, the third edits nothing, in three orders of the last rounds,
95,154 rows. Orders no other device could tell apart are one row, and a pull on
0.5 that brings nothing is left out.

What each row should end as is worked out in `grid.py`, which knows nothing of
how either release does it: an edit stands unless another person edited the same
cell without having seen it, and then either of the two is right. Removing a rule
and saying something of it are edits of one thing.

    git worktree add ../g05 v0.5.1; git worktree add ../g06 <hash to try>
    tools/grid-2657/build.sh ../g05 old /tmp/grid05
    tools/grid-2657/build.sh ../g06 new /tmp/grid06
    mkdir -p /tmp/two && python3 -I tools/grid-2657/grid.py lines /tmp/two 2
    tools/grid-2657/all.sh /tmp/two /tmp/grid05 /tmp/grid06 int
    (cd /tmp && python3 -I <here>/per.py two int && python3 -I <here>/reach.py two int && python3 -I <here>/ex.py two int)

Three devices: `grid.py lines /tmp/three 3 ref.change,ref.remove,rule.name,rule.remove`.
It needs root, for a mount of its own, and about 13 minutes for two devices on
four cores. In a row, `B:e:ref.change` is an edit, `s` a sync, `m` a move, `l` an
edit right after a pull, `f:AB` the last rounds.

`results/` has what integration 5ecc3d7e7 gave.

`GRID_OVER=1` on `all.sh` gives the space, besides, a value a person stored over
a rule's (#2669): `meet/label`, concluded from a nick and a model that names a
concept, and as a control `meet/tag`, from the nick alone. Both are stored by
hand after. Its rows: `grid.py lines /tmp/over 2
label.change,label.remove,tag.change,tag.remove,text.change`, 6,125 of them.
Two runs at a time need directories of their own, the number `ns.sh` is given.

Two other ways to move, by the environment `all.sh` is run with (#2676):

- `GRID_BACK=1`: a move that loses the race is thrown away, by files copied
  before it.
- `GRID_SIDE=from`: the move is made on a branch of its own, pushed to the
  remote's `main`, and `main` goes forward to it once that is accepted.

`versus.py <dir> <prefix> <other>` lays two runs side by side, `split.py` and
`odd.py` say what the wrong rows of one have in common.
