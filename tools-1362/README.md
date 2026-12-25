# Review checks behind #1450, #1453, #1458, #1360 and #1315

Probes of a reviewer, not product code. Nothing builds them here, and they are not tidied.

Copy this directory out of the repository and call it `S`. Worktrees go in it, and their target directories beside them:

    cp -r tools-1362 /some/dir && export S=/some/dir
    git worktree add --detach $S/vb <commit>
    bash $S/keep-1453/b.sh vb && bash $S/keep-1453/run.sh vb 1 12

- `keep-1453`: random views of lists beside each other, items moved between them in one commit; the page rebuilt from its wire ops against a fresh one, events included (#1453, #1458). `run.sh <worktree> FROM COUNT [STEPS]`. `g/` and `b/` hold cases by hand; `shr.py` shrinks a failing file.
- `keep-1362`: random views against rows worked out apart (#1450). `b.sh <worktree>`, then `run.sh <worktree> FROM TO [STEPS]`.
- `keep-1450`: views whose premises are joined freely, with `=`, `text/length`, `unless`, loops, and lists inside or beside each other, against the page their premises mean (#1450). `b.sh <worktree>` once, then `run.sh <worktree> hand` and `run.sh <worktree> SEED COUNT ORDERS FACTSEED [loops]`; `loops` makes premises share a value more often. More on it below.
- `keep-1360`: a window that moves, asked live and afresh, and the round trips of a cold replica. `bmw.sh` and `bcold.sh`, over worktrees `wb` (base) and `wh` (head); then `cmpw.py` and `cmpc.py`. Cut for f2e778c82 and its base.
- `keep-1315b`: the round trips of sessions of a read, a poll and a commit. `build.sh`, over worktrees `rb` (integration) and `rh` (head); then `cmp.py` and `steps.py`. Cut for d73077d7d.

Only `keep-1453` was run again from this layout. The two that are cut for a commit patch its test helpers by text, so another commit may need them changed.

## What the evaluator of `keep-1450` sees

`nested.py` joins all premises over the facts, works out which variables tell each row apart, and compares the whole nested page. So it sees a row that is lost, one that is split in two, one that stands once too often or too seldom, and a row's things under the wrong heading. `WRONG` prints the view, what was drawn, and both pages.

It does not see:

- a row with nothing in it: one that is missing, or one too many. Rows with an empty list are left out on both sides;
- the order of the rows;
- lists beside each other, unless the page fixes everything the other lists show. Then each list must be what it is alone. This is what #1450 settled, and the maintainer has yet to confirm it;
- a view with a `count`, and one where the key of an entry is left out of what tells its row apart and is read elsewhere. Both are counted as `not judged`;
- which key a set shows for an entity held under two. It takes any (`*`);
- whether a refusal is right. It counts them.

It holds my reading of points 1 to 4 of section 2 in `design/views/differential-subscriptions.md`: a hidden variable that a row's own way and that of a list inside it both go through tells the row apart, but what the rows above determine opens no new way. If the maintainer decides point 4 otherwise, change it in `levels`.

At b728a2e41, `hand` gives 6 `WRONG` of 11, and `run.sh <worktree> 330000 1500 2 24 loops` gives 8.

## Names

`names.sh <worktree> SEED COUNT [NAMINGS]` in `keep-1450` draws each view as it is and with its variables named anew. Whether a row stood depended on the names at e31691b42. `rings.py` makes the views, up to eleven premises over variables that mostly no row shows; the views of `gen.py`, `ways2.py` and `ways3.py` do not show the fault. At e31691b42 seeds 1 and 7, 400 views each, give one `WRONG` each. `?p` keeps its name, since the probe asks for the view of `?p`.

`twice.py gen CASES OUT` writes each view that holds one list, and the same view with that list written twice; `twice.py judge CASES DRAWN FACTS` compares the two as the probe draws them. The copy must take nothing away. At d5501fbde it does in 92 of 2,666 draws of seed 330000 and 40 of 2,658 of 410000 (#1769), and on integration and with the cure in none. `apart.py`, called the same way without `FACTS`, compares a page of several lists with each of its lists alone; the line to look at is `page gone together, there with one alone`. `CASES` are the `c-` files that `run.sh` writes.

`hc14` to `hc16` with `hf14` to `hf16` are three pages by hand: a list put inside a row's empty list, a ring under two namings, and what a list on every way to a row does to what is in the lists.
