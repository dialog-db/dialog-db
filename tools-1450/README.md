# Random pages for #1450

`generator.patch` adds a module `zy` to `rust/dialog-notation/tests/view.rs`. It applies to #1450 and to the integration branch.

    git apply tools-1450/generator.patch
    export RUST_MIN_STACK=33554432 CARGO_PROFILE_DEV_DEBUG=0
    ZY_FROM=0 ZY_TO=300 cargo test -p dialog-notation --test suite zy_views -- --nocapture > here.txt

Each seed is one set of facts and ten views (`ZY_VIEWS`), at 1 to 2 s a view on one core. `ZY_STEPS=8` also changes facts and compares the live page with one opened anew. A line is

    Y SEED/VIEW NOTES | BODY | PAGE | WHAT EACH NOTE IS ABOUT

The notes to read:

- `ORDER`, `NAMES`, `SWAP`: the same view with its premises in another order, other names, or its lists swapped draws another page.
- `COPY`: a list written twice draws two different lists.
- `COUNT`: a count is not the number of rows of a list of that one thing.
- `COUNTPAGE`, `COUNTREST`: a count added to a page makes it come or go, or changes its lists.
- `BESIDE`: a list of one thing added beside a list changes the rest of the page.
- `PEEL`: a page with one list taken out has a row, above that list, that it has not with the list in: the list inside took it away.
- `MISSING`, `EXTRA`, `TWICE`: the page is not the one a simple evaluator expects. It does not know that a row gives a thing up to a list inside it, nor that a row stands once for each hidden thing a list inside hangs on, so `EXTRA` and `TWICE` are mostly right as drawn. `MISSING` is worth reading.

None of `ORDER`, `NAMES`, `SWAP`, `COPY`, `COUNT`, `COUNTPAGE`, `COUNTREST`, `BESIDE` may appear. `PEEL` may where the rule lets two lists inside one row bar each other.

For bodies of your own, one line of facts and then one body a line, blocks parted by an empty line:

    ZY_FILE=$PWD/tools-1450/cases.txt cargo test -p dialog-notation --test suite zy_file -- --nocapture

`cases.txt` holds the faults found at ee1866553 and what is near them, six blocks. `python3 tools-1450/compare.py here.txt before.txt` compares two runs over the same seeds.

## Pages in shapes the generator does not draw

`shapes.py` and `pairs.py` draw them through `zy_file`. Build the suite with the
patch, copy its binary to `tools-1450/suite` (or name it in `BIN`), and run them
from the root of the checkout, or name the crate's folder in `CRATE`:

    python3 tools-1450/shapes.py SEED ROUNDS
    python3 tools-1450/pairs.py SEED ROUNDS          # HIDDEN=1 for the shapes with a hidden step

`shapes.py` compares each page with an answer worked out from the facts
(`WRONG`), in up to 24 orders of its premises (`ORDER`), with a condition of
each thing that all of them meet (`CONDITION`), and with a list beside it that
shares nothing with it (`BESIDE`). Two of its notes are its own mistakes: `one
list in two places` leaves `?b` unwritten, which is a condition of `?a`, and
`keyed three deep` takes a key from no map and is refused.

`pairs.py` ties each two variables of a page once, by a relation or by its
`unless`, and prints where an order or a condition that all meet moves the page.
At db12b8cf3 only an `unless` between two lists beside each other does, where one
is reached through a determined thing that the page does not write.

`beside.py SEED ROUNDS` draws two lists beside each other, on the page or in a
row, each reached in one to three steps with conditions on the way, and tied to
each other once or twice, by a relation or its `unless`. It compares each page
with an answer worked out from the facts: an entry stands where some entry of
the other list goes with it. Its last line says what the pages that differ have
in common. At 5bfe543e0 that is an `unless` of an entry of one list beside an
`unless` between the two.
