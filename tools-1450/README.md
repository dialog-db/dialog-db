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
