# Live views against a page drawn anew, for #1527

`zz_moves.rs` is a module of `dialog-notation/tests/view.rs`: random views and
commits, each frame's HTML and what its events post against a fresh page.

    export S=<a directory of yours>          # copy this folder to $S/tools-1527
    git worktree add --detach $S/wt <commit>
    cd $S/wt/rust/dialog-notation
    cp $S/tools-1527/zz_moves.rs tests/support/
    printf '#[path = "support/zz_moves.rs"]\nmod zz_moves;\n' >> tests/view.rs

    # random; NEST moves items between the rows of one repeat, DEEP is the levels
    NEST=1 DEEP=3 FROM=9000 TO=9020 cargo test --test view zz_moves::zz_moves -- --exact --nocapture
    # the cases; EDITS=1 prints each edit, SHOW=1 each page
    FILES=$(ls -d $S/tools-1527/cases/* | paste -sd,) cargo test --test view zz_moves::zz_live -- --exact --nocapture

Where tests are modules of `suite.rs`, use `--test suite` and `view::zz_moves::…`.

`cases/`: a view, its facts, then a commit a line. A and C: a row moves and one
of its second list leaves. B: a row enters a keyed list. D: a row leaves (3, 4)
or enters (5, 6) a row that moves. s1 to s5 are shrunk from random ones.

`gen_dom.py` writes `dialog-html/tests/zz_dom.rs`, the same over `BrowserHost`
in a page. It needs `"console", "HtmlCollection", "Event", "EventTarget"` in the
web-sys features of dialog-html's wasm dev-dependencies.

`fix.diff` is the experiment that ended every failure, not a proposed patch.
