# Kept views against views compiled anew (#2595)

`review.patch` goes on `wip/batch-9b` (0fd58e98c). It is the patch of the issue,
its lost `!` put back, with three scratch tests, none of them to be merged:

- `view::kept::doubt::it_compiles_the_same_where_it_is_found` compiles each view
  of `views.txt` beside every combination of the others, and compares what is
  found kept with what is compiled anew. Set `DOUBT` to the path of `views.txt`;
  what it found is in `views.txt.out`.
- `view::kept::doubt::it_takes_room` fills the store and prints how much memory
  the process took, into `views.txt.room`.
- `synced_views::doubt_every_page_after_every_change` changes a branch one thing
  at a time and compares every page kept and anew. Set `KEPT_OFF` to a path that
  does not exist, `STEPS` and `SEED`.

Each needs `RUST_MIN_STACK=67108864`. The first two are in the library's tests,
the third in the `suite` test.

## The second look (#2638)

`second.patch` goes on abe650cad, the head of #2638. It adds, none of them to be merged:

- `view::kept::doubt::it_compiles_the_same_where_it_is_found`, as before.
- `view::kept::doubt::it_takes_room` fills the store itself with `MANY` views of `SIZE` parts of `KIND`
  (`text`, `elements`, `holes`, `lists`) and appends what it weighs and the memory it takes to `ROOM`.
  Run it with `KEEP=0` and `KEEP=1`, each in a process of its own.
- `view::kept::doubt::it_weighs_a_library` weighs each view of the documents `LIB` names, joined by `:`.
- `synced_views::doubt_every_page_after_every_change` now saves a library's views as one document at
  times, and asks each page on a second replica that pulls at times.
