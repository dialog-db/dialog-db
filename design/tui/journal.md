# Journal: a view renders in a terminal

## 2026-12-01

- The topic opens in **Describing**. The maintainer asked for a branch
  with the setup and the design, to build it alongside the views work.
- Written down: what a terminal renderer plugs into (decided in the views
  topic) and what is open (everything specific to a terminal).
- `rust/dialog-tui` is added as an empty crate that depends on
  `dialog-notation` without its `repository` feature, which is all the
  mount layer needs.
- Next: the maintainer's answer on what markup means in a terminal. The
  other open questions depend on it.
