# No `unsafe`

Dialog is written in safe Rust. Do not write `unsafe` in this repository:
no `unsafe` block, `unsafe fn`, `unsafe impl` or `unsafe` attribute, no
`transmute`, and no `get_unchecked`, `Pin::new_unchecked` or other
`_unchecked` call that needs one.

Do not move it out of sight either: no new crate, in the workspace or as a
dependency, added so that it can hold the `unsafe` a change needs.

When a design seems to need `unsafe` (a lifetime the borrow checker will not
accept, a self-referential value, a bounded stack, a faster path), that is
a design decision and it belongs to the maintainer. Stop and bring it to
him with the safe alternatives and what each costs. Passing the tests, Miri
or a review of its soundness does not make it acceptable.

## What already exists

Some crates on `main` hold `unsafe` from before this rule (at the time of
writing: `dialog-chronicle`, `dialog-search-tree`, `dialog-common`,
`dialog-storage`, `dialog-corpus`, and the tooling crates `dialog-baseline`,
`dialog-perf` and `wbg-pool`). Do not add to it, and do not copy it as a
pattern. Replacing it with safe code is welcome, in a pull request of its
own.

## Keeping it out

- A crate with no `unsafe` says so at its root with
  `#![forbid(unsafe_code)]`. A new crate starts with it, and a crate whose
  last `unsafe` is removed gains it in the same pull request. Never remove
  the attribute or weaken it to `deny` or `allow`.
- A brief for a worker or a reviewer says "no `unsafe`". A reviewer treats
  any `unsafe` a change adds as a must-fix, whatever else is true of it.
