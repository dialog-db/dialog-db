# The library tests of dialog-repository as four programs: measured, dropped

This branch compiles them as four programs, chosen by `--cfg tests_parted`,
one after another. It was built to lower the memory of the native test jobs
([#2590](https://github.com/dialog-db/dialog-db/issues/2590)). It is not worth
landing: the largest part still needs 13.2 GB, and the four take 68 minutes.

Measured on integration 5ecc3d7e7, native, debug profile (`opt-level = 1`),
no debug info, not incremental, 4 cores, 16 GB, no swap. The peak is of all
`rustc` processes together, read once a second.

| program | tests | minutes | peak |
|---|--:|--:|--:|
| the library's own, with the dependencies | 1 | 12 | 6.7 GB |
| first | 875 | 13 | 11.1 GB |
| second | 797 | 18 | 11.8 GB |
| third | 886 | 19 | 11.9 GB |
| fourth | 952 | 19 | 13.2 GB |

- Each program compiles the whole library again, so a quarter of the tests
  does not cost a quarter. More parts would lower the peak and take longer.
- In CI the whole archive of `test:native:debug`, every crate included,
  compiles in 46 minutes (run 52768217286).
- Every test CI ran of the crate is in one of the four, by name. One is in all
  of them, as `dialog_common::test` does not mark it:
  `it_is_held_up_a_second_by_a_read_ahead_that_is_never_answered`.
- Not tried: the release and web builds, and nix.
