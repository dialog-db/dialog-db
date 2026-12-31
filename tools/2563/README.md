# Two accounts of tonk 0.9.5 in one profile, opened by 0.6

Both patches are for the tonk repository, and for a try only: neither is to be merged.

1. On tonk `v0.9.5`, apply `make-two-accounts-on-0.9.5.patch` and run

       OUT=<a new directory> cargo test -p tonk-worker --lib it_hydrates_a_second_account_on_its_own_branch -- --nocapture

   The profile that 0.9.5 made, with the first account on `main` and the second on `main-2`, is copied to `OUT`.

2. On tonk 6cfc213858ec20bd4ca04862b4293117c655529e, apply `open-two-accounts-on-0.6.patch` and run, once for each `CASE`,

       DATA=<that directory> CASE=<case> cargo test -p tonk-worker --lib probe_two_accounts -- --nocapture

   The cases are `main-false`, `main-2-false`, `main-true` and `main-2-true`: the account that is asked for, and whether it is taken off its server first, so that it can be converted with no server there. One case in a process, since what was asked for is kept for as long as it runs.
