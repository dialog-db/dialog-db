Which of the losses listed on #1346 release 0.5.1 has too, and what tonk's own table does.

- `on_0.5.1.rs`: a test module of `dialog-repository/src/repository/branch/` at v0.5.1. Run the
  library tests named `zz_` with `--nocapture`; the answers are the lines with `ZZ`.
- `on_integration.rs`: the part of it that was asked again on `feat/notation-integration`.
- `devices.rs`: an example of `dialog-notation`: `--all-features --example devices -- FILE`, where FILE
  holds the claims, concepts and rules of `core.clj` and `table.clj` of `wip/port-2085` as one
  document, without their views. Its last line (two reports in one turn) prints no row and says
  nothing: the program does not reach the rule it is about.
- `heads.py`: run in `library/` of `wip/port-2085`; lists the relations its rules conclude and write.
