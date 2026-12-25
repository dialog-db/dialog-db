# Probes of #1752: a rule's types do not depend on the order of its premises

Needs `../keep-1733` (runner `zz.rs`, `b.sh`, `r.sh`) and `S` set to the directory that holds the trees.

- `gen.py FIRST COUNT MODE FILE`: random rules. Mode 0: one rule in up to 8 orders; mode 1: rules that feed one another, in 6; mode 2: the same with fewer refusals. `DIV=1` adds quotient and modulo.
- `run.sh TREE CASES OUT`: runs them, one process a case. `cmp.py FIRST COUNT MODE BASEOUT HEADOUT full`: compares.
- `shr.py SEED TREE`: shrinks a rule whose answers follow the order.
- `rules.py` writes `rules.txt`; `zzs.rs` (a test module of `dialog-repository`'s `branch`, built by `bs.sh`) stores what a tree accepts (`DUMP=rules.txt`) and lands `load.txt` as a peer's (`LOAD=load.txt`).
- `a1.txt`, `j1.txt`, `j2.txt`, `h1.txt`: rules written by hand.
