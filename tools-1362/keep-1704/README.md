# Probes for the order of a plan (#1704)

- `zzplan.rs`: an example of `dialog-query`. `SEED COUNT [MAXPREMISES]` plans random bodies in 14 orders and 14 namings and compares plans, costs and simulated rows; `big SEED` plans bodies of 12 to 768 premises in five orders, with times; `show` prints the plans of a ring under every naming.
- `zz_steps.rs`, `bodies`: the steps and costs of a rule's plan.
- `ren2.py TREE SEEDS NAMINGS`: random soak queries under other variable names, with a control.
- `RING=1` of `../keep-1650/zz.rs`: what a live query of a ring or a star reads, under every naming.
- `../keep-1650/jo.py TREE SEEDS -`: a join of two relations against the join of its two reads (#1421).
