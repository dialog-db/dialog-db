# Concepts that gather, against a model (#1733)

`gen.py FIRST COUNT TWO FILE` writes random concepts with one (`TWO` = 0) or two gathered fields, facts and six writes each; `DENSE=1` uses fewer entities. `b.sh TREE` builds `zz.rs` into the tests of `dialog-notation`, `r.sh TREE FILE > OUT` runs the cases, and `cmp.py FIRST COUNT TWO OUT...` compares each with rows joined from the facts alone. `h*.txt` are cases by hand.

The model holds that a premise tied to what a field gathers narrows that field, and any other premise is a condition of the whole row. For two tied fields #1450 decides otherwise, so its answers show as `WRONG` there.
