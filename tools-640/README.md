# The 640 cold reads of #1332, comment 8179336573

`rust/dialog-notation/tests/zz_named.rs`, `zz_layers`. A line is `ZZ|layout|read|ahead|text|rows|trips|blocks|bytes`; the two files here were written before the bytes were printed. Run:

    RUST_MIN_STACK=67108864 cargo test --release -p dialog-notation --test suite zz_layers -- --nocapture

The counts were taken with the program as a test target of its own; the notation tests are one target, `suite`, since. `ZZ_SEEDS` (80) is how many reads, `ZL` (3) how many layers.

## The 22 that take more trips with f270e2c89 than on e20d3e633

| layout | no. | | read | trips | blocks |
|--:|--:|---|---|---|---|
| 2 | 46 | on demand | `(select (?x :m/far ?y) (?y :c/t ?v0 :in ?l) (?y :m/small* ?v1 :in ?l) (?y :c/b* ?v2 :in _))` | 14 → 17 | 108 → 108 |
| 2 | 57 | on demand | `(select (?y :m/p* ?v2 :in memory:layer-1) (?x :c/far ?y :in ?l) (?x :m/small* ?v0 :in memory:) (?y :m/p* ?v1 :in ?l))` | 16 → 19 | 112 → 111 |
| 0 | 58 | ahead | `(select (?x :m/far ?y :in memory:) (?y :m/small* ?v0 :in memory:layer-2) (?y :m/p* ?v1 :in memory:layer-1) (?x :c/t ?v2))` | 4 → 6 | 33 → 38 |
| 2 | 12 | on demand | `(select (?x :c/k ?k) (?k < 700) (?x :m/far ?y) (?y :c/a* ?a))` | 13 → 15 | 107 → 110 |
| 2 | 73 | on demand | `(select (?x :m/a* ?v0 :in memory:) (?y :c/k ?v1 :in ?l) (?x :m/far ?y))` | 12 → 14 | 104 → 104 |
| 3 | 46 | on demand | `(select (?x :m/far ?y) (?y :c/t ?v0 :in ?l) (?y :m/small* ?v1 :in ?l) (?y :c/b* ?v2 :in _))` | 13 → 15 | 88 → 88 |
| 0 | 17 | on demand | `(select (?x :m/one ?v0) (?y :m/a* ?v1 :in memory:layer-2) (?x :m/far* ?y))` | 7 → 8 | 40 → 40 |
| 0 | 17 | ahead | `(select (?x :m/one ?v0) (?y :m/a* ?v1 :in memory:layer-2) (?x :m/far* ?y))` | 6 → 7 | 40 → 40 |
| 0 | 57 | ahead | `(select (?y :m/p* ?v2 :in memory:layer-1) (?x :c/far ?y :in ?l) (?x :m/small* ?v0 :in memory:) (?y :m/p* ?v1 :in ?l))` | 6 → 7 | 46 → 46 |
| 1 | 12 | on demand | `(select (?x :c/k ?k) (?k < 700) (?x :m/far ?y) (?y :c/a* ?a))` | 12 → 13 | 53 → 53 |
| 1 | 12 | ahead | `(select (?x :c/k ?k) (?k < 700) (?x :m/far ?y) (?y :c/a* ?a))` | 6 → 7 | 52 → 52 |
| 2 | 5 | on demand | `(select (?x :c/t ?t) (?x :m/far ?y) (?y :m/small ?a :in memory:layer-1) (?x :m/top ?b))` | 15 → 16 | 99 → 99 |
| 2 | 5 | ahead | `(select (?x :c/t ?t) (?x :m/far ?y) (?y :m/small ?a :in memory:layer-1) (?x :m/top ?b))` | 10 → 11 | 99 → 101 |
| 2 | 12 | ahead | `(select (?x :c/k ?k) (?k < 700) (?x :m/far ?y) (?y :c/a* ?a))` | 10 → 11 | 108 → 108 |
| 2 | 40 | ahead | `(select (?x :c/far ?y :in memory:) (?x :m/one ?v0) (?x :m/top ?v1 :in _) (?y :c/b* ?v2 :in ?l))` | 11 → 12 | 108 → 108 |
| 2 | 70 | on demand | `(select (?y :m/a* ?v0) (?y :c/a* ?v1) (?x :m/far ?y :in ?l))` | 8 → 9 | 98 → 100 |
| 3 | 5 | ahead | `(select (?x :c/t ?t) (?x :m/far ?y) (?y :m/small ?a :in memory:layer-1) (?x :m/top ?b))` | 9 → 10 | 78 → 80 |
| 3 | 12 | on demand | `(select (?x :c/k ?k) (?k < 700) (?x :m/far ?y) (?y :c/a* ?a))` | 13 → 14 | 90 → 92 |
| 3 | 12 | ahead | `(select (?x :c/k ?k) (?k < 700) (?x :m/far ?y) (?y :c/a* ?a))` | 10 → 11 | 89 → 91 |
| 3 | 45 | ahead | `(select (?x :m/far ?y :in ?l) (?y :m/small* ?v0 :in memory:layer-2) (?x :c/k ?n) (?n < 300))` | 8 → 9 | 79 → 79 |
| 3 | 58 | ahead | `(select (?x :m/far ?y :in memory:) (?y :m/small* ?v0 :in memory:layer-2) (?y :m/p* ?v1 :in memory:layer-1) (?x :c/t ?v2))` | 8 → 9 | 87 → 88 |
| 3 | 73 | on demand | `(select (?x :m/a* ?v0 :in memory:) (?y :c/k ?v1 :in ?l) (?x :m/far ?y))` | 12 → 13 | 84 → 84 |
