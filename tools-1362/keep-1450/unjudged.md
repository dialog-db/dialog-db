# The draws that differ from integration and that nothing judges

`before` is integration af69765c8, `here` is #1450 at ee1866553. Most views are here twice, once with their premises in another order.

## Facts of 330000-24loops

```clj
(assert (page:1 :z/title "T")) (assert (page:1 :z/has* e:4)) (assert (e:1 :z/has* e:1)) (assert (e:1 :z/has* e:0)) (assert (page:1 :z/has* e:1)) (assert (page:1 :z/has* e:0)) (assert (e:3 :z/has* e:0)) (assert (e:0 :z/has* e:3)) (assert (page:1 :z/has* e:2)) (assert (e:3 :z/to* e:0)) (assert (page:1 :z/to* e:4)) (assert (e:1 :z/to* e:2)) (assert (e:0 :z/to* e:2)) (assert (page:1 :z/to* e:1)) (assert (e:2 :z/to* e:0)) (assert (e:2 :z/block* page:1)) (assert (e:4 :z/block* e:3)) (assert (page:1 :z/block* e:4)) (assert (page:1 :z/block* e:1)) (assert (e:0 :z/by e:1)) (assert (e:0 :z/name "y")) (assert (e:0 :z/note "zz")) (assert (e:0 :z/log {"b" e:4})) (assert (e:1 :z/by e:0)) (assert (e:1 :z/inside e:1)) (assert (e:1 :z/name "zz")) (assert (e:1 :z/note "x")) (assert (e:1 :z/tag* "y")) (assert (e:1 :z/log {"a" e:2})) (assert (e:1 :z/log {"c" e:1})) (assert (e:2 :z/by e:1)) (assert (e:2 :z/inside e:1)) (assert (e:2 :z/note "y")) (assert (e:2 :z/tag* "y")) (assert (e:2 :z/log {"b" e:0})) (assert (e:3 :z/by e:1)) (assert (e:3 :z/inside e:4)) (assert (e:3 :z/name "y")) (assert (e:3 :z/tag* "y")) (assert (e:3 :z/log {"a" e:0})) (assert (e:4 :z/by e:1)) (assert (e:4 :z/name "zz")) (assert (e:4 :z/note "zz")) (assert (e:4 :z/tag* "y")) (assert (e:4 :z/log {"c" e:0})) (assert (page:1 :z/by e:0)) (assert (page:1 :z/inside page:1)) (assert (page:1 :z/name "x")) (assert (page:1 :z/tag* "x")) (assert (page:1 :z/tag* "y")) (assert (page:1 :z/log {"a" e:0})) (assert (page:1 :z/log {"b" e:0})) (assert (page:1 :z/log {"c" e:0}))
```

### 1

```clj
(?p :z/title ?h) (unless (?p :z/hide _)) (?p :z/inside ?v1) (?v1 :z/log {?v2 ?v3}) (?p :z/log {?v4 ?v5}) (?v3 :z/tag* ?v6) (?v1 :z/tag* ?v7) (?view = [:main [:s (count ?v6)] [:ul ... #{[:li [:b ?v2]]}]])
```

- before: `<main><s>1</s><ul></ul></main>`
- here: `<main><s>0</s><ul><li><b>a</b></li><li><b>b</b></li><li><b>c</b></li></ul></main>`

### 2

```clj
(unless (?p :z/hide _)) (?v1 :z/tag* ?v7) (?p :z/title ?h) (?v3 :z/tag* ?v6) (?p :z/inside ?v1) (?p :z/log {?v4 ?v5}) (?v1 :z/log {?v2 ?v3}) (?view = [:main [:s (count ?v6)] [:ul ... #{[:li [:b ?v2]]}]])
```

- before: `<main><s>1</s><ul></ul></main>`
- here: `<main><s>0</s><ul><li><b>a</b></li><li><b>b</b></li><li><b>c</b></li></ul></main>`

### 3

```clj
(?p :z/title ?h) (?p :z/by ?v1) (?p :z/name ?v2) (?v1 :z/has* ?v3) (?v1 :z/tag* ?v4) (?v3 :z/tag* ?v5) (?view = [:main [:b ?h] [:s (count ?v1)] [:ul ... #{[:li [:b ?v5]]}]])
```

- before: `<main><b>T</b><s>0</s><ul><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li></ul></main>`
- here: `<main><b>T</b><s>0</s><ul></ul></main>`

### 4

```clj
(?p :z/title ?h) (?v3 :z/tag* ?v5) (?view = [:main [:b ?h] [:s (count ?v1)] [:ul ... #{[:li [:b ?v5]]}]]) (?p :z/by ?v1) (?v1 :z/has* ?v3) (?p :z/name ?v2) (?v1 :z/tag* ?v4)
```

- before: `<main><b>T</b><s>0</s><ul><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li></ul></main>`
- here: `<main><b>T</b><s>0</s><ul></ul></main>`

### 5

```clj
(?p :z/title ?h) (?p :z/block* ?v1) (?v1 :z/by ?v2) (?v2 :z/name ?v3) (?v1 :z/name ?v3) (?v3 text/length ?n4) (?v2 :z/tag* ?v5) (?v1 :z/tag* ?v6) (?view = [:main [:b ?h] [:s (count ?v1)] [:ul ... #{[:li [:b ?v5]]}]])
```

- before: `<main><b>T</b><s>1</s><ul><li><b>y</b></li></ul></main>`
- here: `<main><b>T</b><s>2</s><ul><li><b>y</b></li></ul></main>`

### 6

```clj
(?v2 :z/tag* ?v5) (?p :z/title ?h) (?p :z/block* ?v1) (?view = [:main [:b ?h] [:s (count ?v1)] [:ul ... #{[:li [:b ?v5]]}]]) (?v2 :z/name ?v3) (?v1 :z/tag* ?v6) (?v3 text/length ?n4) (?v1 :z/by ?v2) (?v1 :z/name ?v3)
```

- before: `<main><b>T</b><s>1</s><ul><li><b>y</b></li></ul></main>`
- here: `<main><b>T</b><s>2</s><ul><li><b>y</b></li></ul></main>`

### 7

```clj
(?p :z/title ?h) (?p :z/has* ?v1) (?v1 :z/name _) (?v1 :z/note ?v2) (?p :z/note ?v2) (?v3 :z/to* ?v1) (?v3 :z/tag* ?v4) (?v1 :z/tag* ?v5) (?view = [:main [:ul ... #{[:li [:b ?v5]]}] [:ul ... #{[:li [:b ?v2]]}]])
```

- before: `<main><ul><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li></ul><ul></ul></main>`
- here: `<main><ul></ul><ul></ul></main>`

### 8

```clj
(?p :z/has* ?v1) (?p :z/title ?h) (?view = [:main [:ul ... #{[:li [:b ?v5]]}] [:ul ... #{[:li [:b ?v2]]}]]) (?v3 :z/to* ?v1) (?v3 :z/tag* ?v4) (?p :z/note ?v2) (?v1 :z/tag* ?v5) (?v1 :z/name _) (?v1 :z/note ?v2)
```

- before: `<main><ul><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li></ul><ul></ul></main>`
- here: `<main><ul></ul><ul></ul></main>`

### 9

```clj
(?p :z/title ?h) (?p :z/to* ?v1) (?v1 :z/note ?v2) (?v1 :z/note ?v3) (?p :z/name ?v3) (?v1 :z/tag* ?v4) (?view = [:main [:ul ... #{[:li [:b ?v4] [:b ?v2]]}] [:ul ... #{[:li [:b ?v3]]}]])
```

- before: `<main><ul><li><b>y</b><b>x</b></li><li><b>y</b><b>zz</b></li></ul><ul><li><b>x</b></li></ul></main>`
- here: `<main><ul><li><b>y</b><b>x</b></li></ul><ul><li><b>x</b></li></ul></main>`

### 10

```clj
(?p :z/name ?v3) (?p :z/to* ?v1) (?p :z/title ?h) (?view = [:main [:ul ... #{[:li [:b ?v4] [:b ?v2]]}] [:ul ... #{[:li [:b ?v3]]}]]) (?v1 :z/note ?v2) (?v1 :z/tag* ?v4) (?v1 :z/note ?v3)
```

- before: `<main><ul><li><b>y</b><b>x</b></li><li><b>y</b><b>zz</b></li></ul><ul><li><b>x</b></li></ul></main>`
- here: `<main><ul><li><b>y</b><b>x</b></li></ul><ul><li><b>x</b></li></ul></main>`

### 11

```clj
(?p :z/title ?h) (?p :z/has* ?v1) (unless (?v1 :z/hide _)) (?p :z/note ?v2) (?p :z/inside ?v3) (?v3 :z/tag* ?v4) (?v1 :z/name ?v2) (?p :z/note ?v4) (?v1 :z/tag* ?v5) (?v3 :z/tag* ?v6) (?view = [:main [:ul ... #{[:li [:b ?v2] [:ul ... #{[:li [:b ?v4] [:b ?v6]]}]]}] [:ul ... #{[:li [:b ?v5]]}]])
```

- before: `<main><ul></ul><ul><li><b>y</b></li><li><b>y</b></li></ul></main>`
- here: `<main><ul></ul><ul></ul></main>`

### 12

```clj
(?v3 :z/tag* ?v4) (unless (?v1 :z/hide _)) (?v1 :z/tag* ?v5) (?p :z/note ?v4) (?v1 :z/name ?v2) (?p :z/inside ?v3) (?p :z/note ?v2) (?v3 :z/tag* ?v6) (?p :z/has* ?v1) (?p :z/title ?h) (?view = [:main [:ul ... #{[:li [:b ?v2] [:ul ... #{[:li [:b ?v4] [:b ?v6]]}]]}] [:ul ... #{[:li [:b ?v5]]}]])
```

- before: `<main><ul></ul><ul><li><b>y</b></li><li><b>y</b></li></ul></main>`
- here: `<main><ul></ul><ul></ul></main>`

### 13

```clj
(?p :z/title ?h) (?p :z/by ?v1) (?p :z/has* ?v2) (?v2 :z/by ?v1) (?v2 :z/note ?v3) (unless (?v2 :z/block* ?p)) (?v2 :z/tag* ?v4) (?v1 :z/tag* ?v5) (?view = [:main [:ul ... #{[:li [:b ?v1]]}] [:ul ... #{[:li [:b ?v4] [:ul ... #{[:li [:b ?v3]]}]]}]])
```

- before: `<main><ul></ul><ul><li><b>y</b><ul><li><b>x</b></li></ul></li><li><b>y</b><ul><li><b>zz</b></li></ul></li></ul></main>`
- here: `<main><ul></ul><ul></ul></main>`

### 14

```clj
(?v2 :z/by ?v1) (?view = [:main [:ul ... #{[:li [:b ?v1]]}] [:ul ... #{[:li [:b ?v4] [:ul ... #{[:li [:b ?v3]]}]]}]]) (?v2 :z/note ?v3) (?v2 :z/tag* ?v4) (?p :z/title ?h) (?p :z/has* ?v2) (?v1 :z/tag* ?v5) (?p :z/by ?v1) (unless (?v2 :z/block* ?p))
```

- before: `<main><ul></ul><ul><li><b>y</b><ul><li><b>x</b></li></ul></li><li><b>y</b><ul><li><b>zz</b></li></ul></li></ul></main>`
- here: `<main><ul></ul><ul></ul></main>`

### 15

```clj
(?p :z/title ?h) (?p :z/by ?v1) (?v1 :z/note ?v2) (?v1 :z/tag* ?v3) (?view = [:main [:ul ... #{[:li [:b ?v2]]}] [:ul ... #{[:li [:b ?v3]]}]])
```

- before: `<main><ul></ul><ul></ul></main>`
- here: `<main><ul><li><b>zz</b></li></ul><ul></ul></main>`

### 16

```clj
(?v1 :z/tag* ?v3) (?v1 :z/note ?v2) (?view = [:main [:ul ... #{[:li [:b ?v2]]}] [:ul ... #{[:li [:b ?v3]]}]]) (?p :z/title ?h) (?p :z/by ?v1)
```

- before: `<main><ul></ul><ul></ul></main>`
- here: `<main><ul><li><b>zz</b></li></ul><ul></ul></main>`

### 17

```clj
(?p :z/title ?h) (?p :z/to* ?v1) (?p :z/by ?v2) (?v1 :z/by ?v2) (?p :z/name ?v3) (?v1 :z/tag* ?v4) (?v2 :z/tag* ?v5) (?view = [:main [:ul ... #{[:li [:b ?v4]]}] [:ul ... #{[:li [:b ?v2] [:ul ... #{[:li [:b ?v5] [:ul ... #{[:li [:b ?v3]]}]]}]]}]])
```

- before: `<main><ul><li><b>y</b></li><li><b>y</b></li></ul><ul><li><b>e:0</b><ul></ul></li></ul></main>`
- here: `<main><ul><li><b>y</b></li></ul><ul><li><b>e:0</b><ul></ul></li></ul></main>`

### 18

```clj
(?v1 :z/tag* ?v4) (?p :z/by ?v2) (?p :z/to* ?v1) (?view = [:main [:ul ... #{[:li [:b ?v4]]}] [:ul ... #{[:li [:b ?v2] [:ul ... #{[:li [:b ?v5] [:ul ... #{[:li [:b ?v3]]}]]}]]}]]) (?v2 :z/tag* ?v5) (?p :z/title ?h) (?p :z/name ?v3) (?v1 :z/by ?v2)
```

- before: `<main><ul><li><b>y</b></li><li><b>y</b></li></ul><ul><li><b>e:0</b><ul></ul></li></ul></main>`
- here: `<main><ul><li><b>y</b></li></ul><ul><li><b>e:0</b><ul></ul></li></ul></main>`

### 19

```clj
(?p :z/title ?h) (?p :z/log {?v1 ?v2}) (?v2 :z/has* ?v3) (?v3 :z/by ?v4) (?v4 :z/tag* ?v5) (?v2 :z/tag* ?v6) (?view = [:main [:ul ... #{[:li [:b ?v5]]}] [:ul ... #{[:li [:b ?v6]]}]])
```

- before: `<main><ul><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li></ul><ul></ul></main>`
- here: `<main><ul><li><b>y</b></li></ul><ul></ul></main>`

### 20

```clj
(?view = [:main [:ul ... #{[:li [:b ?v5]]}] [:ul ... #{[:li [:b ?v6]]}]]) (?v2 :z/tag* ?v6) (?p :z/log {?v1 ?v2}) (?p :z/title ?h) (?v3 :z/by ?v4) (?v2 :z/has* ?v3) (?v4 :z/tag* ?v5)
```

- before: `<main><ul><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li></ul><ul></ul></main>`
- here: `<main><ul><li><b>y</b></li></ul><ul></ul></main>`

### 21

```clj
(?p :z/title ?h) (?p :z/to* ?v1) (?p :z/by ?v2) (?v3 :z/by ?v1) (?v2 :z/tag* ?v4) (?v1 :z/tag* ?v5) (?view = [:main [:ul ... #{[:li [:b ?v4]]}] [:ul ... #{[:li [:b ?v5]]}]])
```

- before: `<main><ul></ul><ul><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li></ul></main>`
- here: `<main><ul></ul><ul><li><b>y</b></li></ul></main>`

### 22

```clj
(?p :z/title ?h) (?v2 :z/tag* ?v4) (?v1 :z/tag* ?v5) (?view = [:main [:ul ... #{[:li [:b ?v4]]}] [:ul ... #{[:li [:b ?v5]]}]]) (?p :z/by ?v2) (?v3 :z/by ?v1) (?p :z/to* ?v1)
```

- before: `<main><ul></ul><ul><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li></ul></main>`
- here: `<main><ul></ul><ul><li><b>y</b></li></ul></main>`

### 23

```clj
(?p :z/title ?h) (?p :z/name ?v1) (?p :z/block* ?v2) (?v2 :z/name ?v1) (?v2 :z/to* ?v3) (?p :z/has* ?v4) (?v5 :z/has* ?v3) (?v3 :z/tag* ?v6) (?v4 :z/tag* ?v7) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?v7]]}] [:ul ... #{[:li [:b ?v1] [:ul ... #{[:li [:b ?v3] [:ul ... #{[:li [:b ?v6]]}]]}]]}]])
```

- before: `<main><b>T</b><ul><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li></ul><ul></ul></main>`
- here: `<main><b>T</b><ul><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li></ul><ul><li><b>x</b><ul></ul></li></ul></main>`

### 24

```clj
(?p :z/has* ?v4) (?v3 :z/tag* ?v6) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?v7]]}] [:ul ... #{[:li [:b ?v1] [:ul ... #{[:li [:b ?v3] [:ul ... #{[:li [:b ?v6]]}]]}]]}]]) (?v2 :z/name ?v1) (?p :z/title ?h) (?v4 :z/tag* ?v7) (?v5 :z/has* ?v3) (?v2 :z/to* ?v3) (?p :z/name ?v1) (?p :z/block* ?v2)
```

- before: `<main><b>T</b><ul><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li></ul><ul></ul></main>`
- here: `<main><b>T</b><ul><li><b>y</b></li><li><b>y</b></li><li><b>y</b></li></ul><ul><li><b>x</b><ul></ul></li></ul></main>`

### 25

```clj
(?p :z/title ?h) (?p :z/by ?v1) (?v1 :z/name ?v2) (unless (?v1 :z/hide _)) (?v1 :z/tag* ?v3) (?view = [:main [:ul ... #{[:li [:b ?v3]]}] [:ul ... #{[:li [:b ?v2]]}]])
```

- before: `<main><ul></ul><ul></ul></main>`
- here: `<main><ul></ul><ul><li><b>y</b></li></ul></main>`

### 26

```clj
(?view = [:main [:ul ... #{[:li [:b ?v3]]}] [:ul ... #{[:li [:b ?v2]]}]]) (unless (?v1 :z/hide _)) (?v1 :z/name ?v2) (?v1 :z/tag* ?v3) (?p :z/by ?v1) (?p :z/title ?h)
```

- before: `<main><ul></ul><ul></ul></main>`
- here: `<main><ul></ul><ul><li><b>y</b></li></ul></main>`

### 27

```clj
(?p :z/title ?h) (?p :z/block* ?v1) (?v1 :z/by ?v2) (?v2 :z/has* ?v3) (?v3 :z/by ?v2) (?v3 :z/by ?v4) (?v5 :z/has* ?v1) (?v5 :z/tag* ?v6) (?v2 :z/tag* ?v7) (?view = [:main [:ul ... #{[:li [:b ?v7] [:b ?v2]]}] [:ul ... #{[:li [:b ?v5]]}]])
```

- before: `<main><ul><li><b>y</b><b>e:1</b></li></ul><ul><li><b>e:1</b></li><li><b>page:1</b></li><li><b>page:1</b></li><li><b>page:1</b></li><li><b>page:1</b></li></ul></main>`
- here: `<main><ul><li><b>y</b><b>e:1</b></li></ul><ul><li><b>e:1</b></li><li><b>page:1</b></li></ul></main>`

### 28

```clj
(?p :z/title ?h) (?p :z/block* ?v1) (?v1 :z/by ?v2) (?v5 :z/tag* ?v6) (?v5 :z/has* ?v1) (?v2 :z/has* ?v3) (?v3 :z/by ?v2) (?view = [:main [:ul ... #{[:li [:b ?v7] [:b ?v2]]}] [:ul ... #{[:li [:b ?v5]]}]]) (?v2 :z/tag* ?v7) (?v3 :z/by ?v4)
```

- before: `<main><ul><li><b>y</b><b>e:1</b></li></ul><ul><li><b>e:1</b></li><li><b>page:1</b></li><li><b>page:1</b></li><li><b>page:1</b></li><li><b>page:1</b></li></ul></main>`
- here: `<main><ul><li><b>y</b><b>e:1</b></li></ul><ul><li><b>e:1</b></li><li><b>page:1</b></li></ul></main>`

### 29

```clj
(?p :z/title ?h) (?p :z/by ?v1) (?p :z/block* ?v2) (?v2 :z/by ?v1) (?v1 :z/log {?v3 ?v4}) (?v4 :z/by ?v1) (?v4 :z/tag* ?v5) (?v4 :z/note ?v6) (?v2 :z/tag* ?v7) (?v4 :z/tag* ?v8) (?view = [:main [:ol ... {?v3 [:li [:b ?v6]]}] [:ul ... #{[:li [:b ?v8] [:ul ... #{[:li [:b ?v5] [:ul ... #{[:li [:b ?v7]]}] [:ul ... #{[:li [:b ?v1]]}]]}]]}]])
```

- before: `<main><ol><li><b>y</b></li></ol><ul><li><b>y</b><ul><li><b>y</b><ul><li><b>y</b></li><li><b>y</b></li></ul><ul></ul></li></ul></li><li><b>y</b><ul><li><b>y</b><ul><li><b>y</b></li><li><b>y</b></li></ul><ul></ul></li></ul></li><li><b>y</b><ul><li><b>y</b><ul><li><b>y</b></li><li><b>y</b></li></ul><ul></ul></li></ul></li></ul></main>`
- here: `<main><ol></ol><ul><li><b>x</b><ul><li><b>x</b><ul><li><b>y</b></li></ul><ul><li><b>e:0</b></li></ul></li><li><b>y</b><ul><li><b>y</b></li></ul><ul><li><b>e:0</b></li></ul></li></ul></li><li><b>y</b><ul><li><b>x</b><ul><li><b>y</b></li></ul><ul><li><b>e:0</b></li></ul></li><li><b>y</b><ul><li><b>y</b></li></ul><ul><li><b>e:0</b></li></ul></li></ul></li><li><b>y</b><ul><li><b>y</b><ul><li><b>y</b></li></ul><ul><li><b>e:0</b></li></ul></li></ul></li></ul></main>`

### 30

```clj
(?p :z/by ?v1) (?v2 :z/tag* ?v7) (?v4 :z/by ?v1) (?v2 :z/by ?v1) (?v4 :z/tag* ?v5) (?p :z/title ?h) (?view = [:main [:ol ... {?v3 [:li [:b ?v6]]}] [:ul ... #{[:li [:b ?v8] [:ul ... #{[:li [:b ?v5] [:ul ... #{[:li [:b ?v7]]}] [:ul ... #{[:li [:b ?v1]]}]]}]]}]]) (?v1 :z/log {?v3 ?v4}) (?p :z/block* ?v2) (?v4 :z/tag* ?v8) (?v4 :z/note ?v6)
```

- before: `<main><ol><li><b>y</b></li></ol><ul><li><b>y</b><ul><li><b>y</b><ul><li><b>y</b></li><li><b>y</b></li></ul><ul></ul></li></ul></li><li><b>y</b><ul><li><b>y</b><ul><li><b>y</b></li><li><b>y</b></li></ul><ul></ul></li></ul></li><li><b>y</b><ul><li><b>y</b><ul><li><b>y</b></li><li><b>y</b></li></ul><ul></ul></li></ul></li></ul></main>`
- here: `<main><ol></ol><ul><li><b>x</b><ul><li><b>x</b><ul><li><b>y</b></li></ul><ul><li><b>e:0</b></li></ul></li><li><b>y</b><ul><li><b>y</b></li></ul><ul><li><b>e:0</b></li></ul></li></ul></li><li><b>y</b><ul><li><b>x</b><ul><li><b>y</b></li></ul><ul><li><b>e:0</b></li></ul></li><li><b>y</b><ul><li><b>y</b></li></ul><ul><li><b>e:0</b></li></ul></li></ul></li><li><b>y</b><ul><li><b>y</b><ul><li><b>y</b></li></ul><ul><li><b>e:0</b></li></ul></li></ul></li></ul></main>`

### 31

```clj
(?p :z/title ?h) (?p :z/by ?v1) (?p :z/to* ?v2) (?p :z/has* ?v3) (?v3 :z/name ?v4) (?v2 :z/has* ?v5) (?v3 :z/tag* ?v6) (?v5 :z/tag* ?v7) (?view = [:main [:ul ... #{[:li [:b ?v4] [:ul ... #{[:li [:b ?v7]]}]]}] [:ul ... #{[:li [:b ?v6] [:ul ... #{[:li [:b ?v1]]}]]}]])
```

- before: `<main><ul><li><b>zz</b><ul><li><b>y</b></li></ul></li><li><b>zz</b><ul><li><b>y</b></li></ul></li></ul><ul><li><b>y</b><ul><li><b>e:0</b></li></ul></li><li><b>y</b><ul><li><b>e:0</b></li></ul></li></ul></main>`
- here: `<main><ul><li><b>y</b><ul><li><b>y</b></li></ul></li><li><b>zz</b><ul><li><b>y</b></li></ul></li><li><b>zz</b><ul><li><b>y</b></li></ul></li></ul><ul><li><b>y</b><ul><li><b>e:0</b></li></ul></li><li><b>y</b><ul><li><b>e:0</b></li></ul></li><li><b>y</b><ul><li><b>e:0</b></li></ul></li></ul></main>`

### 32

```clj
(?p :z/has* ?v3) (?v5 :z/tag* ?v7) (?p :z/by ?v1) (?p :z/to* ?v2) (?view = [:main [:ul ... #{[:li [:b ?v4] [:ul ... #{[:li [:b ?v7]]}]]}] [:ul ... #{[:li [:b ?v6] [:ul ... #{[:li [:b ?v1]]}]]}]]) (?v3 :z/tag* ?v6) (?v2 :z/has* ?v5) (?v3 :z/name ?v4) (?p :z/title ?h)
```

- before: `<main><ul><li><b>zz</b><ul><li><b>y</b></li></ul></li><li><b>zz</b><ul><li><b>y</b></li></ul></li></ul><ul><li><b>y</b><ul><li><b>e:0</b></li></ul></li><li><b>y</b><ul><li><b>e:0</b></li></ul></li></ul></main>`
- here: `<main><ul><li><b>y</b><ul><li><b>y</b></li></ul></li><li><b>zz</b><ul><li><b>y</b></li></ul></li><li><b>zz</b><ul><li><b>y</b></li></ul></li></ul><ul><li><b>y</b><ul><li><b>e:0</b></li></ul></li><li><b>y</b><ul><li><b>e:0</b></li></ul></li><li><b>y</b><ul><li><b>e:0</b></li></ul></li></ul></main>`

### 33

```clj
(?p :z/title ?h) (?p :z/by ?v1) (?v1 :z/name ?v2) (?v3 :z/has* ?v1) (?v1 :z/tag* _) (?v1 :z/tag* ?v4) (?v3 :z/tag* ?v5) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?v2]]}] [:ul ... #{[:li [:b ?v5] [:ul ... #{[:li [:b ?v4]]}]]}]])
```

- before: `<main><b>T</b><ul></ul><ul><li><b>x</b><ul></ul></li><li><b>y</b><ul></ul></li><li><b>y</b><ul></ul></li><li><b>y</b><ul></ul></li><li><b>y</b><ul></ul></li><li><b>y</b><ul></ul></li></ul></main>`
- here: `<main><b>T</b><ul></ul><ul></ul></main>`

### 34

```clj
(?view = [:main [:b ?h] [:ul ... #{[:li [:b ?v2]]}] [:ul ... #{[:li [:b ?v5] [:ul ... #{[:li [:b ?v4]]}]]}]]) (?v1 :z/name ?v2) (?v1 :z/tag* ?v4) (?v3 :z/has* ?v1) (?v3 :z/tag* ?v5) (?p :z/title ?h) (?v1 :z/tag* _) (?p :z/by ?v1)
```

- before: `<main><b>T</b><ul></ul><ul><li><b>x</b><ul></ul></li><li><b>y</b><ul></ul></li><li><b>y</b><ul></ul></li><li><b>y</b><ul></ul></li><li><b>y</b><ul></ul></li><li><b>y</b><ul></ul></li></ul></main>`
- here: `<main><b>T</b><ul></ul><ul></ul></main>`

### 35

```clj
(?p :z/title ?h) (?p :z/by ?v1) (?v1 :z/log {?v2 ?v3}) (?p :z/name ?v4) (?v3 :z/tag* ?v5) (?v1 :z/tag* ?v6) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?v2]]}] [:ul ... #{[:li [:b ?v6]]}]])
```

- before: `<main><b>T</b><ul></ul><ul></ul></main>`
- here: `<main><b>T</b><ul><li><b>b</b></li></ul><ul></ul></main>`

### 36

```clj
(?v1 :z/log {?v2 ?v3}) (?v1 :z/tag* ?v6) (?p :z/by ?v1) (?view = [:main [:b ?h] [:ul ... #{[:li [:b ?v2]]}] [:ul ... #{[:li [:b ?v6]]}]]) (?p :z/title ?h) (?v3 :z/tag* ?v5) (?p :z/name ?v4)
```

- before: `<main><b>T</b><ul></ul><ul></ul></main>`
- here: `<main><b>T</b><ul><li><b>b</b></li></ul><ul></ul></main>`

## Facts of 410000-31loops

```clj
(assert (page:1 :z/title "T")) (assert (e:0 :z/has* e:3)) (assert (e:1 :z/has* e:1)) (assert (e:0 :z/has* e:1)) (assert (e:1 :z/has* e:0)) (assert (page:1 :z/has* e:1)) (assert (e:4 :z/has* e:4)) (assert (e:3 :z/has* e:4)) (assert (e:2 :z/to* e:2)) (assert (e:3 :z/to* e:1)) (assert (e:1 :z/to* e:3)) (assert (e:4 :z/to* e:0)) (assert (e:0 :z/to* e:2)) (assert (e:0 :z/block* e:4)) (assert (page:1 :z/block* e:1)) (assert (e:1 :z/block* e:2)) (assert (e:1 :z/block* e:1)) (assert (e:0 :z/by e:1)) (assert (e:0 :z/inside e:2)) (assert (e:0 :z/name "y")) (assert (e:1 :z/by e:0)) (assert (e:1 :z/inside e:4)) (assert (e:1 :z/note "x")) (assert (e:1 :z/hide "x")) (assert (e:1 :z/tag* "y")) (assert (e:1 :z/tag* "zz")) (assert (e:1 :z/log {"c" e:2})) (assert (e:2 :z/by e:0)) (assert (e:2 :z/inside e:1)) (assert (e:2 :z/note "x")) (assert (e:2 :z/log {"a" e:0})) (assert (e:2 :z/log {"c" e:1})) (assert (e:3 :z/by e:0)) (assert (e:3 :z/inside e:3)) (assert (e:3 :z/name "zz")) (assert (e:3 :z/note "y")) (assert (e:3 :z/tag* "zz")) (assert (e:4 :z/by e:1)) (assert (e:4 :z/name "y")) (assert (e:4 :z/note "y")) (assert (e:4 :z/log {"a" e:4})) (assert (e:4 :z/log {"b" e:1})) (assert (page:1 :z/by e:0)) (assert (page:1 :z/tag* "zz")) (assert (page:1 :z/log {"a" e:3}))
```

### 37

```clj
(?p :z/title ?h) (?p :z/by ?v1) (?p :z/has* ?v2) (?v2 :z/by ?v1) (?p :z/tag* ?v3) (?v3 text/length ?n4) (?v2 :z/note ?v5) (?v2 :z/tag* ?v6) (?v1 :z/tag* ?v7) (?view = [:main [:b ?h] [:s (count ?v5)] [:ul ... #{[:li [:b ?v6]]}]])
```

- before: ``
- here: `<main><b>T</b><s>0</s><ul></ul></main>`

### 38

```clj
(?p :z/by ?v1) (?p :z/title ?h) (?view = [:main [:b ?h] [:s (count ?v5)] [:ul ... #{[:li [:b ?v6]]}]]) (?v2 :z/tag* ?v6) (?p :z/tag* ?v3) (?v2 :z/note ?v5) (?v1 :z/tag* ?v7) (?p :z/has* ?v2) (?v3 text/length ?n4) (?v2 :z/by ?v1)
```

- before: ``
- here: `<main><b>T</b><s>0</s><ul></ul></main>`
