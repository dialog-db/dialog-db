# Prior art for set and list patterns in rule bodies

Marks: **[src]** read in the linked primary source. **[run]** observed by running `tsc` 6.0.2 on
a scratch file (not kept). **[unverified]** from memory, not confirmed.
Racket, Datafun, Egison and the AC thesis were read as raw text; the TypeScript pages, GitHub threads,
Maude, Meander, Wolfram, Soufflé and Flix through a summarising fetch, so quote wording may be inexact.
The fork: a part without dots holding a variable means (X) exactly one member fits, else no match,
or (Y) one result row per fitting member.

## 1. TypeScript type-level programming

Ordered (tuples):
- A rest element may sit anywhere in a tuple type, but "only one rest element per tuple, and no
  optional elements after rest elements". Errors TS1265 "A rest element cannot follow another rest
  element", TS1266 "An optional element cannot follow a rest element". [src][run]
  https://www.typescriptlang.org/docs/handbook/release-notes/typescript-4-2.html
- Generic spreads may appear twice in type syntax (`[...T, ...U]`), but inference splits the middle
  between two only when the first has an "implied arity" (the count of rest arguments in a call). [src]
  https://github.com/microsoft/TypeScript/pull/39094 (and the 4.0 release notes)
- `infer` with a leading, middle or trailing rest [run]:
  ```ts
  type First<T> = T extends [infer H, ...infer R] ? [H, R] : "nomatch";
  // First<[1,2,3]> = [1,[2,3]]   First<[1]> = [1,[]]   First<[]> = "nomatch"
  // [infer A, ...infer M, infer Z]: [1,2,3,4] gives M = [2,3]; [1,2] gives M = []; [1] no match
  type Two<T> = T extends [...infer A, ...infer B] ? [A, B] : "nomatch";
  // Two<[1,2,3]> = [unknown[], unknown[]];  same for [1,0,2,0,3] against [...infer A, 0, ...infer B]
  ```
  A rest matches zero or more; "at least one" is a fixed element beside the rest; "optional" is the
  `?` element (`[string, string?]`). An ambiguous split is neither enumerated nor resolved by
  position, and is not an error: both variables come back as `unknown[]`.

Unordered (unions):
- A conditional type on a naked type parameter distributes: with `A | B | C` it "is resolved as
  `(A extends U ? X : Y) | (B extends U ? X : Y) | (C extends U ? X : Y)`". Several candidates for one
  `infer` variable give their union (co-variant positions) or intersection (contra-variant). [src]
  https://www.typescriptlang.org/docs/handbook/release-notes/typescript-2-8.html
- `infer` inside it runs once per member and the per-member results are joined [run]:
  ```ts
  type U = {tag:"assert"; v:1} | {tag:"assert"; v:2} | {tag:"other"; v:3};
  type Elem<T> = T extends {tag:"assert"; v: infer A} ? A : never;       // Elem<U> = 2 | 1
  type Wrap<T> = T extends {tag:"assert"; v: infer A} ? [A] : never;     // Wrap<U> = [1] | [2]
  type ND<T> = [T] extends [{tag:"assert"; v: infer A}] ? A : "nomatch"; // ND<U> = "nomatch"
  ```
  Members that do not fit contribute `never` and vanish. tsc printed `2 | 1`, not the written order.
  With `[T] extends [...]` distribution is off and the whole union must fit. [src for the brackets]
  https://www.typescriptlang.org/docs/handbook/2/conditional-types.html
- `Exclude<T, U>` removes the members assignable to `U`, `Extract<T, U>` keeps them; both need `U`
  known. `Exclude<"a"|"b"|"c", "a"|"b">` = `"c"`; `Exclude<"a"|"b", "a"|"b">` = `never`. [src][run]
  https://www.typescriptlang.org/docs/handbook/utility-types.html
- Empty union: `never` "is the empty union", and over it a distributive conditional "is never
  applied": the result is `never` whatever the branches say (`Elem<never>` = `never` [run]). Labelled
  "Working as Intended". Testing for emptiness needs distribution switched off, `[T] extends [never]`.
  [src][run] https://github.com/microsoft/TypeScript/issues/31751
- "One member and the rest" of a union does not exist. The request was closed as Declined; Ryan
  Cavanaugh: "union order is not something we can ever allow to be observable", "the sort key is an
  internal ID that's generated incrementally", "the same union observed in a language service context
  might have a different ordering". [src] https://github.com/microsoft/TypeScript/issues/13298
  The union-to-tuple hacks read the last signature of an intersection of functions built from the
  union [unverified construction]; the handbook does say "inferences are made from the last
  signature" [src], so they expose that internal order.

**Lesson for the fork (X vs Y):** over unordered members TypeScript offers only "every fitting
member, joined at once" (Y without visible rows; none fitting gives the empty result, not a failure)
and difference against a known set; it refuses pick-one-and-rest. Over ordered tuples it is X-like:
one rest, a fixed element matches exactly one position, two rests are not searched.

## 2. Datafun (ICFP 2016; seminaive evaluation, POPL 2020)

Sources: http://www.rntz.net/files/datafun.pdf , https://www.rntz.net/files/seminaive-datafun.pdf
- A set is consumed in one way only: `⋁(x ∈ e1) e2` (2016), written `for (x ∈ e1) e2` (2020), "the
  least upper bound, over all elements x ∈ e1, of e2", into any semilattice type. Comprehensions are
  sugar: `{e | p ∈ f, ...}` rewrites to `for (p ∈ f) {e | ...}`. [src] (2016 §2; 2020 §2.2, Fig. 2)
- Refutable patterns are allowed in generators. 2016 Fig. 2 expands `⋁(p ∈ e1) e2` to
  `⋁(x ∈ e1) case x of p → e2; _ → ε`: a member that does not fit contributes ε (the least element:
  empty set, false). No error, and the loop as a whole does not fail. [src]
- Non-linear matching is an equality pattern `!e`:
  `R • S = {(a, c) | (a, b) ∈ R, (!b, c) ∈ S}`. [src] (2016 §3.3)
- Emptiness: a loop over the empty set is ε. Asking whether a set is empty (`empty? e`) is not
  monotone, so its argument must be discrete (boxed). Set difference likewise:
  `s \ [t] = {x | x ∈ s, ¬[member [x] t]}`, with `t` boxed "because the operation is not monotone in
  t. This enforces stratification." [src] (2020 §3.1, §5)
- Forbidden, and why: what occurs under `fix` must be monotone, so a set is consumed only by a join.
  Summation and the like "do not form semilattices" and would have to be primitives (`size`, `sum`).
  A general fold `hom : B → (A → B → B) → {A} → B` "effectively linearizes a set in an unspecified
  order. The semantics of hom are, alas, necessarily nondeterministic." [src] (2016 §9)
- There is no pattern for "this member and the rest of the set" and none for "exactly one".

**Lesson for the fork (X vs Y):** Y, but only inside a join: a generator ranges over every fitting
member, a refutable pattern is a silent filter, and none fitting gives the empty value. Difference and
emptiness exist only against a set that is already fixed (stratified): the "`?exclude` bound" case.

## 3. Racket `syntax-parse` (ordered lists; unordered "pieces" via `~alt` under an ellipsis)

- Example from the docs [src] https://docs.racket-lang.org/syntax/stxparse-patterns.html :
  ```racket
  ((~alt (~once (~seq #:a x) #:name "#:a keyword")
         (~optional (~seq #:b y) #:name "#:b keyword")
         (~seq #:c z)) ...)
  ```
  "requires exactly one occurrence of the #:a keyword and argument, at most one occurrence of the #:b
  keyword and argument, and any number of #:c ... The 'pieces' can occur in any order."
  `(#:a 1 #:a 2)` fails with "too many occurrences of #:a keyword".
- `~once`: "must be matched exactly once in the match of the entire repetition sequence"; none gives
  "missing required occurrence of name-expr". `~optional`: at most once, `#:defaults` supplies the
  attributes when absent. `~between H min max`. `H ...+` is `(~between H 1 +inf.0) ...`. Plain `...`
  is zero or more. [src] same page
- Depth: "the ellipsis depth is the number of ellipses the pattern variable 'occurs under'"
  (https://docs.racket-lang.org/syntax/stxparse-specifying.html). In a template a variable "must not
  occur at a depth less than its depth marker; otherwise, an error is raised". [src]
  https://docs.racket-lang.org/reference/stx-patterns.html
  That `x` under `~once` has depth 0 while `z` has depth 1 in the example: [unverified].
- Ambiguity: one match is returned, chosen by order. `~or*`: "The alternatives are tried in order."
  The docs' `((~alt f:final other) ...)` on `(a b c)` gives finals `(c)`, others `(a b)`;
  `(n:nf-id ... rest ...)` on `(a b c 1 2 3)` gives `(a b)` and `(c 1 2 3)`. [src] The order rule for
  `~alt` itself and greedy ellipses are shown by these examples but not stated: [unverified].

**Lesson for the fork (X vs Y):** X with the count spelled out per part (once, optional, between,
any, at least one): a wrong count is a failed match with a message, a match never multiplies, and a
collected variable carries a depth and is refused outside a spread. Its tie-breaks rest on list
position and on the written order of alternatives.

## 4. Egison

- [src] https://egison.readthedocs.io/en/latest/reference/pattern-matching.html
  ```
  matchAll [1, 2, 3] as list integer with     | $x :: $xs -> (x, xs)   ---> [(1, [2, 3])]
  matchAll [1, 2, 3] as multiset integer with | $x :: $xs -> (x, xs)
  ---> [(1, [2, 3]), (2, [1, 3]), (3, [1, 2])]
  matchAll [1, 2, 3] as set integer with      | $x :: $xs -> (x, xs)
  ---> [(1, [1, 2, 3]), (2, [1, 2, 3]), (3, [1, 2, 3])]
  ```
  For a set the "rest" is the whole collection again (the paper: a set holds "infinitely many
  copies" of each element, https://arxiv.org/abs/1808.10603 §4.3). `matchAll` returns every match,
  `[]` when none. `match` "is defined as the first element of the return value of its corresponding
  matchAll" and raises an error when there is none. [src]
- Non-linear patterns use value patterns (`#x`), and every ordered choice is its own result:
  `matchAll [1, 2, 1, 3] as multiset integer with twin $n _ -> n` gives `[1, 1]`. [src] docs
- A join pattern on a list returns every split (paper §4.1: `<join $xs $ys>` on `{1 2 3}`, 4
  results). A not-pattern `!p` exists. [src]
- Cost, from the authors: a failing match costs O(n^(p+min(1,v))) with non-linear patterns against
  O(n^(p+v)) with guards, where "n is the size of the target object, p is the number of pattern
  variables, and v is the number of value patterns". [src] paper §4.2

**Lesson for the fork (X vs Y):** Y in full. Each member variable multiplies the results by n, the
result is a list whose order and duplicates follow the stored order of the collection, and the
one-result form is "first of that list".

## 5. Associative-commutative matching

- Counts [src] https://arxiv.org/abs/1705.00907 (Krebber, thesis, §2.2): commutative `f(x, y)`
  against `f(a, b)` has 2 matches, "a total of n! distinct valid matches" for n variables against n
  arguments; `f(x1+, ..., xm+)` on an ordered subject of n has C(n-1, m-1); commutative `f(x+, y+)`
  against n arguments has "2^n distinct matches", since "each symbol a_i can be assigned to either
  variable independently".
- Complexity: "Just finding one substitution in commutative matching has been shown to be
  NP-complete", AC matching likewise; finding all "is only NP-hard", their number being exponential.
  Both cite Benanav, Kapur, Narendran, J. Symbolic Computation 3 (1987). [src] thesis and
  https://arxiv.org/abs/1710.06915 . The 1987 paper itself could not be read (HTTP 403); that the
  case where each variable occurs once is polynomial is [unverified].
- Maude [src] https://maude.lcc.uma.es/maude-manual/maude-manualch4.html (§4.3, §4.8, §4.9): modulo
  axioms "matching substitutions need not be unique". The manual's
  `ceq hasTwo(NS:NatSeq) = N:Nat == s s zero if NS0:NatSeq N:Nat NS1:NatSeq := NS:NatSeq .` has
  "several matches, each giving a different answer", which "causes the Church-Rosser property to fail"
  and identifies true with false. `match [5] ...` lists matches up to the bound in brackets; the
  `xmatch` example for an `assoc comm` operator prints 12 solutions.

**Lesson for the fork (X vs Y):** Y is the standard meaning of a commutative pattern, and this
literature counts the trap exactly: two collecting variables in one unordered pattern give 2^n
matches, and a definition whose answer depends on which match is taken is ill-defined.

## 6. Briefly

- **Meander** [src] https://github.com/noprompt/meander/blob/epsilon/doc/operator-overview.md : "map
  and set patterns express submap and subset patterns"; `{:a 1 & ?rest}` on `{:a 1 :b 2}` gives
  `{:b 2}`, `#{^& ?rest}` on `#{1 2 3}` the set. "Map patterns with variable keys, set patterns with
  variable subpatterns, ... may have multiple matches": `search` returns all, `find` the first,
  `match` one or throws. `{:b ?b}` against `{:a 1}` binds `nil`. `...` is zero or more, `..n` n or
  more; memory variables `!xs` collect. Under `match` two unbounded parts are a compile error ("A
  variable length subsequence pattern may not be followed by another ..."). What `match` does with
  an unbound variable inside a set pattern: [unverified].
- **Mathematica** [src] https://reference.wolfram.com/language/ref/Orderless.html ,
  https://reference.wolfram.com/language/tutorial/Patterns.html : `Orderless` arguments are kept in
  canonical order; "In matching patterns with Orderless functions, all possible orders of arguments
  are tried", which "can lead to a large number of possible cases". A rule applied with `/.` "just
  uses the first ordering it finds"; `ReplaceList` gives all. `x__` is one or more, `x___` zero or more.
- **Soufflé** [src] https://souffle-lang.github.io/aggregates : no set values; an aggregate consumes
  a relation whole (`y = max z : A("A", z)`). `min` over no tuples leaves the body unsatisfied. "You
  cannot export information from within the body of an aggregate". `count` of nothing is 0: [unverified].
- **Flix** [src] https://doc.flix.dev/functional-predicates.html : a body iterates a returned `Vector`,
  `R(p) :- P(b), Q(e), let p = primesInRange(b, e).` (inputs bound by positive atoms). Lattice
  predicates are written `LocalVar(x; v)` (https://doc.flix.dev/lattice-semantics.html). Merging by
  least upper bound per key, and the effect of an empty vector: [unverified] on these pages.

## What the prior art agrees on

- No system gives a deterministic "one member and the rest" of an unordered collection. It is refused
  (TypeScript), absent (Datafun, Soufflé), or returns every pick (Egison, AC, Meander `search`,
  `ReplaceList`). One-result forms take the first in a stored or sorted order (Egison `match`, `/.`).
- "Every fitting member" is always available, and is order-free where the per-member results are
  joined at once (TypeScript union, Datafun join, aggregates).
- Difference needs the removed side known first (`Exclude`, Datafun `\` with a boxed argument);
  no system solves for both sides of a split except by enumerating.
- Two unbounded collecting parts in one pattern is the recognised problem case: TypeScript declines to
  infer, Meander `match` rejects it at compile time, the AC literature counts 2^n.
- A collected variable is a different kind of variable from a single one: ellipsis depth (Racket),
  memory variable (Meander), tuple-typed rest (TypeScript), a set value (Datafun).
- Where one result is required, counts are written explicitly (`~once`, `~optional`, `~between`,
  `...+`; a fixed element beside a rest and `?` in TypeScript; `__` against `___`; `..n`).

## Where it splits

- A part without dots holding a variable: X-like in the single-result matchers over ordered data
  (`syntax-parse` `~once`, TypeScript tuple elements); Y in every matcher over unordered data that
  binds a member (Egison, AC, Meander `search`, Datafun generators, TypeScript distribution).
- No fitting member: an empty result that is not a failure (TypeScript `never`, Datafun ε, Egison
  `matchAll` `[]`) against an error or failed match (`~once`, Egison `match`, Meander `match`).
- Empty collected part: allowed (`...`, TypeScript rest, `___`, Meander `...`) against required
  non-empty (`...+`, `__`, the `x+` variables of the AC literature).
- Whether multiplicity is observable: yes in Egison (`[1, 1]`) and AC matching; no in TypeScript and
  Datafun, where the result is a set.
- The "rest" after binding a member: member removed (Egison multiset) or the whole set (Egison set).
