# Formula type schemes

> Design note for generic formulas: `math/sum` as "forall `N` ⊆ NUMERIC: `(of: N, with: N) → is: N`"
> rather than a fixed `u32` signature. Records the declaration surface, the runtime model, the
> inference wiring, the numeric-promotion decision, and the alternatives considered. Companion to
> [`guide.md`](./guide.md) (the "Inference in an open world" section is the user-facing account) and
> the planned range-refinement predicates (which share the lattice-typed cell prerequisite).

## Goal

Built-in and user-defined formulas should be polymorphic where their semantics are: addition works on
any numeric type, comparison on any comparable one, concatenation on string-likes. Today every formula
fixes concrete Rust types (`Sum { of: u32, with: u32, is: u32 }`), so `math/sum` over `i64` facts
matches nothing. The type system should carry the polymorphism: a scheme with a *bounded type
variable*, instantiated fresh at every use site, so that inference flows bidirectionally — a `u64`
input narrows the output to `u64`, a `Float` output requirement narrows the inputs, and a `String`
anywhere is a compile-time conflict.

## Declaration: Rust generics

```rust
#[derive(Formula)]
pub struct Sum<N: Number> {
    of: N,
    with: N,
    #[output(cost = 5)]
    is: N,
}

impl<N: Number> Sum<N> {
    fn compute(input: Input<Self>) -> Vec<Self> { ... }
}
```

The type parameter *is* the scheme variable: sharing is expressed by using `N` in several fields,
scoping and checking come from rustc, and multi-parameter schemes (`Convert<A: Number, B: Number>`)
need no extra machinery. The bound trait carries the lattice bound as an associated constant
(`<N as SchemeBound>::BOUND = Primitive::NUMERIC`), so the derive emits trait-qualified code and never
matches type names syntactically — a bound without a scheme fails to compile rather than silently
degrading.

## Runtime: one visitor over a closed type set

A registered formula must serve every instantiation at runtime, and Rust cannot call a generic
function with a runtime-chosen type without enumerating somewhere. The enumeration lives in exactly
one place: the value lattice's numeric set is *closed* (`UnsignedInt`, `SignedInt`, `Float`), so
`dialog-query` provides one hand-written visitor (`with_numeric(data_type, visitor)`) that routes to
the matching monomorphization; the derive emits a visitor impl per generic formula. Per row, the
instantiation type is determined from the bound input values, the matching `compute::<N>` runs, and
the result is a `Value` of that same type. Other bounds (COMPARABLE, STRING_LIKE) get their own
visitors when a formula needs them; each is a closed set.

## Inference: instantiate per use

When `TypeEnv::infer` walks a `Sum` premise, the scheme allocates one fresh unifier variable with the
NUMERIC constraint and contributes it as the slot type of `of`, `with`, and `is` together — the
per-use instantiation of a rank-1 scheme. The unifier's per-variable `Primitive` constraint *is* the
bounded type variable, and `unify` returning the principal meet (landed ahead of this work) is what
lets composed unifications surface their results. Consequences:

- `sum(?age, 1, ?next)` with `?age` known `u64` infers `?next : u64`.
- `?next` demanded as `Float` downstream infers `?age : Float`.
- `?age` demanded as `String` anywhere is an empty meet: compile error.
- Nothing known: all three stay bounded NUMERIC, and the bound is stamped onto the feeding scans
  (filtering non-numeric facts at the data boundary, per the narrow-on-use semantics).

## Prerequisite: cells carry lattice types

`Cell::content_type` is today a single concrete `fact::Type`; a scheme-bounded or
range-refined slot cannot be expressed. Cells graduate to the lattice `type_system::Type` (and, for
scheme slots, to the unifier-facing variable form). This same change is the prerequisite for the
planned range-refinement predicates, where a cell's type is "String with prefix `p`".

## No implicit numeric promotion

A row whose inputs cannot share the scheme variable — `sum(2u64, 3.5f64)` — is a **non-match**, not a
promotion. Filtered, like every other type mismatch at a scalar slot. The reasons, in order of force:

1. **Promotion cannot be lossless here.** Datomic promotes safely because the JVM supplies
   BigInt/BigDecimal to widen into. Dialog's value lattice tops out at `u64`/`i64`/`f64`:
   `u64 → f64` silently loses precision above 2^53, and `u64`/`i64` have no common type covering both
   ranges. Promotion would not remove the runtime surprise, it would relocate it from "row excluded"
   to "row matched with a quietly wrong value". If promotion is ever genuinely wanted, the honest
   prerequisite is widening the value lattice (BigInt/Decimal) — a storage-format decision to take
   deliberately, not to back into.
2. **Data-dependent output types poison inference and joins.** Under promotion the output's type
   depends on sibling inputs per row, so analysis can only ever say NUMERIC — weakening exactly the
   narrowing that index-range pushdown wants — and `2u64`/`2.0f64` are distinct values with distinct
   index keys, so promoted outputs join inconsistently downstream.
3. **Consistency.** Typed scan slots filter heterogeneous facts; a formula slot that coerced instead
   would make two halves of one type system disagree.

The SQLite comparison that calibrated this: SQLite coerces everything (`'abc' + 1 = 1`) and never
errors; PostgreSQL errors at runtime; dialog filters. Filtering keeps SQLite's
"queries never die on data" ergonomics without fabricating values.

**The ergonomic release valve is literals, not data.** `sum(?age, 1, ?next)` must not die because `1`
defaulted to the wrong width: numeric literals are *polymorphic constants* carrying the NUMERIC bound,
instantiated per row to the data's type with a checked-lossless conversion (`1` fits everywhere;
`1.5` can only instantiate to `Float`; `-1` only to signed). Data-derived values stay strict, and
explicit conversion formulas (`number/to-float`, …) are the opt-in for crossing type strata — exactly
parallel to `Coalesce` being the explicit opt-in for absence.

## Alternatives considered

- **Scheme labels as field attributes** (`#[scheme(a)] of: Number`): rejected. Invents an annotation
  language rustc cannot check, handles multi-parameter schemes awkwardly, and the `Number` newtype
  hides which cells share a variable.
- **Hand-written `Cells` for generic formulas only**: rejected; gives up the derive ergonomics that
  make formulas pleasant, precisely for the formulas users touch most.
- **Implicit promotion**: rejected above; recorded with its prerequisite (a wider value lattice)
  should it ever be revisited.

## Where errors surface (summary)

Compile time: empty meets (known types misaligned), literal outside a cell's bound. Evaluation:
no type errors — rows that cannot instantiate the scheme are non-matches, and inference must be
inspectable (the planned diagnostics surface reports what narrowed each variable and what was
filtered where).

## Addendum: the TEXTUAL scheme (prefix predicates)

User direction after the numeric scheme landed: `starts-with` and its
relatives are **one predicate over a TEXTUAL bound**
(`String | Symbol | Entity`, now `Primitive::TEXTUAL`) rather than
per-type variants. Three properties fall out:

- **The prefix literal refines the scheme.** Each textual type has a
  lexical grammar (entity URIs, `domain/name` symbols), so a literal
  prefix that cannot begin a value of some member type drops that
  member from the subject's inferred kind — a space excludes
  entities, a prefix longer than any symbol excludes symbols. As
  built (`constraint/starts_with.rs`), the refinement is
  conservative: only *certainly impossible* members drop. A symbol's
  validator enforces just a 64-byte cap (its charset is unenforced
  upstream), so only length excludes `Symbol`; an entity's
  serialized URL always begins `scheme:` and never contains raw
  whitespace or control characters, so those exclude `Entity`; and
  `String` admits any prefix, so the contributed set is never
  empty — the all-members-drop case cannot arise from the prefix
  alone. Statically-known no-matches surface instead as an empty
  *meet* when the refined set collides with a subject already
  narrowed elsewhere (`?x.entity()` plus a prefix with a space),
  which is the ordinary known-types-misalign compile error.
- **Filter semantics per row**: instantiate to the value's type,
  compare the lexical prefix; non-textual values are non-matches via
  the bound, like every other scheme mismatch.
- **Pushdown-ready**: the refined kind plus the prefix is exactly
  the per-stratum index range bound the scan pushdown consumes.

Numeric range predicates (`<`, `<=`, `>`, `>=`) follow the same
shape with an interval-flavored payload instead of a prefix. As
built (`constraint/compare.rs`): both sides are bounded NUMERIC at
inference and a row orders only within one numeric type — mixed
data is a non-match, exactly the formula arithmetic semantics — with
the polymorphic-literal release valve: a *constant* side adapts
losslessly to the data's type per row (`1` orders against floats as
`1.0`; `1.5` against integer data is a non-match), data never
adapts. One deliberate gap from the formula schemes: a comparison's
sides are bounded but not *linked* to one shared instantiation
(constraints go through the generic schema walk, which has no
scheme labels), so `?a < ?b` does not statically force `?a` and
`?b` to one numeric type. Soundness lives in evaluation; the
planned per-atom interval refinements are the place linking (and
range pushdown) becomes worth carrying through the lattice.

## Addendum: the number band

Since 0.3.0 numbers are one band (`notes/identity-storage-notation.md`):
a non-negative number is stored and read back as a natural whatever
type wrote it, an `integer:` field reads it as the integer it is, and a
`float:` field as the float. That retires the first ground of "No
implicit numeric promotion" above for naturals and integers, which now
have a common type by construction, while the second (data-dependent
output types) still stands. The scheme model is kept, with these
amendments:

- **Reads type the operands, wherever they are written** (#1718).
  `TypeEnv::infer` no longer allocates a scheme variable that the cells
  share as each formula is met. It takes what every premise says first,
  and settles the schemes after: an operand a premise reads in one number
  type keeps it, one still open takes the type of the others, and a result
  is of the widest type among them. So a natural and an integer are
  each computed as they are read, in every order of the premises, where
  they were refused in some orders and answered in others. A whole number
  and a float are refused in every order, as they were in 0.5.0, and "No
  implicit numeric promotion" stands for them. A number written
  in that the operand's type does not hold, `-1` beside a natural, is
  refused, in every order.
- **A difference is signed.** `math/difference`'s `is` is the scheme's
  *signed image* (`Number::Signed`, `Cell::signed_of`): `SignedInt` when
  the operands are integers, naturals included, `Float` when they are
  floats, and left at `SIGNED_NUMERIC` while the operands are open. A
  natural minus a larger natural is the negative integer it is, not a
  non-match. The type is fixed by the operands' type, not by the row,
  so inference stays static. At run time two integer-typed values of
  different storage variants (a natural and a negative integer) compute
  as integers; a float paired with an integer is still a non-match.

- **A head field reads the band.** The analyzer checks every numeric
  head field against its variable's inferred type through the band's
  readings: a natural reads as an integer and a float, an integer as a
  float; an integer does not read as a natural (it may be negative) and
  a float not as an integer (it may have a fraction).
  `TypeError::HeadField` names the field, the variable, both types, the
  reason, the way out (`?n >= 0`, `math/floor`, or widening the field)
  and the premise that gave the variable the offending shape. A head
  field also *narrows* an open numeric variable to what it holds, the
  bidirectional flow the "Inference" section promises, so a count read
  through an untyped field and stepped by a polymorphic literal is a
  natural when the head is.

- **A comparison narrows an integer to a natural.** A lower bound that
  proves every value non-negative (`>= 0`, `> -1`) makes an integer's
  type a natural (`Type::normalized`), so a guarded decrement
  (`difference`, then `>= 0`) satisfies a natural head, and the guard is
  the author's own visible filter on the negative case.

- **Floats reach integers through a formula.** `math/floor`,
  `math/round` and `math/truncate` take any number to an integer; they
  are the explicit crossing from a float to an `integer:` field, as the
  "release valve" paragraph wants data crossings to be.

What is still not done: a subtype lattice in the unifier. `sum(?n, -1)`
with `?n` a natural is still a compile-time conflict, since the scheme
asks all three cells to share one type and `-1` is no natural; the
head check and the signed difference cover the cases this came up for.

