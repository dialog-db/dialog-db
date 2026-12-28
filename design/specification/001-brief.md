# Rules about syntax: the specification, in brief

2026-12-24, for the maintainer to correct. Every line is marked: **[you, date]** is
your decision in your words or close to them; **[chapter]** is your Definitions
chapter of 2026-12-07; **[mine]** is my reading or proposal and is not decided.
Nothing here is taken from a 0.5 form.

## 1. What it is

An author defines a new form by writing an ordinary rule. No implementation changes.

```clj
(rule (deduce (?f :syntax-expansion* `(assert (?who :app/greeting ?text))))
  (?f :syntax-form `(app/greet ?who ?text)))
```

After this, `(app/greet person:ada "Hello")` compiles as
`(assert (person:ada :app/greeting "Hello"))`. The rule is stored and synced like any
rule, so a peer can use `app/greet` after the next sync. Dialog's own written forms
(`concept`, `view`, `effect`) are defined the same way.

- A rule about syntax is a regular rule, not something made to look like one. **[you, 12-23]**
- It is written with `concept`, or with the map form of `deduce`. The short
  `(deduce HEAD premise…)` is removed. **[you, 12-24: "Remove short deduce"]** That a rule
  about syntax is then a `concept` is **[mine]**, following from it.
- If users cannot define and sync them, the feature is not done. **[you, 12-24]**

## 2. The way down

read → expand → resolve → compile → store. **[chapter]**

1. **Read.** Text becomes forms. Each form is a value; the reader writes it as a fact,
   `(form:F :syntax-form TREE)`, in a layer that lasts only for the compile. `form:F`
   is the hash of the tree, never its position in the text.
2. **Expand.** Rules about syntax run until no form has an expansion left. What is left
   is `deduce`, `induce` and `claim` in short names.
3. **Resolve.** Each short name is replaced by what its claim says. A row
   `(?item :grocery/done ?d)` becomes the primitive fact
   `(_ dialog/claim-one {:the :demo.grocery/done :of ?item :is (boolean ?d)})`. The row is only
   what an author writes; its name has no known domain until a claim resolves it. **[you, 12-24]**

4. **Compile.** Variables are renamed and premises sorted, giving the canonical form.
   Its hash is the rule's identity. What that loses goes in a source map.
5. **Store.** The canonical form is stored as data under the rule's entity, never as
   text to parse. **[you, 12-23]**

## 3. What a rule about syntax reads and concludes

It reads `(?f :syntax-form PATTERN)` and concludes one or more of:

| Relation | Meaning |
|---|---|
| `:syntax-expansion*` | the form becomes this form, compiled in its place |
| `:syntax-concept*`, `:syntax-deduction*`, `:syntax-induction*` | the form compiles to this core form |
| `:syntax-error*`, `:syntax-warning*` | `{:at ?part :reason "…"}`; an error refuses the form |
| a relation of the author's own | read by other rules about syntax |

- A rule may conclude intermediate relations that other rules read, and order falls out
  of that; nothing declares an order. **[you, 12-23]**
- These relations are under the reserved `dialog.` prefix. Only the reader writes
  `:syntax-form`; only a deduction (a `concept`, a `deduce`) concludes the others. **[you, 12-22/23]**
- Only Dialog's own rules may be for an operator with no namespace (`concept`). Anyone
  with write access may add a rule for a namespaced operator. **[you, 12-22]**

**Patterns** are written after a backtick.

- A constant matches itself; `?x` binds a part; `... ?x` takes the rest. A pattern is
  closed: every part of the form must be accounted for.
- `...` and what follows it are one node, everywhere. **[you, 12-23]**
- List: taken as spelled, `[?first ... ?between ?last]`. **[you, 12-24]**
- Set: the parts divide the set. A part with `...` holds every member that fits it; a
  part without holds exactly one. Where two fit a member, the more specific takes it,
  judged from the left. Two parts of equal specificity are refused when the rule is
  defined. Order never matters. `#{?first ... ?rest}` is not allowed. **[you, 12-24]**
- A variable only the expansion names is the expansion's own and is fresh in each use.
  One named only once is refused; write `_`. **[you, 12-22]**

**Relations on a form** are written `@key value` among its parts:
`(rule HEAD @name :hello/world PREMISE …)`. **[you, 12-24]**

- Labels (`name:`) are dropped. `:in` stays a named parameter.
- The relation becomes a fact on each definition the form gives. No rule about syntax
  has to carry it; a rule may read it.
- It is outside identity. A rule is identified by its canonical entity, never by name;
  a name only finds it.
- `@doc/tag* :a, :b` gives two values. A comma is blank inside a map and a list.

## 4. How they run

- The meaning of a rule about syntax is what the query engine concludes from it. **[you, 12-23]**
- Matching patterns ahead of the engine is allowed only as an optimisation, like a JIT.
  It must give exactly what the engine alone gives, and nothing of it is stored. Where
  the engine cannot run a rule, the engine is fixed, for all rules. **[you, 12-23]**
- Two rules that give one form two different expansions refuse the form as ambiguous,
  naming both rules. The author narrows one rule with `unless`. **[you, 12-22: "Conflict plus narrowing"]**
- All replicas must converge: the same forms and the same rules give the same records,
  in whatever order rules arrived. **[you, 12-22]**
- A form that compiled keeps working when a rule is added later. **[you, 12-22]**

## 5. The stored form and its identity

A rule about syntax ends as a primitive `deduce` like any other. No storage form exists
for syntax rules alone. **[you, 12-23]** The grammar is the chapter's:

```clj
rule ::= (deduce {:when set :assert set}) | (induce {:when set :assert set? :retract set?})
fact ::= (layer selector {:the attribute :of term :is value :deduced term?})
term ::= ?0 | _ | (type ?0) | (type _) | constant
```

Ana's rule, compiled. This listing is **[mine]**; you have not seen it:

```clj
; deduce:1:‹reference›
(deduce
  {:when   #{(:memory dialog/claim-one {:the :dialog.syntax/form   :of ?0 :is `(app/greet ?1 ?2)})}
   :assert #{(_ dialog/claim-many    {:the :dialog.syntax/expansion :of ?0
                               :is `(assert (?1 :app/greeting ?2))})}})
```

- Two authors who use other variable names or another premise order store one rule;
  their source maps differ, and both maps are kept. **[you, 12-24]**
- Variables are `?0`, `?1`: plain numbers. **[you, 12-24]**
- The numbering is deterministic, the same on every replica, and does not depend on
  written order. A variable used once is `_`. **[you, 12-24]**
- The identifier is kind, version, reference: `deduce:1:…`, `induce:1:…`. The version is
  also inside what is hashed. Its alphabet is `0-9a-y`; `z` means another character
  follows. **[you, 12-24]**
- `( )` is a list and `[ ]` is a tuple: two kinds of value. **[you, 12-24]**
- A number written in a rule is seen through its attribute's type, so `1` and `1.0`
  are one rule. **[you, 12-24]**
- A replica holding part of a space fetches only the rules about syntax for the
  operators it compiles. Definitions should sit together in the tree so one fetch
  brings neighbours. **[you, 12-23]**
- 0.5 forms are migrated and rewritten. They shape nothing here. **[you, 12-24]**

## 6. Open, for you

**Against the guide as updated for 0.6** (`guide/src/definitions.md` on `docs/guide-0.6`,
`8bd27332`, pull request #1632; written by the session that drives 0.6, not yet read by
you). It agrees with parts 1 to 5 here and writes the same rule about syntax. Where it
says more, or other, than this page:
- A list and a tuple are values in its grammar, each with `... term` for the rest. So a
  form can stand where a value stands; what it leaves open is how a form taken as data
  is marked (#1550). Point 1 below narrows to that.
- `(unless premise)` is written as a member of `:when`, and the guide (at `b3e380bf`)
  lists it as still open, with whether `:syntax-expansion` is starred: points 6 and 7.
- An `induce` has `:on attribute?`, its trigger. Not in this page before.
- What a rule derives is in no layer, so the layer of a conclusion is `_`.
- `selector` is called `pick`; a value has no `(option term)`.
- It has no `:by` (point 3) and says nothing on what a version counts (point 4).

1. ~~A quoted pattern as the value of `:is`.~~ **Decided 12-25:** "Form should be allowed,
   just like in the view we allow a view tree." A quasi-quoted form is a value. A
   variable in an expansion that no premise binds is the expansion's own and is
   numbered with the rest **[mine, following 12-22]**.
2. ~~The layer of `:syntax-form`.~~ **Settled 12-25** by your "if they are deductions layer
   does not matter does it ?": the compiler gives `:syntax-form` for the forms it compiles,
   as a deduction is given, in no layer. A rule reads it with no `:in`, as written in part 1.
   No `:meta`. (I had called `:meta` and withdrew it.)
3. ~~`:by` on a fact.~~ **Decided 12-25:** "Separate relation". The compiler gives, beside
   each conclusion, ``(?form :syntax-origin* {:concluded ?expansion :rule ?rule})``; the
   primitive fact gains no slot. **Confirmed 12-25:** "Right as built", with `:kind` added:
   `{:concluded … :kind … :rule …}`. Later the same day `:kind` went ("not sure I like :kind
   necessarily nor it seems necessary"): `{:concluded … :rule …}`. Your plain relations were compared the same day and
   the built one kept ("I'm ok with your form"): the source of an expansion is
   `:syntax-expansion` read from its other end.
4. **What a version counts.** The highest version among the constructs a definition
   uses, so adding a construct moves no existing definition. **[you, 12-26]**: "Exactly",
   to "only rules that use the new feature".
5. **`4.3` where the attribute is `integer`.** **[mine]**: refused when the rule is
   defined, as a write of it would be.
   **Since 04:05Z, from the plan on #1613:** the grammar has `(type ?0)` and no
   `(type constant)`. The 0.6 side argues the form must say the type a written number is
   seen through, or one text under two claims is one rule with two answers. Open, with
   the maintainer by way of #1613.
   **Decided 12-25:** the stored form keeps the type, `(integer 4)`, in premises and in
   writes; an author writes `4`. A number tied to a variable by `=` is put in its place,
   with the variable's type.
6. ~~`:unless`.~~ **Decided 12-25:** "Member of when". `(unless premise)` stands among the
   members of `:when`; the rule has no `:unless` key.

7. **Is `:syntax-expansion` starred?** **Settled 12-25** ("Warning first"): starred, every expansion is kept, and two
   rules giving one form the same kind is a warning (#1692). Consent for a new rule is #1691.
   Was: You said "Starred" on 12-22; the build treats it
   as one value and refuses two that differ.

## 7. Built, and not

| | State |
|---|---|
| Rules about syntax run by the engine alone | Built on a branch; matches the faster way on 410 of 447 compared parts |
| Rules told apart by entity, with `:by` | Built on a branch; unreviewed |
| Set pattern | Being built now |
| `@key value`, comma | Landed on the 0.6 integration branch by the other workstream |
| The prelude on the 0.6 integration branch | Still written the chapter's way, `(expand PATTERN)` and `(syntax TEMPLATE)`, rules tried in written order. The relations of part 3 are on my branches only |
| `?0`, the identifier, list and tuple, numbers through the type, a map per writing | Not built |
| Storing, syncing and finding a rule about syntax on a partial replica | Not built |
