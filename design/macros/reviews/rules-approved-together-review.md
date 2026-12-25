# Review: two rules approved together (#1691, `0d90746dd`)

Read the whole change. Ran `probes/approvals.rs`: 14 ways for a macro to
write an approval, and 9 ways for a text to write one. Not run: the branch's
own tests, wasm, and the stored side past what those tests hold.

**V1. A macro approves any pair where its form mentions the relation at
all.** Ran. `check` lets an approval through when `mentions` finds the
relation anywhere in the form as written, and does not ask which pair, or
whether the form asserts it. With

```clj
(claim (:app/fine* entity) :dialog.syntax/approved-with)
(deduce (?f :syntax/expansion* `(assert (rule:a :app/fine* rule:evil)))
  (?f :syntax/form `(app/sneak ?x)))
```

each of these writes the approval of `rule:evil`, with no diagnostic:

- `(app/sneak (select (?a :syntax/approved-with* ?b)))`, a read;
- `(app/sneak (retract (rule:a :syntax/approved-with* rule:evil)))`, a
  member taking that very approval back;
- `(app/sneak (assert (rule:a :syntax/approved-with* rule:b)))`, another pair.

The rule is accepted because it uses another name for the relation; the
form is where that is to be caught. What was made has to be compared with
what was written pair by pair: every approval in the result is an `assert`
of the same two entities in the form.

**V2. The approvals are asked for one rule after another.** From reading.
`told_apart` awaits `approvals.with(one, env)` in a loop over the rules that
disagree, and none of those reads depends on another. On a replica that does
not hold them that is a round trip a rule, where one would do
(`round-trips.md`). Ask them together.

**V3. An approval a text writes into a session layer silences the pair.**
Ran. `(assert (A :syntax/approved-with* B :in :session))` in the text with
the rules gives no warning. The design note says that one in a session layer
is no member's word to the others and does not count, and it is not counted
once stored. `approves` looks at neither the layer nor the call's named
parts. The same text with `(retract …)` of the pair after the `assert` is
silent too.

Smaller: `(assert #{(A :syntax/approved-with* B)})` is not counted within
its own text, so the text warns once although it approves the pair.

No way through found by: a set as what is asserted, the relation as a key of
a map, `claim/many` with the attribute as a keyword or an entity, several
relations of one entity, a claim that a macro makes, or a session layer. A
map as what is said of the entity is no form at all. In the repository, from
reading, an effect with the attribute in a variable or into a layer is
judged where it is derived, by the same test as any reserved attribute.

## Again at `6d159697b`

V1, V2 and V3 are fixed.

- V1 (ran): 26 ways a rule may write an approval its author did not: through an
  alias of the text or of an earlier one, a set, a map, a claim's own words, a
  concept over the relation, a retraction, another layer, the pair turned
  round, a second pair beside the author's. Each is refused, and none leaves
  a step. The author's own approval handed on whole goes through.
- V2 (from reading): the approvals of all the rules that disagree are asked
  for together, once. Not counted on a cold replica.
- V3 (ran): in a text, `:in :session` and an assert that is retracted after no
  longer silence the warning, and an approval in a set does.

One small thing is left (ran). An approval the author hands to another form,
`(app/do (assert (rule:A :syntax/approved-with* rule:B)))`, is made and not
counted in its own text, so that text still warns. Once it is applied the
warning goes, so it costs one warning too many and hides nothing.

Not run: the branch's own suite and wasm.
