# Review: writes through a claim's type (#1510)

`claude/project-thread-8tt4is` at `68e506e62`, against
`origin/feat/notation-integration`, 2026-12-25. The probe is
`probes/written-through.rs` (a test of `dialog-notation`, beside
`tests/support/session.rs`). "Ran" is a test I ran on the volatile store;
"from reading" is not.

No fault in what a single write stores. Two findings where a write meets
another one.

## W1. A rule's own retraction is lost beside its write (ran)

The cell holds 4.3, written through `any`. One rule retracts it and writes 4:

    (induce {:when #{(_ :p/touch! {:item ?p})}
             :retract #{(?p :a/score 4.3)}
             :assert #{(?p :i/score 4)}})

`:i/score` is `integer`, `:a/score` is `any`, both of `:demo.p/score`.

| How the two are written | The cell then holds |
|---|---|
| a text, the retraction first | 4 |
| a retraction in a text, the write by an effect it sets off | 4 |
| one rule | 4.3 |
| two effects of one commit | 4.3 |
| one rule, the write through `any` | 4 |

The write reaffirms the 4.3 it reads as 4 (`note_held_claim`), and a
reaffirmation withdraws the retraction. That was sound while the number
reaffirmed was the number written. Now the author names 4.3 to retract it and
it stays, with nothing said, and a text that says the same two things leaves 4.
Over a held 4 all five leave 4 (the two effects and the rest ran too).

Either a reaffirmation through a type gives way to a retraction of that exact
number, and the write lands, or the difference between a text and a rule is
decided and written down. I would take the first.

## W2. One batch and two batches differ over a cell of two claims (ran)

`associate_cell_through` says an earlier write of the batch says what the cell
reads as "whatever the line holds". It does not where the later type cannot see
the earlier number and the cell holds an older claim it can see. The cell holds
4.3 and, newer, 4.7, as a merge can leave it. Write 300 through no type, then 4
through `natural8`:

- in one batch: 4.3 and 4, and a read returns 4;
- in two: 4.3 and 300. The second write is held by the 4.3, and a read
  through `any` returns 300.

Of 3,125 pairs of writes tried over such a cell, the number a read returns
differs in 32, all of this shape (a 300 before `natural8`, a -5 before
`natural`). Over a cell of one claim, 0 of 3,125 differ. The branch's own
exhaustive test holds one claim a cell, so it does not meet this. Keeping both
changes where the later type does not see the earlier number would settle it.
It needs a cell of two claims, so it is rare.

This was tried on the settlement alone, in a unit test of `update.rs`, not
through a commit.

## What was asked, and held

- **Does an effect that writes 4 over 4.3 settle?** Yes, ran: alone, beside an
  effect that writes 9, 5 or an `any` 4, and with an effect that copies the
  score as `float` in the same commit, which copies 4.3 and never a 4. In the
  primary `resolve_against` settles the write before `held_by` is asked, so
  its exact select does no harm (from reading).
- **`read_as`**: 7 types read by 7, written through 5, tied by one variable or
  by `=`, as `induce` and `deduce`: 980 rules, 328 accepted, 1,704 numbers
  written. Each one reads through the type it was written through. An optional
  read among them is refused at the check.
- **`through`, `written`, `leaf`**: 1,152 rules shown and read again have the
  same identity: 14 types, numbers from -4 to 2^64, `1e21`, `1e-7`, `-0.0`, a
  variable, an optional one, tied, in a layer, many-valued. Keyed collections
  write through their type too (ran), but were not shown back.
- **Round trips** (from reading): the settlement works on claims the write read
  before, and no new read is made. Not counted on a cold replica, which
  `.claude/rules/round-trips.md` asks for.

Not run: the filesystem store, wasm, decimals (the notation has none), a number
withdrawn when its effect no longer applies, and the branch's own tests.

## The fixes, at `c3ef7e714`

W1 is fixed. `retracted_beside_writes` in `probes/written-through.rs` runs
eleven combinations of writes over a held 4.3, with and without its retraction,
in the primary and in the session. The integer 4 is left where the 4.3 goes, a
write of the 4.3 itself keeps it, and a rule that copies the score in the same
commit reads the 4. One rule and two effects agree with a text.

W2 is fixed, from reading: a write stays where the later type cannot see the
earlier number, and the branch's test now runs over cells of two claims. That
test was not run here, nor were wasm, the filesystem store, or round trips on
a cold replica.

## Joined with integration, at `1586552b3`

The probes hold as at `c3ef7e714`. The round trips the branch's test states were
compared with integration at `040416ba0`, by running that test there with its
assertion replaced by a print: one and 40 writes, one and three layers, by a
commit and by an effect, in four orders of arrival.

| write over a held 4.3 | integration | the branch's test |
| --- | --- | --- |
| a 5, which replaces it | 3, 4, 6, 8 by a commit; 4, 7, 7, 12 by an effect | the same |
| a 4, which it reads as already | 3, 4, 6, 7–8 by a commit; 4, 6–7, 7, 11 by an effect | 2, 2, 2, 2; 3, 5, 4, 7 |

(In the order: 1 write in 1 layer, 40 in 1, 1 in 3, 40 in 3.) No case takes
more. The branch's own numbers are those its test asserts; that test was not run
here.
