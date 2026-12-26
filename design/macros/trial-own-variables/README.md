# Trial: do weak models write an expansion's own variables right?

Run on 2026-12-22 and 2026-12-23, after Irakli decided that a variable only the
expansion names is the expansion's own and that one named once refuses the
rule. He asked: "Maybe we can also trial with lowest tier models to assess if
they get it right or make mistakes". The rule is in specification 001, section
"Variables an expansion introduces".

## Question

Given a short description of rules about syntax, does the lowest-tier model
write correct rules? Where it does not, is the rule refused, or is it accepted
and wrong?

## Method

Each run is one fresh agent on the lowest-tier model. It reads one sheet and
writes six rules, with no other source and no feedback. Eight runs read each
sheet.

| Arm | Sheet | What it states about an expansion's own variables |
|---|---|---|
| A | `sheet-stated.md` | The rule as decided, in two paragraphs |
| B | `sheet-premise.md` | The premise it replaced, `(:hint syntax/fresh ?variable)` |
| C | `sheet-examples-only.md` | Nothing. The examples of arm A, without the two paragraphs |

The three sheets are the same in every other line. The tasks:

| Task | What it asks for | What it tests |
|---|---|---|
| T1 | A form for one fact | Nothing about own variables |
| T2 | A form for two facts that share an unnamed date | An own variable that joins |
| T3 | A form for "has a due date, whatever it is" | A part where any value will do |
| T4 | A form that defines a whole rule | Two own variables in a rule the expansion writes |
| T5 | A form that matches a keyword and not a text | A test as a premise |
| T6 | A form for "something is a comment on it" | Any value will do, at the subject |

`trial.rs` defines each answer in the implementation and expands one use of it.
`grade.py` compares the result with the expected form. A variable that the
implementation made is matched by where it stands, not by its name, and one
that stands in a single place counts the same as `_`. An answer is right when
the use expands to the expected form, refused when the rule is refused as it is
defined, and wrong when the rule is accepted and the use expands to something
else. Arms A and C ran on the commit that has the rule, `768baa61` of
`feat/macro-relations`. Arm B ran on the commit before it, `e8c85834`.

## Results

| Arm | Right | Refused | Wrong |
|---|---|---|---|
| A, rule stated | 48 | 0 | 0 |
| B, premise stated | 46 | 2 | 0 |
| C, nothing stated | 43 | 5 | 0 |

- No answer in any arm was accepted and wrong.
- Arm B: both refusals are T4. The author did not declare the two variables of
  the rule that the expansion writes. In T6 all eight wrote a variable and
  declared it, where `_` would do.
- Arm C: all five refusals are a variable named once, where the task says any
  value will do: `?c` in T6 four times, `?d` in T3 once. In the other 11 of
  those 16 answers the author wrote `_` without being told the rule.
- The four authors of the five refused answers were then given the error text
  and nothing else. All five answers came back right, each with `_`
  (`answers/C-*-fixed.txt`).

## What the trial does not show

- Whether the check catches a misspelt name. No run misspelt one, and a model
  rarely does. The 5 refusals are all the other case, a variable named once on
  purpose.
- Anything about a rule longer than three lines, a rule that concludes several
  expansions with tests, or an author who means a variable of the expansion to
  meet a variable of the form.
- A difference between arms A and B. Two refusals in 48 is too few, and the
  eight runs of one sheet are near copies of each other: 7 of 8 answers to a
  task were often the same text. Count the sheets as three samples, not 24.
- Anything about people. The sheets, the tasks and the expected answers were
  written by the agent that proposed the rule.

## To run it again

Copy `trial.rs` into `rust/dialog-notation/tests/` of a checkout for each arm,
then:

```sh
TRIAL_NEW=<checkout with the rule> TRIAL_OLD=<checkout at e8c85834> python3 grade.py
```
