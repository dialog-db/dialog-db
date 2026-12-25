# Review: rules about syntax stored on a branch, the code

Read at `f73b62eb5` of `claude/project-thread-5mnftx` (first at `2ea7c5f4c`).
Ran `probes/stored-rules.rs` there; it needs a `[[test]]` entry in
`rust/dialog-notation/Cargo.toml`. I wrote its rules with
`:syntax/expansion`, since the driver joined at that commit refuses the
starred one. Its builder was still changing this code, so this is a first
look and not a verdict. Not run: its own tests, whole suites, wasm.

## Has to change

**C1. A rule over a call with named parts is stored, and never matches.**
Ran.

| rule | as written | stored and loaded |
|---|---|---|
| `(app/in {:a ?x})` to `(app/out {:b ?x})`, given `(app/in {:a 1})` | `(app/out {:b 1})` | nothing says what the form is |
| `(app/in a: ?x)` to `(app/out b: ?x)`, given `(app/in a: 1)` | `(app/out b: 1)` | same |

The rule passes `stored` and its check by the driver, and then does
nothing, with no message. `told` gives the driver `(app/out {"b" ?0})`: the
key is text, so the map is one part of the call and not its named parts.
The sync test passes because its pattern has `... ?keys` in the map, and
its forms have no named part in a template. "It reads back the rule it
stored" compares entities, and both spellings store as one value, so it
cannot see this. `stored` has to compare what `told` gives with the rule
that was written, and the test has to expand forms, for a call with named
parts in the pattern and in the template.

## Sent earlier, at `2ea7c5f4c`

- The commit in the repository crate accepts rules the driver refuses.
  `expand_stored` now sets such a rule aside one at a time, which answers
  the peer's half. Its builder is testing it.
- Every rule of a cycle was set aside, so a peer could turn off a rule that
  worked. Its builder says only the newest now is; not pushed when I read.
- A cycle through `:syntax/expansion*` is not seen. It cannot matter until
  the driver can read that relation.
- A step costs two trips, not the one the module comment says.

## Smaller

- `#{}` in a pattern or a template cannot be stored: "a blank member of a
  set". The same rule works where it is not stored. Ran. It is refused at
  the store, so nothing breaks later, but the message does not name the
  cause.
- The name of a rule, `:name`, is dropped by `stored` without a word.
  Reading only.

## Tried, no fault found

- A relation whose name holds a space, a parenthesis or a semicolon cannot
  be an entity, so a peer cannot write text into the rule through it. Names
  such as `app.x/a*`, `app.x/...` and `syntax/warning` pass the value check
  and are refused by the driver, so the rule is set aside.
- Text with quotes, numbers, a quote inside a template, a variable written
  twice, blanks, a list with a rest and runs expand alike before and after.

## The whole, at `16c765ec7`

Ran `probes/stored-hostile-rules.rs`: 21 awkward rules, each stored beside a
good one. C1, `#{}` and the message for it are fixed. Not run: its own
tests, whole suites, wasm. The trip counts are read from its tests, not
measured by me.

**C2. Two rules that clash make every compile of their word slow.** Ran, one
form, `n` other rules for its operator, debug assertions off:

| n | no clash | two rules that clash |
|---|---|---|
| 20 | 0.17 s | 0.59 s |
| 40 | 0.33 s | 1.6 s |
| 80 | 0.66 s | 5.1 s |

`expand_stored` reads the rules again for every one it adds, and does so
again each time an expansion brings a new word. One rule from a peer that
clashes with one already there is enough to set it off, and it stays until
someone withdraws it. Only rules on the relation they clash over need to be
taken one at a time. `Error::Together` names its rules since `b5674bb5b`,
so the newest of those can be set aside and the rest read once more.

**C3. The reason given names no rule.** Ran: "the rules  cannot be evaluated
together", with nothing between. The later commits of the origin branch
may fix it; they are not in this one.

Without any clash, reading costs about 8 ms a rule on each compile, each
rule read alone and then all together. A rule read alone once gives the same
answer every time, so it could be kept by its entity.

Tried, no fault found: a rule that expands to itself doubled refuses its own
form and leaves the budget of the others; a word met only in an expansion is
looked up; rules concluding text, a number or a map; rules with no operator,
an operator with no domain, an unknown relation of syntax or a subject that
is no form are refused where they are stored. Two replicas at one revision
order rules by what the revision holds, so they set aside the same ones. By
reading.
