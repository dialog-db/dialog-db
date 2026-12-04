# Pilot: can Haiku read and write the relation notation from one page

2026-12-04. Two rounds run by the supervising session before it had read
how [K1 and K2](https://github.com/dialog-db/dialog-db/blob/research-data/design/macros/rounds/k01.md)
were run. They fall short of those rounds and are kept as a pilot:

- no criteria and no predictions were written before either run;
- one reader a task, where K1 and K2 call a difference of one reader in
  five noise;
- the readers were `general-purpose` agents, model `haiku`, told to read
  one file and use nothing else;
- the first attempt of round two read a file that was not there yet and
  was run again in the same agents.

Every prompt and every final answer, unedited, is in
[`pilot.jsonl`](pilot.jsonl). Round one read the guide at `d20f9387`,
round two at `be4699c7` (`haiku/guide.md`).

## What differed between the rounds

Round one wrote every rule as `(assert :db/name N [facts…] premises…)`.
Round two used the maintainer's forms: `(assert head attributes…
premises…)` for one subject and `(assert* [heads…] …)` for several, and
the guide said in words that the head is asserted and every
parenthesised form after it is a condition.

## What was seen

| task | round one | round two |
|---|---|---|
| explain a library | took a fact in the rule's list for its premise | every answer right |
| extend a library | right shape; `option` in a query's head | right shape; added `:route/path` to an offer |
| write a library | right shape; `(option text)` in a payload | right shape |
| find planted mistakes | 7 of 7 | 8 of 8, and two not planted |

Scored after the fact by the supervising session, against no criteria
written beforehand. Nothing here is a result. It is where the questions
for K3 came from.
