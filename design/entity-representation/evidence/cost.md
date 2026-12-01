# What entity strings cost

Main `65ea77b55`, 2026-12-01, release build, callgrind 3.22,
instructions. Nothing was changed in any scenario or baseline.

## In existing perf scenarios

`perf run <scenario>` under `valgrind --tool=callgrind
--collect-atstart=no --toggle-collect=dialog_perf_measured`, then
[`probes/cost.py`](probes/cost.py): each function's inclusive cost within
the measured section. Rows nest (`from_str` includes the URL parse when it
runs; `try_from` includes `key_bytes`, inlined here), so they are not
summed.

| scenario | measured | Uri::check_stored | is_provably_canonical | Uri::from_str | url parse | Entity::try_from(Uri) | Uri::key_bytes | hashed_uri (base58 of a hash) | to_base58 | from_base58 |
|---|---|---|---|---|---|---|---|---|---|---|
| read-scan | 25,517,022 | 314,230 (1.23%) | 262,586 (1.03%) | 10,588 (0.04%) | 0 | 8,076 (0.03%) | 0 | 17,594 (0.07%) | 57,210 (0.22%) | 0 |
| read-point | 16,933,885 | 31,423 (0.19%) | 56,002 (0.33%) | 95,057 (0.56%) | 0 | 35,221 (0.21%) | 0 | 17,594 (0.10%) | 57,351 (0.34%) | 0 |
| query-join | 62,296,802 | 628,460 (1.01%) | 520,734 (0.84%) | 10,287 (0.02%) | 0 | 7,903 (0.01%) | 0 | 17,594 (0.03%) | 71,980 (0.12%) | 0 |
| concept-optional | 165,299,140 | 1,579,963 (0.96%) | 1,276,035 (0.77%) | 30,590 (0.02%) | 0 | 21,171 (0.01%) | 0 | 17,603 (0.01%) | 230,993 (0.14%) | 0 |
| rule-scan | 72,721,498 | 631,420 (0.87%) | 537,191 (0.74%) | 51,881 (0.07%) | 0 | 37,293 (0.05%) | 0 | 17,643 (0.02%) | 404,326 (0.56%) | 0 |
| commit-batch | 318,095,168 | 3,223 (0.00%) | 133,971 (0.04%) | 577,719 (0.18%) | 0 | 289,506 (0.09%) | 0 | 8,767 (0.00%) | 516,592 (0.16%) | 0 |
| commit-rows | 197,492,249 | 3,207 (0.00%) | 487,605 (0.25%) | 1,012,894 (0.51%) | 0 | 743,695 (0.38%) | 0 | 2,613,805 (1.32%) | 4,590,570 (2.32%) | 0 |
| subscribe-fanout | 39,703,444 | 588 (0.00%) | 7,315 (0.02%) | 15,891 (0.04%) | 0 | 11,606 (0.03%) | 0 | 26,395 (0.07%) | 72,099 (0.18%) | 0 |
| export-walk | 29,320,944 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |

Read: checking stored entities is about 1% of a scan (`read-scan`: 314k
of 25.5M for 2,000 entities, about 157 instructions each; `query-join`
1.0%; `concept-optional` 0.96%). Every one takes the byte-scan fast path:
the URL parser never runs. Commit: rendering 32-byte hashes as base58
entity strings is the visible cost, `commit-rows` (100 commits) spending
2.32% in `to_base58` and 1.32% in `hashed_uri` (revision and node
entities, the replica and branch hashes). These datasets use short `id:`
entities, so they measure the cheapest shapes.

## Per call, by shape

[`probes/er_parse.rs`](probes/er_parse.rs), each operation 1,000 times
under callgrind toggled on the loop, divided by 1,000. `parse` is
`Entity::from_str` (a write, an import, a query constant); `decode` is
`Entity::from_stored` (building an entity from a key, which checks it,
allocates and computes the 64-byte key form); `check` is
`Uri::check_stored` alone (what a row that only hands the string on
pays).

| shape | bytes | parse | decode | check |
|---|---|---|---|---|
| `id:stuff-1234` | 13 | 747 | 562 | 174 |
| `did:key:z6Mk…` (from `Entity::new`) | 56 | 2,281 | 1,494 | 487 |
| `revision:<base58>` | 53 | 2,407 | 1,564 | 557 |
| `did:web:example.com:people:alice` | 32 | 1,779 | 1,328 | 319 |
| `urn:uuid:<uuid>` | 45 | 2,052 | 1,419 | 410 |
| `https://example.com/people/alice` | 32 | 7,593 | 4,387 | 3,378 |

Decode minus check, about 400–1,000 instructions, is the allocation and
the BLAKE3 hash of the URI past its 32nd byte (`Uri::key_bytes`), which
every `Entity` computes although only the history key reads it. An
`https` entity costs four to seven times a `did:key`, since it takes the
full WHATWG parse; no perf scenario has one.

## Not measured

- The size share of entities in a tree's keys and in a node's bytes on a
  real replica.
- Wall time; these are instruction counts on one machine.
