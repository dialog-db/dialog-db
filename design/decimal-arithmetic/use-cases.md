# What a rule author or application should be able to do

| Intention | How the proposal meets it |
|---|---|
| Match a computed amount to the fact entered directly without dropping digits | Parse decimal text exactly, add 0.10 and 0.20 and compare the canonical key to 0.30. |
| Preserve detail across applications | Store 4.369. Read 4.36 at two places and assert it back under cardinality one. A second app still reads 4.369. Asserting 4.37 replaces it. |
| Find negative amounts at the stated resolution | A two-place lookup for −4.37 covers [−4.37, −4.36). Include −4.369 and exclude −4.36. |
| Use a large whole balance with fractional adjustments | Add 0.1 to 10^34, subtract 10^34 and recover 0.1. The same test with permutations of the three signed terms gives the same sum. |
| Keep an average independent of row order | For 0, 1, 1, sum exactly then divide once with explicit floor at two places, yielding 0.66, or nearest for 0.67. Keep an empty average absent. |
| Split a payment without losing a cent | A two-place third of 1 is 0.33. Allocate the remaining 0.01 explicitly using a stable recipient order. No rounding mode decides who gets it. |
| Reuse a rule without changing its results | A rule producing 0.333333 at six places still derives that value when a caller reads 0.33. A more precise caller cannot recover the exact third. |
| Notice an incomplete rule before deployment | Accept 1/8 into bare decimal. Reject 1/d for unrestricted d without a rounding target and mode, even if today's samples all divide evenly. |
| Read old data and rules | Preserve existing number bytes and legacy evaluation. Test old rule references and new result-type differences before allowing mixed-version replication. |
