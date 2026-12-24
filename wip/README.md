# For #1290, once #1229 has landed

`two-types.patch` adds the rule of one relation in two types to `heads_twice`
in `one_relation_twice_tests.rs`. It needs #1229, so it does not hold on this
branch alone: apply it with `git am` after integration with #1229 is merged in.
