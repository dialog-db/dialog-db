# Not for merging

What a limit on text costs v0.5.0, for the estimate on #1375. A throwaway on
875cc7f15: the limits are read from the environment, `TRY_ONE` for one text
that `concatenate` makes and `TRY_ALL` for what a rule on a cycle derives, in
bytes. Without them it is v0.5.0.

The rules measured: `?m` is `(concatenate ?n ?n)`, and `(concatenate ?n ?k)`,
where `?n` and `?k` are what the rule itself concludes.

A port would hold constants in their place, tell the formula by its type and
not by its debug text, and bring tests.
