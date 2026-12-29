# One question, one place

The maintainer, 2026-12-29: "Notation should leverage engine not recreate
it's stuff also duplicate logic is not cool, we should be reusing or
refactoring into shared logic." What follows is how the 0.6 coordinator
reads that; the maintainer did not say it in these words.

Of 60 closed bugs traced to their cause, 28 came from one question answered
differently in two places (#2476). A fix corrects one copy and the other
goes on being wrong.

- **Before you write code that decides something** (what a save replaces,
  whether two values are the same, whether a value fits a type, which claim
  wins, whether a part may be missing), find who decides it today and call
  that. If it can't be called from where you are, move it to where both can
  reach it, in the same change.
- **The notation asks the engine.** What a type is, what a rule answers and
  what is safe to run is decided in `dialog-query`. `dialog-notation` turns
  text into what the engine takes and words the engine's refusals for the
  person who wrote the text. Where it still infers types, evaluates or
  lowers by itself (#2476, places 3 and 4), that goes; add nothing to it.
- **A bug that comes from two answers is cured by removing one,** not by
  making the second agree. Where that is too much for the change at hand,
  say so in the pull request and add the pair to #2476.
- A faster way to the same answer is allowed where a measurement asks for
  it. A test then compares it with the plain way over generated input.

## A patch must not cost more than the cure

Taking the old copies out may wait until after 0.6, unless joining two is
cheaper now than patching both. The maintainer, same day:
"I'm ok with deferring rewriting but lets make sure patching things doesn't
cost us more". So before you patch one of the copies on #2476:

- Look for the other open issues of the same question. If there is a second
  one, weigh them together: one change that joins the copies against a patch
  for each, with their tests, reviews and round trips, and the work of taking
  the patches out again. Write both on the issue in a few lines, then take
  the cheaper.
- A patch that adds a state, a flag or a special case to a copy counts as the
  dearer one, unless the release needs it and the join can't be in time.
- If 0.5.1 has the fault too, and it neither loses data, nor changes what is
  stored, nor is met by tonk more than today, don't patch it. It is cured when the copies are
  joined. A fault that is new in 0.6 stays listed on #1346 for the maintainer.

A reviewer names a second place that a change adds, and where the first one
is. It is judged like any other finding: it holds the change only where it
makes something worse, and otherwise it is taken out in a change that follows
and stands on #2476 until then. Copies that were there before are on #2476
too.
