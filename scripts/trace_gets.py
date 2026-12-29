"""Which code asked for each block, from the stderr of a program run with
TRACE_GETS=1 against the simulated remote. Build it with line tables
(CARGO_PROFILE_DEV_DEBUG=1), so that a stack names files and lines.

    TRACE_GETS=1 <test binary> <test> --nocapture 2> a.log
    python3 scripts/trace_gets.py a.log          # each block and who asked
    python3 scripts/trace_gets.py a.log b.log    # where two runs part

The soak marks its phases with DIALOG_SOAK_DUMP_GETS=1; those are printed too.
"""
import re
import sys


def load(path):
    out, cur = [], None
    for line in open(path, errors="replace"):
        line = line.rstrip("\n")
        if "PHASE-START" in line:
            out.append((line, []))
        elif line.startswith("GOT "):
            cur = (line, [])
        elif line == "ENDGOT" and cur:
            out.append(cur)
            cur = None
        elif cur:
            cur[1].append(line)
    return out


def who(stack):
    at = [re.sub(r".*rust/(dialog-[^/]*)/src/", r"\1 ", s[3:])
          for s in stack if s.startswith("at ") and "/archive/" not in s and "/simulation.rs" not in s]
    return " < ".join(at[:12])


runs = [load(path) for path in sys.argv[1:3]]
if len(runs) == 1:
    for key, stack in runs[0]:
        print(key, "|", who(stack))
else:
    a, b = runs
    print(len(a), "and", len(b), "lines")
    for n, (x, y) in enumerate(zip(a, b)):
        if (x[0], who(x[1])) != (y[0], who(y[1])):
            for name, run in (("a", a), ("b", b)):
                for key, stack in run[max(0, n - 2) : n + 6]:
                    print(name, key, "|", who(stack))
            break
