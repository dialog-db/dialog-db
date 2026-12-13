import re
p = 'rust/dialog-notation/src/view/shape.rs'
s = open(p).read()
head, sep, tests = s.partition('    /// `value` of `?b` over `premises`, laid out.')
assert sep
tests = tests.replace(
    "            premises.iter().map(|premise| one(premise)).collect(),\n        )\n    }",
    "            premises.iter().map(|premise| one(premise)).collect(),\n            &|_| false,\n        )\n    }", 1)
tests = re.sub(r' key: \?\w+ by: \?\w+\)', ')', tests)
tests = re.sub(r' key: \?\w+\)', ')', tests)
open(p, 'w').write(head + sep + tests)
