p = 'rust/dialog-notation/src/view/shape.rs'
s = open(p).read()
marker = '    /// `value` of `?b` over `premises`, laid out.'
i = s.index(marker)
s = s[:i] + open('scratch/ut_tests.rs').read()
open(p, 'w').write(s)
