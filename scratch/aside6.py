p = 'rust/dialog-repository/src/stack/layout.rs'
s = open(p).read()
old = s[s.index('    pub(crate) fn published('):]
old = old[:old.index('        let resolved = state.resolved()?;')]
new = old.replace('        declared: &[Declared],', '        writes: &[Declared],') \
    .replace('        if declared.is_empty() {', '        if writes.is_empty() {') \
    .replace('        for (layer, asserted, value) in declared {', '        for (layer, asserted, value) in writes {') \
    .replace('match crate::placement::declared(layer, value) {', 'match declared(layer, value) {')
s = s.replace(old, new)
s = s.replace('''    /// `tip`, writing `declared` into the primary''', '''    /// `tip`, writing `writes` into the primary''')
open(p, 'w').write(s)
