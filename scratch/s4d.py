import re
p='rust/dialog-notation/src/analyze.rs'
s=open(p).read()
start=s.index('    /// This analyzer, keeping each view of the agreed spelling as a plan')
end=s.index('    /// The policies it reads views under.')
s=s[:start]+s[end:]
open(p,'w').write(s)

p='rust/dialog-notation/src/expand.rs'
s=open(p).read()
s=s.replace('''    /// Whether a view of the agreed spelling is kept as a plan: laid out
    /// by queries, and a select of it alone compiled to its plan
    /// ([`crate::Analyzer::with_view_plans`]).
    pub(crate) view_plans: bool,
''','')
s=s.replace('''            &mut self.agreed,
            self.view_plans,
        );''','''            &mut self.agreed,
        );''')
s=s.replace('''            // A query a view is laid out by is defined before what asks
            // it.
            if relations.lowered.contains_key(&at) {
                return 1;
            }
''','')
s=s.replace('''                    true => {
                        let origin = relations.lowered.get(&at).copied().unwrap_or(at);
                        match as_written.get(origin) {''','''                    true => {
                        match as_written.get(at) {''')
s=s.replace('''        // What is said of a query a view is laid out by is said of the
        // view: the author wrote no such query.
        for diagnostic in &mut diagnostics {
            if let Some(Segment::Item(at)) = diagnostic.path.first()
                && let Some(origin) = relations.lowered.get(at)
            {
                diagnostic.path = vec![Segment::Item(*origin)];
                diagnostic.form = as_written.get(*origin).cloned();
            }
        }
''','')
open(p,'w').write(s)

p='rust/dialog-notation/src/phase/document.rs'
s=open(p).read()
s=s.replace('''    /// The trees added after the document's own, each a query a view of
    /// the agreed spelling is laid out by, with the tree of the view
    /// ([`ask::view_queries`]): a refusal of one is the view's.
    pub lowered: BTreeMap<usize, usize>,
''','')
open(p,'w').write(s)
