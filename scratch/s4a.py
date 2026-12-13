import re
p='rust/dialog-notation/src/phase/claim.rs'
s=open(p).read()
s=s.replace('''    /// The views in the agreed spelling kept as plans, by their
    /// relation's short name: each the name of the query its template is
    /// laid out by (`super::ask::view_queries`). Declared only by an
    /// analyzer that keeps views as plans.
    views: BTreeMap<String, String>,''','''    /// The views in the agreed spelling kept as shapes, by their
    /// relation's short name: a view that reads one's markup and places
    /// it calls it (`super::view`).
    views: BTreeSet<String>,''')
s=s.replace('''    /// Declare the view of the relation `name`, laid out by the query
    /// `query`.
    pub(crate) fn declare_view(&mut self, name: &str, query: &str) {
        self.views.insert(name.to_string(), query.to_string());
    }

    /// The query the view of the relation `name` is laid out by, where
    /// it is a view kept as a plan.
    pub(crate) fn view(&self, name: &str) -> Option<&str> {
        self.views.get(name).map(String::as_str)
    }''','''    /// Declare the view of the relation `name` kept as a shape.
    pub(crate) fn declare_view(&mut self, name: &str) {
        self.views.insert(name.to_string());
    }

    /// Whether the view of the relation `name` is kept as a shape.
    pub(crate) fn view(&self, name: &str) -> bool {
        self.views.contains(name)
    }''')
open(p,'w').write(s)
