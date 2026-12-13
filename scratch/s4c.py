p='rust/dialog-notation/src/phase/ask.rs'
s=open(p).read()
start=s.index('//! An analyzer [`with_view_plans`]')
end=s.index('use std::cell::')
s=s[:start].rstrip('/! \n')+'\n\n'+s[end:]
# fix: rstrip might eat; ensure doc paragraph end
s=s.replace('''mod view;
use view::viewed;
pub(crate) use view::{view_parts, view_queries};

''','')
s=s.replace('''        keys: RefCell::new(super::compile::Keys::default()),
        views: false,
    };''','''        keys: RefCell::new(super::compile::Keys::default()),
    };''')
s=s.replace('''            // A view kept as a plan, asked alone, is asked as the query
            // its template is laid out by, and compiles to its plan.
            let asking = Asking {
                views: matches!(operand.items.as_slice(), [one] if viewed(one, relations).is_some()),
                ..asking
            };
''','')
s=s.replace('''    /// Whether a read of a view kept as a plan, `(?p :todo/page {:html
    /// ?h})`, is a call of the query its template is laid out by: in a
    /// select of that read alone, and in a view's own lowering
    /// ([`view_queries`]).
    views: bool,
''','')
s=s.replace('''        if self.views
            && let Some((subject, query, html)) = viewed(&member.form, self.relations)
        {
            return Ok(Syntax::Application(
                Box::new(Syntax::Reference(query.to_string())),
                Parameters {
                    items: vec![subject.clone()],
                    terms: BTreeMap::from([("is".into(), html.clone())]),
                },
            ));
        }
''','')
open(p,'w').write(s)
