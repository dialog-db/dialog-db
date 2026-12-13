p='rust/dialog-notation/src/phase/expand/formula.rs'
s=open(p).read()
start=s.index('/// The variables `tree` names.\nfn names')
s=s[:start]+'''/// `syntax/view`: a view whose markup repeats a part, `(?view = [:ul
/// (... X)])`, as the view whose head holds its markup, each handler in
/// it the event a page posts (`super::super::view`, `inlined`).
///
/// ```clj
/// ({:head (?list :list/view {:html ?view})
///   :body [(?list :list/item {?position ?todo})
///          (?todo :todo/title ?title)
///          (?view = [:ul (... [:li ?title] key: ?todo by: ?position)])]}
///  syntax/view
///  {:head (?list :list/view {:html [:ul (... [:li ?title] key: ?todo by: ?position)]})
///   :body [(?list :list/item {?position ?todo}) (?todo :todo/title ?title)]})
/// ```
///
/// A view whose markup repeats nothing gives nothing, and expands as it
/// is.
fn view(input: &Syntax) -> Result<Option<Syntax>, Error> {
    let (Some(head), Some(Syntax::Tuple(body))) = (part(input, "head"), part(input, "body")) else {
        return Ok(None);
    };
    let relations = super::super::claim::Relations::new();
    let Some((head, rest)) = super::super::view::inlined(head, body, &relations)
        .map_err(|(_, error)| error)?
    else {
        return Ok(None);
    };
    let named = |name: &str| Syntax::Reference(name.to_string());
    Ok(Some(Syntax::Map(vec![
        (named("head"), head),
        (named("body"), Syntax::Tuple(rest)),
    ])))
}
'''
s=s.replace('''//! | `syntax/repeat` | the parts of a body whose markup repeats a part, `(... X)`: what `X` repeats over, and the rest ([`repeat`]) |''','''//! | `syntax/view` | a view whose markup repeats a part, `(... X)`, as the view whose head holds its markup ([`view`]) |''')
s=s.replace('''//! A pattern takes a form apart where its shape says where each part
//! is. What a repeat repeats over is said by which variables the body's
//! premises name, which no shape says, so it is worked out here.''','''//! A pattern takes a form apart where its shape says where each part
//! is. Which premise binds a view's markup, and what each handler in it
//! posts, no shape says, so it is worked out here.''')
s=s.replace('''use std::collections::BTreeSet;

use crate::Error;
use crate::syntax::{Parameters, Syntax};

use super::super::ask::{repeated_in, without_repeats};
use super::super::{formula_parts, member, members};''','''use crate::Error;
use crate::syntax::Syntax;

use super::super::member;''')
s=s.replace('''pub(crate) const FORMULAS: [&str; 2] = [REPEAT, MAX_FIELD];

/// The formula that splits a body whose markup repeats a part.
const REPEAT: &str = "syntax/repeat";''','''pub(crate) const FORMULAS: [&str; 2] = [VIEW, MAX_FIELD];

/// The formula that puts the markup of a view that repeats in its head.
const VIEW: &str = "syntax/view";''')
s=s.replace('''        REPEAT => repeat(input),''','''        VIEW => view(input),''')
open(p,'w').write(s)
