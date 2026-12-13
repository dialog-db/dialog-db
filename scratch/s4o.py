import re
def edit(p, pairs):
    s=open(p).read()
    for a,b in pairs:
        assert s.count(a)==1, (p,a)
        s=s.replace(a,b)
    open(p,'w').write(s)

edit('rust/dialog-notation/src/phase/expand.rs', [
('''//! | `(view head attribute… premise…)`, its markup repeating `(... X)` | `(all claim deduce view)`: the claim of `:dialog.view/rows`, a deduction folding a row `X` for each match of what X reads into a list of the view's rows, and the view reading that list, or an empty one, where the repeat stood | `repeat` |''',
'''//! | `(view head attribute… premise…)`, its markup repeating `(... X)` | the view whose head holds its markup, each handler in it the event a page posts: one rule, kept as the shape of its value (`view/shape.rs`) | `repeat` |'''),
('''//! 5. **A formula over syntax**, `(input syntax/repeat output)` among a
//!    rule's premises, computes what a pattern cannot say ([`formula`]):
//!    finding the one repeat at any depth of a markup, telling the
//!    premises the rows read from those the rest reads by the variables
//!    each names, and choosing what orders the rows. The rule that asks
//!    it, `repeat` in the prelude, says what the form becomes; the
//!    formula only takes the form apart. Pinned by
//!    `it_expands_a_view_that_repeats_to_a_fold_of_its_rows_and_a_drawing`
//!    (`tests/lists.rs`).''','''//! 5. **A formula over syntax**, `(input syntax/view output)` among a
//!    rule's premises, computes what a pattern cannot say ([`formula`]):
//!    finding the premise that binds a view's markup, whether the markup
//!    repeats, and what each handler in it posts. The rule that asks it,
//!    `repeat` in the prelude, says what the form becomes; the formula
//!    only takes the form apart. Pinned by
//!    `it_expands_a_view_that_repeats_to_one_rule_whose_head_holds_its_markup`
//!    (`tests/lists.rs`).'''),
('''//! 6. **A handler only a plan keeps**, one whose fields read the event,
//!    `(:item/rename! {:item ?item :title .target.value})`, or one given
//!    with options, `{:assert (…) :prevent-default true}`, is left out
//!    of the markup a view's rules compute as a value
//!    ([`kept_by_a_plan`]): a value has no event to read. The plan an
//!    analyzer [`with_view_plans`](crate::Analyzer::with_view_plans)
//!    keeps for the view binds it ([`super::ask`]). Pinned by
//!    `a_fired_change_builds_the_send_from_the_read_and_the_row`
//!    (`dialog-html/tests/plans.rs`), whose notebook holds such a
//!    handler and applies.''','''//! 6. **A handler only a page keeps**, one whose fields read the event,
//!    `(:item/rename! {:item ?item :title .target.value})`, or one given
//!    with options, `{:assert (…) :prevent-default true}`, is left out
//!    of the markup a view's rule computes as a value
//!    ([`kept_by_a_page`]): a value has no event to read. A view whose
//!    markup repeats holds it in its head as the event a page posts
//!    ([`super::view`]), and the page binds it. Pinned by
//!    `a_fired_change_builds_the_send_from_the_read_and_the_row`
//!    (`dialog-html/tests/pages.rs`), whose notebook holds such a
//!    handler and applies.'''),
('''                .filter(|(key, entry)| !kept_by_a_plan(key, entry))''','''                .filter(|(key, entry)| !kept_by_a_page(key, entry))'''),
('''/// kept as a plan keeps: one that reads the event,''','''/// kept as a shape keeps: one that reads the event,'''),
('''/// binds it as the event of its template (`super::ask::view_queries`).
fn kept_by_a_plan(''','''/// binds it as the event of its template (`super::view`).
fn kept_by_a_page('''),
])
edit('rust/dialog-notation/src/phase/document.rs', [
('''/// The names of the `dialog` domain the prelude writes itself: the rows
/// a repeating view folds, `:dialog.view/rows` (`prelude.clj`,
/// `repeat`).''','''/// The names of the `dialog` domain the prelude writes itself.'''),
('''/// relation it derives, `dialog.n.c.<hash>/is`, or one its prelude
/// writes, `dialog.view/rows`.''','''/// relation it derives, `dialog.n.c.<hash>/is`, or one its prelude
/// writes.'''),
])
edit('rust/dialog-notation/src/phase/claim.rs', [
('''    /// A claim an expansion declares beside its rules for a relation of
    /// its own, read as it is written: the claim of the rows a view whose
    /// markup repeats a part folds, `(claim (:dialog.view/rows any)
    /// {:the :dialog.view/rows :cardinality :one})` (`prelude.clj`,
    /// `repeat`). It names its relation in full,''','''    /// A claim an expansion declares beside its rules for a relation of
    /// its own, read as it is written. It names its relation in full,'''),
])
edit('rust/dialog-notation/src/expand/query.rs', [
('''        // its value, `(concept.sidebar cfg:sidebar top: _)`: a check of
        // that entity, its row the entity alone. A view of a constant
        // subject reads so (`phase/ask.rs`, `view_queries`).''','''        // its value, `(concept.sidebar cfg:sidebar top: _)`: a check of
        // that entity, its row the entity alone.'''),
])
edit('rust/dialog-notation/src/view/shape.rs', [
('''//! the ones only its row names, found transitively as `syntax/repeat`
//! finds those of a view's one repeat: a premise belongs to the
//! innermost part whose row is the first to name one of its variables.''','''//! the ones only its row names, found transitively: a premise belongs to
//! the innermost part whose row is the first to name one of its
//! variables.'''),
('''    // repeat's premises bind would be bound once per row of it: each
    // refused, as `syntax/repeat` refuses the first.''','''    // repeat's premises bind would be bound once per row of it: each
    // refused.'''),
])
