//! Expanding: a written form rewritten by rules about syntax, one rule
//! at a time, until it is a core form, `deduce`, `induce`, `assert` or
//! `retract` ([`super::core`]), still in
//! short names (`guide/src/definitions.md`, "Expanding").
//!
//! A rule about syntax is written in the notation, and is a core form
//! itself: a `deduce` that reads a form, `(?f :syntax/form `pattern)`,
//! and concludes what it expands to, `(?f :syntax/expansion*
//! `expansion)` ([`Rule`]; specification 001,
//! `design/specification/001-rules-about-syntax.md`, "Rules about
//! syntax"). A backtick holds syntax, which the reader gives as
//! `(quasiquote form)`. A test of a part is a premise, `(keyword ?k)`.
//! A variable that only the expansion names is the expansion's own, new
//! at each use of the rule; one it names once refuses the rule, as a
//! variable of the pattern misspelt. The written forms of the agreed
//! spelling are the rules of the prelude, [`PRELUDE`]
//! (`src/phase/prelude.clj`):
//!
//! | written | expands to | rule |
//! |---|---|---|
//! | `(effect head attribute… premise… (assert fact)… (retract fact)…)` | `(induce {:when #{head premise…} :assert #{fact…} :retract #{fact…} :on relation attribute…})`, the head's relation its trigger (`syntax/effect`); no head or no write, refused | `effect` |
//! | `(deduce head attribute… premise…)`, `(deduce* [head…] …)` | `(deduce {:when #{premise…} :assert #{head…} …})` | `deduce`, `deduce*` |
//! | `(concept (?s :rel {:f ?h}) premise… (?h = [:h1 …]))`, a head field bound to a list by one `=`, whatever the field | `(concept (?s :rel {:f [:h1 …]}) premise…)`, the list in the head and put wherever else `?h` is written (`syntax/bound`); bound twice, refused `Error::BoundTwice`; read where the list cannot stand, `Error::Unsubstituted` | `bound` |
//! | `(concept (?s :rel {:rank (max ?rank) …}) premise…)`, one field of the head's record `(max ?var)` | `(deduce* …)` keeping every candidate record of each subject and its rank, many-valued, and the concept reading the candidate of the greatest rank (`claim/max`) as the whole record: design A3 | `max-field` |
//! | `(concept (?s :rel {:at (min ?at) …}) premise…)`, one field of the head's record `(min ?var)` | as `max-field`, the concept reading the candidate of the least rank (`claim/min`) as the whole record: design A3, extended 2026-12-13 | `min-field` |
//! | `(concept head attribute… premise…)` | `(deduce {… :name relation})`, and the claim of a relation written in full | `concept` |
//! | `(view/html head attribute… premise…)` | `(concept head attribute… premise…)`, its markup in its head and each handler in it the event a page posts, checked as a page reads them: a built-in macro, not a rule about syntax ([`builtin`], `phase/view.rs`) | `view/html` |
//!
//! An attribute is a keyword and a value written right after the head,
//! `:the :demo.grocery/entry`: the pattern `... {?key ?value}` tells it from
//! a premise, which is no keyword ([`crate::pattern::matches_in`]), and
//! it is a key of the core form beside `:when`, a fact about the
//! definition and not part of it. An effect's `:on` is the exception:
//! an `induce` written with it is labeled with it, which is part of what it
//! is (`phase/compile.rs`, `label`).
//!
//! A document may write rules about syntax of its own, in the same
//! spelling ([`Rules::define`]); they expand through the same steps. A
//! form is taken by the definition of its head word, the prelude's or a
//! document's, whose clauses are its candidates ([`Rules`]).
//!
//! ## A form inside a form
//!
//! A rule about syntax takes a form wherever it is written in a core
//! form, and not only a form of its own: `(app/overdue ?t)` among the
//! premises of a rule, under `(unless …)`, or in the markup of a head
//! ([`Rules::inside`]). Specification 001,
//! `design/specification/001-rules-about-syntax.md`, "Operators and who
//! may define them" and "Forms inside a form", says what holds:
//!
//! - The form around is expanded first. A rule reads the parts of its
//!   form as they were written: an `effect` takes its `(assert …)` as
//!   what it writes, and no rule sees that part on its own.
//! - Once no rule takes the form, each form inside it is expanded where
//!   it stands, and nothing else of the form changes. What a step made
//!   is looked at again in its place, and then the forms inside it.
//! - The form around a form inside is not tried again once that form is
//!   expanded. A rule matches a form as its author wrote it, or as an
//!   expansion wrote it, never as the expansion of one of its parts
//!   left it.
//! - A rule that concludes several forms gives each of them in that
//!   place, where several can stand: among the premises of a rule, the
//!   parts of a list and the parts of an application. Where one form
//!   stands, as the value of a record's field, the form is refused.
//! - What a rule about syntax holds, its pattern and its templates, is
//!   syntax, and so is what is quoted: no form in it is expanded where
//!   it stands. Nor is a form inside what is no core form, which the
//!   notation reads itself: `(retract (effect :todo/toggle! :name
//!   :app.todo/flip))` names an effect.
//! - A member of the core form that a rule made of a form inside is
//!   said where that form was written ([`Member::made`]).
//!
//! Pinned by the tests of `tests/inner_forms.rs`, each named after the
//! case of the specification it checks.
//!
//! ## Not a rule about syntax
//!
//! What is done here in Rust, each with why, and the test that pins it
//! so that it is never done both ways:
//!
//! 1. **A fact of several relations is split, one fact a relation**,
//!    before any rule applies ([`super::read::facts`]). The design gives
//!    it to the reader and not to a macro (`design/relations/core.md`,
//!    "What stays a base form beside `do`"): a fact
//!    `(?t :todo/title ?x :todo/status :todo)` is read as the set of its
//!    facts, and a core form's set takes their members
//!    ([`super::Core::read`]). Pinned by the test
//!    `it_reads_a_fact_of_several_relations_before_any_rule_applies`
//!    (`tests/phases.rs`): no rule of the prelude names a fact's parts,
//!    and what an `(assert …)` of such a fact writes is already the set.
//! 2. **Where each member was written** is found by looking for it in
//!    the written form ([`locate`]), not carried by the rules: a member
//!    is a part the pattern took and the template put in a set as it
//!    was, so it is found as it stands; one a rule wrote a word of anew,
//!    `(?a = ?b)` for `(?a != ?b)`, is found where a part of its shape,
//!    its words aside, was written; one a rule made, a document's macro's
//!    own fact, is said at the form it was made of. The macro system
//!    has no source map: a binding does not say where in the form it was
//!    taken from. Pinned by
//!    `it_says_a_refusal_of_the_resolve_phase_at_the_written_part` and
//!    `it_says_a_refusal_of_a_rule_about_syntax_at_the_written_part`
//!    (`tests/phases.rs`).
//! 3. **The core form is printed one way**: the keys in the order
//!    [`Core::form`] prints them, `:name` then `:description` then the
//!    rest, an empty set left out. A template's map holds its keys in the
//!    order the template writes them and the attributes in the order
//!    written. This is printing, not rewriting: the core form read back
//!    is the one the template filled.
//! 4. **What the core reads itself**: `(unless premise…)` among a rule's
//!    premises, the writes made once, `(assert FACT)` and `(retract
//!    FACT)`, and a command on its own, `(:todo/create! {…})`
//!    ([`super::core`]). They are core forms, so nothing rewrites them.
//!    A fact written with no subject is given its entity where the core
//!    form is resolved ([`super::subject`]), in a head, a write, a
//!    command and a handler alike. Pinned by
//!    `it_receives_one_invocation_from_data_a_rule_and_a_handler`
//!    (`tests/commands.rs`).
//! 5. **A formula over syntax**, `(input syntax/max-field output)`
//!    among a rule's premises, computes what a pattern cannot say
//!    ([`formula`]): `syntax/max-field` finds the one
//!    `(max ?var)` field of a concept head's record for `max-field`, and
//!    `syntax/min-field` the one `(min ?var)` field for `min-field`; each
//!    refuses a second electing field, of either kind; pinned by `it_refuses_a_record_elected_by_two_fields`
//!    (`tests/star.rs`).
//! 6. **A handler no display macro holds**, a send or an options map
//!    under an `on<kind>` key of markup a concept, a rule or a select
//!    computes as a value, is refused where it is written,
//!    `Error::Handler` ([`unheld_handler`]): no display checked it, so
//!    nothing says a page could bind it. A display macro's markup holds
//!    its handlers as the events a page posts ([`super::view`]), lowered
//!    before this, and the page binds them. Pinned by
//!    `a_handler_in_markup_no_view_holds_is_refused`
//!    (`tests/view_shapes.rs`) and `it_refuses_a_handler_in_a_querys_markup`
//!    (`tests/phases.rs`).
//! 7. **A built-in macro** ([`builtin`]), a display macro above all,
//!    `view/html`: what its display reads of markup and handlers, and
//!    the commands and the field types a handler's send needs, no
//!    pattern says, so it is Rust behind the interface a rule has, tried
//!    before the rules for a form of its word. A step it takes says so
//!    ([`Expansion::builtin`]). Pinned by
//!    `it_expands_a_view_that_repeats_to_one_rule_whose_head_holds_its_markup`
//!    (`tests/lists.rs`) and the tests of `tests/display_macro.rs`.
//! 8. **One of `(all form…)` that is `(all form…)` itself** stands for
//!    its forms in its place, a step of its own, `all`: a pattern takes
//!    one form, and `(all …)` is never inside another, so each form it
//!    holds is reached by the steps after, a display macro's view among
//!    them. Pinned by
//!    `it_keeps_a_display_macros_refusal_wherever_the_macro_is_reached`
//!    (`tests/display_macro.rs`).
//!
//! Nothing of what each written form means is here: take the prelude's
//! rule for a word away and that word expands to nothing
//! (`it_expands_nothing_the_prelude_has_no_rule_for`, `tests/phases.rs`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, LazyLock};

pub mod builtin;
pub(crate) mod formula;

pub use builtin::Macro;

use crate::Error;
use crate::pattern::{Binding, Bindings, Order, fill_in, matches_in, matches_made, optional};
use crate::syntax::Syntax;
use crate::written::{Path, Segment};

use super::Refusal;
use super::core::{Core, Kind, Member};
use super::read::{facts, origin, written_path};

/// The prelude of the agreed spelling: its written forms, each a rule
/// about syntax.
pub const PRELUDE: &str = include_str!("prelude.clj");

/// How much budget the rules about syntax may burn on one walk of a form,
/// every rule and step of it, before the form is refused as one whose
/// expansion does not end ([`crate::pattern::bounded`]). Budget is one
/// count of the steps a match and a fill take: each part of a pattern or
/// a template reached, each turn of a loop, and each tree copied or
/// compared, by its size. A rule a peer wrote could otherwise keep a
/// check running past any time it is given. The prelude's rules burn
/// none. Measured 2026-12-20 in the dev profile: a walk of a form in this
/// crate's `phases` tests burns at most 49,384, and in its `deep_chain`
/// and `layered_todo` tests none, since their documents write no rule
/// about syntax; a set pattern of seven members against twelve burns the
/// whole bound.
pub(crate) const WORK: usize = 1 << 22;

/// How many times a check walks a form of a document, to declare, to
/// define, to derive, to trace and to compile it, before the walks a
/// growing document adds ([`WALK_GRANT`]). A document's base budget is
/// [`WORK`] for each ([`DOCUMENT_WORK`]). A form whose match burns its
/// whole bound is refused in each walk; the refusal said is the last
/// walk's, which may be past the document's bound when earlier walks
/// burnt it.
pub(crate) const WALKS: usize = 8;

/// The budget a check of a document may burn on its rules about syntax
/// before any walk's grant ([`grant`]).
pub(crate) const DOCUMENT_WORK: usize = WORK * WALKS;

/// The guaranteed base of budget each form has, before its walks' grants
/// ([`grant`]), where a document is checked form by form
/// (`Analyzer::analyze_forms`). Each form burns its base and grants
/// first, and only then a burst pool of [`DOCUMENT_WORK`] that the
/// forms share; with both spent, it is refused
/// ([`crate::pattern::apart`]). Base and pool last every pass of the
/// check. A walk taken in one pass is given again in a later one,
/// burning nothing and doing no work, where it is of the same form by
/// the same rules in force, every definition of them ([`Rules::walked`]).
/// A walk whose rules in force differ in a later pass is taken again and
/// charged as any walk is. So
/// every walk is charged, and what the passes burn together is bounded
/// by the forms' bases, their walks' grants and the pool, though the
/// pass loop's own work is quadratic in a chain of refusals
/// ([#1141](https://github.com/dialog-db/dialog-db/issues/1141)).
/// Forms, parts and rules are known by a number the check gives their
/// full text, kept once ([`crate::pattern::intern`]). So a form within
/// its base is never starved by others, wherever it stands; a lone form
/// has its base and the whole pool, at least what a document of it
/// alone is given, and gets one verdict checked whole or form by form;
/// and a heavy form that needs the pool can be starved by forms that
/// drain it, as it would be in the same document checked whole. A walk
/// draws first on its grant, then on the form's base, then on the pool,
/// and what it leaves of its grant goes to the pool, as a walk checked
/// whole leaves it to the document; a walk given again gives the pool
/// its surplus again ([`crate::pattern::Kept`]). So a check form by
/// form has at least the budget the check whole has, and its bases
/// besides, and what holds is: (a) where a document checked whole is
/// taken, every form of it is taken form by form; and (c) where checked
/// whole no form is refused for its budget, every form the check whole
/// refuses is refused form by form: then the first pass makes the same
/// walks as the check whole, and the first pass's refusals stick.
/// Otherwise refusals that follow from those forms may be lifted form by
/// form, as form by form may take more. Both are tested over documents
/// mixed at random.
/// Where the document checked whole is refused, which forms run out of
/// budget follows the order the walks draw on what is shared, so the
/// forms form by form refuses may differ from those the check whole
/// refuses, and that it refuses only those is not claimed. It may take
/// more: a document of many costly forms can be taken form by form,
/// each with its base, where checked whole it is refused.
pub(crate) const FORM_WORK: usize = WORK / 8;

/// How much budget each walk of a form grants the document, beyond
/// [`DOCUMENT_WORK`] and [`PART_GRANT`] for each part of the form. The
/// checker walks a document's forms more than once each, and more as the
/// document grows, so the document's bound grows with the walks it
/// makes: a use of a rule repeated through a document burns a grant a
/// walk past the base, where bounded form by form it would burn
/// [`WORK`]. It is sized to the walks of ordinary documents, measured
/// 2026-12-20: a macro of thirty-one conclusions used a hundred times
/// burns at most 7,162 a walk, and `#{[:id ?i] [?k1 ?v1] [?k2 ?v2] ...
/// ?r}` against sixty-one members, used a thousand times, at most 7,071,
/// each within its walk's grant. A use that burns more than its grant a
/// walk burns the document's base, and once that is spent every such use
/// is refused: the same pattern written with `[:id ?i]` last burns
/// 366,209 a walk, and of a document that uses it twenty times three
/// uses are refused, and of one that uses it thirty times every use. Two
/// thousand uses of a rule that burns more than its grant, each walked
/// five times, are refused in 0.78 to 0.87 seconds more than the
/// document takes to check without them, in the dev profile.
pub(crate) const WALK_GRANT: usize = 1 << 13;

/// How much budget each walk of a form grants the document for each part of
/// the form, past [`WALK_GRANT`]. A part is a node: a leaf is one however
/// long its name or constant ([`crate::pattern::parts_upto`]), so a long
/// string grants no more than a short one, while copying or comparing it
/// still burns its bytes: granted by bytes, a form holding a string of
/// four million bytes granted the document 64 million a walk, which other
/// forms' set patterns could burn. A long string is funded instead by
/// the walk's own allowance for its bytes ([`BYTE_ALLOWANCE`]). A rule
/// whose match and fill burn no more than this for each part of the form
/// they walk, and that allowance for each byte, is not refused for
/// how often a document uses it. Measured 2026-12-20: `{:a ?x :b ?y :c
/// ?z ... ?r}` against maps of a thousand entries burns 38,879 a walk,
/// and a document that uses it eight hundred times is taken.
pub(crate) const PART_GRANT: usize = 48;

/// How much budget a walk of a form may burn for each byte of the names
/// and constants at its leaves, beyond its grant, of its own: burnt
/// first, and what is left of it goes back to neither the document nor
/// the form's account ([`crate::pattern::bounded_with`]). So a macro
/// whose form carries a long string can copy and compare it however
/// often a document uses it, while the string funds no other form's
/// walk: granted to the document by bytes, a form holding a string of
/// four million bytes granted 64 million a walk, which other forms' set
/// patterns could burn. The allowance funds any work of its own walk,
/// not only the string's copies: a form holding 512 KiB of string may
/// burn a whole [`WORK`] on each of its walks. That is linear in the
/// bytes written: measured 2026-12-20 in the dev profile, a hundred
/// forms each holding 512 KiB of string beside a set pattern that burns
/// all it is given take 1.94 seconds against 0.81 for the same forms no
/// rule expands, about 0.02 seconds more for each MiB.
pub(crate) const BYTE_ALLOWANCE: usize = 8;

/// The budget a walk of `form` grants the document, [`WALK_GRANT`] and
/// [`PART_GRANT`] for each of its parts, and the budget the walk is given
/// of its own for the bytes of its leaves ([`BYTE_ALLOWANCE`]).
pub(crate) fn grant(form: &Syntax) -> (usize, usize) {
    let parts = crate::pattern::parts_upto(form, WORK);
    let bytes = crate::pattern::bytes_upto(form, WORK);
    (
        WALK_GRANT.saturating_add(PART_GRANT.saturating_mul(parts)),
        BYTE_ALLOWANCE.saturating_mul(bytes).min(WORK),
    )
}

thread_local! {
    /// The walks taken where the forms of a document are judged apart
    /// ([`Rules::walked`]), by the form's text and the rules it was
    /// walked by ([`forget_walks`]).
    static WALKED: std::cell::RefCell<
        std::collections::HashMap<(u32, u32), crate::pattern::Kept<Walk>>,
    > =
        std::cell::RefCell::new(std::collections::HashMap::new());
}

/// Forget the walks taken ([`Rules::walked`]), and again when the guard
/// this gives is dropped, a panic included: what a check form by form
/// does around its passes, so no other check is given them.
pub(crate) fn forget_walks() -> impl Drop {
    struct Forget;
    impl Drop for Forget {
        fn drop(&mut self) {
            WALKED.with(|walked| walked.borrow_mut().clear());
        }
    }
    WALKED.with(|walked| walked.borrow_mut().clear());
    Forget
}

/// How many steps one form may take to its core form. The prelude takes
/// one for each written form, whatever it holds; a form that takes this
/// many is one whose expansion does not end.
pub(crate) const STEPS: usize = 32;

/// How deep a tree may nest, given to the expander or made by it: as
/// deep as a composite value nests, and a level of syntax is at least
/// one of a composite, so nothing past it can be named or kept, and the
/// stages that walk a tree are never given one deeper.
pub(crate) const DEEPEST: usize = 2 * crate::form::DEPTH;

/// What one form may expand to is at most sixteen times the parts of
/// the top-level form it is in, and 1024 more: a template that writes a
/// variable twice doubles a form each step, and is refused past this
/// long before the steps run out.
pub(crate) const GROWTH: usize = 16;
pub(crate) const SPARE: usize = 1024;

/// The relation a rule about syntax reads the form it is about by,
/// `(?f :syntax/form `pattern)` (specification 001, "Rules about
/// syntax").
pub const FORM: &str = "syntax/form";

/// The relation a rule about syntax concludes what a form expands to
/// by, `(?f :syntax/expansion* `expansion)`: starred, since every rule
/// that matches a form concludes one.
pub const EXPANSION: &str = "syntax/expansion*";

/// The engine's premise that a collection holds a member, `(?run
/// collection/member _)`, which a rule about syntax says of what a run
/// of its pattern took.
const MEMBER: &str = "collection/member";

/// The tests a rule about syntax asks of a part beside its pattern:
/// `(keyword ?k)` and the rest ([`is_shaped`]). `keyword` and `text`
/// test the value a part is; `variable`, `application`, `map`, `set`,
/// `list` and `fact` the kind of node it is, as written (specification
/// 001, "Premises beside the pattern"); `relation`, a relation written
/// in full, is the prelude's own, which the specification does not
/// have.
pub(crate) const SHAPES: [&str; 9] = [
    "keyword",
    "text",
    "application",
    "list",
    "set",
    "map",
    "variable",
    "fact",
    "relation",
];

/// Whether `part` is what `kind`, one of [`SHAPES`], says.
pub(crate) fn is_shaped(kind: &str, part: &Syntax) -> bool {
    match kind {
        "keyword" => part.as_label().is_some(),
        "text" => matches!(part, Syntax::Constant(dialog_corpus::Value::String(_))),
        "application" => matches!(part, Syntax::Application(..)),
        "list" => matches!(part, Syntax::Tuple(_)),
        "set" => crate::select::is_set(part),
        "map" => matches!(part, Syntax::Map(_)) && !crate::select::is_set(part),
        "variable" => matches!(part, Syntax::Variable(_)),
        "fact" => {
            crate::phase::is_fact(part)
                || crate::phase::members(part).is_some_and(|members| {
                    members.len() > 1 && members.iter().all(|member| crate::phase::is_fact(member))
                })
        }
        "relation" => part
            .as_label()
            .is_some_and(crate::phase::claim::attribute_shape),
        _ => false,
    }
}

/// What one form may grow to on its way to its core form: no deeper than
/// a tree may nest, and at most sixteen times the parts of the form as
/// written, and 1024 more. A document's rule about syntax whose template
/// writes a variable twice, `` `(grow [?x ?x]) ``, doubles the form
/// at each step, and would hold 2^32 parts by the last of [`STEPS`]; it
/// is refused past this bound, at the step that crosses it.
#[derive(Clone, Copy, Debug)]
struct Bound {
    /// The most parts a form made on the way may have.
    parts: usize,
}

impl Bound {
    /// The bound of the expansion of `written`.
    fn of(written: &Syntax) -> Bound {
        let (_, parts) = written.extent();
        Bound {
            parts: SPARE.saturating_add(parts.saturating_mul(GROWTH)),
        }
    }

    /// The bound `made` goes past, said as [`crate::Endless`] says one;
    /// `None` where it is within.
    fn past(&self, made: &Syntax) -> Option<String> {
        let (depth, parts) = made.extent();
        if depth > DEEPEST {
            Some(format!(
                "the nesting limit of {DEEPEST} levels, with a result {depth} levels deep"
            ))
        } else if parts > self.parts {
            Some(format!(
                "the limit of {} syntax nodes for this input, with an expansion of {parts} parts",
                self.parts
            ))
        } else {
            None
        }
    }

    /// `made`, what the rule `rule` made of `site`, where it is within
    /// the bound; refused as an expansion that does not end where not.
    fn hold(&self, made: Syntax, site: &Syntax, rule: &str) -> Result<Syntax, Box<Refused>> {
        match self.past(&made) {
            None => Ok(made),
            Some(past) => Err(Box::new(Refused {
                part: site.clone(),
                error: Error::Endless(Box::new(crate::Endless {
                    form: site.to_string(),
                    past,
                    through: vec![rule.to_string()],
                })),
                builtin: false,
            })),
        }
    }
}

/// What a rule about syntax concludes.
#[derive(Clone, Debug)]
enum Answer {
    /// `(?f :syntax/expansion* `template)…`: the form becomes the
    /// templates, filled, in the order the rule's `:assert` writes them;
    /// one form, or several
    /// where it concludes several, as a `concept` its claim and its
    /// `deduce`.
    Syntax(Vec<Syntax>),
    /// `(refusal ?part "why")`: the form is refused, at the part; with
    /// the code its author chose where the refusal names one, `(refusal
    /// ?part "why" :svg/unknown-element)`.
    Refusal(Syntax, String, Option<String>),
}

/// A rule about syntax: a `deduce` that reads a form and concludes what
/// it expands to (specification 001, "Rules about syntax").
///
/// ```clj
/// (deduce (?f :syntax/expansion* `expansion)
///   (?f :syntax/form `pattern)
///   test… (unless test…)…)
/// ```
///
/// It is written so, or as the core form it stands for, which the
/// prelude's own are written as:
///
/// ```clj
/// (deduce {:when   #{(?f :syntax/form `pattern) test… (unless test…)…}
///          :assert #{(?f :syntax/expansion* `expansion)}
///          :name   :word})
/// ```
#[derive(Clone, Debug)]
pub struct Rule {
    /// What the rule is called, by its `:name`: what a step says it is.
    pub name: String,
    /// The word its pattern applies: a form of that word is one the rule
    /// may take.
    word: String,
    pattern: Syntax,
    when: Vec<(String, Syntax)>,
    unless: Vec<(String, Syntax)>,
    /// The variables that hold a member, each `(?run collection/member
    /// _)` among its premises: what a run of a set or a list took is not
    /// empty. It is how a rule says so of a set, which has no first
    /// member for a pattern to name.
    holding: Vec<String>,
    /// The shapes its form does not have, each ``(unless (?f :syntax/form
    /// `pattern))``: the rule takes no form that one of them matches. It
    /// is how a rule is kept apart from another of its word.
    unlike: Vec<Syntax>,
    /// The formulas over syntax under `(unless …)`, `(input name
    /// output)`: the rule takes no form one of them gives an output for.
    without: Vec<(Syntax, String, Syntax)>,
    /// Whether it refuses only a form no rule expands, `(unless (?f
    /// :syntax/expansion* _))` among its premises: it says what is wrong
    /// with a form of its word that nothing takes, and is asked after
    /// every rule that does not say so.
    otherwise: bool,
    /// The formulas over syntax among its premises, `(input name
    /// output)`, in the order written ([`formula`]).
    formulas: Vec<(Syntax, String, Syntax)>,
    answer: Answer,
    /// The variables that hold nothing where the form leaves out the key
    /// that binds them.
    nothing: BTreeSet<String>,
    /// Whether it is a rule of the prelude, whose matches are not
    /// counted against the bound of a form's work ([`WORK`]).
    prelude: bool,
}

/// The syntax a backtick holds, `` `tree `` as the reader gives it
/// ([`crate::primitive::QUASIQUOTE`]); `None` for anything else.
pub(crate) fn held(part: &Syntax) -> Option<&Syntax> {
    let operand = part
        .operand()
        .filter(|_| part.applies() == Some(crate::primitive::QUASIQUOTE))?;
    match operand.items.as_slice() {
        [tree] if operand.terms.is_empty() => Some(tree),
        _ => None,
    }
}

/// The subject and the value of `fact`, where it is a fact of
/// `relation`, `(?f :syntax/form value)`.
fn fact_of<'a>(fact: &'a Syntax, relation: &str) -> Option<(&'a Syntax, &'a Syntax)> {
    let Syntax::Application(subject, operand) = fact else {
        return None;
    };
    match operand.items.as_slice() {
        [name, value] if operand.terms.is_empty() && name.as_label() == Some(relation) => {
            Some((subject, value))
        }
        _ => None,
    }
}

/// Whether `conclusion` is what a rule about syntax concludes: the
/// expansion of a form, or a refusal of it.
fn concludes(conclusion: &Syntax) -> bool {
    fact_of(conclusion, EXPANSION).is_some() || conclusion.applies() == Some("refusal")
}

impl Rule {
    /// Whether `form` is a rule about syntax, as a document writes one:
    /// a `deduce` that concludes `(?f :syntax/expansion* …)` or
    /// `(refusal …)`.
    pub fn is(form: &Syntax) -> bool {
        Rule::core(form).is_some()
    }

    /// The core form the rule about syntax `form` is, each member with
    /// where it was written in `form`; `None` where `form` is no rule
    /// about syntax. One written with its head first, `(deduce (?f
    /// :syntax/expansion* …) premise…)`, is the core form the prelude's
    /// rule for `deduce` makes of it.
    fn core(form: &Syntax) -> Option<Core> {
        let rule = |core: &Core| {
            core.kind == Kind::Deduce && core.assert.iter().any(|member| concludes(&member.form))
        };
        match Core::read(form) {
            Ok(Some(core)) => rule(&core).then_some(core),
            Ok(None) => {
                let head = form
                    .operand()
                    .filter(|_| form.applies() == Some(Kind::Deduce.word()))?
                    .items
                    .first()?;
                if !concludes(head) {
                    return None;
                }
                // The prelude's own rules for `deduce` say what the head
                // and the premises are.
                let short = Rules::of(
                    PRELUDE_RULES
                        .iter()
                        .filter(|rule| rule.word == Kind::Deduce.word())
                        .cloned()
                        .collect(),
                );
                let (made, _) = short.by_rules(form, "0", &Bound::of(form), true).ok()??;
                let mut core = Core::read(&made).ok()??;
                locate(&mut core, form, &facts(form));
                rule(&core).then_some(core)
            }
            Err(_) => None,
        }
    }

    /// The rule about syntax `form` is; `None` where it is none.
    pub fn read(form: &Syntax) -> Result<Option<Rule>, Refusal> {
        let Some(core) = Rule::core(form) else {
            return Ok(None);
        };
        let refusal = |at: &Member, why: String| -> Refusal {
            (
                at.at.clone(),
                Error::Refused(format!("{form} is a rule about syntax: {why}")),
            )
        };
        let refuse = |at: &Member, why: String| Err(refusal(at, why));
        let concluded = |conclusion: &Member| match (
            conclusion.form.applies(),
            conclusion
                .form
                .operand()
                .map(|operand| operand.items.as_slice()),
        ) {
            _ if fact_of(&conclusion.form, EXPANSION).is_some() => {
                let (_, value) = fact_of(&conclusion.form, EXPANSION).expect("an expansion");
                match held(value) {
                    Some(template) => Ok(Answer::Syntax(vec![template.clone()])),
                    None => Err(refusal(
                        conclusion,
                        format!(
                            "it concludes the expansion {value}, and an expansion is syntax, \
                             written after a backtick: `(?f :syntax/expansion* `(assert (?who \
                             :app/greeting ?text)))`"
                        ),
                    )),
                }
            }
            (
                Some("refusal"),
                Some([part, Syntax::Constant(dialog_corpus::Value::String(why))]),
            ) => Ok(Answer::Refusal(part.clone(), why.clone(), None)),
            (
                Some("refusal"),
                Some(
                    [
                        part,
                        Syntax::Constant(dialog_corpus::Value::String(why)),
                        code,
                    ],
                ),
            ) => match code.as_label().filter(|code| code.contains('/')) {
                Some(code) => Ok(Answer::Refusal(
                    part.clone(),
                    why.clone(),
                    Some(code.to_string()),
                )),
                None => Err(refusal(
                    conclusion,
                    format!(
                        "it refuses with the code {code}, and a refusal's code is a \
                         namespaced keyword its author chooses, `:svg/unknown-element`: a code \
                         without a namespace is the notation's"
                    ),
                )),
            },
            _ => Err(refusal(
                conclusion,
                format!(
                    "it concludes {}, and a rule about syntax concludes `(?f \
                         :syntax/expansion* `expansion)`, one or several, or `(refusal ?part \
                         \"why\")`, with a code after it where the author chooses one, \
                         `(refusal ?part \"why\" :svg/unknown-element)`",
                    conclusion.form
                ),
            )),
        };
        // Several expansions stand for several forms, in the order
        // written; a refusal is the rule's one conclusion.
        let mut answer: Option<Answer> = None;
        for conclusion in &core.assert {
            answer = Some(match (answer, concluded(conclusion)?) {
                (None, one) => one,
                (Some(Answer::Syntax(mut templates)), Answer::Syntax(more)) => {
                    templates.extend(more);
                    Answer::Syntax(templates)
                }
                _ => {
                    return refuse(
                        conclusion,
                        "a rule about syntax that refuses concludes one `(refusal ?part \
                         \"why\")`, and nothing beside it"
                            .into(),
                    );
                }
            });
        }
        let Some(answer) = answer else {
            return Err((
                Path::new(),
                Error::Refused(format!(
                    "{form} is a rule about syntax, and concludes `(?f :syntax/expansion* \
                     `expansion)`"
                )),
            ));
        };
        let mut pattern = None;
        let mut when = Vec::new();
        let mut holding = Vec::new();
        let mut formulas = Vec::new();
        // The form each conclusion and the pattern are about: one
        // variable, the rule's form.
        let mut about: Vec<(&Syntax, &Member)> = core
            .assert
            .iter()
            .filter_map(|member| Some((fact_of(&member.form, EXPANSION)?.0, member)))
            .collect();
        // A formula over syntax among the premises, `(input name
        // output)`.
        let formula_in = |premise: &Syntax| {
            let (input, name, output) =
                super::formula_parts(premise).filter(|(_, name, _)| formula::is_formula(name))?;
            // A record's keys are its members' names, as a template
            // fills them and a formula gives them.
            let output = match output {
                Syntax::Map(entries) if !crate::select::is_set(output) => Syntax::Map(
                    entries
                        .iter()
                        .map(|(key, value)| match key.as_label() {
                            Some(label) => (Syntax::Reference(label.into()), value.clone()),
                            None => (key.clone(), value.clone()),
                        })
                        .collect(),
                ),
                other => other.clone(),
            };
            Some((input.clone(), name.to_string(), output.clone()))
        };
        for premise in &core.when {
            if let Some(formula) = formula_in(&premise.form) {
                formulas.push(formula);
                continue;
            }
            if let Some((subject, value)) = fact_of(&premise.form, FORM) {
                match held(value) {
                    Some(written) if pattern.is_none() => pattern = Some(written.clone()),
                    Some(_) => {
                        return refuse(
                            premise,
                            "it has one `(?f :syntax/form `pattern)` among its premises".into(),
                        );
                    }
                    None => {
                        return refuse(
                            premise,
                            format!(
                                "it reads the form {value}, and a pattern is syntax, written \
                                 after a backtick: `(?f :syntax/form `(app/greet ?who ?text))`"
                            ),
                        );
                    }
                }
                about.push((subject, premise));
                continue;
            }
            // What a run took holds a member, `(?run collection/member
            // _)`: the engine's premise, asked here of what the pattern
            // bound. It binds no member, since a rule takes a form one
            // way.
            if let Some((taken, MEMBER, member)) = super::formula_parts(&premise.form) {
                match (taken, member) {
                    (Syntax::Variable(name), Syntax::Blank) => holding.push(name.clone()),
                    _ => {
                        return refuse(
                            premise,
                            format!(
                                "{} is read here as whether what a variable took holds a \
                                 member, `(?run collection/member _)`, and names no member",
                                premise.form
                            ),
                        );
                    }
                }
                continue;
            }
            when.push(test(premise).map_err(|why| refusal(premise, why))?);
        }
        // Every conclusion is about the form the pattern reads.
        if let Some((subject, _)) = about.last().copied() {
            for (other, member) in &about {
                if !matches!(subject, Syntax::Variable(_)) || *other != subject {
                    return refuse(
                        member,
                        format!(
                            "{} is about {other}, and a rule about syntax is about one form, \
                             a variable that its pattern and each of its conclusions name: \
                             `(?f :syntax/form `pattern)`, `(?f :syntax/expansion* `expansion)`",
                            member.form
                        ),
                    );
                }
            }
        }
        // Under `(unless …)`, a test of a part, or a shape the form does
        // not have: the form's own variable, and a pattern after a
        // backtick. A variable of that pattern is its own, and binds
        // nothing of the rule.
        let mut unless = Vec::new();
        let mut unlike = Vec::new();
        let mut without = Vec::new();
        let mut otherwise = false;
        for premise in &core.unless {
            // A formula that gives nothing of this form.
            if let Some(formula) = formula_in(&premise.form) {
                without.push(formula);
                continue;
            }
            // No rule expands the form: what a refusal of a form that
            // nothing takes says, and only a refusal, since an expansion
            // that held where there is none would take itself away.
            if let Some((subject, _)) = fact_of(&premise.form, EXPANSION) {
                if !matches!(answer, Answer::Refusal(..)) {
                    return refuse(
                        premise,
                        "it concludes an expansion where the form has none, and so would \
                         take its own premise away: only a rule that refuses reads \
                         `(unless (?f :syntax/expansion* _))`"
                            .into(),
                    );
                }
                if about.last().is_some_and(|(form, _)| *form != subject) {
                    return refuse(
                        premise,
                        format!(
                            "{} is about {subject}, and a rule about syntax is about one \
                             form, the variable its pattern names",
                            premise.form
                        ),
                    );
                }
                otherwise = true;
                continue;
            }
            let Some((subject, value)) = fact_of(&premise.form, FORM) else {
                unless.push(test(premise).map_err(|why| refusal(premise, why))?);
                continue;
            };
            let Some(shape) = held(value) else {
                return refuse(
                    premise,
                    format!(
                        "it reads the form {value}, and a pattern is syntax, written after a \
                         backtick: ``(unless (?f :syntax/form `(app/greet ?who :loud)))``"
                    ),
                );
            };
            if about.last().is_some_and(|(form, _)| *form != subject) {
                return refuse(
                    premise,
                    format!(
                        "{} is about {subject}, and a rule about syntax is about one form: \
                         the shape it does not have is said of the variable its pattern \
                         names",
                        premise.form
                    ),
                );
            }
            unlike.push(shape.clone());
        }
        // A set pattern whose parts do not say which of them holds a
        // member is refused here, where the rule is written: in the
        // pattern of the form, in a shape it does not have, and in what
        // a formula gives.
        let read = pattern
            .iter()
            .chain(&unlike)
            .chain(formulas.iter().chain(&without).map(|(_, _, output)| output));
        for written in read {
            if let Err(error) = crate::pattern::parts::check(written) {
                return Err((
                    core.when
                        .first()
                        .map(|member| member.at.clone())
                        .unwrap_or_default(),
                    Error::SetPattern(written.to_string(), error),
                ));
            }
        }
        // What a part written `... PATTERN` collects is written back
        // under `...` in what the rule concludes, and read nowhere else.
        if let Err(error) = crate::pattern::collected::check(
            crate::pattern::collected::Over::Syntax,
            core.when.iter().map(|member| &member.form),
            core.unless.iter().map(|member| &member.form),
            core.assert
                .iter()
                .chain(&core.retract)
                .map(|member| &member.form),
        ) {
            return Err((
                core.when
                    .first()
                    .map(|member| member.at.clone())
                    .unwrap_or_default(),
                Error::Collected(error),
            ));
        }
        let Some(pattern) = pattern else {
            return Err((
                Path::new(),
                Error::Refused(format!(
                    "{form} is a rule about syntax, and holds of a form by `(?f :syntax/form \
                     `pattern)`"
                )),
            ));
        };
        // Its word is what a form is found by, so a rule for every form
        // is no rule.
        let Some(word) = pattern.applies().map(str::to_string) else {
            return Err((
                vec![Segment::Item(0)],
                Error::Refused(format!(
                    "{form}: a rule about syntax is for a word, `(?f :syntax/form \
                     `(app/toggle ?x))`, and its pattern applies none"
                )),
            ));
        };
        let name = match core.key("name") {
            Some(name) => match (name.as_label(), name) {
                (Some(label), _) => label.to_string(),
                (None, Syntax::Constant(dialog_corpus::Value::String(text))) => text.clone(),
                (None, other) => other.to_string(),
            },
            None => word.clone(),
        };
        // What the premises bind: the parts the pattern took, and what a
        // formula gives.
        let mut bound: Vec<String> = Vec::new();
        pattern.variables(&mut bound);
        // The form the rule is about is no part of it.
        if let Some((Syntax::Variable(subject), member)) = about.last().copied()
            && bound.contains(subject)
        {
            return refuse(
                member,
                format!(
                    "?{subject} names the form the rule is about, and a part of its pattern \
                     as well: name the form by a variable of its own, `(?f :syntax/form \
                     `pattern)`"
                ),
            );
        }
        for (_, _, output) in &formulas {
            output.variables(&mut bound);
        }
        // A variable that only the expansions name is the expansion's
        // own, new at each use of the rule. One they name once joins
        // nothing: it is a variable of the pattern misspelt, or a part
        // that `_` says (specification 001, "Variables an expansion
        // introduces"). A refusal says a part of the form, so every
        // variable of one is the pattern's.
        let mut own: Vec<(String, Path)> = Vec::new();
        for conclusion in &core.assert {
            let expansion = fact_of(&conclusion.form, EXPANSION).is_some();
            for (inside, node) in parts_of(&conclusion.form) {
                let Syntax::Variable(name) = node else {
                    continue;
                };
                if bound.contains(name) {
                    continue;
                }
                // The form's own variable is the subject of the fact.
                if expansion && inside.first() != Some(&Segment::Item(1)) {
                    continue;
                }
                if !expansion {
                    return Err((
                        conclusion.written(&inside),
                        Error::Refused(format!(
                            "{form} is a rule about syntax: it refuses ?{name}, which is no \
                             part of its pattern"
                        )),
                    ));
                }
                own.push((name.clone(), conclusion.written(&inside)));
            }
        }
        own.sort();
        let once = own
            .iter()
            .find(|(name, _)| own.iter().filter(|(other, _)| other == name).count() == 1);
        if let Some((name, at)) = once {
            return Err((
                at.clone(),
                Error::Refused(format!(
                    "{form} is a rule about syntax: its expansion names ?{name} once, and no \
                     part of its pattern is ?{name}. A variable that only the expansion \
                     names is new at each use of the rule, and one named once joins \
                     nothing: it is a variable of the pattern misspelt, or a part that `_` \
                     says"
                )),
            ));
        }
        Ok(Some(Rule {
            name,
            word,
            pattern,
            when,
            unless,
            holding,
            unlike,
            without,
            otherwise,
            formulas,
            answer,
            nothing: crate::pattern::collected::may_be_nothing(
                core.when.iter().map(|member| &member.form),
            ),
            prelude: false,
        }))
    }

    /// What the rule's pattern binds of `form`, where every test of it
    /// holds and none under `(unless …)` does, and what each of its
    /// formulas over syntax binds after it ([`formula`]): a variable
    /// only the rule names is named apart by `fresh`, as the template
    /// names it. A formula that gives nothing leaves the rule unapplied;
    /// one that refuses refuses the form.
    fn applies<'t>(
        &self,
        form: &'t Syntax,
        fresh: &str,
        bound: &Bound,
    ) -> Result<Option<Bindings<'t>>, Box<Refused>> {
        self.metered(|| self.applying(form, fresh, bound))
    }

    /// What `run` gives, burning budget for this rule's work where it is
    /// bounded ([`crate::pattern::bounded`]): none for a rule of the
    /// prelude, whose work is the expander's ([`crate::pattern::unbounded`]).
    fn metered<T>(&self, run: impl FnOnce() -> T) -> T {
        match self.prelude {
            true => crate::pattern::unbounded(run),
            false => run(),
        }
    }

    /// The refusal of `form` when this rule's match or fill ran out of
    /// budget ([`crate::pattern::exhausted`]): never taken as a rule that
    /// does not apply, or the form would go on to the next rule.
    fn spent(&self, form: &Syntax) -> Box<Refused> {
        let past = match crate::pattern::cut() {
            // The form's own budget ran out over its walks, where the forms
            // are judged apart.
            true if crate::pattern::judged_apart() => {
                "the budget one form of a document checked form by form may spend, its \
                 own base and the pool the forms share, over its walks (a set pattern \
                 that names the members it wants before members of any shape tries far \
                 less)"
                    .to_string()
            }
            // The document's budget ran out, not this walk's: what was
            // being matched when it did is not what burnt it.
            true => "the budget the rules about syntax of a document of this size may spend, \
                     spent by its earlier forms (a set pattern that names the members it \
                     wants before members of any shape tries far less)"
                .to_string(),
            false => format!(
                "the {WORK} units of budget the rules about syntax may spend on one walk of a \
                 form, trying a set's members, comparing a map's keys and filling templates \
                 (a set pattern that names the members it wants before members of any shape tries far less)"
            ),
        };
        Box::new(Refused {
            part: form.clone(),
            error: Error::Endless(Box::new(crate::Endless {
                form: form.to_string(),
                past,
                through: vec![self.name.clone()],
            })),
            builtin: false,
        })
    }

    /// [`applies`](Self::applies), its work burning budget where it is
    /// bounded.
    fn applying<'t>(
        &self,
        form: &'t Syntax,
        fresh: &str,
        bound: &Bound,
    ) -> Result<Option<Bindings<'t>>, Box<Refused>> {
        let refused = |error: Error| {
            Box::new(Refused {
                part: form.clone(),
                error,
                builtin: false,
            })
        };
        let matched = matches_in(form, &self.pattern, Bindings::new(), Order::Written);
        if crate::pattern::exhausted() {
            return Err(self.spent(form));
        }
        let Some(mut bindings) = matched else {
            return Ok(None);
        };
        // Each test looks at the part it names, a set's or a map's keys
        // among it.
        let holds = |(kind, part): &(String, Syntax)| {
            let part = match part {
                Syntax::Variable(name) => match bindings.get(name) {
                    Some(Binding::One(part)) => &**part,
                    _ => return Some(false),
                },
                part => part,
            };
            crate::pattern::burn_bulk(part).then(|| is_shaped(kind, part))
        };
        for test in &self.when {
            match holds(test) {
                Some(true) => {}
                Some(false) => return Ok(None),
                None => return Err(self.spent(form)),
            }
        }
        for test in &self.unless {
            match holds(test) {
                Some(false) => {}
                Some(true) => return Ok(None),
                None => return Err(self.spent(form)),
            }
        }
        // What a run took holds a member; so does a set or a list a
        // variable took whole.
        for name in &self.holding {
            let some = match bindings.get(name) {
                Some(Binding::Many(taken) | Binding::Set(taken)) => !taken.is_empty(),
                Some(Binding::Row(row)) => !row.is_empty(),
                Some(Binding::Nothing) => false,
                Some(Binding::One(taken)) => match &**taken {
                    Syntax::Tuple(items) => !items.is_empty(),
                    set @ Syntax::Map(entries) => {
                        !crate::select::is_empty_set(set) && !entries.is_empty()
                    }
                    _ => false,
                },
                None => false,
            };
            if !some {
                return Ok(None);
            }
        }
        // A shape the form does not have: the rule leaves a form that
        // one of them matches to the rule that is for it.
        for shape in &self.unlike {
            let like = matches_in(form, shape, Bindings::new(), Order::Written).is_some();
            if crate::pattern::exhausted() {
                return Err(self.spent(form));
            }
            if like {
                return Ok(None);
            }
        }
        for (input, name, output) in &self.formulas {
            let given = match fill_in(input, &bindings, fresh, Order::Written) {
                _ if crate::pattern::exhausted() => return Err(self.spent(form)),
                given => given.map_err(refused)?,
            };
            let given = bound.hold(given, form, &self.name)?;
            // A formula walks what it is given, and `syntax/bound` walks
            // the body once more for each field it puts a list in.
            if !crate::pattern::burn_with(|left| formula::cost(name, &given, left)) {
                return Err(self.spent(form));
            }
            let made = formula::evaluate(name, &given);
            if crate::pattern::exhausted() {
                return Err(self.spent(form));
            }
            let Some(made) = made.map_err(refused)? else {
                return Ok(None);
            };
            let made = bound.hold(made, form, &self.name)?;
            // What the formula made is dropped here: the variables bound
            // of it keep copies of their own.
            let matched = matches_made(&made, output, bindings, Order::Written);
            if crate::pattern::exhausted() {
                return Err(self.spent(form));
            }
            match matched {
                Some(bound) => bindings = bound,
                None => return Ok(None),
            }
        }
        // A formula that gives nothing of this form. One that refuses
        // refuses here as it does in the rule that reads it, so that the
        // form is refused alike whichever of the rules is asked first.
        for (input, name, output) in &self.without {
            let given = match fill_in(input, &bindings, fresh, Order::Written) {
                _ if crate::pattern::exhausted() => return Err(self.spent(form)),
                given => given.map_err(refused)?,
            };
            let given = bound.hold(given, form, &self.name)?;
            if !crate::pattern::burn_with(|left| formula::cost(name, &given, left)) {
                return Err(self.spent(form));
            }
            let made = formula::evaluate(name, &given);
            if crate::pattern::exhausted() {
                return Err(self.spent(form));
            }
            let Some(made) = made.map_err(refused)? else {
                continue;
            };
            let gives = matches_in(&made, output, bindings.clone(), Order::Written).is_some();
            if crate::pattern::exhausted() {
                return Err(self.spent(form));
            }
            if gives {
                return Ok(None);
            }
        }
        Ok(Some(bindings))
    }
}

/// Whether a macro word carries a namespace, `app/toggle`: a word and
/// a name joined by `/`. A word without one is the dialog core's.
fn namespaced(word: &str) -> bool {
    word.split_once('/')
        .is_some_and(|(namespace, name)| !namespace.is_empty() && !name.is_empty())
}

/// A test of a rule about syntax, `(keyword ?k)`: what it says a part
/// is, and the part.
fn test(premise: &Member) -> Result<(String, Syntax), String> {
    let form = &premise.form;
    match (form.applies(), form.operand()) {
        (Some(kind), Some(operand))
            if operand.terms.is_empty() && operand.items.len() == 1 && SHAPES.contains(&kind) =>
        {
            Ok((kind.to_string(), operand.items[0].clone()))
        }
        _ => Err(format!(
            "{form} is no test: a rule about syntax tests what a part is, `(keyword ?k)`, \
             with one of {}",
            SHAPES
                .iter()
                .map(|kind| format!("`{kind}`"))
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

/// The rules about syntax a form is expanded by, each word's definition
/// by the word: the prelude's words and those the documents defined, in
/// one table; and the built-in macros, each tried before them for the
/// forms of its word ([`Macro`]).
///
/// A form is taken by the definition of its head word: the clauses of
/// it that apply are its candidates, and [`elect`] chooses between them.
///
/// A word has one definition in force: the clauses one document writes
/// for it, whatever each is named. A later document's definition of the
/// word replaces it whole, and a refused document defines nothing. A
/// document's word carries a namespace, `app/toggle`: one without is the
/// dialog core's ([`Error::Unnamespaced`]), the prelude's bare words among
/// them; a namespaced word of a prelude, or the word of a built-in macro,
/// is refused as built in ([`Error::Builtin`]).
#[derive(Clone, Debug)]
pub struct Rules {
    /// Each word's definition, by the word.
    words: BTreeMap<String, Definition>,
    /// The built-in macros, by the word each expands.
    macros: Vec<Arc<dyn Macro>>,
    /// The number these rules are known by in a check form by form
    /// ([`Rules::id`]), worked out once a check, and again after the
    /// rules change.
    id: crate::pattern::Interned,
    /// Whether what these expand is what rules about syntax are lowered
    /// to, which the driver writes ([`Rules::for_lowered`]).
    lowered: bool,
}

/// One word's definition: its clauses, in the order written.
#[derive(Clone, Debug)]
struct Definition {
    clauses: Vec<Rule>,
    /// The clauses as written, what tells a document's definition anew
    /// from the same one given again; none for the prelude's.
    written: Vec<String>,
    /// Whether it is the prelude's, or of rules taken as a prelude's
    /// ([`Rules::of`]): a document may not define its word.
    prelude: bool,
}

/// `rules`, taken as a prelude's: the definitions by word, each word's
/// clauses in the order written.
fn taken_as_prelude(rules: Vec<Rule>) -> BTreeMap<String, Definition> {
    let mut words: BTreeMap<String, Definition> = BTreeMap::new();
    for rule in rules {
        words
            .entry(rule.word.clone())
            .or_insert_with(|| Definition {
                clauses: Vec::new(),
                written: Vec::new(),
                prelude: true,
            })
            .clauses
            .push(rule);
    }
    words
}

/// Whether `word` is starred, `deduce*` or `app/mark*`: a word whose
/// every candidate takes the form ([`elect`]).
fn starred(word: &str) -> bool {
    word.len() > 1 && word.ends_with('*')
}

/// The clauses of `word` that take a form, chosen from `candidates`,
/// each clause of the word's definition that applies there with what it
/// bound, in the order written: the one place a word's candidates are
/// chosen between. `candidates` is drawn as it is needed, a clause tried
/// (and its budget burnt) only when it is drawn.
///
/// A starred word, `app/mark*`, keeps every candidate: the form becomes
/// the forms of each, in the order written, as a rule concluding several
/// expansions makes several ([`SEVERAL`]).
///
/// Interim: this lands on integration as a stand-in, replaced by later
/// macro work (the A2 election in #1127). Any other word keeps its first
/// candidate in the order written. Written order is not the rule: it is a stand-in
/// until the election decides between a word's candidates.
fn elect<'r>(
    word: &str,
    mut candidates: impl Iterator<Item = Result<(&'r Rule, Bindings<'r>), Box<Refused>>>,
) -> Result<Vec<(&'r Rule, Bindings<'r>)>, Box<Refused>> {
    match word {
        word if starred(word) => candidates.collect(),
        // Interim, replaced by later macro work (#1127).
        _ => candidates
            .next()
            .transpose()
            .map(|first| first.into_iter().collect()),
    }
}

/// Each of `clauses` that applies to `site`, with what it bound, drawn
/// one clause at a time in the order written: each clause a document
/// wrote burns one for being tried, and its match burns as it goes; one
/// that ran out of budget refuses the form, never taken as a clause that
/// does not apply.
fn candidates<'r>(
    clauses: impl Iterator<Item = &'r Rule> + 'r,
    site: &'r Syntax,
    tag: &'r str,
    bound: &'r Bound,
) -> impl Iterator<Item = Result<(&'r Rule, Bindings<'r>), Box<Refused>>> + 'r {
    clauses.filter_map(move |rule| {
        if !rule.metered(|| crate::pattern::burn(1)) {
            return Some(Err(rule.spent(site)));
        }
        rule.applies(site, tag, bound)
            .transpose()
            .map(|applied| applied.map(|bindings| (rule, bindings)))
    })
}

/// One clause of a word's definition a document writes: the rule as
/// written, and the rule.
type Clause<'a> = (&'a Syntax, Rule);

/// The prelude's rules, read once.
static PRELUDE_RULES: LazyLock<Vec<Rule>> = LazyLock::new(|| {
    let mut rules = Vec::new();
    for form in crate::parse(PRELUDE).expect("the prelude reads") {
        match Rule::read(&form) {
            Ok(Some(rule)) => rules.push(Rule {
                prelude: true,
                ..rule
            }),
            Ok(None) => panic!("{form} is no rule about syntax"),
            Err((_, error)) => panic!("{error}"),
        }
    }
    rules
});

impl Default for Rules {
    fn default() -> Self {
        Rules::prelude()
    }
}

/// One step of expansion: the form it gave, the rule about syntax that
/// made it, and where in the form it was applied.
#[derive(Clone, Debug, PartialEq)]
pub struct Expansion {
    /// The form after the step. A form that stands for several, the
    /// claim a concept declares and its `deduce`, is several forms ([`SEVERAL`]).
    pub form: Syntax,
    /// The rule that made it, by its name: `assert`.
    pub rule: String,
    /// Where in the form it was applied: empty for the whole form, the
    /// place of one of several forms ([`SEVERAL`]) for that one.
    pub path: Path,
    /// The core form, where the step gave one: what a later phase is
    /// given, each member with where it was written in the form before
    /// the step.
    pub core: Option<Core>,
    /// The claim the step declares beside the rule, where it declares
    /// one: a `concept` of a relation written in full expands to the
    /// claim of it and the `deduce` that derives it.
    pub declares: Option<Syntax>,
    /// Whether a built-in macro took the step ([`Macro`]): its `rule` is
    /// then the macro's word. A rule about syntax a document names after
    /// a macro's word is refused ([`Rules::define`]), and this, not the
    /// name, says which steps a macro took.
    pub builtin: bool,
}

impl Expansion {
    /// The forms the step gave, in order: each of several forms ([`SEVERAL`]), or the
    /// form.
    pub fn forms(&self) -> Vec<Syntax> {
        several(&self.form)
            .map(<[Syntax]>::to_vec)
            .unwrap_or_else(|| vec![self.form.clone()])
    }
}

/// What one rule made of a form: the form, the rule's name, and where
/// it applied.
struct Step {
    form: Syntax,
    rule: String,
    path: Path,
    builtin: bool,
}

/// What a rule refused, and why: the part is said where it was written.
/// A refusal of a built-in macro says so.
struct Refused {
    part: Syntax,
    error: Error,
    builtin: bool,
}

/// Every step a form took on its way to its core form, and, where it was
/// refused, why, and whether a built-in macro refused it
/// ([`Rules::walked`]).
#[derive(Clone)]
pub(crate) struct Walk {
    /// The steps it took, in order.
    pub steps: Vec<Expansion>,
    /// What refused the step after the last, said where it was written.
    pub refused: Option<Refusal>,
    /// Whether a built-in macro refused it: what its display checks.
    pub by_macro: bool,
    /// What each form inside the form became, with where that form was
    /// written: what a member a rule made of it is said at
    /// ([`Rules::inside`]).
    pub placed: Placed,
}

/// What each form inside a form became, with the way to where that form
/// was written ([`Rules::inside`]).
pub(crate) type Placed = Vec<(Syntax, Path)>;

/// A refusal, and whether a built-in macro refused.
type Stopped = Box<(Refusal, bool)>;

/// A place inside a form, still to be looked at for a form that a rule
/// about syntax takes ([`Rules::inside`]).
struct Inner {
    /// The way to it in the form as it stands.
    path: Path,
    /// How many steps the chain it is on took before it: the steps of
    /// the form around it, and each step that gave what stands here.
    count: usize,
    /// The rules of those steps, in order.
    through: Arc<Vec<String>>,
    /// The forms that stood here before, each rewritten by a step of
    /// the chain: a step that gives one of them again goes round.
    seen: Arc<Vec<Syntax>>,
    /// Where the form inside the chain began at was written, where it is
    /// written in the form as it stands there.
    origin: Option<Path>,
    /// Whether a step gave what stands here.
    made: bool,
}

impl Inner {
    /// Put each part of `node`, which stands at this place, that may
    /// hold a form on `open`, the first part on top: its operator and a
    /// map's keys hold none, and neither does a part that is no tree.
    fn below(&self, node: &Syntax, open: &mut Vec<Inner>) {
        for (segment, child) in children(node).into_iter().rev() {
            if matches!(segment, Segment::Operator | Segment::Key(_))
                || !matches!(
                    child,
                    Syntax::Application(..) | Syntax::Tuple(_) | Syntax::Map(_)
                )
            {
                continue;
            }
            let mut path = self.path.clone();
            path.push(segment);
            open.push(Inner {
                path,
                count: self.count,
                through: self.through.clone(),
                seen: Arc::default(),
                origin: self.origin.clone(),
                made: false,
            });
        }
    }
}

/// Where each part of a form as written stands, found by the part: what
/// a form inside it, and a part a rule refuses, is said at.
struct Places {
    /// What the reader made of the form ([`facts`]).
    read: Syntax,
    /// The ways to its parts, by the digest of each ([`digests`]).
    by: HashMap<u64, Vec<Path>>,
}

impl Places {
    /// The places of `written`. It takes one walk of the form.
    fn of(written: &Syntax) -> Places {
        let read = facts(written);
        let mut by: HashMap<u64, Vec<Path>> = HashMap::new();
        {
            let parts = parts_of(&read);
            let nodes: Vec<&Syntax> = parts.iter().map(|(_, node)| *node).collect();
            for ((path, _), digest) in parts.iter().zip(digests(&nodes, true)) {
                by.entry(digest).or_default().push(path.clone());
            }
        }
        Places { read, by }
    }

    /// The way into `written` to the first place `part` is written as it
    /// stands; `None` where it is written nowhere.
    fn find(&self, written: &Syntax, part: &Syntax) -> Option<Path> {
        let digest = digests(&nodes_of(part), true)[0];
        self.by
            .get(&digest)?
            .iter()
            .find(|path| super::node_at(&self.read, path) == Some(part))
            .map(|path| written_path(written, path))
    }
}

/// The part of `tree` at `path`, to change.
fn node_at_mut<'a>(tree: &'a mut Syntax, path: &[Segment]) -> Option<&'a mut Syntax> {
    let Some((first, rest)) = path.split_first() else {
        return Some(tree);
    };
    let next = match (tree, first) {
        (Syntax::Application(_, operand), Segment::Item(at)) => operand.items.get_mut(*at)?,
        (Syntax::Application(_, operand), Segment::Term(name)) => operand.terms.get_mut(name)?,
        (Syntax::Application(operator, _), Segment::Operator) => &mut **operator,
        (Syntax::Tuple(items), Segment::Item(at)) => items.get_mut(*at)?,
        (Syntax::Map(entries), Segment::Key(at)) => &mut entries.get_mut(*at)?.0,
        (Syntax::Map(entries), Segment::Value(at)) => &mut entries.get_mut(*at)?.1,
        _ => return None,
    };
    node_at_mut(next, rest)
}

/// Put `forms` in `tree` in the place of the part at `path`: one form
/// anywhere, and several where several can stand, among the parts of an
/// application or a list and among the members of a set. `false` where
/// they cannot stand there, with `tree` as it was.
fn put(tree: &mut Syntax, path: &[Segment], mut forms: Vec<Syntax>) -> bool {
    let one = forms.len() == 1;
    let Some((last, parent)) = path.split_last() else {
        if one {
            *tree = forms.remove(0);
        }
        return one;
    };
    let Some(parent) = node_at_mut(tree, parent) else {
        return false;
    };
    match (parent, last) {
        (Syntax::Application(_, operand), Segment::Item(at)) if *at < operand.items.len() => {
            operand.items.splice(*at..=*at, forms);
            true
        }
        (Syntax::Tuple(items), Segment::Item(at)) if *at < items.len() => {
            items.splice(*at..=*at, forms);
            true
        }
        (Syntax::Application(_, operand), Segment::Term(name)) if one => {
            operand.terms.insert(name.clone(), forms.remove(0));
            true
        }
        (Syntax::Map(entries), Segment::Value(at)) if *at < entries.len() => {
            let set = entries
                .iter()
                .all(|(key, _)| matches!(key, Syntax::Reference(name) if name.is_empty()));
            match (one, set && !forms.is_empty()) {
                (true, _) => entries[*at].1 = forms.remove(0),
                (false, true) => {
                    entries.splice(
                        *at..=*at,
                        forms
                            .into_iter()
                            .map(|form| (Syntax::Reference(String::new()), form)),
                    );
                }
                (false, false) => return false,
            }
            true
        }
        _ => false,
    }
}

/// Move each place of `open` that follows the place `at` among the parts
/// of what holds both: `by` parts were put there, or taken.
fn shift(open: &mut [Inner], at: &[Segment], by: isize) {
    let Some((last, parent)) = at.split_last() else {
        return;
    };
    for inner in open {
        if inner.path.len() <= parent.len() || inner.path[..parent.len()] != *parent {
            continue;
        }
        match (&mut inner.path[parent.len()], last) {
            (Segment::Item(place), Segment::Item(from))
            | (Segment::Value(place), Segment::Value(from))
                if *place > *from =>
            {
                *place = place.saturating_add_signed(by);
            }
            _ => {}
        }
    }
}

/// Say each member of `core` that a rule made of a form inside a form
/// where that form was written: `placed` holds what each such form
/// became, and where it was written ([`Rules::inside`]). A member made
/// otherwise stays said at the whole form ([`locate`]). It takes a time
/// linear in `placed` and the members.
fn place_made(core: &mut Core, placed: &[(Syntax, Path)]) {
    if placed.is_empty() {
        return;
    }
    let mut by: HashMap<u64, Vec<(usize, &Syntax)>> = HashMap::new();
    for (at, (tree, _)) in placed.iter().enumerate() {
        let nodes = nodes_of(tree);
        for (node, digest) in nodes.iter().zip(digests(&nodes, true)) {
            by.entry(digest).or_default().push((at, *node));
        }
    }
    let Core {
        when,
        unless,
        assert,
        retract,
        ..
    } = core;
    let members = assert
        .iter_mut()
        .chain(retract.iter_mut())
        .chain(when.iter_mut())
        .chain(unless.iter_mut())
        .filter(|member| member.made);
    for member in members {
        let digest = digests(&nodes_of(&member.form), true)[0];
        let found = by
            .get(&digest)
            .and_then(|found| found.iter().find(|(_, node)| **node == member.form));
        if let Some((at, _)) = found {
            member.at = placed[*at].1.clone();
        }
    }
}

/// The way to `part` in `written`, a form as written, where it is
/// written there as it stands: what a step made of a part of it, a
/// form a rule about syntax passed through as it took it, is found;
/// what a step made anew is not.
pub(crate) fn placed(written: &Syntax, part: &Syntax) -> Option<Path> {
    let read = facts(written);
    parts_of(&read)
        .into_iter()
        .find(|(_, node)| *node == part)
        .map(|(path, _)| written_path(written, &path))
}

/// What a step that gave several forms holds them in, in order: a name
/// under the notation's own namespace, which no document writes (a form
/// naming it is refused, [`Error::Reserved`]). A rule about syntax gives
/// several by concluding several expansions; no form a document writes
/// stands for several.
pub const SEVERAL: &str = dialog_query::notation::SEVERAL;

/// The forms `form` stands for, where it holds several ([`SEVERAL`]).
pub(crate) fn several(form: &Syntax) -> Option<&[Syntax]> {
    match (form.applies(), form.operand()) {
        (Some(SEVERAL), Some(operand)) if operand.terms.is_empty() => Some(&operand.items),
        _ => None,
    }
}

/// `form` printed one way where it is a core form, and each of several forms so.
fn printed(form: Syntax) -> Result<Syntax, Error> {
    if let Some(parts) = several(&form) {
        let parts = parts
            .iter()
            .cloned()
            .map(printed)
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(super::apply(SEVERAL, parts));
    }
    match Core::read(&form) {
        Ok(Some(core)) => Ok(core.form()),
        Ok(None) => Ok(form),
        Err((_, error)) => Err(error),
    }
}

/// The core form among the forms `form` stands for, and the claim beside
/// it.
fn parts(form: &Syntax) -> (Option<Syntax>, Option<Syntax>) {
    let forms = several(form)
        .map(<[Syntax]>::to_vec)
        .unwrap_or_else(|| vec![form.clone()]);
    let mut core = None;
    let mut claim = None;
    for form in forms {
        match form.applies() {
            Some("claim") => claim = Some(form),
            Some(word) if Kind::of(word).is_some() => core = Some(form),
            _ => {}
        }
    }
    (core, claim)
}

/// The least tag no variable of `form` carries, `?x[n]`: what a rule's
/// own variables are named apart by, so that they meet none the form
/// already has.
fn fresh(form: &Syntax) -> String {
    let mut names = Vec::new();
    form.variables(&mut names);
    let next = names
        .iter()
        .filter_map(|name| {
            let (_, tag) = name.strip_suffix(']')?.rsplit_once('[')?;
            tag.parse::<usize>().ok()
        })
        .max()
        .map_or(0, |most| most + 1);
    next.to_string()
}

/// The children of `node`, each with the step to it, in the order
/// [`parts_of`] takes them.
fn children(node: &Syntax) -> Vec<(Segment, &Syntax)> {
    let mut next = Vec::new();
    match node {
        Syntax::Application(operator, operand) => {
            next.push((Segment::Operator, &**operator));
            for (index, item) in operand.items.iter().enumerate() {
                next.push((Segment::Item(index), item));
            }
            for (label, term) in &operand.terms {
                next.push((Segment::Term(label.clone()), term));
            }
        }
        Syntax::Tuple(items) => {
            for (index, item) in items.iter().enumerate() {
                next.push((Segment::Item(index), item));
            }
        }
        Syntax::Map(entries) => {
            for (index, (key, value)) in entries.iter().enumerate() {
                next.push((Segment::Key(index), key));
                next.push((Segment::Value(index), value));
            }
        }
        _ => {}
    }
    next
}

/// Every part of `tree`, the tree first, in the order of [`parts_of`],
/// without the way to each.
fn nodes_of(tree: &Syntax) -> Vec<&Syntax> {
    let mut found = Vec::new();
    let mut open = vec![tree];
    while let Some(node) = open.pop() {
        found.push(node);
        open.extend(children(node).into_iter().rev().map(|(_, child)| child));
    }
    found
}

/// The ways to the parts of `tree` at `places`, each a place in the order
/// of [`parts_of`]: one walk of the form for all of them, which makes a
/// way only for those.
fn paths_of(tree: &Syntax, places: BTreeSet<usize>) -> HashMap<usize, Path> {
    let mut found = HashMap::new();
    let mut path = Path::new();
    let mut open: Vec<(usize, Option<Segment>, &Syntax)> = vec![(0, None, tree)];
    let mut at = 0;
    while let Some((depth, segment, node)) = open.pop() {
        if found.len() == places.len() {
            break;
        }
        path.truncate(depth.saturating_sub(1));
        path.extend(segment);
        if places.contains(&at) {
            found.insert(at, path.clone());
        }
        at += 1;
        open.extend(
            children(node)
                .into_iter()
                .rev()
                .map(|(segment, child)| (depth + 1, Some(segment), child)),
        );
    }
    found
}

/// Every part of `tree` with the way to it, the tree first.
fn parts_of(tree: &Syntax) -> Vec<(Path, &Syntax)> {
    let mut found = Vec::new();
    let mut open = vec![(Path::new(), tree)];
    while let Some((path, node)) = open.pop() {
        found.push((path.clone(), node));
        let mut next: Vec<(Path, &Syntax)> = Vec::new();
        let at = |segment: Segment| {
            let mut path = path.clone();
            path.push(segment);
            path
        };
        match node {
            Syntax::Application(operator, operand) => {
                next.push((at(Segment::Operator), operator));
                for (index, item) in operand.items.iter().enumerate() {
                    next.push((at(Segment::Item(index)), item));
                }
                for (label, term) in &operand.terms {
                    next.push((at(Segment::Term(label.clone())), term));
                }
            }
            Syntax::Tuple(items) => {
                for (index, item) in items.iter().enumerate() {
                    next.push((at(Segment::Item(index)), item));
                }
            }
            Syntax::Map(entries) => {
                for (index, (key, value)) in entries.iter().enumerate() {
                    next.push((at(Segment::Key(index)), key));
                    next.push((at(Segment::Value(index)), value));
                }
            }
            _ => {}
        }
        open.extend(next.into_iter().rev());
    }
    found
}

/// Whether `one` and `other` are of one shape, their words aside: what
/// a rule wrote a word of anew, `(?a = ?b)` for `(?a != ?b)`.
fn alike(one: &Syntax, other: &Syntax) -> bool {
    match (one, other) {
        (Syntax::Reference(_), Syntax::Reference(_)) => true,
        (Syntax::Application(a, x), Syntax::Application(b, y)) => {
            alike(a, b)
                && x.items.len() == y.items.len()
                && x.items.iter().zip(&y.items).all(|(a, b)| alike(a, b))
                && x.terms.len() == y.terms.len()
                && x.terms
                    .iter()
                    .zip(&y.terms)
                    .all(|((k, a), (l, b))| k == l && alike(a, b))
        }
        (Syntax::Tuple(a), Syntax::Tuple(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| alike(a, b))
        }
        (Syntax::Map(a), Syntax::Map(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((k, a), (l, b))| alike(k, l) && alike(a, b))
        }
        (one, other) => one == other,
    }
}

/// What tells most parts of a form apart without comparing them: equal
/// parts have one digest. With `words` false, parts [`alike`] do too.
/// Each part of `found`, a form's in the order of [`parts_of`], is
/// digested from its children's, so the whole takes a time linear in the
/// form.
fn digests(found: &[&Syntax], words: bool) -> Vec<u64> {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut digests = vec![0u64; found.len()];
    // A part's first child follows it, and each next child follows all of
    // the one before: `sizes` says how many parts that is.
    let mut sizes = vec![1usize; found.len()];
    for at in (0..found.len()).rev() {
        let mut hasher = DefaultHasher::new();
        std::mem::discriminant(found[at]).hash(&mut hasher);
        match found[at] {
            Syntax::Reference(name) if words => name.hash(&mut hasher),
            Syntax::Variable(name) => name.hash(&mut hasher),
            // Text and names are told apart by what they say. A number
            // is not: two that are equal may be written apart.
            Syntax::Constant(dialog_corpus::Value::String(text)) => text.hash(&mut hasher),
            Syntax::Constant(dialog_corpus::Value::Entity(entity)) => {
                entity.as_str().hash(&mut hasher)
            }
            _ => {}
        }
        for _ in children(found[at]) {
            let child = at + sizes[at];
            digests[child].hash(&mut hasher);
            sizes[at] += sizes[child];
        }
        digests[at] = hasher.finish();
    }
    digests
}

/// The parts of a form by their digest, each digest's in the order of
/// [`parts_of`], and how many of them a member took.
type Found = HashMap<u64, (Vec<usize>, usize)>;

/// Where in `written` each member of `core` was written ([`origin`]):
/// `read` is what the reader made of `written`, the form the rules took.
/// Each written part is taken by one member where it can be, in the
/// order of the heads and then the premises. It takes a time linear in
/// the form and the members, however many there are.
fn locate(core: &mut Core, written: &Syntax, read: &Syntax) {
    let found = nodes_of(read);
    let by = |words: bool| -> Found {
        let mut by = Found::new();
        for (at, digest) in digests(&found, words).into_iter().enumerate() {
            by.entry(digest).or_default().0.push(at);
        }
        by
    };
    let mut same = by(true);
    let mut shaped: Option<Found> = None;
    let mut taken = vec![false; found.len()];
    // The first part of `by` equal to `form` that no member took, or the
    // first where every one is taken.
    let mut pick = |by: &mut Found, digest: u64, same: &dyn Fn(&Syntax) -> bool| {
        let (parts, next) = by.get_mut(&digest)?;
        while parts.get(*next).is_some_and(|at| taken[*at]) {
            *next += 1;
        }
        let free = parts[*next..]
            .iter()
            .find(|at| !taken[**at] && same(found[**at]))
            .or_else(|| parts.iter().find(|at| same(found[**at])))
            .copied()?;
        taken[free] = true;
        Some(free)
    };
    let Core {
        when,
        unless,
        assert,
        retract,
        ..
    } = core;
    let mut members: Vec<&mut Member> = assert
        .iter_mut()
        .chain(retract.iter_mut())
        .chain(when.iter_mut())
        .chain(unless.iter_mut())
        .collect();
    let places: Vec<Option<usize>> = members
        .iter()
        .map(|member| {
            let parts = nodes_of(&member.form);
            pick(&mut same, digests(&parts, true)[0], &|node| {
                *node == member.form
            })
            .or_else(|| {
                pick(
                    shaped.get_or_insert_with(|| by(false)),
                    digests(&parts, false)[0],
                    &|node| alike(node, &member.form),
                )
            })
        })
        .collect();
    let mut ways = paths_of(read, places.iter().flatten().copied().collect());
    for (member, place) in members.iter_mut().zip(places) {
        match place.and_then(|place| ways.remove(&place).map(|way| (place, way))) {
            Some((place, path)) => {
                let (at, pair, _) = origin(written, &path);
                member.at = at;
                member.pair = pair;
                member.made = false;
                // Two members of one part are each said there.
                ways.insert(place, path);
            }
            None => {
                member.at = Path::new();
                member.pair = None;
                member.made = true;
            }
        }
    }
}

/// Whether `word` is one the notation itself gives meaning, which no
/// macro may expand: a form of its own (`claim`, `select`, `all`,
/// `induce`, `syntax`, `expand`, `refusal`, `unless`, …,
/// [`crate::syntax::FORMS`]), `option`, a constraint (`=`, `<`, …), an
/// elector or an aggregator (`max`, `count`, `distinct`, …), or a formula
/// the notation computes. The prelude's rules' words are refused beside
/// these, by [`Rules::with_macro`].
fn notation_word(word: &str) -> bool {
    let primitive = crate::primitive::PICKS
        .iter()
        .chain(crate::primitive::ELECTORS.iter())
        .chain(crate::primitive::FOLDS.iter())
        .chain(crate::primitive::CARDINALITIES.iter())
        .chain(super::primitive::CONSTRAINTS.iter())
        .chain(formula::FORMULAS.iter())
        .chain(["option"].iter())
        .any(|known| *known == word);
    primitive || crate::syntax::FORMS.contains(&word) || super::formula_name(word)
}

impl Rules {
    /// These rules, those of each word asked in the opposite order: what
    /// a test compares with, since the prelude's rules of one word take
    /// forms apart from one another and none is preferred for where it
    /// was written.
    #[doc(hidden)]
    pub fn reversed(&self) -> Rules {
        let mut rules = self.clone();
        for definition in rules.words.values_mut() {
            definition.clauses.reverse();
        }
        rules
    }

    /// The prelude's rules alone, and the built-in macro of the HTML
    /// display, `view/html` ([`super::view::Html`]).
    pub fn prelude() -> Rules {
        Rules::of(PRELUDE_RULES.clone())
            .with_macro(super::view::Html)
            .expect("the prelude has no rule for `view/html`")
    }

    /// `rules` alone, each taken as a prelude's, each word's clauses in
    /// the order given: a set of written forms other than the agreed
    /// spelling's. No built-in macro is among them.
    pub fn of(rules: Vec<Rule>) -> Rules {
        Rules {
            words: taken_as_prelude(rules),
            macros: Vec::new(),
            id: crate::pattern::Interned::default(),
            lowered: false,
        }
    }

    /// These rules, for a document of the rules the driver of rules
    /// about syntax lowers them to: they read how a form is kept, by
    /// lists the driver wrote, and may read what a list's part collected
    /// in another premise. What a set's part collected the engine
    /// refuses there all the same.
    #[cfg(feature = "repository")]
    pub(crate) fn for_lowered(mut self) -> Rules {
        self.lowered = true;
        self.id = crate::pattern::Interned::default();
        self
    }

    /// These rules, and the built-in macro `expander` for the forms of its
    /// word: a host's display macro, `view/tui`, registered beside
    /// `view/html`. It is tried before every rule about syntax, and a
    /// document may write no rule about syntax for its word, nor name one
    /// by it.
    ///
    /// A macro for a word a rule about syntax kept here expands, or one
    /// a built-in macro registered before expands, `view/html`, is
    /// refused, [`Error::Builtin`]: it would take every form of the word
    /// from the rule, or silently replace the macro. So is one for a word
    /// the notation itself gives meaning, `claim`, `select`, `all`, `=`,
    /// `max`, `count`, … ([`notation_word`]).
    pub fn with_macro(mut self, expander: impl Macro + 'static) -> Result<Rules, Error> {
        let word = expander.word().to_string();
        if notation_word(&word) {
            return Err(Error::Builtin(
                word.clone(),
                format!(
                    "`{word}` is a word the notation itself gives meaning, a form, a formula, a \
                     constraint, an elector or an aggregator: a macro for it would take that \
                     meaning, so register the display's macro under a word of its own"
                ),
            ));
        }
        if self.builtin(&word).is_some() {
            return Err(Error::Builtin(
                word.clone(),
                format!(
                    "`{word}` is expanded by a built-in macro already registered: a word has one \
                     macro, so register the second display's under a word of its own"
                ),
            ));
        }
        if self.words.contains_key(&word) {
            return Err(Error::Builtin(
                word.clone(),
                format!(
                    "`{word}` is expanded by a rule about syntax, which a macro for it would \
                     take every form from: register the macro under a word of its own"
                ),
            ));
        }
        self.macros.push(Arc::new(expander));
        self.id.reset();
        Ok(self)
    }

    /// The built-in macro of `word`, where one is registered.
    pub fn builtin(&self, word: &str) -> Option<&dyn Macro> {
        self.macros
            .iter()
            .find(|kept| kept.word() == word)
            .map(|kept| kept.as_ref())
    }

    /// Every rule: each word's clauses in the order written, the words
    /// in their order.
    pub fn rules(&self) -> impl Iterator<Item = &Rule> {
        self.words
            .values()
            .flat_map(|definition| definition.clauses.iter())
    }

    /// The clauses of `word`'s definition in force, in the order
    /// written, where it has one.
    pub fn definition(&self, word: &str) -> Option<&[Rule]> {
        self.words
            .get(word)
            .map(|definition| definition.clauses.as_slice())
    }

    /// The prelude's rules.
    fn prelude_rules(&self) -> impl Iterator<Item = &Rule> {
        self.words
            .values()
            .filter(|definition| definition.prelude)
            .flat_map(|definition| definition.clauses.iter())
    }

    /// Keep the rule about syntax `form` is, after the ones kept, as the
    /// one clause of its word's definition: a document of that one rule
    /// ([`define_all`](Self::define_all)). A word defined before is
    /// defined anew, the earlier definition let go whole. A word without
    /// a namespace is refused, the core's, [`Error::Unnamespaced`], the
    /// prelude's words among them; so is a rule whose pattern applies no
    /// word, which would be tried on every form.
    pub fn define(&mut self, form: &Syntax) -> Result<(), Refusal> {
        match self.define_all([(0, form)]).into_iter().next() {
            Some((_, refusal)) => Err(refusal),
            None => Ok(()),
        }
    }

    /// Keep the rules about syntax `forms` are, one document's, each
    /// with its place. The rules of one word are its one definition,
    /// whatever each is named, its clauses in the order written: a rule
    /// and the refusal beside it, as the prelude writes them. A word an
    /// earlier document defined is defined anew: the earlier definition is
    /// let go whole, as a concept defined again is, so one definition of a
    /// word is in force at a time.
    ///
    /// A refused rule is no clause: it is given back, by its place, and
    /// the other clauses of its word are kept as the word's definition.
    /// A word all of whose clauses are refused is not defined anew, so an
    /// earlier document's definition of it stays in force.
    pub fn define_all<'a>(
        &mut self,
        forms: impl IntoIterator<Item = (usize, &'a Syntax)>,
    ) -> Vec<(usize, Refusal)> {
        let mut refused = Vec::new();
        // The document's rules by word, each word where it is first
        // written, its clauses in the order written.
        let mut words: Vec<(String, Vec<Clause>)> = Vec::new();
        for (at, form) in forms {
            match self.read(form) {
                Ok(rule) => {
                    let word = rule.word.clone();
                    match words.iter_mut().find(|(kept, _)| *kept == word) {
                        Some((_, clauses)) => clauses.push((form, rule)),
                        None => words.push((word, vec![(form, rule)])),
                    }
                }
                Err(refusal) => refused.push((at, refusal)),
            }
        }
        for (word, clauses) in words {
            let written: Vec<String> = clauses.iter().map(|(form, _)| form.to_string()).collect();
            // The definition in force, given again, is kept as it is; any
            // other replaces it whole, whatever its clauses are named.
            if self
                .words
                .get(&word)
                .is_some_and(|kept| kept.written == written)
            {
                continue;
            }
            self.words.insert(
                word,
                Definition {
                    clauses: clauses.into_iter().map(|(_, rule)| rule).collect(),
                    written,
                    prelude: false,
                },
            );
        }
        refused.sort_by_key(|(at, _)| *at);
        self.id.reset();
        refused
    }

    /// The rule about syntax `form` is, as a document may define one.
    fn read(&self, form: &Syntax) -> Result<Rule, Refusal> {
        // A backtick inside a backtick is the dialog core's to write: only
        // a rule of its own gives a rule about syntax (specification 001,
        // "Patterns and expansions").
        if Rule::is(form) {
            let held: Vec<Path> = parts_of(form)
                .into_iter()
                .filter(|(_, node)| node.applies() == Some(crate::primitive::QUASIQUOTE))
                .map(|(path, _)| path)
                .collect();
            let inner = held
                .iter()
                .filter(|inner| {
                    held.iter()
                        .any(|outer| outer.len() < inner.len() && inner.starts_with(outer))
                })
                .min();
            if let Some(inner) = inner {
                return Err((
                    inner.clone(),
                    Error::Refused(format!(
                        "{form} is a rule about syntax that holds a backtick inside a \
                         backtick: only a rule of the dialog core gives a rule about syntax"
                    )),
                ));
            }
        }
        let Some(rule) = Rule::read(form)? else {
            return Err((
                Path::new(),
                Error::Refused(format!("{form} is no rule about syntax")),
            ));
        };
        let at_pattern = || vec![Segment::Item(0)];
        let word = rule.word.as_str();
        if self.builtin(word).is_some() {
            return Err((
                at_pattern(),
                Error::Builtin(
                    word.to_string(),
                    format!(
                        "{form} is a rule about syntax for `{word}`, a built-in macro, which \
                         is tried first: the rule would never apply"
                    ),
                ),
            ));
        }
        // A step is said by the name of the rule that took it, and a
        // macro's by its word: a rule named by one would read as it.
        if self.builtin(&rule.name).is_some() {
            let at_name = form
                .operand()
                .and_then(|operand| match operand.items.first() {
                    Some(Syntax::Map(entries)) => entries
                        .iter()
                        .position(|(key, _)| super::member(key) == Some("name"))
                        .map(|at| vec![Segment::Item(0), Segment::Value(at)]),
                    _ => None,
                })
                .unwrap_or_default();
            return Err((
                at_name,
                Error::Builtin(
                    rule.name.clone(),
                    format!(
                        "{form} is a rule about syntax named `:{name}`, the word of a built-in \
                         macro: name it after the word it expands, `:{word}`",
                        name = rule.name
                    ),
                ),
            ));
        }
        let prelude = self
            .words
            .get(word)
            .is_some_and(|definition| definition.prelude);
        // A word without a namespace is the dialog core's: the prelude's
        // written forms, and any the core comes to write.
        if !namespaced(word) {
            let whose = match prelude {
                false => "a word without a namespace, which the dialog core keeps for its own",
                true => {
                    "a written form of the prelude, and a word without a namespace is the \
                          dialog core's"
                }
            };
            return Err((
                at_pattern(),
                Error::Unnamespaced(
                    word.to_string(),
                    format!(
                        "{form} is a rule about syntax for `{word}`, {whose}: a document's \
                         macro is named under a namespace of its own, `app/{word}`"
                    ),
                ),
            ));
        }
        // A namespaced word of the prelude, were there one, is built in:
        // every replica holds its definition, which no document replaces.
        if prelude {
            return Err((
                at_pattern(),
                Error::Builtin(
                    word.to_string(),
                    format!(
                        "{form} is a rule about syntax for `{word}`, a written form of the \
                         prelude, which every replica holds: name the document's macro under a \
                         word of its own"
                    ),
                ),
            ));
        }
        // A step is said by the name of the rule that took it, and the
        // prelude's by theirs: a rule named by one, or `:all`, the word
        // of the form that stands for several, would read as it.
        if rule.name == "all" || self.prelude_rules().any(|kept| kept.name == rule.name) {
            let at_name = form
                .operand()
                .and_then(|operand| match operand.items.first() {
                    Some(Syntax::Map(entries)) => entries
                        .iter()
                        .position(|(key, _)| super::member(key) == Some("name"))
                        .map(|at| vec![Segment::Item(0), Segment::Value(at)]),
                    _ => None,
                })
                .unwrap_or_default();
            return Err((
                at_name,
                Error::Builtin(
                    rule.name.clone(),
                    format!(
                        "{form} is a rule about syntax named `:{name}`, the name of a rule of \
                         the prelude: name it after the word it expands, `:{word}`",
                        name = rule.name
                    ),
                ),
            ));
        }
        Ok(rule)
    }

    /// What the built-in macro of `site`'s word makes of it, and the
    /// macro's word: `None` where its word has no macro. What it made is
    /// within `bound`. Where `site` stands `alone`, a form of its own and
    /// no part of another, what it made is read as such a form: a core
    /// form is printed the one way ([`printed`]), and what is not
    /// written on its own is refused. A refusal says that a macro
    /// refused.
    fn by_macro(
        &self,
        site: &Syntax,
        bound: &Bound,
        alone: bool,
    ) -> Result<Option<(Syntax, String)>, Box<Refused>> {
        let Some(expander) = site.applies().and_then(|word| self.builtin(word)) else {
            return Ok(None);
        };
        let refused = |part: &Syntax, error: Error| {
            Box::new(Refused {
                part: part.clone(),
                error,
                builtin: true,
            })
        };
        let by_macro = |mut refusal: Box<Refused>| {
            refusal.builtin = true;
            refusal
        };
        let made = expander.expand(site).map_err(|(inside, error)| {
            refused(super::node_at(site, &inside).unwrap_or(site), error)
        })?;
        let word = expander.word().to_string();
        let made = bound.hold(made, site, &word).map_err(by_macro)?;
        let made = match alone {
            true => printed(made).map_err(|error| refused(site, error))?,
            false => made,
        };
        Ok(Some((made, word)))
    }

    /// What the rules of `site`'s word make of it, and the names of the
    /// rules that took it: `None` where its word has no rule, or none of
    /// them applies. A rule's own variables are named apart by `tag`.
    /// Several forms are held as several ([`SEVERAL`]). What they made is
    /// within `bound`, and read as a form of its own where `site` stands
    /// `alone` ([`by_macro`](Self::by_macro)): a part of another form is
    /// left as the rule wrote it, a fact among the premises being no fact
    /// on its own. A rule that refuses gives the part it refuses and why.
    fn by_rules(
        &self,
        site: &Syntax,
        tag: &str,
        bound: &Bound,
        alone: bool,
    ) -> Result<Option<(Syntax, String)>, Box<Refused>> {
        let refused = |part: &Syntax, error: Error| {
            Box::new(Refused {
                part: part.clone(),
                error,
                builtin: false,
            })
        };
        let Some((word, definition)) = site
            .applies()
            .and_then(|word| Some((word, self.words.get(word)?)))
        else {
            return Ok(None);
        };
        // A rule that refuses a form nothing takes is asked after the
        // others, whatever order they were written in.
        let asked = |last: bool| {
            let clauses = definition
                .clauses
                .iter()
                .filter(move |rule| rule.otherwise == last);
            elect(word, candidates(clauses, site, tag, bound))
        };
        let mut elected = asked(false)?;
        if elected.is_empty() {
            elected = asked(true)?;
        }
        if elected.is_empty() {
            return Ok(None);
        }
        let mut names: Vec<&str> = Vec::new();
        for (rule, _) in &elected {
            if !names.contains(&rule.name.as_str()) {
                names.push(&rule.name);
            }
        }
        let name = names.join(" ");
        let mut made = Vec::new();
        for (rule, bindings) in &elected {
            // A template is filled burning budget as the match did, and
            // refused where it ran out.
            let there = |name: &str| {
                let may = rule.nothing.contains(name);
                may.then(|| !matches!(bindings.get(name), Some(Binding::Nothing) | None))
            };
            let fill = |template: &Syntax| {
                let marked = !rule.nothing.is_empty();
                let settled = marked.then(|| optional::settled(template, &there));
                let template = settled.as_ref().unwrap_or(template);
                rule.metered(|| match fill_in(template, bindings, tag, Order::Written) {
                    // Refused whatever it gave, where it ran out: a
                    // fill may give up only leaving a part as it was.
                    _ if crate::pattern::exhausted() => Err(rule.spent(site)),
                    filled => filled.map_err(|error| refused(site, error)),
                })
            };
            match &rule.answer {
                Answer::Syntax(templates) => {
                    for template in templates {
                        made.push(fill(template)?);
                    }
                }
                Answer::Refusal(part, why, code) => {
                    let part = bound.hold(fill(part)?, site, &rule.name)?;
                    // A part that took several parts is said at the first.
                    let part = match part {
                        Syntax::Tuple(parts) if !parts.is_empty() => parts[0].clone(),
                        part => part,
                    };
                    let said = format!("{part} {why}");
                    let error = match code {
                        Some(code) => Error::Coded(code.clone(), said),
                        None => Error::Refused(said),
                    };
                    return Err(refused(&part, error));
                }
            }
        }
        let made = match made.len() {
            1 => made.remove(0),
            _ => super::apply(SEVERAL, made),
        };
        let made = bound.hold(made, site, &name)?;
        let made = match alone {
            true => printed(made).map_err(|error| refused(site, error))?,
            false => made,
        };
        Ok(Some((made, name)))
    }

    /// The step a rule takes at `form`, the whole form or, where it is
    /// several forms ([`SEVERAL`]), one of them: the form after it, the rule's name
    /// and where it applied; `None` where none applies. A rule that
    /// refuses gives the part it refuses and why; so does a step that
    /// makes a form past `bound`.
    fn step(&self, form: &Syntax, bound: &Bound) -> Result<Option<Step>, Box<Refused>> {
        let refused = |part: &Syntax, error: Error| {
            Box::new(Refused {
                part: part.clone(),
                error,
                builtin: false,
            })
        };
        let by_macro = |mut refusal: Box<Refused>| {
            refusal.builtin = true;
            refusal
        };
        let mut sites: Vec<(Path, &Syntax)> = vec![(Path::new(), form)];
        if let Some(each) = several(form) {
            sites.extend(
                each.iter()
                    .enumerate()
                    .map(|(at, part)| (vec![Segment::Item(at)], part)),
            );
        }
        let tag = fresh(form);
        for (path, site) in sites {
            // One of `(all form…)` that is `(all form…)` itself stands for
            // its forms, each in its place: `(all …)` is never inside
            // another, so every form is reached by the steps after.
            if let (Some(inner), [Segment::Item(at)]) = (several(site), path.as_slice()) {
                let mut parts = several(form).map(<[Syntax]>::to_vec).unwrap_or_default();
                parts.splice(*at..=*at, inner.iter().cloned());
                return Ok(Some(Step {
                    form: super::apply(SEVERAL, parts),
                    rule: SEVERAL.into(),
                    path,
                    builtin: false,
                }));
            }
            // A built-in macro of the site's word takes the step.
            if let Some((made, word)) = self.by_macro(site, bound, true)? {
                let whole = match path.as_slice() {
                    [] => made,
                    [Segment::Item(at)] => {
                        let mut parts = several(form).map(<[Syntax]>::to_vec).unwrap_or_default();
                        let made = several(&made)
                            .map(<[Syntax]>::to_vec)
                            .unwrap_or_else(|| vec![made]);
                        parts.splice(*at..=*at, made);
                        super::apply(SEVERAL, parts)
                    }
                    _ => unreachable!("a site is the form or one of `(all …)`"),
                };
                let whole = bound.hold(whole, site, &word).map_err(by_macro)?;
                return Ok(Some(Step {
                    form: whole,
                    rule: word,
                    path,
                    builtin: true,
                }));
            }
            // What is no longer written, or never on its own, is refused
            // before any rule takes it, a document's own as much as the
            // prelude's.
            if let Some(error) = super::core::unwritten(site) {
                return Err(refused(site, error));
            }
            // The form's word's definition gives its candidates.
            let Some((made, name)) = self.by_rules(site, &tag, bound, true)? else {
                continue;
            };
            let whole = match path.as_slice() {
                [] => made,
                // A form of several that becomes several stands for each
                // of them in its place: several are never inside another.
                [Segment::Item(at)] => {
                    let mut parts = several(form).map(<[Syntax]>::to_vec).unwrap_or_default();
                    let made = several(&made)
                        .map(<[Syntax]>::to_vec)
                        .unwrap_or_else(|| vec![made]);
                    parts.splice(*at..=*at, made);
                    super::apply(SEVERAL, parts)
                }
                _ => unreachable!("a site is the form or one of several"),
            };
            let whole = bound.hold(whole, site, &name)?;
            return Ok(Some(Step {
                form: whole,
                rule: name,
                path,
                builtin: false,
            }));
        }
        Ok(None)
    }

    /// The form `form` is after one step, or `None` when no rule applies:
    /// it is a core form, or no form of the agreed spelling. A fact of
    /// several relations in it is read first as one fact a relation
    /// ([`facts`]).
    /// A step that makes a form past what `form` may grow to is refused
    /// ([`Bound`]).
    pub fn expand_once(&self, form: &Syntax) -> Result<Option<Expansion>, Refusal> {
        crate::pattern::walk(
            || crate::pattern::account(form),
            WORK,
            grant(form),
            || self.once(form, form, &Bound::of(form)),
        )
        .map_err(|refused| refused.0)
    }

    /// One step at `form`, a step on the way from `written`: what is
    /// refused, and each member of the core form, is said where it was
    /// written in `written`, with whether a built-in macro refused it. A
    /// step past `bound` is refused.
    fn once(
        &self,
        form: &Syntax,
        written: &Syntax,
        bound: &Bound,
    ) -> Result<Option<Expansion>, Box<(Refusal, bool)>> {
        let read = facts(written);
        let step = self.step(&facts(form), bound).map_err(|refused| {
            Box::new((
                (self.blame(written, &read, &refused.part), refused.error),
                refused.builtin,
            ))
        })?;
        Ok(step.map(|step| Self::expansion(step, written, &read)))
    }

    /// `step` as it is given: the core form among what it made, each
    /// member with where it was written in `written`, which the reader
    /// read as `read`, and the claim beside it.
    fn expansion(step: Step, written: &Syntax, read: &Syntax) -> Expansion {
        let Step {
            form: made,
            rule,
            path,
            builtin,
        } = step;
        let (core, declares) = parts(&made);
        let core = core.and_then(|core| {
            let mut core = Core::read(&core).ok().flatten()?;
            locate(&mut core, written, read);
            Some(core)
        });
        Expansion {
            form: made,
            rule,
            path,
            core,
            declares,
            builtin,
        }
    }

    /// The forms inside `settled`, what `written` became once no rule
    /// took it or any of the forms it stands for, each expanded where it
    /// stands; each step is added to `steps`. What it gives is what each
    /// form inside became, with where that form was written.
    ///
    /// A form inside is an application of a word that has a rule or a
    /// built-in macro, at any depth of a core form: among its premises,
    /// under `unless`, in its head, in markup. A form that is no core
    /// form is the notation's own to read, and nothing inside it is
    /// expanded: `(retract (effect :todo/toggle! :name :app.todo/flip))`
    /// names an effect and writes none. Neither is what a rule about
    /// syntax holds, its pattern and its templates, nor what is quoted.
    ///
    /// The form around is expanded first, so a rule reads the parts of
    /// its form as they were written. A step puts what it made in the
    /// place of the form inside, and nothing else of the form changes.
    /// What it made is looked at again in its place, and then the forms
    /// inside it. The form around a form inside is not tried again once
    /// that form is expanded (specification 001, "Forms inside a form").
    /// So the steps at two places that hold different parts of the form
    /// give the same in either order; they are taken in the order
    /// written.
    ///
    /// A rule that concludes several forms gives each of them in that
    /// place, where several can stand ([`put`]).
    ///
    /// A chain of steps is counted from the first step of the form as
    /// written, through the steps that gave the form inside: forms
    /// inside one form, however many, are on a chain each. One past
    /// [`STEPS`] is refused, and so is a form past `bound`. Each step
    /// burns what copying the form takes, since it keeps the form as it
    /// then stands.
    fn inside(
        &self,
        settled: &Syntax,
        written: &Syntax,
        bound: &Bound,
        steps: &mut Vec<Expansion>,
    ) -> Result<Placed, Stopped> {
        let mut whole = facts(settled);
        let mut open: Vec<Inner> = Vec::new();
        {
            let tops: Vec<Path> = match several(&whole) {
                Some(each) => (0..each.len()).map(|at| vec![Segment::Item(at)]).collect(),
                None => vec![Path::new()],
            };
            let through: Arc<Vec<String>> =
                Arc::new(steps.iter().map(|step| step.rule.clone()).collect());
            for top in tops.into_iter().rev() {
                let Some(site) = super::node_at(&whole, &top) else {
                    continue;
                };
                if Rule::is(site) || !matches!(Core::read(site), Ok(Some(_))) {
                    continue;
                }
                Inner {
                    path: top,
                    count: steps.len(),
                    through: through.clone(),
                    seen: Arc::default(),
                    origin: None,
                    made: false,
                }
                .below(site, &mut open);
            }
        }
        // Found once a form inside is: most forms hold none.
        let mut places: Option<Places> = None;
        // The tag a rule's own variables are named apart by: the least
        // none of the form carries, and past it after each step.
        let mut tag: Option<usize> = None;
        let mut placed: Vec<(Path, Path)> = Vec::new();
        // Past a bound is said of the form as written, where the form
        // inside that went past it was written.
        let endless = |past: String, through: Vec<String>, at: Option<Path>| {
            Box::new((
                (
                    at.unwrap_or_default(),
                    Error::Endless(Box::new(crate::Endless {
                        form: written.to_string(),
                        past,
                        through,
                    })),
                ),
                false,
            ))
        };
        while let Some(inner) = open.pop() {
            let Some(node) = super::node_at(&whole, &inner.path) else {
                continue;
            };
            let held = match node.applies() {
                // What a backtick holds is syntax a rule holds, and what
                // is quoted is data: no form in it is expanded where it
                // stands.
                Some(crate::primitive::QUASIQUOTE | crate::primitive::QUOTE | "refusal") => {
                    continue;
                }
                Some(word) => self.builtin(word).is_some() || self.words.contains_key(word),
                None => false,
            };
            let taken = match held {
                false => None,
                true => {
                    let site = node.clone();
                    let places = places.get_or_insert_with(|| Places::of(written));
                    let origin = inner.origin.clone().or_else(|| places.find(written, &site));
                    let named = *tag.get_or_insert_with(|| fresh(&whole).parse().unwrap_or(0));
                    let by = match self.by_macro(&site, bound, false) {
                        Ok(Some((made, word))) => Ok(Some((made, word, true))),
                        Ok(None) => self
                            .by_rules(&site, &named.to_string(), bound, false)
                            .map(|taken| taken.map(|(made, name)| (made, name, false))),
                        Err(refused) => Err(refused),
                    };
                    match by {
                        Ok(taken) => taken.map(|taken| (taken, site, origin)),
                        // Said where the part is written, or, where a
                        // rule made the part, where the form inside is.
                        Err(refused) => {
                            let Refused {
                                part,
                                error,
                                builtin,
                            } = *refused;
                            let at = places.find(written, &part).or(origin).unwrap_or_default();
                            let error = match error {
                                Error::Endless(mut endless) => {
                                    let mut through = (*inner.through).clone();
                                    through.append(&mut endless.through);
                                    endless.form = written.to_string();
                                    endless.through = through;
                                    Error::Endless(endless)
                                }
                                error => error,
                            };
                            return Err(Box::new(((at, error), builtin)));
                        }
                    }
                }
            };
            let Some(((made, rule, builtin), site, origin)) = taken else {
                // No rule takes what stands here: where a step gave it,
                // it is what the form inside became, and the forms
                // inside it are looked at next.
                if inner.made
                    && let Some(origin) = &inner.origin
                {
                    placed.push((inner.path.clone(), origin.clone()));
                }
                inner.below(node, &mut open);
                continue;
            };
            let mut through = (*inner.through).clone();
            through.push(rule.clone());
            let forms = several(&made)
                .map(<[Syntax]>::to_vec)
                .unwrap_or_else(|| vec![made]);
            if let [one] = forms.as_slice()
                && (*one == site || inner.seen.contains(one))
            {
                let error = Error::Cycle(written.to_string(), through);
                return Err(Box::new(((origin.unwrap_or_default(), error), false)));
            }
            if inner.count >= STEPS {
                return Err(endless(
                    format!(
                        "the limit of {STEPS} rewrites per input form (each conclusion rewritten separately counts as a step)"
                    ),
                    through,
                    origin,
                ));
            }
            let own = forms
                .iter()
                .filter_map(|form| fresh(form).parse::<usize>().ok())
                .max()
                .unwrap_or(0);
            tag = tag.map(|tag| (tag + 1).max(own));
            let many = forms.len();
            if !put(&mut whole, &inner.path, forms) {
                let error = Error::Refused(format!(
                    "{site} expands to {many} forms by `{rule}`, and is written where one \
                     form stands: several stand among the premises of a rule, the parts \
                     of a list and the parts of a form"
                ));
                return Err(Box::new(((origin.unwrap_or_default(), error), builtin)));
            }
            if let Some(past) = bound.past(&whole) {
                return Err(endless(past, through, origin));
            }
            // The step keeps the form as it stands, a copy of it.
            if !crate::pattern::burn_copy(&whole) {
                return Err(endless(
                    format!(
                        "the {WORK} units of budget the rules about syntax may spend on one walk \
                         of a form, each step inside the form copying it"
                    ),
                    through,
                    origin,
                ));
            }
            shift(&mut open, &inner.path, many as isize - 1);
            if places.is_none() {
                places = Some(Places::of(written));
            }
            let read = &places.as_ref().expect("the places of the form").read;
            steps.push(Self::expansion(
                Step {
                    form: whole.clone(),
                    rule,
                    path: inner.path.clone(),
                    builtin,
                },
                written,
                read,
            ));
            // What the step made is looked at next, the first form on
            // top, each one step further along the chain.
            let through = Arc::new(through);
            let mut seen = (*inner.seen).clone();
            seen.push(site);
            let seen = Arc::new(seen);
            let (last, around) = inner
                .path
                .split_last()
                .expect("a form inside stands at a part of the form");
            for nth in (0..many).rev() {
                let mut path = around.to_vec();
                path.push(match last {
                    Segment::Item(at) => Segment::Item(at + nth),
                    Segment::Value(at) => Segment::Value(at + nth),
                    other => other.clone(),
                });
                open.push(Inner {
                    path,
                    count: inner.count + 1,
                    through: through.clone(),
                    seen: seen.clone(),
                    origin: origin.clone(),
                    made: true,
                });
            }
        }
        Ok(placed
            .into_iter()
            .filter_map(|(path, origin)| Some((super::node_at(&whole, &path)?.clone(), origin)))
            .collect())
    }

    /// Where in `written` a part a rule refused was written: `read` is
    /// what the reader made of it. A part found nowhere is the form.
    fn blame(&self, written: &Syntax, read: &Syntax, part: &Syntax) -> Path {
        parts_of(read)
            .into_iter()
            .find(|(_, node)| *node == part)
            .map(|(path, _)| written_path(written, &path))
            .unwrap_or_default()
    }

    /// Every step `form` takes, in order, until no rule applies. One that
    /// does not end, meets a form it was before, or makes a form deeper
    /// or larger than `form` may grow to ([`Bound`]), is refused, naming
    /// the rules on the way.
    pub fn steps(&self, form: &Syntax) -> Result<Vec<Expansion>, Refusal> {
        let (steps, refused) = self.walk(form);
        match refused {
            Some(refusal) => Err(refusal),
            None => Ok(steps),
        }
    }

    /// Every step `form` takes, as [`steps`](Self::steps) gives them,
    /// and, where it is refused, the steps it took before and why.
    pub(crate) fn walk(&self, form: &Syntax) -> (Vec<Expansion>, Option<Refusal>) {
        let Walk { steps, refused, .. } = self.walked(form);
        (steps, refused)
    }

    /// [`walk`](Self::walk), saying too whether a built-in macro refused
    /// the form, wherever on the way it reached the macro.
    pub(crate) fn walked(&self, form: &Syntax) -> Walk {
        // Where the forms are judged apart, a walk taken before by the
        // same rules, every definition of them, is given again, burning
        // nothing: a check form by form walks the forms again in each
        // pass, and a form's budget lasts all of them
        // (`crate::pattern::apart`). A built-in macro is then asked once
        // for what it was asked before.
        if !crate::pattern::judged_apart() {
            return crate::pattern::walk(|| 0, WORK, grant(form), || self.walked_within(form));
        }
        let key = (crate::pattern::account(form), self.id());
        if let Some(walk) = WALKED.with(|walked| {
            walked
                .borrow_mut()
                .get_mut(&key)
                .map(|kept| kept.hit().clone())
        }) {
            return walk;
        }
        let (walk, surplus) =
            crate::pattern::walk_kept(|| key.0, WORK, grant(form), || self.walked_within(form));
        WALKED.with(|walked| {
            walked
                .borrow_mut()
                .insert(key, crate::pattern::Kept::new(walk.clone(), surplus))
        });
        walk
    }

    /// The number these rules are known by in a check form by form
    /// ([`crate::pattern::intern`]): the text of every rule a document
    /// defined, as it is defined, and the words of the built-in macros,
    /// worked out once a check for each state of the rules. Two states of
    /// one text expand every form alike; two that differ only in an order
    /// their text does not fix, or in a float that is not a number, are
    /// two numbers, which only walks them again.
    fn id(&self) -> u32 {
        self.id.get(|| {
            let mut key = String::new();
            if self.lowered {
                key.push_str("lowered\u{0}");
            }
            for definition in self.words.values().filter(|kept| !kept.prelude) {
                for rule in &definition.clauses {
                    key.push_str(&format!("{rule:?}\u{0}"));
                }
            }
            for expander in &self.macros {
                key.push_str(expander.word());
                key.push('\u{0}');
            }
            key
        })
    }

    /// [`walked`](Self::walked), within the work it bounds.
    fn walked_within(&self, form: &Syntax) -> Walk {
        let bound = Bound::of(form);
        let mut steps: Vec<Expansion> = Vec::new();
        let mut seen = vec![facts(form)];
        let mut at = form.clone();
        let refused = |steps, refusal, by_macro| Walk {
            steps,
            refused: Some(refusal),
            by_macro,
            placed: Vec::new(),
        };
        loop {
            let step = match self.once(&at, form, &bound).map_err(|refused| *refused) {
                Ok(Some(step)) => step,
                // No rule takes the form: the forms inside it are next.
                Ok(None) => {
                    return match self.inside(&at, form, &bound, &mut steps) {
                        Ok(placed) => Walk {
                            steps,
                            refused: None,
                            by_macro: false,
                            placed,
                        },
                        Err(inside) => {
                            let (refusal, by_macro) = *inside;
                            refused(steps, refusal, by_macro)
                        }
                    };
                }
                // Past the bound is said of the form as written, through
                // every rule on the way.
                Err(((path, Error::Endless(mut endless)), by_macro)) => {
                    let mut through: Vec<String> =
                        steps.iter().map(|step| step.rule.clone()).collect();
                    through.append(&mut endless.through);
                    endless.form = form.to_string();
                    endless.through = through;
                    return refused(steps, (path, Error::Endless(endless)), by_macro);
                }
                Err((refusal, by_macro)) => return refused(steps, refusal, by_macro),
            };
            let through = || {
                steps
                    .iter()
                    .chain(std::iter::once(&step))
                    .map(|step| step.rule.clone())
                    .collect::<Vec<_>>()
            };
            if seen.contains(&step.form) {
                let error = Error::Cycle(form.to_string(), through());
                return refused(steps, (Path::new(), error), false);
            }
            if steps.len() >= STEPS {
                let error = Error::Endless(Box::new(crate::Endless {
                    form: form.to_string(),
                    past: format!(
                        "the limit of {STEPS} rewrites per input form (each conclusion rewritten separately counts as a step)"
                    ),
                    through: through(),
                }));
                return refused(steps, (Path::new(), error), false);
            }
            seen.push(step.form.clone());
            at = step.form.clone();
            steps.push(step);
        }
    }

    /// `form` expanded until no rule applies: its core form, each member
    /// with where it was written in `form`, and the claim it declares
    /// beside it, where it declares one. `None` where `form` is no form
    /// of the agreed spelling. A core form given as it stands is read as
    /// one, after the rules that apply to a core form.
    pub fn expanded(&self, form: &Syntax) -> Result<Option<(Core, Option<Syntax>)>, Refusal> {
        let Some(Expanded { mut cores, claims }) = self.expanded_all(form)? else {
            return Ok(None);
        };
        if cores.len() > 1 {
            return Err((
                Path::new(),
                Error::Refused(format!(
                    "{form} expands to {} rules, and is expanded by `expand_all`",
                    cores.len()
                )),
            ));
        }
        let core = cores.remove(0);
        let claim = owned(&claims, &core).or_else(|| claims.last().cloned());
        Ok(Some((core, claim)))
    }

    /// `form` expanded until no rule applies: each core form it stands
    /// for, in the order the rules gave them, each member with where it
    /// was written in `form`, and the claims declared beside them. One
    /// form may stand for several rules. `None` where `form` is no form
    /// of the agreed spelling.
    pub fn expanded_all(&self, form: &Syntax) -> Result<Option<Expanded>, Refusal> {
        if Rule::is(form) {
            return Ok(None);
        }
        let read = facts(form);
        let Walk {
            steps,
            refused,
            placed,
            ..
        } = self.walked(form);
        if let Some(refusal) = refused {
            return Err(refusal);
        }
        let last = steps.last().map_or(&read, |step| &step.form);
        let forms = several(last)
            .map(<[Syntax]>::to_vec)
            .unwrap_or_else(|| vec![last.clone()]);
        let mut written = Vec::new();
        let mut claims = Vec::new();
        let of_several = forms.len() > 1;
        for each in forms {
            match each.applies() {
                Some("claim") => claims.push(each),
                Some(word) if Kind::of(word).is_some() => written.push(each),
                // A command on its own is the write of it.
                None if matches!(Core::read(&each), Ok(Some(_))) => written.push(each),
                // One of several forms that is no core form is refused as
                // a single one is, said as that form: none is dropped.
                _ if of_several => {
                    return Err((
                        Path::new(),
                        Error::Refused(format!(
                            "{form} expands to {each}, which is no core form: a rule about \
                             syntax expands at last to `(deduce {{…}})` or `(induce {{…}})`"
                        )),
                    ));
                }
                _ => {}
            }
        }
        if written.is_empty() {
            if steps.is_empty() {
                return Ok(None);
            }
            return Err((
                Path::new(),
                Error::Refused(format!(
                    "{form} expands to {last}, which is no core form: a rule about syntax \
                     expands at last to `(deduce {{…}})` or `(induce {{…}})`"
                )),
            ));
        }
        let mut cores = Vec::new();
        for each in &written {
            let Some(mut core) =
                Core::read(each).map_err(|(inside, error)| match steps.is_empty() {
                    true => (inside, error),
                    false => (Path::new(), error),
                })?
            else {
                return Ok(None);
            };
            locate(&mut core, form, &read);
            place_made(&mut core, &placed);
            // What a part written `... PATTERN` collects is written
            // back under `...` in what the rule concludes, and read
            // nowhere else: refused here, where the rule is written.
            // The rules a rule about syntax is lowered to are the driver's,
            // over how a form is kept, and read the lists it keeps: what
            // its author wrote is checked before it is lowered.
            if !self.lowered
                && let Err(error) = crate::pattern::collected::check(
                    crate::pattern::collected::Over::Data,
                    core.when.iter().map(|member| &member.form),
                    core.unless.iter().map(|member| &member.form),
                    core.assert
                        .iter()
                        .chain(&core.retract)
                        .map(|member| &member.form),
                )
            {
                return Err((Path::new(), Error::Collected(error)));
            }
            for member in &core.when {
                if let Some(refused) = unheld_handler(&member.form) {
                    return Err((member.written(&[]), refused));
                }
            }
            cores.push(core);
        }
        Ok(Some(Expanded { cores, claims }))
    }

    /// `form` expanded until no rule applies: its core form, as
    /// [`expanded`](Self::expanded) gives it.
    pub fn expand(&self, form: &Syntax) -> Result<Option<Core>, Refusal> {
        Ok(self.expanded(form)?.map(|(core, _)| core))
    }

    /// `form` expanded until no rule applies: each core form it stands
    /// for ([`expanded_all`](Self::expanded_all)); none where it is no
    /// form of the agreed spelling.
    pub fn expand_all(&self, form: &Syntax) -> Result<Vec<Core>, Refusal> {
        Ok(self
            .expanded_all(form)?
            .map(|expanded| expanded.cores)
            .unwrap_or_default())
    }

    /// The claim `form` declares as it expands, where it declares one: a
    /// `concept` or a `view` that writes its relation in full.
    pub fn declared(&self, form: &Syntax) -> Result<Option<Syntax>, Refusal> {
        Ok(self.expanded(form)?.and_then(|(_, claim)| claim))
    }
}

/// What a form expands to: each core form it stands for, and the claims
/// declared beside them ([`Rules::expanded_all`]).
#[derive(Clone, Debug)]
pub struct Expanded {
    /// The core forms, in the order the rules gave them.
    pub cores: Vec<Core>,
    /// The claims declared beside them: the claim of a `concept` or a
    /// `view` that writes its relation in full, and the claim of the
    /// rows a repeating view folds.
    pub claims: Vec<Syntax>,
}

/// The claim among `claims` of the relation `core` is named for, `:name
/// :demo.grocery/item`: the claim a `concept` or a `view` written in
/// full declares for itself.
pub(crate) fn owned(claims: &[Syntax], core: &Core) -> Option<Syntax> {
    let name = core.key("name").and_then(Syntax::as_label)?;
    claims
        .iter()
        .find(|claim| {
            claim
                .operand()
                .and_then(|operand| operand.items.get(1))
                .and_then(|attributes| match attributes {
                    Syntax::Map(entries) => entries
                        .iter()
                        .find(|(key, _)| super::member(key) == Some("the"))
                        .and_then(|(_, the)| the.as_label()),
                    _ => None,
                })
                == Some(name)
        })
        .cloned()
}

/// The refusal of `premise`, `(?x = markup)`, or `(== ?x is: markup)` as
/// a query's body writes it, where its markup holds a handler no view
/// holds ([`unheld`]); none for any other premise.
pub(crate) fn unheld_handler(premise: &Syntax) -> Option<Error> {
    let markup = match super::formula_parts(premise) {
        Some((_, "=", markup)) => markup,
        _ => match premise {
            Syntax::Application(operator, operand) if matches!(&**operator, Syntax::Reference(word) if word == "==") => {
                operand.terms.get("is")?
            }
            _ => return None,
        },
    };
    unheld(markup).map(held_by_no_view)
}

/// The refusal of a handler, as written, that no view holds.
fn held_by_no_view(handler: String) -> Error {
    Error::Handler(
        handler,
        "a handler binds an event only in the markup of a display macro, which checks it, \
         `(view/html (?t :todo/row ?row) \
         (?t :todo/title ?title) (?row = [:li {:onclick (:todo/pick! {:item ?t})} ?title]))`: \
         markup a concept, a rule or a select computes as a value is checked by no display, \
         so nothing says a page could bind its handler"
            .into(),
    )
}

/// The refusal of `form`, any form but a `view`, where anything it
/// writes, its head as much as its premises, holds a handler: under an
/// element's `on…` attribute, a send or an options map, or anything
/// under a key spelled `:on/<kind>` or `:on-<kind>`. Only a view's
/// markup is drawn by a page, so a handler anywhere else would never
/// fire ([`held_by_no_view`]).
pub(crate) fn stray_handler(form: &Syntax) -> Option<Error> {
    stray(form).map(held_by_no_view)
}

/// The first handler anywhere in `tree` ([`stray_handler`]).
fn stray(tree: &Syntax) -> Option<String> {
    match tree {
        Syntax::Tuple(items) => {
            // A name as a tag or an attribute writes it, `:button`.
            let named = |key: &Syntax| match key {
                Syntax::Reference(name) => Some(name.clone()),
                other => other.as_label().map(str::to_string),
            };
            let attributes = match (items.first().and_then(named), items.get(1)) {
                (Some(_), Some(Syntax::Map(entries))) => Some(entries),
                _ => None,
            };
            attributes
                .and_then(|entries| {
                    entries.iter().find_map(|(key, entry)| match named(key) {
                        Some(name)
                            if name.len() > 2
                                && name.starts_with("on")
                                && (name.starts_with("on/")
                                    || name.starts_with("on-")
                                    || matches!(
                                        entry,
                                        Syntax::Application(..) | Syntax::Map(_)
                                    )) =>
                        {
                            Some(format!(":{name} {entry}"))
                        }
                        _ => None,
                    })
                })
                .or_else(|| items.iter().find_map(stray))
        }
        Syntax::Map(entries) => entries.iter().find_map(|(_, entry)| stray(entry)),
        Syntax::Application(operator, operand) => stray(operator)
            .or_else(|| operand.items.iter().find_map(stray))
            .or_else(|| operand.terms.values().find_map(stray)),
        _ => None,
    }
}

/// The first handler `markup` holds, `:onclick (:todo/pick! {…})` as
/// written, where a rule computes it as a value: a send or an options
/// map under an `on<kind>` attribute. A view's markup is lowered to the
/// events of its template before this (`super::view`), so what is left
/// is markup no view holds. What is held in a list, a map or a repeat
/// is looked through.
fn unheld(markup: &Syntax) -> Option<String> {
    match markup {
        Syntax::Tuple(items) => items.iter().find_map(unheld),
        Syntax::Map(entries) => entries.iter().find_map(|(key, entry)| match key {
            Syntax::Reference(name)
                if name.len() > 2
                    && name.starts_with("on")
                    && !name.starts_with("on/")
                    && matches!(entry, Syntax::Application(..) | Syntax::Map(_)) =>
            {
                Some(format!(":{name} {entry}"))
            }
            _ => unheld(entry),
        }),
        Syntax::Application(operator, operand) if matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST) => {
            operand.items.iter().find_map(unheld)
        }
        _ => None,
    }
}

/// The form `form` is after one step of the prelude's rules, or `None`
/// when none applies ([`Rules::expand_once`]).
pub fn expand_once(form: &Syntax) -> Result<Option<Expansion>, Refusal> {
    Rules::prelude().expand_once(form)
}

/// Every step of the prelude's rules `form` takes ([`Rules::steps`]).
///
/// The rules are the prelude's and its one built-in macro, `view/html`
/// ([`Rules::prelude`]): a macro a host registers with
/// [`Analyzer::with_macro`](crate::Analyzer::with_macro) is not known
/// here, and no macro's [`Macro::check`] is asked, so the command a
/// handler posts and the types it sends are not checked. What
/// [`crate::check`] accepts is the analyzer's.
pub fn steps(form: &Syntax) -> Result<Vec<Expansion>, Refusal> {
    Rules::prelude().steps(form)
}

/// The claim `form` declares as it expands by the prelude's rules.
pub fn declared(form: &Syntax) -> Result<Option<Syntax>, Refusal> {
    Rules::prelude().declared(form)
}

/// `form` expanded by the prelude's rules until none applies: its core
/// form ([`Rules::expand`]).
///
/// The rules are the prelude's and its one built-in macro, `view/html`
/// ([`Rules::prelude`]): a macro a host registers with
/// [`Analyzer::with_macro`](crate::Analyzer::with_macro) is not known
/// here, and no macro's [`Macro::check`] is asked, so the command a
/// handler posts and the types it sends are not checked. What
/// [`crate::check`] accepts is the analyzer's.
pub fn expand(form: &Syntax) -> Result<Option<Core>, Refusal> {
    Rules::prelude().expand(form)
}

/// `form` expanded by the prelude's rules until none applies: each core
/// form it stands for ([`Rules::expand_all`]).
///
/// The rules are the prelude's and its one built-in macro, `view/html`
/// ([`Rules::prelude`]): a macro a host registers with
/// [`Analyzer::with_macro`](crate::Analyzer::with_macro) is not known
/// here, and no macro's [`Macro::check`] is asked, so the command a
/// handler posts and the types it sends are not checked. What
/// [`crate::check`] accepts is the analyzer's.
pub fn expand_all(form: &Syntax) -> Result<Vec<Core>, Refusal> {
    Rules::prelude().expand_all(form)
}
