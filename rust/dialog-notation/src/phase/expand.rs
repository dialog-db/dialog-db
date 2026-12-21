//! Expanding: a written form rewritten by rules about syntax, one rule
//! at a time, until it is a core form, `deduce` or `induce`, still in
//! short names (`guide/src/definitions.md`, "Expanding").
//!
//! A rule about syntax is written in the notation, and is a core form
//! itself: a `deduce` whose premise is `(expand pattern)` and whose
//! conclusion is `(syntax template)`. The written forms of the agreed
//! spelling are the rules of the prelude, [`PRELUDE`]
//! (`src/phase/prelude.clj`):
//!
//! | written | expands to | rule |
//! |---|---|---|
//! | a fact on its own, `(item:1 :grocery/done false)` | `(assert fact)` | `fact` |
//! | `(effect head :name name attribute… premise… (assert fact)… (retract fact)…)` | `(induce {:when #{head premise…} :assert #{fact…} :retract #{fact…} :on relation :name name attribute…})`, the head's relation its trigger (`syntax/effect`); no head, no `:name` or no write, refused | `effect` |
//! | `(assert head attribute…)` | `(induce {:when #{} :assert #{head} attribute…})`, a write made once | `assert` |
//! | `(retract head attribute…)` | `(induce {:when #{} :retract #{head} …})`, a write made once | `retract` |
//! | `(assert* [head…] …)`, `(retract* [head…] …)` | the same with every head | `assert*`, `retract*` |
//! | any of those four with premises after its attributes | refused, `Error::PremisedWrite`: retired once `effect` landed (R58), before any rule takes it ([`premised_write`]) | |
//! | `(deduce head attribute… premise…)`, `(deduce* [head…] …)` | `(deduce {:when #{premise…} :assert #{head…} …})` | `deduce`, `deduce*` |
//! | `(concept (?s :rel {:f ?h}) premise… (?h = [:h1 …]))`, a head field bound to a list by one `=`, whatever the field | `(concept (?s :rel {:f [:h1 …]}) premise…)`, the list in the head and put wherever else `?h` is written (`syntax/bound`); bound twice, refused `Error::BoundTwice`; read where the list cannot stand, `Error::Unsubstituted` | `bound` |
//! | `(concept (?s :rel {:rank (max ?rank) …}) premise…)`, one field of the head's record `(max ?var)` | `(deduce* …)` keeping every candidate record of each subject and its rank, many-valued, and the concept reading the candidate of the greatest rank (`claim/max`) as the whole record: design A3 | `max-field` |
//! | `(concept (?s :rel {:at (min ?at) …}) premise…)`, one field of the head's record `(min ?var)` | as `max-field`, the concept reading the candidate of the least rank (`claim/min`) as the whole record: design A3, extended 2026-12-13 | `min-field` |
//! | `(concept head attribute… premise…)` | `(deduce {… :name relation})`, and the claim of a relation written in full | `concept` |
//! | `(view/html head attribute… premise…)` | `(concept head attribute… premise…)`, its markup in its head and each handler in it the event a page posts, checked as a page reads them: a built-in macro, not a rule about syntax ([`builtin`], `phase/view.rs`) | `view/html` |
//! | `(rule fact premise…)`, `(rule (assert fact) …)`, `(rule (retract fact) …)` | `(deduce …)`, `(induce …)` | `rule` |
//! | a send, a fact of any claim written with no subject, `(:todo/create {…})` or `(:note/text "x")`, among the heads | the fact of its invocation, `(?invocation :todo/create {…})`, and `({:relation :todo/create :payload {…}} entity/from ?invocation)` among the premises | `send` |
//! | `(unless premise…)` among the premises | the premises in `:unless` | `unless` |
//! | `(?a != ?b)` among the premises | `(?a = ?b)` in `:unless`: the engine has no "not equal" | `unequal` |
//!
//! An attribute is a keyword and a value written right after the head,
//! `:name :grocery/flip`: the pattern `... {?key ?value}` tells it from
//! a premise, which is no keyword ([`crate::pattern::matches_in`]), and
//! it is a key of the core form beside `:when`, a fact about the
//! definition and not part of it. An effect's `:on` and `:name` are the
//! exception: an `induce` written with `:on` is labeled with both, which
//! are part of what it is (`phase/compile.rs`, `label`).
//!
//! A document may write rules about syntax of its own, in the same
//! spelling ([`Rules::define`]); they expand through the same steps,
//! after the prelude's.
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
//!    and the step that expands such a fact is the `fact` rule, its
//!    form already the set.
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
//! 4. **A send held in a value, a handler in markup**, `(?view = [:input
//!    {:onchange (:grocery/toggle {:item ?item})}])`, is written as the
//!    fact of its invocation, and the derivation of that entity is put
//!    among the premises ([`sends`]), as the prelude's `send` rule does
//!    for a send a rule concludes. A rule about syntax applies to a whole
//!    form, and its pattern takes the members of a core form's sets, so
//!    no rule reaches a part inside a member's value. A query's markup,
//!    which no rule expands, is lowered by the same function
//!    ([`super::ask`]). Pinned by
//!    `it_receives_one_invocation_from_data_a_rule_and_a_handler`
//!    (`tests/commands.rs`): the handler, the send a rule concludes and
//!    the send as data derive one entity.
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

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};

pub mod builtin;
pub(crate) mod formula;

pub use builtin::Macro;

use crate::Error;
use crate::pattern::{Binding, Bindings, Order, fill_in, matches_in};
use crate::syntax::Syntax;
use crate::written::{Path, Segment};

use super::Refusal;
use super::core::{Core, Kind, Member};
use super::read::{facts, origin, written_path};

/// The prelude of the agreed spelling: its written forms, each a rule
/// about syntax.
pub const PRELUDE: &str = include_str!("prelude.clj");

/// How much fuel the rules about syntax may burn on one walk of a form,
/// every rule and step of it, before the form is refused as one whose
/// expansion does not end ([`crate::pattern::bounded`]). Fuel is one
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
/// growing document adds ([`WALK_GRANT`]). A document's base fuel is
/// [`WORK`] for each ([`DOCUMENT_WORK`]). A form whose match burns its
/// whole bound is refused in each walk; the refusal said is the last
/// walk's, which may be past the document's bound when earlier walks
/// burnt it.
pub(crate) const WALKS: usize = 8;

/// The fuel a check of a document may burn on its rules about syntax
/// before any walk's grant ([`grant`]).
pub(crate) const DOCUMENT_WORK: usize = WORK * WALKS;

/// The guaranteed base of fuel each form has, before its walks' grants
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
/// form has at least the fuel the check whole has, and its bases
/// besides, and what holds is: (a) where a document checked whole is
/// taken, every form of it is taken form by form; and (c) where checked
/// whole no form is refused for its fuel, every form the check whole
/// refuses is refused form by form: then the first pass makes the same
/// walks as the check whole, and the first pass's refusals stick.
/// Otherwise refusals that follow from those forms may be lifted form by
/// form, as form by form may take more. Both are tested over documents
/// mixed at random.
/// Where the document checked whole is refused, which forms run out of
/// fuel follows the order the walks draw on what is shared, so the
/// forms form by form refuses may differ from those the check whole
/// refuses, and that it refuses only those is not claimed. It may take
/// more: a document of many costly forms can be taken form by form,
/// each with its base, where checked whole it is refused.
pub(crate) const FORM_WORK: usize = WORK / 8;

/// How much fuel each walk of a form grants the document, beyond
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

/// How much fuel each walk of a form grants the document for each part of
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

/// How much fuel a walk of a form may burn for each byte of the names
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

/// The fuel a walk of `form` grants the document, [`WALK_GRANT`] and
/// [`PART_GRANT`] for each of its parts, and the fuel the walk is given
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
/// a step for a send on its own, one for its written form, and one for
/// each `(unless …)`; a form that takes this many is one whose expansion
/// does not end.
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

/// The tests a rule about syntax asks of a part beside `(expand …)`:
/// `(:keyword ?k)` and the rest ([`is_shaped`]).
pub(crate) const SHAPES: [&str; 9] = [
    "keyword",
    "application",
    "vector",
    "set",
    "map",
    "variable",
    "fact",
    "send",
    "relation",
];

/// Whether `part` is what `kind`, one of [`SHAPES`], says.
pub(crate) fn is_shaped(kind: &str, part: &Syntax) -> bool {
    match kind {
        "keyword" => part.as_label().is_some(),
        "application" => matches!(part, Syntax::Application(..)),
        "vector" => matches!(part, Syntax::Tuple(_)),
        "set" => crate::select::is_set(part),
        "map" => matches!(part, Syntax::Map(_)) && !crate::select::is_set(part),
        "variable" => matches!(part, Syntax::Variable(_)),
        "fact" => {
            crate::phase::is_fact(part)
                || crate::phase::members(part).is_some_and(|members| {
                    members.len() > 1 && members.iter().all(|member| crate::phase::is_fact(member))
                })
        }
        "send" => crate::phase::subjectless(part),
        "relation" => part
            .as_label()
            .is_some_and(crate::phase::claim::attribute_shape),
        _ => false,
    }
}

/// The refusal of `form` where it is a top-level write with premises,
/// `(assert (?todo :todo/status ?next) (?c :todo/toggle! {:item ?todo})
/// …)`, or an `assert*`, `retract` or `retract*` so written, retired once
/// `effect` landed (R58): a top-level write writes once, and a rule that
/// writes when a fact comes to hold is an effect,
/// [`Error::PremisedWrite`]. What follows the head is its attributes,
/// each a keyword and its value, then its premises, as the prelude read
/// it; one with no premise writes once and is no refusal. Asked of each
/// form a step is taken at, a form a rule about syntax writes as much as
/// one written, so no template brings the retired form back.
pub(crate) fn premised_write(form: &Syntax) -> Option<Error> {
    let word = form
        .applies()
        .filter(|word| matches!(*word, "assert" | "retract" | "assert*" | "retract*"))?;
    let operand = form.operand()?;
    let (head, mut rest) = operand.items.split_first()?;
    while let [key, _, after @ ..] = rest
        && key.as_label().is_some()
    {
        rest = after;
    }
    if rest.is_empty() {
        return None;
    }
    Some(Error::PremisedWrite(format!("({word} {head} …)")))
}

/// What one form may grow to on its way to its core form: no deeper than
/// a tree may nest, and at most sixteen times the parts of the form as
/// written, and 1024 more. A document's rule about syntax whose template
/// writes a variable twice, `(syntax (grow [?x ?x]))`, doubles the form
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
    /// `(syntax template)…`: the form becomes the templates, filled, in
    /// the order the rule's `:assert` writes them; one form, or several
    /// where it concludes several, as a `concept` its claim and its
    /// `deduce`.
    Syntax(Vec<Syntax>),
    /// `(refusal ?part "why")`: the form is refused, at the part; with
    /// the code its author chose where the refusal names one, `(refusal
    /// ?part "why" :svg/unknown-element)`.
    Refusal(Syntax, String, Option<String>),
}

/// A rule about syntax:
///
/// ```clj
/// (deduce {:when   #{(expand pattern) test…}
///          :unless #{test…}
///          :assert #{(syntax template)}
///          :name   :word})
/// ```
#[derive(Clone, Debug)]
pub struct Rule {
    /// What the rule is called, by its `:name`: what a step says it is.
    pub name: String,
    pattern: Syntax,
    when: Vec<(String, Syntax)>,
    unless: Vec<(String, Syntax)>,
    /// The formulas over syntax among its premises, `(input name
    /// output)`, in the order written ([`formula`]).
    formulas: Vec<(Syntax, String, Syntax)>,
    answer: Answer,
    /// Whether it is a rule of the prelude, whose matches are not
    /// counted against the bound of a form's work ([`WORK`]).
    prelude: bool,
}

impl Rule {
    /// Whether `form` is a rule about syntax, as a document writes one:
    /// a `deduce` that concludes `(syntax …)` or `(refusal …)`.
    pub fn is(form: &Syntax) -> bool {
        matches!(Core::read(form), Ok(Some(core)) if core.kind == Kind::Deduce
        && core.assert.iter().any(|member| {
            matches!(member.form.applies(), Some("syntax" | "refusal"))
        }))
    }

    /// The rule about syntax `form` is; `None` where it is none.
    pub fn read(form: &Syntax) -> Result<Option<Rule>, Refusal> {
        if !Rule::is(form) {
            return Ok(None);
        }
        let core = Core::read(form)?.expect("a core form");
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
            (Some("syntax"), Some([template])) => Ok(Answer::Syntax(vec![template.clone()])),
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
                    "it concludes {}, and a rule about syntax concludes `(syntax \
                         template)`, one or several, or `(refusal ?part \"why\")`, with a code \
                         after it where the author chooses one, `(refusal ?part \"why\" \
                         :svg/unknown-element)`",
                    conclusion.form
                ),
            )),
        };
        // Several `(syntax …)` stand for several forms, in the order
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
                    "{form} is a rule about syntax, and concludes `(syntax template)`"
                )),
            ));
        };
        let mut pattern = None;
        let mut when = Vec::new();
        let mut formulas = Vec::new();
        for premise in &core.when {
            if let Some((input, name, output)) =
                super::formula_parts(&premise.form).filter(|(_, name, _)| formula::is_formula(name))
            {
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
                formulas.push((input.clone(), name.to_string(), output));
                continue;
            }
            if premise.form.applies() == Some("expand") {
                match premise
                    .form
                    .operand()
                    .map(|operand| operand.items.as_slice())
                {
                    Some([written]) if pattern.is_none() => pattern = Some(written.clone()),
                    _ => {
                        return refuse(
                            premise,
                            "it has one `(expand pattern)` among its premises".into(),
                        );
                    }
                }
                continue;
            }
            when.push(test(premise).map_err(|why| refusal(premise, why))?);
        }
        let unless = core
            .unless
            .iter()
            .map(|premise| test(premise).map_err(|why| refusal(premise, why)))
            .collect::<Result<Vec<_>, _>>()?;
        let Some(pattern) = pattern else {
            return Err((
                Path::new(),
                Error::Refused(format!(
                    "{form} is a rule about syntax, and holds of a form by `(expand pattern)`"
                )),
            ));
        };
        let name = match core.key("name") {
            Some(name) => match (name.as_label(), name) {
                (Some(label), _) => label.to_string(),
                (None, Syntax::Constant(dialog_corpus::Value::String(text))) => text.clone(),
                (None, other) => other.to_string(),
            },
            None => pattern
                .applies()
                .map(str::to_string)
                .unwrap_or_else(|| pattern.to_string()),
        };
        Ok(Some(Rule {
            name,
            pattern,
            when,
            unless,
            formulas,
            answer,
            prelude: false,
        }))
    }

    /// What the rule's pattern binds of `form`, where every test of it
    /// holds and none of its `:unless` does, and what each of its
    /// formulas over syntax binds after it ([`formula`]): a variable
    /// only the rule names is named apart by `fresh`, as the template
    /// names it. A formula that gives nothing leaves the rule unapplied;
    /// one that refuses refuses the form.
    fn applies(
        &self,
        form: &Syntax,
        fresh: &str,
        bound: &Bound,
    ) -> Result<Option<Bindings>, Box<Refused>> {
        self.metered(|| self.applying(form, fresh, bound))
    }

    /// What `run` gives, burning fuel for this rule's work where it is
    /// bounded ([`crate::pattern::bounded`]): none for a rule of the
    /// prelude, whose work is the expander's ([`crate::pattern::unbounded`]).
    fn metered<T>(&self, run: impl FnOnce() -> T) -> T {
        match self.prelude {
            true => crate::pattern::unbounded(run),
            false => run(),
        }
    }

    /// The refusal of `form` when this rule's match or fill ran out of
    /// fuel ([`crate::pattern::exhausted`]): never taken as a rule that
    /// does not apply, or the form would go on to the next rule.
    fn spent(&self, form: &Syntax) -> Box<Refused> {
        let past = match crate::pattern::cut() {
            // The form's own fuel ran out over its walks, where the forms
            // are judged apart.
            true if crate::pattern::judged_apart() => {
                "the fuel one form of a document checked form by form may burn, its \
                 own base and the pool the forms share, over its walks (a set pattern \
                 that names the members it wants before members of any shape tries far \
                 less)"
                    .to_string()
            }
            // The document's fuel ran out, not this walk's: what was
            // being matched when it did is not what burnt it.
            true => "the fuel the rules about syntax of a document of this size may burn, \
                     burnt by its earlier forms (a set pattern that names the members it \
                     wants before members of any shape tries far less)"
                .to_string(),
            false => format!(
                "the {WORK} units of fuel the rules about syntax may burn on one walk of a \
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

    /// [`applies`](Self::applies), its work burning fuel where it is
    /// bounded.
    fn applying(
        &self,
        form: &Syntax,
        fresh: &str,
        bound: &Bound,
    ) -> Result<Option<Bindings>, Box<Refused>> {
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
                    Some(Binding::One(part)) => part,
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
            let matched = matches_in(&made, output, bindings, Order::Written);
            if crate::pattern::exhausted() {
                return Err(self.spent(form));
            }
            match matched {
                Some(bound) => bindings = bound,
                None => return Ok(None),
            }
        }
        Ok(Some(bindings))
    }

    /// The word the rule's pattern applies, where it applies one.
    fn word(&self) -> Option<&str> {
        self.pattern.applies()
    }
}

/// Every word a written rule about syntax is for, as each `(expand
/// pattern)` among its `:when` names one, read from the form as written
/// so that it is found however the rest of the rule is refused: what
/// tells which word's definition a refused clause spoils. `:when` is
/// read from the places [`Core::read`] reads it, a key of the map and a
/// named part alike, and as it reads it: a premise, the members of its
/// set, and the members of a set among those; and a vector of premises
/// besides, which it refuses. What a premise holds, a record, a vector
/// or a set within a set within the set, is no premise, and an `(expand
/// …)` there names no word. It is read too from a `deduce` whose operand
/// `Core::read` takes for no core form (a map beside another item, an
/// item beside named parts): that form is refused as unknown, and still
/// spoils the word, its author having plainly written a clause of it. A
/// clause the reader itself drops, a struct that says `when:` twice,
/// never reaches analysis, and spoils nothing, as reading it works.
pub(crate) fn expanded_words(form: &Syntax) -> Vec<String> {
    // A member of `:when`'s set that is a set is the facts of one
    // written with several relations: its members are premises, and a
    // set within it is one premise, data.
    fn premise(written: &Syntax, words: &mut Vec<String>, nested: bool) {
        if crate::select::is_set(written) {
            if let (false, Syntax::Map(members)) = (nested, written) {
                members
                    .iter()
                    .for_each(|(_, member)| premise(member, words, true));
            }
        } else if written.applies() == Some("expand")
            && let Some(word) = written
                .operand()
                .and_then(|operand| operand.items.first())
                .and_then(Syntax::applies)
            && !words.iter().any(|kept| kept == word)
        {
            words.push(word.to_string());
        }
    }
    let mut words = Vec::new();
    if form.applies() != Some("deduce") {
        return words;
    }
    for when in super::core::when_written(form) {
        match when {
            Syntax::Tuple(premises) => premises
                .iter()
                .for_each(|written| premise(written, &mut words, false)),
            Syntax::Map(members) if crate::select::is_set(when) => members
                .iter()
                .for_each(|(_, written)| premise(written, &mut words, false)),
            written => premise(written, &mut words, false),
        }
    }
    words
}

/// The refusal of a clause `form` of `word` whose definition another
/// clause of the document spoils: a definition is taken whole.
fn taken_whole(form: &dyn std::fmt::Display, word: &str) -> Refusal {
    (
        Path::new(),
        Error::Refused(format!(
            "{form} is a clause of `{word}`, and another clause of `{word}` this document \
             writes is refused: a word's definition is taken whole or not at all, so mend that \
             clause"
        )),
    )
}

/// The definitions of `word` in force at once where this document,
/// whose rule about syntax for it is `mine`, also defines it in the older
/// spelling (`older`), each said; `None` where it does not. Goes with
/// that spelling.
fn older_beside(
    word: &str,
    mine: &[String],
    older: &[(usize, String, String)],
) -> Option<Vec<String>> {
    let doubled: Vec<String> = older
        .iter()
        .filter(|(_, other, _)| other == word)
        .map(|(_, _, rule)| format!("this document's in the older spelling, {rule}"))
        .collect();
    if doubled.is_empty() {
        return None;
    }
    let mut each = vec![format!("this document's, {}", mine.join(" "))];
    each.extend(doubled);
    Some(each)
}

/// Whether a macro word carries a namespace, `app/toggle`: a word and
/// a name joined by `/`. A word without one is the dialog core's.
fn namespaced(word: &str) -> bool {
    word.split_once('/')
        .is_some_and(|(namespace, name)| !namespace.is_empty() && !name.is_empty())
}

/// A test of a rule about syntax, `(:keyword ?k)`: what it says a part
/// is, and the part.
fn test(premise: &Member) -> Result<(String, Syntax), String> {
    let form = &premise.form;
    match (form, form.operand().map(|operand| operand.items.as_slice())) {
        (Syntax::Application(operator, operand), Some([part]))
            if operand.terms.is_empty()
                && operator
                    .as_label()
                    .is_some_and(|kind| SHAPES.contains(&kind)) =>
        {
            Ok((
                operator.as_label().unwrap_or_default().to_string(),
                part.clone(),
            ))
        }
        _ => Err(format!(
            "{form} is no test: a rule about syntax tests what a part is, `(:keyword ?k)`, \
             with one of {}",
            SHAPES
                .iter()
                .map(|kind| format!("`:{kind}`"))
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

/// The rules about syntax a form is expanded by: the prelude's, and
/// after them those the documents defined; and the built-in macros, each
/// tried before them for the forms of its word ([`Macro`]).
///
/// A word has one definition in force: the clauses one document writes
/// for it, tried in the order written. A later document's definition of
/// the word replaces it whole. A word that would have two definitions in
/// force at once, in both spellings or beside a prelude's, is refused at
/// the check, each definition listed ([`Error::Definitions`]), and a
/// document's word carries a namespace, `app/toggle`: one without is the
/// dialog core's ([`Error::Unnamespaced`]).
#[derive(Clone, Debug)]
pub struct Rules {
    rules: Vec<Rule>,
    /// How many of them are the prelude's.
    prelude: usize,
    /// The definition in force of each word a document defined, by the
    /// word: its clauses as written, in order. What tells a definition
    /// anew from the same one given again.
    defined: BTreeMap<String, Vec<String>>,
    /// Each word a rule of the older spelling defined, `(rule (syntax …)
    /// (expand (word …)))`, by the word, with the rule as written: a
    /// definition of the word too.
    older: BTreeMap<String, String>,
    /// The words of [`older`](Self::older) a rule about syntax replaced,
    /// for the expander that keeps the older spelling's rules to let them
    /// go ([`take_replaced`](Self::take_replaced)).
    replaced: Vec<String>,
    /// The built-in macros, by the word each expands.
    macros: Vec<Arc<dyn Macro>>,
    /// The number these rules are known by in a check form by form
    /// ([`Rules::id`]), worked out once a check, and again after the
    /// rules change.
    id: crate::pattern::Interned,
}

/// One clause of a word's definition a document writes: its place in
/// the document, the rule as written, and the rule.
type Clause<'a> = (usize, &'a Syntax, Rule);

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
/// several by concluding several `(syntax …)`; no form a document writes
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

/// The core form among `forms`, and the claims beside it.
fn parts(form: &Syntax) -> (Option<Syntax>, Option<Syntax>) {
    let forms = several(form)
        .map(<[Syntax]>::to_vec)
        .unwrap_or_else(|| vec![form.clone()]);
    let mut core = None;
    let mut claim = None;
    for form in forms {
        match form.applies() {
            Some("claim") => claim = Some(form),
            Some("deduce" | "induce") => core = Some(form),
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

/// The way to the part of `tree` at `index` in the order of
/// [`parts_of`].
fn path_of(tree: &Syntax, index: usize) -> Path {
    let mut path = Path::new();
    let mut open: Vec<(usize, Option<Segment>, &Syntax)> = vec![(0, None, tree)];
    let mut at = 0;
    while let Some((depth, segment, node)) = open.pop() {
        path.truncate(depth.saturating_sub(1));
        path.extend(segment);
        if at == index {
            return path;
        }
        at += 1;
        open.extend(
            children(node)
                .into_iter()
                .rev()
                .map(|(segment, child)| (depth + 1, Some(segment), child)),
        );
    }
    path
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

/// Where in `written` each member of `core` was written ([`origin`]):
/// `read` is what the reader made of `written`, the form the rules took.
/// Each written part is taken by one member where it can be, in the
/// order of the heads and then the premises.
fn locate(core: &mut Core, written: &Syntax, read: &Syntax) {
    // The parts are listed without their ways, and the way to a part is
    // made only for the one a member takes: a large form is not copied
    // into a way for each of its parts at every step.
    let found = nodes_of(read);
    let mut taken = vec![false; found.len()];
    let mut place = |form: &Syntax| -> Option<Path> {
        let mut pick = |same: &dyn Fn(&Syntax) -> bool| {
            let free = found
                .iter()
                .enumerate()
                .find(|(at, node)| !taken[*at] && same(node))
                .or_else(|| found.iter().enumerate().find(|(_, node)| same(node)));
            free.map(|(at, _)| {
                taken[at] = true;
                path_of(read, at)
            })
        };
        pick(&|node| node == form).or_else(|| pick(&|node| alike(node, form)))
    };
    let Core {
        when,
        unless,
        assert,
        retract,
        ..
    } = core;
    for member in assert
        .iter_mut()
        .chain(retract.iter_mut())
        .chain(when.iter_mut())
        .chain(unless.iter_mut())
    {
        match place(&member.form) {
            Some(path) => {
                let (at, pair, _) = origin(written, &path);
                member.at = at;
                member.pair = pair;
                member.made = false;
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
    /// The prelude's rules alone, and the built-in macro of the HTML
    /// display, `view/html` ([`super::view::Html`]).
    pub fn prelude() -> Rules {
        let rules = PRELUDE_RULES.clone();
        let prelude = rules.len();
        Rules {
            rules,
            prelude,
            defined: BTreeMap::new(),
            older: BTreeMap::new(),
            replaced: Vec::new(),
            macros: Vec::new(),
            id: crate::pattern::Interned::default(),
        }
        .with_macro(super::view::Html)
        .expect("the prelude has no rule for `view/html`")
    }

    /// `rules` alone, in the order given, each taken as a prelude's: a
    /// set of written forms other than the agreed spelling's. No built-in
    /// macro is among them.
    pub fn of(rules: Vec<Rule>) -> Rules {
        let prelude = rules.len();
        Rules {
            rules,
            prelude,
            defined: BTreeMap::new(),
            older: BTreeMap::new(),
            replaced: Vec::new(),
            macros: Vec::new(),
            id: crate::pattern::Interned::default(),
        }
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
        if self
            .rules
            .iter()
            .any(|kept| kept.word() == Some(word.as_str()))
        {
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

    /// The rules, in the order they are tried: the prelude's, then a
    /// document's.
    pub fn rules(&self) -> &[Rule] {
        &self.rules
    }

    /// Keep the rule about syntax `form` is, after the ones kept, as the
    /// one clause of its word's definition: a document of that one rule
    /// ([`define_all`](Self::define_all)). A word defined before is
    /// defined anew, the earlier definition let go whole. A word without
    /// a namespace is refused, the core's, [`Error::Unnamespaced`], the
    /// prelude's words among them; so is a rule whose pattern applies no
    /// word, which would be tried on every form.
    pub fn define(&mut self, form: &Syntax) -> Result<(), Refusal> {
        match self
            .define_all([(0, form)], &[], &Default::default())
            .into_iter()
            .next()
        {
            Some((_, refusal)) => Err(refusal),
            None => Ok(()),
        }
    }

    /// Keep the rules about syntax `forms` are, one document's, each
    /// with its place, after the ones kept. The rules of one word are its
    /// one definition, whatever each is named, tried in the order
    /// written: a rule and the refusal beside it, as the prelude writes
    /// them. A word an earlier document defined is defined anew: every
    /// clause of the earlier definition is let go, in either spelling, as
    /// a concept defined again is, so one definition of a word is in force
    /// at a time and no word is ever held by an earlier one. `older` is
    /// each word the document's rules of the older spelling define, with
    /// the place and the rule as written; one replaces an earlier
    /// definition of its word the same way.
    ///
    /// A definition is taken whole or not at all. Where one clause of a
    /// word is refused, here or anywhere else in the check, `spoiled`
    /// naming the words of the clauses refused elsewhere, every clause of
    /// the word is refused, each with its reason, and nothing of the word
    /// is kept: an earlier document's definition of it stays in force, as
    /// what a refused document defines is never kept. A word one document
    /// defines in both spellings would have two definitions in force at
    /// once, and is refused, each definition listed so its author can
    /// choose ([`Error::Definitions`]): every rule of the word the
    /// document writes is refused, in either spelling, and none is kept.
    /// What is refused is given back, by its place.
    pub(crate) fn define_all<'a>(
        &mut self,
        forms: impl IntoIterator<Item = (usize, &'a Syntax)>,
        older: &[(usize, String, String)],
        spoiled: &std::collections::BTreeSet<String>,
    ) -> Vec<(usize, Refusal)> {
        let mut refused = Vec::new();
        // The document's rules by word, each word where it is first
        // written, its clauses in the order written; and the words a
        // clause of which is refused.
        let mut words: Vec<(String, Vec<Clause>)> = Vec::new();
        let mut spoiled = spoiled.clone();
        for (at, form) in forms {
            match self.read(form) {
                Ok(rule) => {
                    let word = rule.word().unwrap_or_default().to_string();
                    match words.iter_mut().find(|(kept, _)| *kept == word) {
                        Some((_, clauses)) => clauses.push((at, form, rule)),
                        None => words.push((word, vec![(at, form, rule)])),
                    }
                }
                Err(refusal) => {
                    spoiled.extend(expanded_words(form));
                    refused.push((at, refusal));
                }
            }
        }
        let written = |clauses: &[Clause]| -> Vec<String> {
            clauses
                .iter()
                .map(|(_, form, _)| form.to_string())
                .collect()
        };
        let mut torn = std::collections::BTreeSet::new();
        for (word, clauses) in words {
            if spoiled.contains(&word) {
                for (at, form, _) in &clauses {
                    refused.push((*at, taken_whole(form, &word)));
                }
                continue;
            }
            let mine = written(&clauses);
            if let Some(each) = older_beside(&word, &mine, older) {
                refused.extend(clauses.iter().map(|(at, ..)| {
                    (
                        *at,
                        (Path::new(), Error::Definitions(word.clone(), each.clone())),
                    )
                }));
                torn.insert((word, each));
                continue;
            }
            if self.defined.get(&word) == Some(&mine) {
                // The definition in force, given again.
                continue;
            }
            // An earlier document's definition of the word is let go
            // whole, whatever its clauses are named.
            self.let_go_older(&word);
            if self.defined.remove(&word).is_some() {
                self.let_go(&word);
            }
            self.defined.insert(word, mine);
            self.rules
                .extend(clauses.into_iter().map(|(_, _, rule)| rule));
        }
        self.define_older(older, &torn, &spoiled, &mut refused);
        refused.sort_by_key(|(at, _)| *at);
        self.id.reset();
        refused
    }

    /// The older spelling's part of [`define_all`](Self::define_all),
    /// which goes with that spelling: a rule of it replaces an earlier
    /// document's definition of its word as a rule about syntax does;
    /// beside this document's own rule about syntax for the word
    /// (`torn`, with the definitions listed) it is refused, and so it is
    /// where a clause of its word is refused (`spoiled`).
    fn define_older(
        &mut self,
        older: &[(usize, String, String)],
        torn: &std::collections::BTreeSet<(String, Vec<String>)>,
        spoiled: &std::collections::BTreeSet<String>,
        refused: &mut Vec<(usize, Refusal)>,
    ) {
        for (at, word, rule) in older {
            if let Some((_, each)) = torn.iter().find(|(other, _)| other == word) {
                refused.push((
                    *at,
                    (Path::new(), Error::Definitions(word.clone(), each.clone())),
                ));
            } else if spoiled.contains(word) {
                refused.push((*at, taken_whole(rule, word)));
            } else {
                if self.defined.remove(word).is_some() {
                    self.let_go(word);
                }
                // An earlier document's rules of the word in this
                // spelling are let go too: the expander keeps them all.
                if self.older.insert(word.clone(), rule.clone()).is_some() {
                    self.replaced.push(word.clone());
                }
            }
        }
    }

    /// An earlier document's definition of `word` in the older spelling
    /// let go, which goes with that spelling: the expander that keeps
    /// the older spelling's rules lets them go
    /// ([`take_replaced`](Self::take_replaced)).
    fn let_go_older(&mut self, word: &str) {
        if self.older.remove(word).is_some() {
            self.replaced.push(word.to_string());
        }
    }

    /// Every clause a document defined for `word` let go.
    fn let_go(&mut self, word: &str) {
        let prelude = self.prelude;
        let mut at = 0;
        self.rules.retain(|kept| {
            at += 1;
            at <= prelude || kept.word() != Some(word)
        });
    }

    /// The words whose definition in the older spelling a rule about
    /// syntax has replaced since this was last asked: the older spelling's
    /// rules of each are let go by the expander that keeps them.
    pub(crate) fn take_replaced(&mut self) -> Vec<String> {
        std::mem::take(&mut self.replaced)
    }

    /// The rule about syntax `form` is, as a document may define one.
    fn read(&self, form: &Syntax) -> Result<Rule, Refusal> {
        let Some(rule) = Rule::read(form)? else {
            return Err((
                Path::new(),
                Error::Refused(format!("{form} is no rule about syntax")),
            ));
        };
        let at_pattern = || vec![Segment::Item(0)];
        let Some(word) = rule.word() else {
            return Err((
                at_pattern(),
                Error::Refused(format!(
                    "{form}: a document's rule about syntax is for a word, `(expand (app/toggle \
                     ?x))`, and its pattern applies none"
                )),
            ));
        };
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
        let prelude: Vec<&Rule> = self.rules[..self.prelude]
            .iter()
            .filter(|kept| kept.word() == Some(word))
            .collect();
        // A word without a namespace is the dialog core's: the prelude's
        // written forms, and any the core comes to write.
        if !namespaced(word) {
            let whose = match prelude.is_empty() {
                true => "a word without a namespace, which the dialog core keeps for its own",
                false => {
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
        // A namespaced word of the prelude, were there one, has its
        // definition there: a document's would be a second.
        if !prelude.is_empty() {
            return Err((
                Path::new(),
                Error::Definitions(
                    word.to_string(),
                    vec![
                        format!("the prelude's, which every replica holds, for `{word}`"),
                        format!("this document's, {form}"),
                    ],
                ),
            ));
        }
        // A step is said by the name of the rule that took it, and the
        // prelude's by theirs: a rule named by one, or `:all`, the word
        // of the form that stands for several, would read as it.
        if rule.name == "all"
            || self.rules[..self.prelude]
                .iter()
                .any(|kept| kept.name == rule.name)
        {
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
            if let Some(expander) = site.applies().and_then(|word| self.builtin(word)) {
                let made = expander.expand(site).map_err(|(inside, error)| {
                    by_macro(refused(
                        super::node_at(site, &inside).unwrap_or(site),
                        error,
                    ))
                })?;
                let word = expander.word().to_string();
                let made = bound.hold(made, site, &word).map_err(by_macro)?;
                let made = printed(made).map_err(|error| by_macro(refused(site, error)))?;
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
            // A top-level write with premises is retired: refused before
            // any rule takes it, a document's own as much as the
            // prelude's.
            if let Some(error) = premised_write(site) {
                return Err(refused(site, error));
            }
            let mut applied = None;
            for rule in &self.rules {
                // Each rule a document wrote burns one for being tried.
                if !rule.metered(|| crate::pattern::burn(1)) {
                    return Err(rule.spent(site));
                }
                if let Some(bindings) = rule.applies(site, &tag, bound)? {
                    applied = Some((rule, bindings));
                    break;
                }
            }
            let Some((rule, bindings)) = applied else {
                continue;
            };
            // A template is filled burning fuel as the match did, and
            // refused where it ran out.
            let fill = |template: &Syntax| {
                rule.metered(
                    || match fill_in(template, &bindings, &tag, Order::Written) {
                        // Refused whatever it gave, where it ran out: a
                        // fill may give up only leaving a part as it was.
                        _ if crate::pattern::exhausted() => Err(rule.spent(site)),
                        filled => filled.map_err(|error| refused(site, error)),
                    },
                )
            };
            let made = match &rule.answer {
                Answer::Syntax(templates) => {
                    let mut made = templates.iter().map(fill).collect::<Result<Vec<_>, _>>()?;
                    let made = match made.len() {
                        1 => made.remove(0),
                        _ => super::apply(SEVERAL, made),
                    };
                    bound.hold(made, site, &rule.name)?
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
            };
            let made = printed(made).map_err(|error| refused(site, error))?;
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
            let whole = bound.hold(whole, site, &rule.name)?;
            return Ok(Some(Step {
                form: whole,
                rule: rule.name.clone(),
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
        Ok(step.map(
            |Step {
                 form: made,
                 rule,
                 path,
                 builtin,
             }| {
                let (core, declares) = parts(&made);
                let core = core.and_then(|core| {
                    let mut core = Core::read(&core).ok().flatten()?;
                    locate(&mut core, written, &read);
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
            },
        ))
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
        // pass, and a form's fuel lasts all of them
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
            for rule in &self.rules[self.prelude..] {
                key.push_str(&format!("{rule:?}\u{0}"));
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
        };
        loop {
            let step = match self.once(&at, form, &bound).map_err(|refused| *refused) {
                Ok(Some(step)) => step,
                Ok(None) => {
                    return Walk {
                        steps,
                        refused: None,
                        by_macro: false,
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
        let steps = self.steps(form)?;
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
                Some("deduce" | "induce") => written.push(each),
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
            handlers(&mut core)?;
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

/// `core` with each send a value of its `:when` holds, a handler in
/// markup an `=` constraint binds, written as the fact of its
/// invocation, and the derivation of that entity among the premises
/// after it ([`sends`]).
fn handlers(core: &mut Core) -> Result<(), Refusal> {
    let mut names = Invocations::of(&core.form());
    let mut derived = Vec::new();
    for member in &mut core.when {
        let Some((left, "=", right)) = super::formula_parts(&member.form) else {
            continue;
        };
        if let Some(refused) = unheld_handler(&member.form) {
            return Err((member.written(&[]), refused));
        }
        let mut derivations = Vec::new();
        let lowered = sends(right, &mut names, &mut derivations);
        if derivations.is_empty() && lowered == *right {
            continue;
        }
        let right = lowered;
        member.form = super::apply_parts(left.clone(), "=", right);
        derived.extend(derivations.into_iter().map(|derivation| Member {
            form: derivation,
            at: member.at.clone(),
            pair: None,
            made: true,
        }));
    }
    core.when.extend(derived);
    Ok(())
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

/// `value` with each send an attribute of it holds, `(:grocery/toggle
/// {:item ?item})`, written as the fact of its invocation,
/// `(?invocation :grocery/toggle {:item ?item})`, and the derivation of
/// that entity, `({:relation :grocery/toggle :payload {:item ?item}}
/// entity/from ?invocation)`, put in `derivations`, each entity named by
/// `names`. What is held in a list, a map or a spread of rows is looked
/// through.
pub(crate) fn sends(
    value: &Syntax,
    names: &mut Invocations,
    derivations: &mut Vec<Syntax>,
) -> Syntax {
    let mut each = |item: &Syntax| sends(item, names, derivations);
    match value {
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(&mut each).collect()),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, entry)| (key.clone(), sent(entry, names, derivations)))
                .collect(),
        ),
        Syntax::Application(operator, operand) if crate::view::shape::spread::is_rows(value) => {
            Syntax::Application(
                operator.clone(),
                crate::syntax::Parameters {
                    items: operand.items.iter().map(each).collect(),
                    terms: Default::default(),
                },
            )
        }
        other => other.clone(),
    }
}

/// `entry`, an attribute's value in markup: a send written as the fact
/// of its invocation ([`sends`]), or what it holds looked through.
fn sent(entry: &Syntax, names: &mut Invocations, derivations: &mut Vec<Syntax>) -> Syntax {
    // The reader reads a record of field names applied as the call of
    // its fields; the payload is the record.
    let (Syntax::Application(relation, operand), Some(payload)) =
        (entry, super::subjectless_value(entry))
    else {
        return sends(entry, names, derivations);
    };
    // A send's payload is a record, or a variable bound to one, as the
    // prelude's `send` says.
    let record = operand.items.is_empty() && !operand.terms.is_empty();
    let bound =
        matches!(operand.items.as_slice(), [Syntax::Variable(_)]) && operand.terms.is_empty();
    if !record && !bound {
        return sends(entry, names, derivations);
    }
    let payload = &payload;
    let invocation = names.next();
    derivations.push(super::apply_parts(
        Syntax::Map(vec![
            (Syntax::Reference("relation".into()), (**relation).clone()),
            (Syntax::Reference("payload".into()), payload.clone()),
        ]),
        "entity/from",
        invocation.clone(),
    ));
    Syntax::Application(
        Box::new(invocation),
        crate::syntax::Parameters {
            items: vec![(**relation).clone(), payload.clone()],
            terms: Default::default(),
        },
    )
}

/// The names the entities of a form's handlers are derived into:
/// `?invocation`, `?invocation-2`, …, each one no variable of the form
/// has. A handler is kept in a stored value with its entity's variable
/// ([`super::handler`]), so it is a name that reads back.
pub(crate) struct Invocations {
    used: std::collections::BTreeSet<String>,
}

impl Invocations {
    /// The names no variable of `form` has.
    pub(crate) fn of(form: &Syntax) -> Self {
        let mut names = Vec::new();
        form.variables(&mut names);
        Invocations {
            used: names.into_iter().collect(),
        }
    }

    fn next(&mut self) -> Syntax {
        let name = (1..)
            .map(|at| match at {
                1 => "invocation".to_string(),
                at => format!("invocation-{at}"),
            })
            .find(|name| !self.used.contains(name))
            .unwrap_or_default();
        self.used.insert(name.clone());
        Syntax::Variable(name)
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
