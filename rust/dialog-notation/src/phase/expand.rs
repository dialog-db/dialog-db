//! Expanding: a written form rewritten by Dialog's own words, one word
//! at a time, until it is a core form, `deduce`, `induce`, `assert` or
//! `retract` ([`super::core`]), still in
//! short names (`guide/src/definitions.md`, "Expanding").
//!
//! The words are written in Rust, each in a module of its own under
//! [`word`]:
//!
//! | written | expands to | step |
//! |---|---|---|
//! | `(effect head attribute… premise… (assert fact)… (retract fact)…)` | `(induce {:when #{head premise…} :assert #{fact…} :retract #{fact…} :on relation attribute…})`, the head's relation its trigger; no head or no write, refused | `effect` |
//! | `(deduce head attribute… premise…)`, `(deduce* [head…] …)` | `(deduce {:when #{premise…} :assert #{head…} …})` | `deduce`, `deduce*` |
//! | `(concept (?s :rel {:f ?h}) premise… (?h = [:h1 …]))`, a head field bound to a list by one `=`, whatever the field | `(concept (?s :rel {:f [:h1 …]}) premise…)`, the list in the head and put wherever else `?h` is written; bound twice, refused `Error::BoundTwice`; read where the list cannot stand, `Error::Unsubstituted` | `bound` |
//! | `(concept (?s :rel {:rank (max ?rank) …}) premise…)`, one field of the head's record `(max ?var)` | `(deduce* …)` keeping every candidate record of each subject and its rank, many-valued, and the concept reading the candidate of the greatest rank (`claim-max`) as the whole record: design A3 | `max-field` |
//! | `(concept (?s :rel {:at (min ?at) …}) premise…)`, one field of the head's record `(min ?var)` | as `max-field`, the concept reading the candidate of the least rank (`claim-min`) as the whole record: design A3, extended 2026-12-13 | `min-field` |
//! | `(concept head attribute… premise…)` | `(deduce {… :name relation})`, and the claim of a relation written in full | `concept` |
//! | `(view/html head attribute… premise…)` | `(concept head attribute… premise…)`, its markup in its head and each handler in it the event a page posts, checked as a page reads them: a built-in macro ([`builtin`], `phase/view.rs`) | `view/html` |
//!
//! An attribute is a keyword and a value written right after the head,
//! `:the :demo.grocery/entry`. It is a key of the core form beside
//! `:when`, a fact about the definition and not part of it. An effect's
//! `:on` is the exception: an `induce` written with it is labeled with
//! it, which is part of what it is (`phase/compile.rs`, `label`).
//!
//! The rules about syntax a document writes or a branch stores are not
//! here. The rule engine evaluates them ([`crate::syntax_rules`]), and a
//! form has been expanded by them before any of it comes here. Each word
//! here is meant to become such a rule too; [`word`] says what each one
//! waits for.
//!
//! //! ## A form inside a form
//!
//! A word is taken wherever it is written in a core form, and not only
//! as a form of its own: among the premises of a rule, under
//! `(unless …)`, or in the markup of a head ([`Words::inside`]). Specification 001,
//! `design/specification/001-rules-about-syntax.md`, "Operators and who
//! may define them" and "Forms inside a form", says what holds:
//!
//! - The form around is expanded first. A word reads the parts of its
//!   form as they were written: an `effect` takes its `(assert …)` as
//!   what it writes, and no word sees that part on its own.
//! - Once no word takes the form, each form inside it is expanded where
//!   it stands, and nothing else of the form changes. What a step made
//!   is looked at again in its place, and then the forms inside it.
//! - The form around a form inside is not tried again once that form is
//!   expanded.
//! - A word that gives several forms gives each of them in that
//!   place, where several can stand: among the premises of a rule, the
//!   parts of a list and the parts of an application. Where one form
//!   stands, as the value of a record's field, the form is refused.
//! - What a rule about syntax holds, its pattern and its templates, is
//!   syntax, and so is what is quoted: no form in it is expanded where
//!   it stands. Nor is a form inside what is no core form, which the
//!   notation reads itself: `(retract (effect :todo/toggle! :name
//!   :app.todo/flip))` names an effect.
//! - A member of the core form that a word made of a form inside is
//!   said where that form was written ([`Member::made`]).
//!
//! ## Beside the words
//!
//! What is done here that is no word's expansion, each with why, and the
//! test that pins it so that it is never done both ways:
//!
//! 1. **A fact of several relations is split, one fact a relation**,
//!    before any word applies ([`super::read::facts`]). The design gives
//!    it to the reader and not to a macro (`design/relations/core.md`,
//!    "What stays a base form beside `do`"): a fact
//!    `(?t :todo/title ?x :todo/status :todo)` is read as the set of its
//!    facts, and a core form's set takes their members
//!    ([`super::Core::read`]). Pinned by the test
//!    `it_reads_a_fact_of_several_relations_before_any_rule_applies`
//!    (`tests/phases.rs`): no word names a fact's parts, and what an `(assert …)` of such a fact writes is already the set.
//! 2. **Where each member was written** is found by looking for it in
//!    the written form ([`locate`]), not carried by the words: a member
//!    is a part a word put in a set as it was, so it is found as it
//!    stands; one written anew, `(?a = ?b)` for `(?a != ?b)`, is found
//!    where a part of its shape, its words aside, was written; one a
//!    macro made is said at the form it was made of. Pinned by
//!    `it_says_a_refusal_of_the_resolve_phase_at_the_written_part` and
//!    `it_says_a_refusal_of_a_rule_about_syntax_at_the_written_part`
//!    (`tests/phases.rs`).
//! 3. **The core form is printed one way**: the keys in the order
//!    [`Core::form`] prints them, `:name` then `:description` then the
//!    rest, an empty set left out. This is printing, not rewriting: the
//!    core form read back is the one the word made.
//! 4. **What the core reads itself**: `(unless premise…)` among a rule's
//!    premises, the writes made once, `(assert FACT)` and `(retract
//!    FACT)`, and a command on its own, `(:todo/create! {…})`
//!    ([`super::core`]). They are core forms, so nothing rewrites them.
//!    A fact written with no subject is given its entity where the core
//!    form is resolved ([`super::subject`]), in a head, a write, a
//!    command and a handler alike. Pinned by
//!    `it_receives_one_invocation_from_data_a_rule_and_a_handler`
//!    (`tests/commands.rs`).
//! 5. **A handler no display macro holds**, a send or an options map
//!    under an `on<kind>` key of markup a concept, a rule or a select
//!    computes as a value, is refused where it is written,
//!    `Error::Handler` ([`unheld_handler`]): no display checked it, so
//!    nothing says a page could bind it. A display macro's markup holds
//!    its handlers as the events a page posts ([`super::view`]), lowered
//!    before this, and the page binds them. Pinned by
//!    `a_handler_in_markup_no_view_holds_is_refused`
//!    (`tests/view_shapes.rs`) and `it_refuses_a_handler_in_a_querys_markup`
//!    (`tests/phases.rs`).
//! 6. **A built-in macro** ([`builtin`]), a display macro above all,
//!    `view/html`: what its display reads of markup and handlers, and
//!    the commands and the field types a handler's send needs, no
//!    pattern says, so it is Rust, tried before the words. A step it takes says so
//!    ([`Expansion::builtin`]). Pinned by
//!    `it_expands_a_view_that_repeats_to_one_rule_whose_head_holds_its_markup`
//!    (`tests/lists.rs`) and the tests of `tests/display_macro.rs`.
//! 7. **One of `(all form…)` that is `(all form…)` itself** stands for
//!    its forms in its place, a step of its own, `all`: a word takes
//!    one form, and `(all …)` is never inside another, so each form it
//!    holds is reached by the steps after, a display macro's view among
//!    them. Pinned by
//!    `it_keeps_a_display_macros_refusal_wherever_the_macro_is_reached`
//!    (`tests/display_macro.rs`).

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

pub mod builtin;
pub(crate) mod word;

pub use builtin::Macro;

use crate::Error;
use crate::syntax::Syntax;
use crate::written::{Path, Segment};

use super::Refusal;
use super::core::{Core, Kind, Member};
use super::read::{facts, origin, written_path};

/// How much the steps a walk takes inside a form may copy, as
/// [`crate::pattern::copy_upto`] counts it, before the form is refused as
/// one whose expansion does not end. Each such step keeps a copy of the form
/// as it then stands, so what a walk copies grows with the square of a form
/// that holds many.
const COPIED: usize = 1 << 22;

/// How much budget the rules about syntax may burn on one form, matching it
/// and filling what it becomes ([`crate::syntax_rules`]).
#[cfg(feature = "repository")]
pub(crate) const FORM_WORK: usize = 1 << 19;

/// How many steps one form may take to its core form. Dialog's words
/// take one for each written form, whatever it holds; a form that takes this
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

/// The tests a rule about syntax asks of a part beside its pattern:
/// `(keyword ?k)` and the rest ([`is_shaped`]). `keyword` and `text`
/// test the value a part is; `variable`, `application`, `map`, `set`,
/// `list` and `fact` the kind of node it is, as written (specification
/// 001, "Premises beside the pattern"); `relation`, a relation written
/// in full, is one the specification does not have.
#[cfg(feature = "repository")]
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

/// What a form is expanded by: Dialog's own words ([`word`]), and the
/// built-in macros, each tried before them for the forms of its word
/// ([`Macro`]).
///
/// The rules about syntax a branch stores or a document writes are not
/// among them: [`crate::syntax_rules`] has expanded a document by them
/// before any of it is given to this.
#[derive(Clone, Debug)]
pub struct Words {
    /// The built-in macros, by the word each expands.
    macros: Vec<Arc<dyn Macro>>,
    /// Whether what these expand is what rules about syntax are lowered
    /// to, which the driver writes ([`Words::for_lowered`]).
    lowered: bool,
}

impl Default for Words {
    fn default() -> Self {
        Words::new()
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
    /// a macro's word is refused ([`Words::define`]), and this, not the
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
/// ([`Words::walked`]).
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
    /// ([`Words::inside`]).
    pub placed: Placed,
}

/// What each form inside a form became, with the way to where that form
/// was written ([`Words::inside`]).
pub(crate) type Placed = Vec<(Syntax, Path)>;

/// A refusal, and whether a built-in macro refused.
type Stopped = Box<(Refusal, bool)>;

/// A place inside a form, still to be looked at for a form that a rule
/// about syntax takes ([`Words::inside`]).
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
/// became, and where it was written ([`Words::inside`]). A member made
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

/// The name `form`, a `deduce`, or one of the forms it stands for, says among
/// its parts, `:name :app/overdue`: in the map of a core form, beside it,
/// `name: :app/overdue`, or after the head of a short one. What a rule is called is said of it, `@name`
/// ([`Error::NameWithin`]).
pub(crate) fn named(form: &Syntax) -> Option<&Syntax> {
    if let Some(each) = several(form) {
        return each.iter().find_map(named);
    }
    if !matches!(form.applies(), Some("deduce" | "deduce*")) {
        return None;
    }
    let operand = form.operand()?;
    if let Some(name) = operand.terms.get("name") {
        return Some(name);
    }
    let is_name = |key: &Syntax| super::member(key) == Some("name");
    match operand.items.as_slice() {
        [Syntax::Map(entries)] => entries
            .iter()
            .find_map(|(key, value)| is_name(key).then_some(value)),
        [] => None,
        [_, attributes @ ..] => attributes
            .as_chunks::<2>()
            .0
            .iter()
            .take_while(|[key, _]| key.as_label().is_some())
            .find_map(|[key, value]| is_name(key).then_some(value)),
    }
}

/// `form` without what [`named`] finds in it: what a rule about syntax gave
/// a rule it made, which says nothing of that rule and was never kept.
#[cfg(feature = "repository")]
pub(crate) fn unnamed(form: &Syntax) -> Syntax {
    let mut form = form.clone();
    if several(&form).is_some() {
        if let Syntax::Application(_, operand) = &mut form {
            operand.items = operand.items.iter().map(unnamed).collect();
        }
        return form;
    }
    while named(&form).is_some() {
        let Syntax::Application(_, operand) = &mut form else {
            break;
        };
        if operand.terms.remove("name").is_some() {
            continue;
        }
        match operand.items.as_mut_slice() {
            [Syntax::Map(entries)] => {
                entries.retain(|(key, _)| super::member(key) != Some("name"));
            }
            items => {
                let at = (1..items.len())
                    .step_by(2)
                    .find(|at| super::member(&items[*at]) == Some("name"));
                let Some(at) = at else { break };
                operand.items.drain(at..at + 2);
            }
        }
    }
    form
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
pub(crate) fn children(node: &Syntax) -> Vec<(Segment, &Syntax)> {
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
/// the notation computes. Dialog's own words are refused beside
/// these, by [`Words::with_macro`].
fn notation_word(word: &str) -> bool {
    let primitive = crate::primitive::PICKS
        .iter()
        .chain(crate::primitive::ELECTORS.iter())
        .chain(crate::primitive::FOLDS.iter())
        .chain(crate::primitive::CARDINALITIES.iter())
        .chain(super::primitive::CONSTRAINTS.iter())
        .chain(["option"].iter())
        .any(|known| *known == word);
    primitive || crate::syntax::FORMS.contains(&word) || super::formula_name(word)
}

impl Words {
    /// Dialog's own words, and the built-in macro of the HTML display,
    /// `view/html` ([`super::view::Html`]).
    pub fn new() -> Words {
        Words {
            macros: vec![Arc::new(super::view::Html)],
            lowered: false,
        }
    }

    /// These rules, for a document of the rules the driver of rules
    /// about syntax lowers them to: they read how a form is kept, by
    /// lists the driver wrote, and may read what a list's part collected
    /// in another premise. What a set's part collected the engine
    /// refuses there all the same.
    #[cfg(feature = "repository")]
    pub(crate) fn for_lowered(mut self) -> Words {
        self.lowered = true;
        self
    }

    /// Whether these are for rules the driver lowered
    /// ([`Words::for_lowered`]) and not for what an author wrote.
    pub(crate) fn is_lowered(&self) -> bool {
        self.lowered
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
    pub fn with_macro(mut self, expander: impl Macro + 'static) -> Result<Words, Error> {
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
        if word::is_word(&word) {
            return Err(Error::Builtin(
                word.clone(),
                format!(
                    "`{word}` is a form Dialog expands itself, which a macro for it would take \
                     every form of: register the macro under a word of its own"
                ),
            ));
        }
        self.macros.push(Arc::new(expander));
        Ok(self)
    }

    /// The words a built-in macro expands, `view/html` among them.
    #[cfg(feature = "repository")]
    pub(crate) fn builtins(&self) -> impl Iterator<Item = &str> {
        self.macros.iter().map(|kept| kept.word())
    }

    /// The built-in macro of `word`, where one is registered.
    pub fn builtin(&self, word: &str) -> Option<&dyn Macro> {
        self.macros
            .iter()
            .find(|kept| kept.word() == word)
            .map(|kept| kept.as_ref())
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

    /// What `site`'s word makes of it, where it is one of Dialog's own
    /// ([`word`]), and what the step is called: `None` where it is none of
    /// them, or stands as it is. A variable of the word's own is named apart
    /// by `tag`. Several forms are held as several ([`SEVERAL`]). What it
    /// made is within `bound`, and read as a form of its own where `site`
    /// stands `alone` ([`by_macro`](Self::by_macro)): a part of another form
    /// is left as the word wrote it, a fact among the premises being no fact
    /// on its own.
    fn by_word(
        &self,
        site: &Syntax,
        tag: &str,
        bound: &Bound,
        alone: bool,
    ) -> Result<Option<(Syntax, String)>, Box<Refused>> {
        let refused = |part: Syntax, error: Error| {
            Box::new(Refused {
                part,
                error,
                builtin: false,
            })
        };
        let made = word::expand(site, tag).map_err(|why| {
            let (part, error) = *why;
            refused(part, error)
        })?;
        let Some(word::Made { step, mut forms }) = made else {
            return Ok(None);
        };
        let made = match forms.len() {
            1 => forms.remove(0),
            _ => super::apply(SEVERAL, forms),
        };
        let made = bound.hold(made, site, step)?;
        let made = match alone {
            true => printed(made).map_err(|error| refused(site.clone(), error))?,
            false => made,
        };
        Ok(Some((made, step.to_string())))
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
            // before any word takes it.
            if let Some(error) = super::core::unwritten(site) {
                return Err(refused(site, error));
            }
            // The form's word gives what it stands for.
            let Some((made, name)) = self.by_word(site, &tag, bound, true)? else {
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
        self.once(form, form, &Bound::of(form))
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
                if !matches!(Core::read(site), Ok(Some(_))) {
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
        let mut copied = 0;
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
                Some(word) => self.builtin(word).is_some() || word::is_word(word),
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
                            .by_word(&site, &named.to_string(), bound, false)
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
            copied += crate::pattern::copy_upto(&whole, COPIED);
            if copied > COPIED {
                return Err(endless(
                    format!(
                        "the limit of {COPIED} on what its steps may copy, each step inside the form \
                         copying it"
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
        // The key is Dialog's own on the way: a `concept` becomes a `deduce`
        // that says its relation by it, so only the form as given is asked.
        if !self.lowered
            && let Some(name) = named(form)
        {
            let at = form.locate(name).unwrap_or_default();
            let error = Error::NameWithin(name.to_string());
            return refused(steps, (at, error), false);
        }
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
/// declared beside them ([`Words::expanded_all`]).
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

/// The refusal of `premise`, `(?x = markup)`, or `(== {:of ?x :is markup})` as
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

/// The form `form` is after one step of Dialog's words, or `None`
/// when none applies ([`Words::expand_once`]).
pub fn expand_once(form: &Syntax) -> Result<Option<Expansion>, Refusal> {
    Words::new().expand_once(form)
}

/// Every step of Dialog's words `form` takes ([`Words::steps`]).
///
/// The words are Dialog's own and its one built-in macro, `view/html`
/// ([`Words::new`]): a macro a host registers with
/// [`Analyzer::with_macro`](crate::Analyzer::with_macro) is not known
/// here, and no macro's [`Macro::check`] is asked, so the command a
/// handler posts and the types it sends are not checked. What
/// [`crate::check`] accepts is the analyzer's.
pub fn steps(form: &Syntax) -> Result<Vec<Expansion>, Refusal> {
    Words::new().steps(form)
}

/// The claim `form` declares as it expands by Dialog's words.
pub fn declared(form: &Syntax) -> Result<Option<Syntax>, Refusal> {
    Words::new().declared(form)
}

/// `form` expanded by Dialog's words until none applies: its core
/// form ([`Words::expand`]).
///
/// The words are Dialog's own and its one built-in macro, `view/html`
/// ([`Words::new`]): a macro a host registers with
/// [`Analyzer::with_macro`](crate::Analyzer::with_macro) is not known
/// here, and no macro's [`Macro::check`] is asked, so the command a
/// handler posts and the types it sends are not checked. What
/// [`crate::check`] accepts is the analyzer's.
pub fn expand(form: &Syntax) -> Result<Option<Core>, Refusal> {
    Words::new().expand(form)
}

/// `form` expanded by Dialog's words until none applies: each core
/// form it stands for ([`Words::expand_all`]).
///
/// The words are Dialog's own and its one built-in macro, `view/html`
/// ([`Words::new`]): a macro a host registers with
/// [`Analyzer::with_macro`](crate::Analyzer::with_macro) is not known
/// here, and no macro's [`Macro::check`] is asked, so the command a
/// handler posts and the types it sends are not checked. What
/// [`crate::check`] accepts is the analyzer's.
pub fn expand_all(form: &Syntax) -> Result<Vec<Core>, Refusal> {
    Words::new().expand_all(form)
}
