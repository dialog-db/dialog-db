#![warn(missing_docs)]
// The crate docs link the driver, which only the `repository` feature
// builds: without it those links have nothing to name.
#![cfg_attr(not(feature = "repository"), allow(rustdoc::broken_intra_doc_links))]

//! A notation for Dialog-DB: a small set of primitive forms, and the core forms defined
//! in them as rules.
//!
//! ## A document
//!
//! A document is a text of forms, read top to bottom. A `claim`
//! declares a relation, its value type and the attribute it is stored
//! under; `concept` defines a derived relation; `assert` and `retract`
//! write, alone or with premises that say what they write of; `deduce`
//! and `induce` install rules; `select` asks an answer; `view/html` is
//! a macro that checks markup and expands to a concept.
//!
//! ```clj
//! (concept :todo/title :the xyz.todo/title :as text)
//! (concept :todo/done :the xyz.todo/done :as boolean)
//! (concept :todo/item :the xyz.todo/item :as {:done boolean :title text})
//! (rule (deduce (?t :todo/item {:title ?x :done ?d}))
//!   (?t :todo/title ?x)
//!   (?t :todo/done ?d))
//! (assert (todo:1 :todo/title "Buy milk" :todo/done false))
//! (select (?t :todo/item {:title ?x :done false}))
//! ```
//!
//! ## Checking and applying one
//!
//! [`check`](check()) reads a document and says everything wrong with
//! it, each [`Diagnostic`] with where it is; a document with a refusal
//! in it is refused whole ([`check_forms`] refuses form by form).
//! It takes the branch the document is for, since what a form means may be
//! said by a rule about syntax that the branch stores; a caller with no
//! branch says so ([`StoredRules::None`]). [`apply`](apply()) runs what
//! `check` gave on the branch. All of them take the `repository` feature:
//!
//! ```
//! # use dialog_notation::{Analyzer, apply, check};
//! # use dialog_peer::helpers::{test_repo, test_session_with_peer};
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> anyhow::Result<()> {
//! # let (operator, profile) = test_session_with_peer().await;
//! # let repo = test_repo(&operator, &profile).await;
//! # let branch = repo.branch("main").open().perform(&operator).await?;
//! let mut analyzer = Analyzer::new()?;
//! let checked = check(
//!     &analyzer,
//!     &branch,
//!     r#"(concept :todo/title :the xyz.todo/title :as text)
//!        (concept :todo/done :the xyz.todo/done :as boolean)
//!        (concept :todo/item :the xyz.todo/item :as {:done boolean :title text})
//!        (rule (deduce (?t :todo/item {:title ?x :done ?d}))
//!          (?t :todo/title ?x)
//!          (?t :todo/done ?d))
//!        (assert (todo:1 :todo/title "Buy milk" :todo/done false))
//!        (assert (todo:2 :todo/title "Call mom" :todo/done true))
//!        (select (?t :todo/item {:title ?x :done false}))"#,
//!     &operator,
//! )
//! .await?;
//! assert!(checked.refusals().next().is_none(), "{:?}", checked.diagnostics());
//! // From here on, documents may use what this one defines.
//! let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
//! let Ok(rows) = &applied.answers.forms[0].answered else {
//!     panic!("{:?}", applied.answers.forms[0].answered);
//! };
//! let rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
//! assert_eq!(rows, [r#"(todo:1 :todo/item {:done false :title "Buy milk"})"#]);
//! # Ok(())
//! # }
//! ```
//!
//! What applying promises, whichever layer an embedder calls:
//!
//! - A definition the branch stores already is not written again, and is
//!   reported as [`Did::Stored`]: whether it is in force is another question,
//!   [`not_in_force`]. Ask it wherever an author is shown what a document did.
//! - [`stage`](stage()) stages a document into a transaction the caller
//!   holds, on a branch or through a stack, and never commits. Its forms
//!   have no order: what they retract is found as the document finds it and
//!   goes first, and what they assert, define and send stands after it. It
//!   reports what each form did ([`DocumentReport`]).
//! - A command a form issues, and what the rules it fires write, land at
//!   commit.
//! - [`answer`](answer()) answers the queries, selects and views from
//!   the branch after the commit, form by form: a form that fails says so
//!   in its own entry and hides no other ([`Answers`]).
//! - [`apply`](apply()) is the two on a branch: one transaction,
//!   committed once and built again over the head that won when another
//!   writer moves the branch first, then answered. A refusal or an error
//!   before the commit writes nothing.
//!
//! An embedder that drives [`Step`]s itself keeps none of this; the
//! [`apply`](mod@apply) module says each promise in full.
//!
//! ## How it works
//!
//! This crate is a proof of concept. It works in three phases, and what
//! passes between them is the syntax tree ([`Syntax`]), which is kept
//! as Dialog-DB's composite value:
//!
//! | phase | takes | gives |
//! |---|---|---|
//! | [`parse`](parse()) | text | syntax trees, names unresolved |
//! | [`Analyzer::analyze`] | syntax trees | analyzed trees, every one a rule of the primitive forms, which tree each came of, and diagnostics: every refusal and every warning, each with the way to the form it is about |
//! | [`compile`](compile()) | an analyzed tree | what Dialog-DB already runs: concept queries, deductive and inductive rules, facts and dispatched commands |
//!
//! Analysis is the walker and the patterns it matches; the compiler
//! reads the analyzed tree as the primitive forms. The notation as parsed
//! ([`Form`], what [`read`](read()) gives) is the parser's own, and what
//! a tree is printed as: nothing after [`parse`](parse()) reads it.
//!
//! A tree says what a text means and not how it was written.
//! [`parse_written`] gives, beside the trees, the mapping that holds
//! what they left out ([`Written`]): where each node is, the order its
//! parts were written in, a token spelled its own way, and the
//! comments. [`print`](print()) takes the two back to the text, and a
//! [`Diagnostic`] says the way to the form it is about, which the
//! mapping turns into a place.
//!
//! No phase stops at the first thing it refuses. [`parse_document`] and
//! [`Analyzer::analyze`] say every refusal, each a [`Diagnostic`], and
//! [`check`](check()) runs the three phases over a text and gives what
//! it compiles to and every diagnostic with where in the text it is,
//! which is what an editor or a language server asks for.
//!
//! ```no_run
//! # fn main() -> Result<(), dialog_notation::Error> {
//! use dialog_notation::{Analyzer, compile, parse};
//!
//! let trees = parse(
//!     "(concept :todo/text :the xyz.todo/text :as text)
//!      (select (?t :todo/text ?x))",
//! )?;
//! let analyzer = Analyzer::new()?;
//! let analysis = analyzer.analyze(&trees);
//! assert!(analysis.diagnostics.is_empty());
//! let steps = compile(&analysis.analyzed[0])?;
//! assert_eq!(steps.len(), 1);
//! # Ok(())
//! # }
//! ```
//!
//! ## What a collection holds, and what is counted
//!
//! A field of a concept's head gathers what its premises bind across
//! their rows: `(distinct ?x)` the set of the values, equal values one,
//! and `(count ?x)` how many distinct values there are. Beside them a
//! field may elect one value, `(max ?x)` or `(min ?x)`;
//! `count-distinct`, `sum`, `avg` and `list` are refused
//! ([`Error::Unfolded`]). So of three items titled "same", "same" and
//! "other", the titles are two, and the count of them is 2; counting the
//! items counts each item once:
//!
//! ```
//! # use dialog_notation::{Analyzer, apply, check};
//! # use dialog_peer::helpers::{test_repo, test_session_with_peer};
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> anyhow::Result<()> {
//! # let (operator, profile) = test_session_with_peer().await;
//! # let repo = test_repo(&operator, &profile).await;
//! # let branch = repo.branch("main").open().perform(&operator).await?;
//! let document = r#"
//!   (concept :list/name :the xyz.list/name :as text)
//!   (concept :item/title :the xyz.item/title :as text)
//!   (concept :list/item :the xyz.list/item :as entity)
//!   (concept :list/titles :the xyz.list/titles :as {:all any :n any})
//!   (concept :list/size :the xyz.list/size :as {:items any})
//!   (assert (list:a :list/name "chores"))
//!   (assert (list:a :list/item* item:1))
//!   (assert (list:a :list/item* item:2))
//!   (assert (list:a :list/item* item:3))
//!   (assert (item:1 :item/title "same"))
//!   (assert (item:2 :item/title "same"))
//!   (assert (item:3 :item/title "other"))
//!
//!   (rule (deduce (?l :list/titles {:all (distinct ?x) :n (count ?x)}))
//!     (?l :list/name _) (?l :list/item* ?t) (?t :item/title ?x))
//!   (rule (deduce (?l :list/size {:items (count ?t)}))
//!     (?l :list/name _) (?l :list/item* ?t))
//!
//!   (select (?l :list/titles ?v))
//!   (select (?l :list/size ?v))"#;
//! # let mut analyzer = Analyzer::new()?;
//! # let checked = check(&analyzer, &branch, document, &operator).await?;
//! # assert!(checked.refusals().next().is_none(), "{:?}", checked.diagnostics());
//! let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
//! let mut answers = Vec::new();
//! for form in applied.answers.forms {
//!     answers.extend(form.answered?.iter().map(ToString::to_string));
//! }
//! assert_eq!(
//!     answers,
//!     [
//!         r#"(list:a :list/titles {:all #{"other" "same"} :n 2})"#,
//!         "(list:a :list/size {:items 3})",
//!     ]
//! );
//! # Ok(())
//! # }
//! ```
//!
//! Against Datomic, whose choices these follow and part from: what a
//! field gathers is marked `(distinct ?x)`, Datomic's word, and is a
//! set, as Datomic's `distinct` gives one, and `(count ?x)` counts the
//! distinct values, never the rows they stand in, so there is no `:with`
//! to keep a variable that tells rows apart. `(collect ?x)`, the word
//! before `distinct`, is refused saying so.

mod adding;
mod analyze;
#[cfg(feature = "repository")]
pub mod apply;
// Without the repository nothing in the crate checks a document.
#[cfg_attr(not(feature = "repository"), allow(dead_code))]
mod check;
mod claimed;
mod competing;
mod compile;
mod data;
mod declare;
mod diagnostic;
mod form;
#[cfg(feature = "repository")]
pub mod live;
#[cfg(feature = "repository")]
mod names;
mod parse;
// Rules about syntax match and fill, and they are read with a repository.
#[cfg_attr(not(feature = "repository"), allow(dead_code))]
mod pattern;
pub mod phase;
mod primitive;
mod print;
mod relate;
mod rule;
mod second;
mod select;
#[cfg(feature = "repository")]
pub mod store;
pub mod supplied;
mod syntax;
#[doc(hidden)]
#[cfg(feature = "repository")]
pub mod syntax_rules;
pub mod view;
mod written;

pub use analyze::{Analysis, Analyzer};
#[cfg(feature = "repository")]
pub use apply::{
    Answers, Applied, ApplyError, Did, DocumentReport, FormAnswer, FormReport, Stage, answer,
    apply, not_in_force, stage,
};
pub use check::Checked;
pub use claimed::{Aside, SetAside, StoredClaim, Taken};
pub use compile::{Defined, Premised, Query, Step, Write, compile};
pub use declare::{Concept, Declaration, DeclarationSource, DeclaredClaim, Key, Line};
pub use diagnostic::{Diagnostic, LeftOut, REFIRES, Severity, UNORDERED};
pub use form::{Form, Part, read};
#[cfg(feature = "repository")]
pub use names::{check_forms_on, check_on};
pub use parse::{Parsed, parse, parse_document, parse_written};
pub use pattern::collected::CollectedError;
pub use print::print;
pub use relate::Meta;
pub use syntax::{Parameters, Said, Syntax};
#[cfg(feature = "repository")]
pub use syntax_rules::{StoredRules, check, check_forms, check_trees};
pub use view::plan::Layered;
/// A view's plan, its parts: for the tests.
#[cfg(feature = "inspect")]
pub use view::plan::{Condition, Layer, Why};
/// A view's checked template tree, as a renderer walks it.
#[cfg(feature = "markup")]
pub use view::{Attribute, Element, Event, Input, Node, Piece};
pub use written::{Comment, Note, Path, Point, Segment, Slot, Span, Written};

/// For tests only: how many characters of a site's reference name the
/// report relations compiled on this thread from now on, so a test can
/// make two sites meet. Twelve by default. It changes naming for every
/// compile on the thread until it is set again, and on wasm every test
/// runs on one thread, so a test that sets it sets it back, `12`, however
/// it ends; its worst outcome is a refusal of two sites named alike.
/// Only with the `inspect` feature.
#[cfg(feature = "inspect")]
pub fn name_sites_with(length: usize) {
    compile::SITE_LENGTH.with(|held| held.set(length));
}

/// For tests only: the compiler under [`check`](check()), with no branch and
/// nothing to wait for. It is what is left of a document once the rules about
/// syntax are done with it, and it still reads those a text defines by the
/// expander they replace. Only with the `inspect` feature.
#[cfg(feature = "inspect")]
pub mod compiler {
    pub use crate::check::{check, check_forms, check_trees};
}

/// For tests only: laying a rule on the overlay on this thread fails at
/// its write after `writes` more have been made, as a failing overlay
/// would; `None` lets every write through. Only with the `inspect`
/// feature, and the `repository` one the live driver is built with.
#[cfg(all(feature = "inspect", feature = "repository"))]
pub fn fail_laying_after(writes: Option<usize>) {
    live::FAIL_LAYING.with(|held| held.set(writes));
}

/// Reading the values in the rows a query gives ([`Query::values`], a
/// view's rows, a fold's): a row reported as one record is a composite
/// map keyed by its names, and the whole of a fold, a set or a list, a
/// composite list. These read one back without the composite's own
/// encoding of keys.
///
/// ```no_run
/// # fn main() -> Result<(), dialog_notation::Error> {
/// # let answered: dialog_corpus::Value = unimplemented!();
/// use dialog_notation::value;
///
/// if let Some(card) = value::record(&answered)? {
///     let title = card.get("title");
///     let tags = card.get("tags").map(value::list).transpose()?.flatten();
/// #   let _ = (title, tags);
/// }
/// # Ok(())
/// # }
/// ```
pub mod value {
    /// A record's entries, by name, in order.
    pub use crate::data::Entries as Record;
    /// The record a value is, when it is a composite map keyed by text
    /// with no key twice; `None` for any other value.
    pub use crate::data::entries as record;
    /// The members of the list or set a value is; `None` for any other
    /// value.
    pub use crate::data::items as list;
}

impl Error {
    /// That `form` applies `name`, which is no formula.
    pub(crate) fn unknown_formula(form: &str, name: &str) -> Error {
        use dialog_query::formula::name::renamed;
        let pick = name
            .strip_prefix("claim/")
            .map(|pick| format!("claim-{pick}"))
            .filter(|pick| phase::primitive::Selector::of(pick).is_some());
        let instead = match pick.or_else(|| renamed(name).map(str::to_string)) {
            Some(short) => format!("it is written `{short}`, short for `dialog/{short}`"),
            None => format!(
                "the formulas are {}",
                phase::primitive::CONSTRAINTS
                    .into_iter()
                    .filter(|name| ![compile::PARTITION, "starts-with"].contains(name))
                    .chain(compile::ENGINE_FORMULAS.iter().map(|(name, _)| *name))
                    .chain(["entity-from"])
                    .chain(compile::KEY_FORMULAS)
                    .chain(phase::primitive::RESOLVERS)
                    .map(|name| format!("`{name}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        };
        Error::UnknownFormula(form.into(), name.into(), instead)
    }

    /// The same error with every text it says passed through `say`: what
    /// puts a form the compiler rewrote back as its author wrote it.
    pub(crate) fn said(self, say: &dyn Fn(&str) -> String) -> Error {
        match self {
            Error::Read(a) => Error::Read(say(&a)),
            Error::StrayComma => Error::StrayComma,
            // A key is shown as written.
            Error::Unsaid(key) => Error::Unsaid(key),
            Error::UnknownSaid(key) => Error::UnknownSaid(key),
            Error::SaidType(key, takes, value) => Error::SaidType(key, takes, say(&value)),
            Error::SaidTwice(key) => Error::SaidTwice(key),
            Error::MisplacedSaid(key) => Error::MisplacedSaid(key),
            Error::NameWithin(name) => Error::NameWithin(name),
            Error::Unknown(a) => Error::Unknown(say(&a)),
            Error::Conditioned(fact, select) => Error::Conditioned(say(&fact), say(&select)),
            Error::SeveralUnless(written, each, both) => {
                Error::SeveralUnless(say(&written), say(&each), both.map(|both| say(&both)))
            }
            Error::Unshown(a, fact) => Error::Unshown(say(&a), fact.map(|fact| say(&fact))),
            Error::Lacking(a, keys) => Error::Lacking(say(&a), keys),
            Error::Beyond(a, keys, wider) => Error::Beyond(say(&a), keys, wider),
            // A relation is shown as it was written.
            Error::Undeclared(a) => Error::Undeclared(a),
            Error::Modified(a) => Error::Modified(a),
            Error::Unclaimed(a) => Error::Unclaimed(a),
            // The premise is shown as written.
            Error::ReadUnmarked(why) => Error::ReadUnmarked(why),
            Error::WritesUnmarked(why) => Error::WritesUnmarked(why),
            Error::OnlyOptional(a, b) => Error::OnlyOptional(a, b),
            Error::SharedOptional(a, b, c) => Error::SharedOptional(a, b, c),
            Error::WritesOptional(a, b, c) => Error::WritesOptional(a, b, c),
            // Both are shown as written.
            Error::MarksConstant(a, b) => Error::MarksConstant(a, b),
            Error::PartMissing(a, b, record) => {
                Error::PartMissing(say(&a), b, record.map(|record| say(&record)))
            }
            // The use and the claims are shown as written.
            Error::Unfitting(a, claims) => Error::Unfitting(a, claims),
            // The fact is shown as written.
            Error::Forged(a) => Error::Forged(a),
            Error::Concluded(a) => Error::Concluded(say(&a)),
            Error::Subjectless(a) => Error::Subjectless(a),
            Error::PlaceUnsaid(a, b) => Error::PlaceUnsaid(a, b),
            // The word is shown as written.
            Error::SizedFloat(a) => Error::SizedFloat(a),
            Error::Refused(a) => Error::Refused(say(&a)),
            Error::SetPattern(a, why) => Error::SetPattern(say(&a), why),
            // The parts are shown as written.
            Error::Collected(why) => Error::Collected(why),
            // The code is the author's, as written.
            Error::Coded(code, a) => Error::Coded(code, say(&a)),
            Error::Unplaced(a) => Error::Unplaced(say(&a)),
            Error::Sent(a) => Error::Sent(say(&a)),
            Error::UnknownLayer(a, layer) => Error::UnknownLayer(say(&a), layer),
            // The name is the author's, and what is said of it ours.
            Error::UnknownFormula(a, name, instead) => {
                Error::UnknownFormula(say(&a), name, instead)
            }
            // The field name is the head's, as written.
            Error::Unkeyed(a, label) => Error::Unkeyed(say(&a), label),
            Error::Unpositioned(a, key) => Error::Unpositioned(say(&a), say(&key)),
            Error::Unquoted(name) => Error::Unquoted(name),
            Error::Uncoloned(name) => Error::Uncoloned(name),
            Error::ListForChoice(list, choice) => Error::ListForChoice(say(&list), say(&choice)),
            Error::Cases(a) => Error::Cases(say(&a)),
            Error::ChoiceForValue(a) => Error::ChoiceForValue(say(&a)),
            Error::Unfolded(a) => Error::Unfolded(say(&a)),
            Error::Twofold(a, b) => Error::Twofold(say(&a), say(&b)),
            Error::Unsupported(a) => Error::Unsupported(say(&a)),
            Error::Inert(a) => Error::Inert(say(&a)),
            Error::Builtin(word, why) => Error::Builtin(word, say(&why)),
            Error::Unnamespaced(word, why) => Error::Unnamespaced(word, say(&why)),
            Error::BoundTwice(name, a, b) => Error::BoundTwice(name, say(&a), say(&b)),
            Error::Unsubstituted(name, a, b) => Error::Unsubstituted(name, say(&a), say(&b)),
            Error::Unmarked(head, name) => Error::Unmarked(say(&head), name),
            Error::Circular(name, through) => {
                Error::Circular(name, through.iter().map(|part| say(part)).collect())
            }
            Error::Shape(refused) => Error::Shape(refused.said(say)),
            Error::BlankInput(premise, part) => Error::BlankInput(say(&premise), part),
            Error::OwnFallback(premise, source) => Error::OwnFallback(say(&premise), source),
            Error::BuiltOfOptional(premise, cell, missing) => {
                Error::BuiltOfOptional(say(&premise), cell, missing)
            }
            Error::NegatedPattern(premise, instead) => {
                Error::NegatedPattern(say(&premise), instead)
            }
            // The trigger and the name are shown as written.
            Error::Untriggered(on) => Error::Untriggered(on),
            Error::EntryTrigger(on) => Error::EntryTrigger(on),
            Error::Unending(facts) => Error::Unending(facts),
            Error::Unread(attributes) => Error::Unread(attributes),
            Error::Unnamed(key, value) => Error::Unnamed(key, value),
            Error::Untriggerable(on) => Error::Untriggerable(on),
            Error::TwoMeanings(form, name) => Error::TwoMeanings(say(&form), name),
            Error::Ambiguous(on, attributes) => Error::Ambiguous(on, attributes),
            Error::PremisedWrite(form) => Error::PremisedWrite(say(&form)),
            Error::Bare(form, open) => Error::Bare(say(&form), open),
            Error::Retired(form, instead) => Error::Retired(form, instead),
            // The command, its field and the variable are shown as written.
            Error::Unfilled(a, b, c, d) => Error::Unfilled(a, b, c, d),
            Error::StarredView(relation) => Error::StarredView(relation),
            // The key, the read and the handler are shown as written.
            Error::EventKey(key, instead) => Error::EventKey(key, instead),
            Error::EventRead(read, instead) => Error::EventRead(read, instead),
            Error::Posted(name, claim) => Error::Posted(say(&name), say(&claim)),
            Error::Handler(handler, why) => Error::Handler(handler, why),
            Error::Unbuilt(form, what) => Error::Unbuilt(say(&form), what),
            Error::TypesNoRead(form, instead) => Error::TypesNoRead(say(&form), say(&instead)),
            // A reserved name is what the document or the tree wrote,
            // and is shown as it wrote it.
            Error::Reserved(a) => Error::Reserved(a),
            Error::DialogName(a) => Error::DialogName(a),
            Error::Clash(a, b, c) => Error::Clash(say(&a), say(&b), say(&c)),
            Error::Unsafe(a) => Error::Unsafe(say(&a)),
            Error::Unchecked(a) => Error::Unchecked(a),
            Error::Several(a, heads, c) => Error::Several(
                say(&a),
                heads.iter().map(|head| say(head)).collect(),
                say(&c),
            ),
            Error::Together(places, rules, why) => Error::Together(places, rules, say(&why)),
            Error::Unsettled(rule, why) => Error::Unsettled(rule, say(&why)),
            Error::Cycle(a, through) => {
                Error::Cycle(say(&a), through.iter().map(|part| say(part)).collect())
            }
            Error::Endless(endless) => Error::Endless(Box::new(Endless {
                form: say(&endless.form),
                past: say(&endless.past),
                through: endless.through.iter().map(|part| say(part)).collect(),
            })),
            Error::Mistyped(mistyped) => Error::Mistyped(Box::new(Mistyped {
                write: say(&mistyped.write),
                ..*mistyped
            })),
            Error::EventType(a, b, c) => Error::EventType(a, b, c),
            // A claim and the names a document wrote are shown as written.
            Error::Starred(a) => Error::Starred(a),
            Error::CollectionAttribute(a, b, c) => Error::CollectionAttribute(a, b, c),
            Error::AttributeDomain(a, b) => Error::AttributeDomain(a, b),
            Error::UnstarredPosition(a, b) => Error::UnstarredPosition(a, b),
            Error::SeveralWritten(a, b, instead) => Error::SeveralWritten(a, b, instead),
            Error::GathersOne(a, b, c) => Error::GathersOne(a, say(&b), say(&c)),
            Error::TwoWritten(a, b, c) => Error::TwoWritten(a, say(&b), say(&c)),
            Error::ElectsOne(form, relation, word) => Error::ElectsOne(say(&form), relation, word),
            Error::Unranked(a, b, c) => Error::Unranked(a, b, c),
            Error::NoCase(a, b, c) => Error::NoCase(say(&a), b, c),
            Error::RankedApart(a, b, c) => Error::RankedApart(say(&a), b, c),
            Error::ClaimLayer(a, b, c) => Error::ClaimLayer(a, b, c),
            Error::FormLayer(a, b) => Error::FormLayer(say(&a), b),
            Error::InNoLayer(relation, layer) => Error::InNoLayer(relation, layer),
            Error::BangClaim(a, b, c) => Error::BangClaim(a, b, c),
            Error::Unspelled(a, b) => Error::Unspelled(a, b),
            Error::Contested(name, claims) => Error::Contested(name, claims),
            Error::Misnamed(a, b) => Error::Misnamed(a, b),
            Error::Disjoint(a, b, c) => Error::Disjoint(a, b, c),
            Error::Unordered(a, b, c) => Error::Unordered(say(&a), say(&b), say(&c)),
            Error::Supplants(a, b) => Error::Supplants(a, b),
            Error::Overlapping(a, b, c) => Error::Overlapping(a, b, c),
            Error::ClaimlessConcept(a, b, c) => Error::ClaimlessConcept(say(&a), b, c),
            Error::ByName(a, b) => Error::ByName(a, b),
            Error::Uninstalls(a) => Error::Uninstalls(a),
            Error::NotInstalled(a) => Error::NotInstalled(a),
            // The attribute and Dialog-DB's reason are shown as written.
            Error::DialogOwned(a) => Error::DialogOwned(a),
            Error::Approves => Error::Approves,
            Error::Unkept(a, b) => Error::Unkept(a, b),
            Error::Derived(derived) => Error::Derived(Box::new(Derived {
                write: say(&derived.write),
                ..*derived
            })),
            Error::InvalidRelation(a) => Error::InvalidRelation(a),
            Error::Unlisted(unlisted) => Error::Unlisted(Box::new(Unlisted {
                write: say(&unlisted.write),
                ..*unlisted
            })),
        }
    }
}

/// A write whose value cannot be of its claim's type, as the check
/// refused it ([`Error::Mistyped`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mistyped {
    /// The write, as written.
    pub write: String,
    /// The variable written, `?n`.
    pub variable: String,
    /// The type the claim gives the value, `text`.
    pub declared: String,
    /// The type the premises read the variable as, `integer`.
    pub bound: String,
    /// Whether the write is a select's head that folds the value,
    /// `(?t :out/m (max ?v))`, said as a fold of the select's rows rather
    /// than a rule's write.
    pub folds: bool,
    /// Of a record written, whole or by a member that may be missing, what
    /// the write does that its claim does not take, why, and a way to have it
    /// taken; `None` of any other value.
    pub whole: Option<String>,
    /// Where a `coalesce` gives the value, which of its source and its
    /// fallback does not fit and how to have the write taken; where a premise
    /// in the primitive form reads it as any value, how to have it read by the
    /// claim's type. `None` of any other value.
    pub given: Option<String>,
}

impl Mistyped {
    /// The claim's type with its article, `an entity`, `a text`.
    fn a_declared(&self) -> String {
        let vowel = self
            .declared
            .chars()
            .next()
            .is_some_and(|first| "aeiou".contains(first));
        format!("{} {}", if vowel { "an" } else { "a" }, self.declared)
    }

    /// Whether both types are of numbers: a number of one is read as a
    /// number of the other, which may be another number.
    fn numbers(&self) -> bool {
        let number = |word: &str| crate::phase::claim::number(word);
        number(&self.bound) && number(&self.declared)
    }

    /// Whether no value is of both types as it is: of two types of an
    /// entity some values are, and of `any`, and of a record whose members
    /// are not known (`{}`) into one, it is not told.
    pub(crate) fn never(&self) -> bool {
        self.bound != "any"
            && !(self.bound == "{}" && self.declared.starts_with('{'))
            && self.shares().is_none()
    }

    /// The warning on a write that is taken though no value the definitions
    /// known of `concepts`, which it reads, bind is of the claim's type.
    pub(crate) fn unmet(&self, concepts: &str) -> String {
        let why = match self.numbers() {
            true => format!(
                "each is read as {}, which may be another number",
                self.a_declared()
            ),
            false => format!(
                "no {} is {}, so nothing is concluded from those definitions",
                self.bound,
                self.a_declared()
            ),
        };
        format!(
            "{} writes {}, which the definitions of {concepts} known here bind as {}, where its \
             concept takes {}: {why}; declare a concept for it, or define it with {}",
            self.write,
            self.variable,
            self.bound,
            self.declared,
            self.a_declared()
        )
    }

    /// The warning on a write into a claim that lists its cases, of a concept
    /// whose definitions known give `left`, cases it does not list, too.
    pub(crate) fn left_out(
        &self,
        concepts: &str,
        left: &std::collections::BTreeSet<&String>,
    ) -> String {
        let left: Vec<String> = left.iter().map(|case| format!(":{case}")).collect();
        format!(
            "{} writes {}, which the definitions of {concepts} known here bind as {}, where its \
             concept takes {}: {} is not concluded, as the concept does not list it",
            self.write,
            self.variable,
            self.bound,
            self.declared,
            left.join(" or ")
        )
    }

    /// What is said of the misfit, in the words of what was written: a
    /// write, or a select's head that folds.
    fn said(&self) -> String {
        if let Some(whole) = &self.whole {
            return format!("{} {whole}", self.write);
        }
        if let Some(given) = &self.given {
            return format!(
                "{} writes {}, where its concept takes {}: {given}",
                self.write, self.variable, self.declared
            );
        }
        // Where the claim takes some of the values read, they are read by a
        // claim of its type over the attribute they are read from. The
        // fact written is not named as a premise: an effect that reads what
        // it retracts takes away what is asserted there later (#1339).
        if !self.folds
            && let Some(why) = self.shares()
        {
            let read = match cases(&self.declared).is_some() {
                true => read_listed(&self.variable, &self.declared),
                false => format!(
                    "read {} through a concept of `{}` over the attribute it is read from",
                    self.variable, self.declared
                ),
            };
            return format!(
                "{} writes {}, which its premises read as {}, where its concept takes {}: {why}; \
                 {read}, or declare the concept's type",
                self.write, self.variable, self.bound, self.declared
            );
        }
        match self.folds {
            false => format!(
                "{} writes {}, which its premises read as {}, where its concept takes {}: {}; bind \
                 {} from {}, or declare the concept's type",
                self.write,
                self.variable,
                self.bound,
                self.declared,
                self.why(),
                self.variable,
                self.a_declared()
            ),
            true => format!(
                "{} folds {}, which the select's premises bind as {}, into a concept of {}: {}; \
                 bind {} as {}, or declare the concept's type",
                self.write,
                self.variable,
                self.bound,
                self.declared,
                self.fold_why(),
                self.variable,
                self.a_declared()
            ),
        }
    }

    /// Why a value of the type read need not be of the claim's, where some
    /// are: of a listing, a `keyword` and an `entity`, which share values.
    /// Of two listings, the cases the claim does not list. None where no
    /// value is of both.
    fn shares(&self) -> Option<String> {
        let entity = |word: &str| matches!(word, "entity" | "keyword");
        match (cases(&self.bound), cases(&self.declared)) {
            (Some(read), Some(listed)) => {
                if !read.iter().any(|case| listed.contains(case)) {
                    return None;
                }
                // Each case once, in the order the listing read has them.
                let mut other: Vec<String> = Vec::new();
                for case in read.iter().filter(|case| !listed.contains(case)) {
                    let case = format!("`{case}`");
                    if !other.contains(&case) {
                        other.push(case);
                    }
                }
                Some(format!(
                    "the concept does not list {}, which a value read so may be",
                    other.join(", ")
                ))
            }
            (None, Some(_)) if entity(&self.bound) => {
                Some("a value read so need not be a case the concept lists".to_string())
            }
            (None, None) if entity(&self.bound) && entity(&self.declared) => {
                Some(format!("a value read so need not be {}", self.a_declared()))
            }
            _ => None,
        }
    }

    /// [`why`](Self::why), said of a fold: what the select would answer.
    fn fold_why(&self) -> String {
        if let Some(why) = self.shares() {
            return why;
        }
        let number = |word: &str| crate::phase::claim::number(word);
        match number(&self.bound) && number(&self.declared) {
            true => format!("a value bound so is not {}", self.a_declared()),
            false => format!(
                "no {} is {}, so the select would answer nothing",
                self.bound,
                self.a_declared()
            ),
        }
    }

    /// Why the value does not fit: of two kinds, no value of one is of
    /// the other, so the rule would conclude nothing; of two number
    /// types, which share values (`5` is a natural and an integer), a
    /// value read so is not of the claim's type, though some are; and so of
    /// two types of an entity ([`shares`](Self::shares)).
    fn why(&self) -> String {
        if let Some(why) = self.shares() {
            return why;
        }
        match self.numbers() {
            true => format!("a value read so is not {}", self.a_declared()),
            false => format!(
                "no {} is {}, so the rule would conclude nothing",
                self.bound,
                self.a_declared()
            ),
        }
    }
}

/// What [`Error::ByName`] says of the retract of `name`, which `rules`
/// define.
fn by_name(name: &str, rules: &[String]) -> String {
    let refused = format!("`:{name}` names no one rule: a rule is uninstalled by its entity");
    match rules {
        [] => {
            format!(
                "{refused}, `(uninstall deduce:1:…)`, and a fact is retracted by its subject, relation and value"
            )
        }
        _ => {
            let each: Vec<String> = rules
                .iter()
                .map(|rule| format!("`(uninstall {rule})`"))
                .collect();
            format!(
                "{refused}, and what is known here of that name is uninstalled by {}",
                each.join(" and ")
            )
        }
    }
}

/// A write of a relation a view derives, or a concept no claim is declared
/// for ([`Error::Derived`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Derived {
    /// The write, as written.
    pub write: String,
    /// The relation written, `:todo/home`: the view's or the concept's name.
    pub relation: String,
    /// The relations the concept's body reads, each once, in the order
    /// it reads them: what a document writes instead. Empty where the
    /// concept's body is not known to this check.
    pub reads: Vec<String>,
}

/// How to say a second value of the relation of `key`, written without its
/// `@`, that has no star: one of the notation's own, with no namespace, is
/// said once of a form.
fn again(key: &str) -> String {
    if key.contains('/') {
        format!("a relation that holds several is starred, `@{key}* …, …`")
    } else {
        format!("write the form once for each `@{key}`")
    }
}

/// What [`Error::Derived`] says.
fn derived(derived: &Derived) -> String {
    let instead = match derived.reads.as_slice() {
        [] => "write the relations its body reads".to_string(),
        reads => format!(
            "write the relations it reads instead, {}",
            reads
                .iter()
                .map(|name| format!("`{name}`"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    };
    format!(
        "{} writes `{}`, which is only derived, and has no place for a fact: {instead}",
        derived.write, derived.relation
    )
}

/// A write of a listed type from a variable its premises read as a
/// wider type ([`Error::Unlisted`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unlisted {
    /// The write, as written.
    pub write: String,
    /// The variable written, `?l`.
    pub variable: String,
    /// The listing the claim gives the value, `#[:low :mid :high]`.
    pub listing: String,
    /// The type the premises read the variable as, `entity`.
    pub bound: String,
    /// The claim to write for the concept the variable is read through,
    /// `(concept :k/r :the domain.name/r :as {:a #[:done :todo]})`, where none is
    /// written and its definitions give cases the listing lists.
    pub claim: Option<String>,
    /// Where a `coalesce` gives the value, which of its source and its
    /// fallback need not be a case listed and how to have the write taken;
    /// `None` of any other value.
    pub given: Option<String>,
}

impl Unlisted {
    /// Whether no value the variable is read as is a case listed: a case
    /// written out that the listing does not list, or a listing with none of
    /// its cases. Of a wider type some values may be.
    pub(crate) fn never(&self) -> bool {
        match (cases(&self.bound), cases(&self.listing)) {
            (Some(read), Some(listed)) => !read.iter().any(|case| listed.contains(case)),
            _ => self.bound.starts_with(':'),
        }
    }

    /// What is said of the write.
    fn said(&self) -> String {
        match (&self.given, &self.claim) {
            (Some(given), None) => format!(
                "{} writes {}, where its concept takes one of {}: {given}",
                self.write, self.variable, self.listing
            ),
            _ => self.wider(),
        }
    }

    /// What is said of a value its premises read as a wider type.
    fn wider(&self) -> String {
        format!(
            "{} writes {}, which its premises read as {}, where its concept takes {}: a value of {} \
         need not be a case of {}, and its concept holds no other; {}",
            self.write,
            self.variable,
            self.bound,
            self.listing,
            self.bound,
            self.listing,
            self.remedy()
        )
    }

    /// How to have the write taken.
    fn remedy(&self) -> String {
        match &self.claim {
            Some(claim) => format!(
                "no concept says the type of the relation {} is read through: write one before its rule, \
                 `{claim}`{}",
                self.variable,
                crate::phase::claim::used_by(claim)
            ),
            None => read_listed(&self.variable, &self.listing),
        }
    }
}

/// The cases of a choice as it is printed, `#[:open :done]`.
fn cases(form: &str) -> Option<Vec<String>> {
    let cases = form.strip_prefix("#[")?.strip_suffix(']')?;
    Some(cases.split_whitespace().map(str::to_string).collect())
}

/// How to read `variable` as a case of `listing` alone: by its type, where a
/// premise reads it.
pub(crate) fn read_listed(variable: &str, listing: &str) -> String {
    format!("read {variable} as the cases where it is read, `({listing} {variable})`")
}

/// A form whose expansion does not end, as the expander refused it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Endless {
    /// The form that was to be rewritten once more.
    pub form: String,
    /// The bound it went past: so many steps, so deep, or so many parts.
    pub past: String,
    /// The definitions it was rewritten through, each by its pattern, in
    /// the order first met.
    pub through: Vec<String>,
}

/// The claim [`Error::Undeclared`] suggests for `relation`, as written,
/// `:grocery/done`: of the short name, and where it is written in full,
/// `:demo.grocery/done`, of the short name with the attribute in `:the`,
/// since a claim names a short relation.
/// What [`Error::DialogOwned`] says of `attribute`: a rule's body is
/// written with `deduce` or `induce`, any other attribute in the
/// author's own domain.
fn dialog_owned(attribute: &str) -> String {
    if attribute == compile::RULE_BODY {
        return format!(
            "`{attribute}` is Dialog-DB's own: it holds the body of a rule installed \
             through Dialog-DB, and a document writes no rule as a fact; write the rule with \
             `deduce` (or `induce`), and read `{attribute}` if you need it"
        );
    }
    if dialog_corpus::tree::is_answered(attribute) {
        return format!(
            "`{attribute}` is a command Dialog-DB answers: an `induce` invokes it, by the name \
             of its claim with a `!`, and nothing else writes it"
        );
    }
    format!(
        "`{attribute}` is Dialog-DB's own: an attribute under `dialog.` is the database's to \
         write, but for a layer's declaration, a command's status and a page's parameters; \
         read it, and write your own domain, `xyz.…`"
    )
}

/// How many claims or definitions a refusal lists: a peer may have written
/// any number of them.
const LISTED: usize = 8;

/// The lines that take back the claims a refused one cannot stand beside
/// ([`Error::Overlapping`]), each as a document writes it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TakingBack {
    /// Of the claims made before the document: they may stand anywhere in it.
    pub before: Vec<String>,
    /// Of the claims the document makes again: they do so in it alone.
    pub again: Vec<String>,
}

/// What [`Error::Overlapping`] says of the claims of `name`: `claims`, and the
/// lines that take back those that stand.
fn overlapping(name: &str, claims: &[String], taking_back: &TakingBack) -> String {
    let TakingBack { before, again } = taking_back;
    let claims = few(claims, " and as ");
    let mut instead = String::new();
    if !before.is_empty() {
        instead += &format!(
            ", or take back what was declared before, `{}`, once, in this text or in one before \
             it: the line is refused where that concept is out already",
            few(before, " ")
        );
    }
    if !again.is_empty() {
        instead += &format!(
            ", or keep the concept this text declares again and take it back, `{}`, in this text",
            few(again, " ")
        );
    }
    if before.is_empty() && again.is_empty() {
        instead += ", or leave one of them out of this text";
    }
    format!(
        "{name} is declared as {claims}, and a value written for one can be taken for the \
         other's, so no use could say which is meant: declare one of them under another name, or \
         as a type that shares no value with the other's{instead}"
    )
}

/// `all` joined by `between`, the first [`LISTED`] of more with how many
/// are left out.
fn few(all: &[String], between: &str) -> String {
    match all.len().checked_sub(LISTED) {
        None | Some(0) => all.join(between),
        Some(more) => format!("{}, and {more} more", all[..LISTED].join(between)),
    }
}

/// The claim to write for `relation`, as a use names it: a star says how many
/// values that use means, and is no part of a claim's name. Nor is the `!` a
/// command is sent with, and what one carries is its author's to say.
fn declaration(relation: &str) -> String {
    let (relation, kind) = match relation.strip_suffix('!') {
        Some(command) => (command, "{…}"),
        None => (relation, "text"),
    };
    let relation = relation.trim_end_matches('*');
    let name = relation.strip_prefix(':').unwrap_or(relation);
    match name.split_once('/') {
        Some((domain, rest)) if phase::claim::attribute_shape(name) => format!(
            "(concept :{}/{rest} :the {name} :as {kind})",
            domain.rsplit('.').next().unwrap_or(domain)
        ),
        _ => format!("(concept {relation} :the domain.name/name :as {kind})"),
    }
}

/// The relation `name` as it is named for every value: `:grocery/tag*`, and
/// of a command `:grocery/add*!`.
fn with_star(name: &str) -> String {
    match name.strip_suffix('!') {
        Some(name) => format!("{name}*!"),
        None => format!("{name}*"),
    }
}

/// What to write in place of a fact that gives one name several values
/// ([`Error::SeveralWritten`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Instead {
    /// The fact that keeps every value: `(?team :team/member* ?name)`.
    pub every: String,
    /// The head of a rule that picks one: `(?team :app/one (max ?name))`.
    pub one: String,
}

/// Why a document was not read, expanded or compiled.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    /// The text is not forms.
    #[error("cannot read: {0}")]
    Read(String),
    /// A comma where it is no blank and gives no value: between forms or
    /// among the parts of a call.
    #[error(
        "a comma stands between the values of a relation said of a form, `@doc/tag* :a, :b`, \
         and is a blank inside `[…]`, `{{…}}` and `#{{…}}`; among the parts of a call, and \
         between forms, write a space"
    )]
    StrayComma,
    /// A relation said of a form, its key as written without its `@`,
    /// that says nothing: no value follows it, or it has no name.
    #[error("`@{0}` says nothing: a relation is said of a form with its value, `@name :app/greet`")]
    Unsaid(String),
    /// A relation said of a form by a key with no namespace, as written
    /// without its `@`, that is not one of the two the notation has.
    #[error(
        "`@{0}` is no relation known: of those with no namespace there are `@name`, a keyword, \
         and `@description`, a text; one of your own is written as its concept names it, \
         `@doc/tag`"
    )]
    UnknownSaid(String),
    /// A relation the notation has, its key as written without its `@`,
    /// said with a value of another type: what it takes, and the value.
    #[error("`@{0}` takes {1}, and `{2}` is none")]
    SaidType(String, &'static str, String),
    /// A second value of a relation said of a form whose key, as written
    /// without its `@`, has no star.
    #[error(
        "`@{0}` is given a second value, and holds one: {advice}",
        advice = again(.0)
    )]
    SaidTwice(String),
    /// A relation, `@key` as written, that is said of no definition: it is
    /// among the parts of no form, its form is inside another, or its form
    /// gives nothing a store keeps under an entity: a write, a read, or a
    /// view kept as a shape.
    #[error(
        "`{0}` is said of no definition: a relation is written among the parts of the form it \
         is about, `(rule (deduce (?t :todo/card {{…}})) @name :todo/card …)`"
    )]
    MisplacedSaid(String),
    /// A rule given a name among its parts, `:name :app.todo/flip`, the
    /// name as written: a rule's name is no part of what it is, and is
    /// said of it, `@name :app.todo/flip`.
    #[error(
        "`:name {0}` is no part of a rule: what a rule is called is said of its form, a \
         keyword after `@name`, as in `(rule (?t :todo/toggle! {{}}) @name :app.todo/flip …)` \
         or `(deduce {{…}} @name :app.todo/overdue)`"
    )]
    NameWithin(String),
    /// No rule says what a form is.
    #[error("nothing says what {0} is")]
    Unknown(String),
    /// A `select` that begins with a premise that is no fact, given as
    /// written, `(?v = ?w)` or `(unless (?p :a/n _))`, with the select that
    /// says what each answer is, where a fact among its premises gives one.
    #[error(
        "a select says first what each answer is, and `{0}` is a condition: {first}",
        first = match .1 {
            Some(select) => format!("write `{select}`"),
            None => "write a record or a list, and a fact among the conditions, \
                     `(select {:value ?v} (?t :rel ?v) …)`".to_string(),
        }
    )]
    Unshown(String, Option<String>),
    /// A `select` of a fact with conditions after it, the fact as written,
    /// and the select that says what each answer is in its place.
    #[error(
        "a fact stands alone in a select, `(select {0})`, and shows the facts it matches. With \
         conditions after it, say first what each answer is: `{1}`"
    )]
    Conditioned(String, String),
    /// An `unless` of several facts, as written; an `unless` of each, which
    /// leaves out what one of them holds of; and, where one fact can say them
    /// all, the `unless` of that, which leaves out what all of them hold of.
    #[error(
        "{0} holds several facts, and an `unless` takes one. To leave out what any of them \
         holds of, write an `unless` for each, `{1}`. To leave out only what all of them hold \
         of, {both}",
        both = match .2 {
            Some(both) => format!("say them in one fact, `{both}`"),
            None => "conclude that in a rule of its own, `(rule (deduce (?x :app/found true)) …)`, \
                     and write `(unless (?x :app/found true))`".to_string(),
        }
    )]
    SeveralUnless(String, String, Option<String>),
    /// A form, the one given, leaves out what every rule that would take it
    /// needs: the keys, as written, `:note`.
    #[error("nothing says what {0} is without {1}: a rule of its word would take it with that")]
    Lacking(String, String),
    /// A form, the one given, says keys that no rule of its word takes, as
    /// written, `:note`; and the record of a rule's pattern that would take
    /// them, `{:item ?item ...}`.
    #[error(
        "{0} says {1}, which no rule of its word takes. To take any other key, end the record in \
         the rule's pattern with `...`, `{2}`"
    )]
    Beyond(String, String, String),
    /// A fact names a relation, the one given as written, `:grocery/done`,
    /// that no `claim` declares.
    #[error("{0} is a relation no concept declares: {instead}", instead = match .0.as_str() {
        ":syntax-form" => "it is what a rule about syntax reads while a text is expanded, \
                           `(rule … (?form :syntax-form `(app/greet ?who)))`, and nothing of it is \
                           stored"
            .to_string(),
        name => format!("declare it, `{}`", declaration(name)),
    })]
    Undeclared(String),
    /// `:in` or `:deduced`, the one given, where a relation is read: it
    /// stands after the one relation of a fact, and a fact of several
    /// takes none.
    #[error(
        "{0} says which claims of one relation a fact reads, `(?t :todo/done true {0} …)`, and a \
         fact of several relations takes none: write a fact for each relation. Under `unless` each \
         fact is one more that must not hold: for what must not hold together, conclude it by a \
         rule of its own and write that under `unless`"
    )]
    Modified(String),
    /// A relation the template of a macro names and its author claims nowhere:
    /// what it means where the macro is used would be up to each document.
    #[error(
        "the template names {0}, a relation no concept of the macro's author declares: declare it \
         beside the macro, `{claim}`. To use the relation of whoever uses the macro, take it as a \
         part of the form",
        claim = match .0.strip_suffix('!') {
            // A command is claimed without its `!`, by its fields.
            Some(command) => format!("(concept {command} :the domain.name/name :as {{:field text}})"),
            None => declaration(.0),
        }
    )]
    Unclaimed(String),
    /// A premise reads into a plain variable a relation whose claim says,
    /// by `(option …)`, that a subject may have no value of it
    /// ([`phase::optional`]).
    #[error("{0}")]
    ReadUnmarked(Box<phase::optional::Unmarked>),
    /// A record that a rule writes, sends or builds holds in a plain
    /// variable what only `(option …)` reads, so it may be missing
    /// ([`phase::optional`]).
    #[error("{0}")]
    WritesUnmarked(Box<phase::optional::Omitted>),
    /// A premise, the first, reads what may be missing of a variable, the
    /// second, that no other premise says anything of: it would hold of
    /// every subject there is.
    #[error(
        "{0} holds of every entity there is, with a value or with none, and nothing else says \
         which {1} is: write a variable there and a premise that holds of those meant, as in \
         `(?p :app/name _) (?p :app/nick (option ?nick))`"
    )]
    OnlyOptional(String, String),
    /// Which layer a variable is, the first as `:in ?layer`, only two
    /// premises say, which read the second and the third, each where it may
    /// be missing.
    #[error(
        "which layer `{0}` is, only the reads of {1} and of {2} say, and both may find nothing, \
         so it would go by which is read first: say it by another premise, as \
         `(?p :app/kept-in ?layer)` does, or write a variable for each"
    )]
    SharedOptional(String, String, String),
    /// What a rule or an assertion writes, the first, may be missing, and
    /// the claim of the relation or the member types it, the second,
    /// without `(option …)`. The third is what is written, unmarked.
    #[error(
        "`{0}` writes what may be missing where the concept, `{1}`, says that there is always a \
         value: declare it `(option {1})`, or write `{2}` where it is known to have one"
    )]
    WritesOptional(String, String, String),
    /// A text marks a constant as one that may be missing, the first, `(option
    /// "ad")`. The second is the constant.
    #[error(
        "`{0}`: `option` marks a variable that may be missing, and a constant can't be: write \
         `{1}`"
    )]
    MarksConstant(String, String),
    /// A list a rule writes, the first, has a part, the second, that may be
    /// missing and isn't its last. What stands behind it would stand in its
    /// place where it is missing. The third is the record to write instead,
    /// where each part has a name to stand under in one.
    #[error(
        "`{0}` lets `{1}` be missing before its end: where there is none, what stands behind it \
         would stand in its place. Write a record{record}, which leaves the member out, or write \
         `(option {1})` as the last part",
        record = .2.as_ref().map(|record| format!(", `{record}`")).unwrap_or_default()
    )]
    PartMissing(String, String, Option<String>),
    /// A use of a short name, the one given, fits none of the claims
    /// of that name, each given by its signature: a claim is its name
    /// and its signature, and the use's terms fit neither.
    #[error("{0} fits no concept of its name: {claims}", claims = few(.1, ", "))]
    Unfitting(String, Vec<String>),
    /// A handler built for a row that is not the command its rule built,
    /// the handler given as written: its entity is not the one its
    /// payload derives, or it writes into a layer other than `:channel`
    /// or through a selector other than `claim-one`. A handler changed
    /// after the rule built it is not sent under an entity, or into a
    /// layer, of the changer's choosing.
    #[error(
        "{0} is a send whose entity is not the one its relation and payload derive, or that is \
         no command: a send's entity is derived, `(:relation {{…}})`, and it writes into \
         `:channel` through `claim-one`"
    )]
    Forged(String),
    /// A deduction would hold a channel fact for as long as its premises hold.
    #[error(
        "{0} concludes a channel fact: a deduction holds while its premises hold, and a channel fact lasts one invocation"
    )]
    Concluded(String),
    /// A fact written with no entity, the fact given as written: a send
    /// where a rule retracts. A send writes; a rule reads a fact as a
    /// fact of its subject, and may leave the subject out.
    #[error(
        "{0} names no entity: a fact names the entity it is of, `(?e :relation value)`; a send, \
         `(:relation value)`, is written where a rule writes, in a handler or as data, the fact \
         of the entity its relation and value derive, and a rule reads a fact of its subject, \
         `(?e :relation value)`, or of any, `(:relation value)`"
    )]
    Subjectless(String),
    /// A fact asserted that names no entity and does not say where it goes, by
    /// a `!` or an `:in`: the fact as written, and its relation. Most likely a
    /// command whose `!` was forgotten, and it would be stored for good, of an
    /// entity made of what it says.
    #[error(
        "{0} names no entity and does not say where it goes: write `{1}!` to send it as a command, \
         name the channel or the layer it is for, `:in channel:outbox`, or write the entity it is \
         about, `(todo:1 {1} …)`"
    )]
    PlaceUnsaid(String, String),
    /// A sized float written where a type is, the word as written,
    /// `float32` or `float64`: there is one type of floats, `float`.
    #[error(
        "`{0}` is no type: a float has no size, so write `float`, which holds the number as it \
         is stored"
    )]
    SizedFloat(String),
    /// A form is understood and not allowed.
    #[error("{0}")]
    Refused(String),
    /// A set pattern, as written, whose parts do not say which of them
    /// holds a member: two that can hold one member with neither the
    /// more specific, a part written alone beside a run of the same, or
    /// two the check cannot tell apart. It is refused where the rule
    /// that holds it is written, by the engine's own check
    /// ([`dialog_query::SetPatternError`]).
    #[error("{0}: {1}")]
    SetPattern(String, dialog_query::SetPatternError),
    /// A rule uses a variable of `... PATTERN`, which holds what it took
    /// of each member, for something other than writing it back under
    /// `...` in what the rule concludes ([`CollectedError`]). It is
    /// refused where the rule is written.
    #[error("{0}")]
    Collected(CollectedError),
    /// A rule about syntax refused a form with the code its author chose,
    /// `(refusal ?part "why" :svg/unknown-element)`: the code, without its
    /// colon, `svg/unknown-element`, and what was said. A caller matches
    /// the code to tell one refusal of a macro from another.
    #[error("{1}")]
    Coded(String, String),
    /// A fact an `induce` asserts or retracts in the layer `_`, the fact
    /// given as written: `_` is any layer, which a read may take and a
    /// write cannot land in. A write lands in one exact layer.
    #[error(
        "{0} writes into the layer `_`, any layer, and a write lands in one: name a layer, \
         `:memory` or `:session`, or a variable a premise binds, `?layer`"
    )]
    Unplaced(String),
    /// A fact written with `!` that also names a layer, the fact as
    /// written. `(:todo/add! {…})` is shorthand for the claim `:todo/add`
    /// in the channel (R46), so `!` already says the layer.
    #[error(
        "{0} names its layer twice: `!` is `:in :channel`; write `(:name! …)` for the channel, \
         or the name without `!` and `:in`, `(:name … :in channel:outbox)`"
    )]
    Sent(String),
    /// A fact read or written in a layer named by a constant whose name
    /// says it is no layer, the fact as written and the name: a layer is
    /// `memory:`, `session:` or `channel:`, or a name under one of them
    /// (`memory:notes`, `session:tab`). Dialog-DB refuses a rule naming
    /// any other at install, so it is refused when the document is
    /// checked.
    #[error(
        "{0} names the layer {1}, which is no layer: a layer is `:memory`, `:session` or \
         `:channel`, or a name under one, `memory:notes`"
    )]
    UnknownLayer(String, String),
    /// A premise written as a formula, `(input name output)`, whose name is
    /// that of none: the premise as written, the name, and what to write
    /// instead. A name with no slash is short for the same name under
    /// `dialog/`, so `math-sum` is `dialog/math-sum`. A name with another
    /// namespace is the author's own, as is the spelling with a slash that
    /// releases before 0.6 had.
    #[error("{0} applies `{1}`, which is no formula: {2}")]
    UnknownFormula(String, String, String),
    /// A write of a keyed concept that binds no key: the form, and the
    /// field name of the head field that holds the key.
    #[error("{0} writes no key: a keyed collection is written at its key, `{1}:`")]
    Unkeyed(String, String),
    /// A member of a positional relation keyed by what is no position:
    /// a keyword, or text that is no fractional position. The form, and
    /// the key it was given.
    #[error(
        "{0} keys a member of a positional relation by {1}: a position is the text \
         `position` makes, `({{:member ?x :after \"\" :before \"\"}} position ?at)`, \
         or a variable bound to one"
    )]
    Unpositioned(String, String),
    /// A name where a value stands, `foo/bar`: a name refers to something, a
    /// relation, a formula or a constraint, and is no value of its own.
    #[error(
        "`{0}` is a name, not a value: a symbol has a quote before it, `'{0}`, an entity a \
         colon, `:{0}`, and text stands in quotes, `\"{0}\"`"
    )]
    Unquoted(String),
    /// A list of keywords where a type stands, `[:open :done]`: the list, and
    /// the choice to write, `#[:open :done]`.
    #[error("`{0}` is a list and no type: one of several values is written `{1}`")]
    ListForChoice(String, String),
    /// A choice of anything but keywords, `#[text natural]`, or of nothing.
    #[error("`{0}` is no choice: the cases in `#[…]` are keywords, one at least, `#[:open :done]`")]
    Cases(String),
    /// A choice where a value stands, `(?t :todo/state #[:open :done])`.
    #[error(
        "`{0}` is a type and no value: write one of the cases, or `({0} ?v)` where a premise \
         reads a value that is one of them"
    )]
    ChoiceForValue(String),
    /// A name where the claim says an entity stands, `foo/bar` for
    /// `:foo/bar`.
    #[error("`{0}` is a name, not a value: an entity has a colon before it, `:{0}`")]
    Uncoloned(String),
    /// A fold no field takes where a value stands: `(sum ?x)`, `(avg
    /// ?x)`, `(count-distinct ?x)`, `(list ?x)` or `(collect ?x)`, as
    /// written. A concept's field gathers `(distinct ?x)` or `(count ?x)`
    /// and elects `(max ?x)` or `(min ?x)`, and no other fold.
    #[error(
        "{0} is no fold a field takes: a field of a rule's head gathers the set of the values, \
         `(distinct ?x)`, or their count, `(count ?x)`, and elects one, `(max ?x)` or `(min ?x)`; \
         a sum or a mean is a formula over what a field holds"
    )]
    Unfolded(String),
    /// Two premises that name what they gather by one variable, `(?n = (count
    /// ?a))` and `(?n = (count ?b))`.
    #[error(
        "{1} names what it gathers as {0} does: give each a name of its own, `(?n = (count ?a))` \
         and `(?m = (count ?b))`, and compare them, `(?n = ?m)`"
    )]
    Twofold(String, String),
    /// A primitive form has no counterpart in Dialog-DB yet.
    #[error("not supported yet: {0}")]
    Unsupported(String),
    /// A document writes a name the build writes itself, the one given.
    #[error("{0} is a name the notation writes itself, and a document cannot")]
    Reserved(String),
    /// A claim or a concept named as Dialog's own relations are, with no
    /// namespace or under `dialog/`: the name as written.
    #[error(
        "{0} is a name of Dialog's own, one with no `/`, which is short for the same name under \
         `dialog/`: name yours in a namespace of your own, such as `:app/greeting`"
    )]
    DialogName(String),
    /// A write whose value is a variable its claim types with a listing,
    /// which its premises read only as a wider type: a case the listing
    /// does not list would be stored under the listed type. The write,
    /// the variable, the listing and the type the premises read.
    #[error("{}", .0.said())]
    Unlisted(Box<Unlisted>),
    /// A claim keeping its facts under a name Dialog-DB cannot keep as a
    /// relation, with Dialog-DB's own reason, as its validation of a
    /// relation gives it: `invalid relation "Xyz.t/name": domain must
    /// start with a lowercase letter`.
    #[error("{0}")]
    InvalidRelation(String),
    /// A write of an attribute under `dialog.` that Dialog-DB keeps for
    /// itself and refuses to commit, the attribute given: asserted or
    /// retracted, at the top level or in an `induce`'s head. Which ones
    /// is the engine's own predicate, `dialog_corpus::tree::is_reserved`,
    /// and a rule's body, `dialog.rule/source`, which a document writes
    /// with `deduce` or `induce` and never as a fact, so what the check
    /// accepts the commit takes. A claim over one, and a read of it, are
    /// taken.
    #[error("{}", dialog_owned(.0))]
    DialogOwned(String),
    /// A rule that names the approval of two rules about syntax,
    /// `:syntax-approved-with*`, where it would give it: in what it
    /// concludes or writes, or, for a rule about syntax, anywhere. A
    /// member approves two rules, with an `assert` written out.
    #[error(
        "`:syntax-approved-with*` says that a member approved two rules together, and no rule \
         says it: write it yourself, `(assert (deduce:… :syntax-approved-with* deduce:…))`"
    )]
    Approves,
    /// A rule whose stored body reads back as another rule, or as none, which
    /// a branch would set aside: the rule, and what its body reads back as.
    /// It is a fault of Dialog-DB's and not of the author's, refused here
    /// since a commit would refuse it.
    #[error(
        "the rule {0} cannot be stored: its body reads back as {1}, and a branch would set it \
         aside. This is a fault of Dialog-DB's; writing the rule another way may avoid it"
    )]
    Unkept(String, String),
    /// A write of a relation a concept derives, `(assert (todo:1
    /// :todo/home {:name "Away"}))`: a concept is read, never written,
    /// as a relation a Datalog rule derives or a SQL view that is not
    /// updatable. The write is refused at the check, naming the concept
    /// by its relation and the relations its body reads, which are what a document
    /// writes. Writing through a concept may be added later; refusing it
    /// later would break documents that relied on it.
    #[error("{}", derived(.0))]
    Derived(Box<Derived>),
    /// Two sites would derive into one relation, the one named, each
    /// said as its form where it is known. What is shown names the sites,
    /// not the relation, which is the notation's own.
    #[error("{1} and {2} would derive into one relation and answer as one: write one apart")]
    Clash(String, String, String),
    /// A view's template lets data reach script, at the part given: an
    /// element that runs what it holds, an inline handler, or a URL a
    /// variable writes whole.
    #[error("{0}: a value of a row could reach script there")]
    Unsafe(String),
    /// A template of the display given was read with no policy of its
    /// renderer: no template is read unchecked. An embedder that renders
    /// HTML gives the analyzer `dialog_html::policies()`, and a renderer
    /// of another display its own (`view::policy`).
    #[error(
        "a `{0}` view is read only under its renderer's policy, and the analyzer was given none \
         for `{0}`: give it the renderer's, `Analyzer::new()?.with_policies(dialog_html::policies())`"
    )]
    Unchecked(String),
    /// A call fits several definitions of one name, the heads given,
    /// because it leaves what tells them apart open: the call, the
    /// heads, and what to write in the call to choose one. A query has
    /// one body, and one call ranging over several definitions, chosen
    /// per row, is not built (the maintainer, 2026-12-02: open).
    #[error("{0} fits more than one definition, {heads}: {2}", heads = few(.1, " and "))]
    Several(String, Vec<String>, String),
    /// Rules about syntax that are each fine cannot be evaluated together:
    /// the places of those rules among the forms they were read from, what
    /// each is called, and why. Without any one of them the others can be.
    #[error(
        "the rules {rules} cannot be evaluated together: {2}",
        rules = .0
            .iter()
            .zip(.1)
            .map(|(place, rule)| format!("`{rule}` (form {})", place + 1))
            .collect::<Vec<_>>()
            .join(" and ")
    )]
    Together(Vec<usize>, Vec<String>, String),
    /// A rule about syntax with which a recursion about the forms of the
    /// document makes values without end, by the entity it is known by, and
    /// what the engine says of it.
    #[error("the rule {0} about syntax does not end: {1}")]
    Unsettled(dialog_query::Entity, String),
    /// A form expands to itself again, through the definitions named,
    /// each by its pattern: its expansion would never end.
    #[error("{form} expands to itself again, through {through}", form = .0, through = .1.join(", then "))]
    Cycle(String, Vec<String>),
    /// A form is still expanding past a bound the expander keeps.
    #[error("{} exceeds {}, through {}", .0.form, .0.past, .0.through.join(", then "))]
    Endless(Box<Endless>),
    /// A write whose value, or a collection's key, is a variable its
    /// premises read as a type of which no value is of the type the
    /// claim gives it: the write as written, the variable, the claim's
    /// type and the type the premises read.
    #[error("{}", .0.said())]
    Mistyped(Box<Mistyped>),
    /// A handler that fills a command's field with what the page reads
    /// off the event, where the field's type holds no such value: the
    /// handler, its field and the read; what the page reads; the field's
    /// type.
    #[error(
        "{0}, which the page reads as {1}, where the command takes {2}: a page reads text, \
         numbers and booleans off an event, never an entity; give an entity from the view's \
         premises, `:item ?todo` with `?todo` read in the view, as the layered todo's handlers \
         do, or declare the field a type the page reads"
    )]
    EventType(String, String, String),
    /// A claim that keeps its facts under an attribute ending in `*`, the
    /// one given: the star is the short name's, and says how many values
    /// a subject holds; the attribute is kept without it.
    #[error(
        "`:the` {0} ends in `*`: the star belongs to the short name where it is used, `(?t :todo/tag* ?tag)`, and \
         the attribute its facts are kept under is written without it, `:app.todo/tag`"
    )]
    Starred(String),
    /// A collection claim whose `:the` is an attribute, the claim and
    /// what it said, where a collection's entries are kept under
    /// `<domain>/<key>` and its claim names the domain: the domain it
    /// meant is the third.
    #[error(
        "{0} keeps a collection under the attribute {1}: a collection's entries are each kept \
         under `<domain>/<key>`, so `:the` names the domain, {2}"
    )]
    CollectionAttribute(String, String, String),
    /// A claim that is no collection whose `:the` is a bare domain, the
    /// claim and the domain: its facts are kept under one attribute.
    #[error(
        "{0} keeps its facts under the domain {1}: a domain alone is a collection's, \
         `(concept :list/item :the app.list.item :as {{text entity}})`; any other concept names the \
         attribute its facts are kept under, a domain and a name, `:app.todo/title`"
    )]
    AttributeDomain(String, String),
    /// A positional collection used without the star, the name used and the
    /// one to use: a position holds every member written at it.
    #[error(
        "{0} is a positional collection, and a position holds every member written at it, so \
         none of them is the last: say `*` where it is used, {1}"
    )]
    UnstarredPosition(String, String),
    /// A rule that writes a variable its conditions may give it several values
    /// of under a name with no star, which says one: the name and the variable.
    #[error(
        "?{1} can take several values each time this rule runs, and {0} is written as one. To keep \
         each of them, write {every}. To keep one, read ?{1} of one entity by a name with no `*`, \
         or, where it has an order, have a rule of its own pick it, \
         `(rule (deduce {one}) …)`, and write what that concludes",
        every = .2.every,
        one = .2.one
    )]
    SeveralWritten(String, String, Box<Instead>),
    /// A head that gathers what it can find one value of alone: the word, what
    /// it gathers, and the condition that finds it with its star, empty where no
    /// condition reads it.
    #[error(
        "{gather} gathers one value at most: what it gathers is read by a name with no `*`, which \
         gives one value for each thing the head is of{star}. Where one is meant, write {one} in its place",
        gather = match .0.as_str() {
            crate::primitive::LIST => format!("(list {} :by …)", .1),
            word => format!("({word} {})", .1),
        },
        one = match .0.as_str() {
            crate::primitive::LIST => format!("[{}]", .1),
            _ => .1.clone(),
        },
        star = match .2.is_empty() {
            true => String::new(),
            false => format!(". To gather each of them, write {}", .2),
        }
    )]
    GathersOne(String, String, String),
    /// A rule, or a document, that says two values of one entity under a name
    /// with no star, which says one: the name and the two. What a rule writes and what a document writes is written at
    /// once, so neither is the later.
    #[error(
        "{0} is written as one value, and two are written of one entity, {1} and {2}: write \
         {star} in both{heard} to keep both, or leave one out",
        star = with_star(.0),
        heard = match .0.ends_with('!') {
            true => ", and in the rules that hear it,",
            false => "",
        }
    )]
    TwoWritten(String, String, String),
    /// A premise that elects, `(?t :todo/rank (max ?r))`, of a relation
    /// used with no star: the read is of the last value alone, so there
    /// is nothing to elect among, and the election would count a value a
    /// concurrent write lost to the relation's own. Read `:in _` it is
    /// refused alike: the greatest of the layers' values is elected in a
    /// concept's head. The premise as written, the relation and the
    /// electing word.
    #[error(
        "{0} elects by `{2}` where {1} has no star, and so reads the last value alone: take the \
         `{2}` away and keep the rest as it is, or read every value, `{claim}*`. \
         The `{2}` of its values in several layers is elected in a head, `(rule (deduce (?e :my/pick \
         {{:v ({2} ?v)}})) (?e {claim} ?v :in ?layer))`",
        claim = .1.trim_end_matches('!')
    )]
    ElectsOne(String, String, String),
    /// A choice ranked where no order of its cases is known: the concept is
    /// stored without one, or two orders of it are stored. What ranks, `(max
    /// ?p)` or `(?p > :low)`, the variable and the choice.
    #[error(
        "`{0}` ranks {1} by the order the cases of its choice are written in, and for {2} this \
         space holds no order, or more than one: write the concept again with its cases from the \
         least to the greatest, or write them where {1} is read, `{2}` in that order"
    )]
    Unranked(String, String, String),
    /// A choice compared with what is none of its cases, `(?p > :hgih)`: the
    /// comparison, the case and the choice.
    #[error("{0} compares a case of {2} with {1}, which is none of them")]
    NoCase(String, String, String),
    /// Two choices compared, or one concept written twice, that don't rank
    /// their cases alike: what was written and the two choices.
    #[error(
        "{0} holds to two orders, {1} and {2}: write the same cases in the same order, or the \
         cases of one among those of the other"
    )]
    RankedApart(String, String, String),
    /// A view whose head's relation is starred: a page is one tree a
    /// subject, so a view's relation holds one. A tree a subject holds
    /// several of is a concept or a rule whose head holds the tree.
    #[error(
        "{0} is starred, and a view's relation holds one page a subject: name it without the \
         star, or write a rule whose head holds the tree, which holds every one"
    )]
    StarredView(String),
    /// An event handler's key not spelled as HTML spells it, `:on/click`,
    /// `:on-click` or `:onClick`: the key as written, and the key to
    /// write, `:onclick` (`design/views/event-bindings.md`, §1). A page
    /// fires no event of the kind such a key would bind.
    #[error("{0} is no event key: a handler is written under the key HTML gives the event, `{1}`")]
    EventKey(String, String),
    /// A field of a handler that reads what a page does not give of an
    /// event: the handler's key, the field and the path as written, and
    /// what to write instead (`design/views/event-bindings.md`, §2).
    #[error("{0}: {1}")]
    EventRead(String, String),
    /// A handler the notation does not take: the handler as written, and
    /// why, saying what to write instead. An options map with no
    /// `:assert` or with a key it does not know, and a handler in markup
    /// no view holds, which nothing would ever bind.
    #[error("{0}: {1}")]
    Handler(String, String),
    /// A spelling the design records and this release does not build,
    /// refused where it is written rather than read as something else:
    /// the form, and what it is. A ranked sentinel in a concept's head,
    /// `(#[:draft :published] ?state)` (A2 of
    /// `design/notation-integration.md` §3), and a layer elected by a
    /// variant of its own, `:in (max ?layer)`.
    #[error("{0} is {1}, which is not built")]
    Unbuilt(String, String),
    /// A listing or a record at a variable in what is written, `(rule (deduce (?t :out/v
    /// (#[:done :todo] ?v))) …)`, or in a view's markup: it says which
    /// values are read, and a write reads nothing. The type as written, and what
    /// to write instead.
    #[error("{0} says what a value is read as, and nothing is read where it stands: {1}")]
    TypesNoRead(String, String),
    /// A claim that says a layer, `(concept :x/y … :in :session)`: a claim
    /// says no layer (R46–R48;
    /// decision A', taken by agents 2026-12-20, to confirm). The claim
    /// as written, the layer, and the claim's name.
    #[error(
        "{0} says `:in {1}`: a concept says no layer. Write `:in {1}` on the facts of {2} that \
         read and write it there, `(?e {2} ?v :in {1})`; a fact naming no layer is written \
         into the primary and read there"
    )]
    ClaimLayer(String, String, String),
    /// A fact in a rule about syntax that names a layer other than
    /// `:memory`, `(?form :syntax-form ?tree :in :session)`: the fact and
    /// the layer, as written.
    #[error(
        "{0} says `:in {1}`: a form being compiled is in `:memory` only, with all that rules \
         about syntax say of it. Write `:in :memory`, or leave `:in` out"
    )]
    FormLayer(String, String),
    /// A read `:in` a layer of a relation only a view concludes,
    /// `(?t :todo/item ?o :in :session)`: what a view concludes is in the
    /// primary. The relation and the layer, as written.
    #[error(
        "{0} holds only what a view concludes, which is in :memory, so no read of \
         it `:in {1}` finds any: write `:in {1}` on the premises of its definition, and read \
         {0} with no `:in`"
    )]
    InNoLayer(String, String),
    /// A claim declared under a `!` name, `(concept :demo/go! …)`: a
    /// claim is declared by its plain name, and `!` is the channel it is
    /// sent in (R46; taken by agents 2026-12-20, to confirm). The claim as
    /// written, the name, and the plain name to declare instead.
    #[error(
        "{0} declares {1}: a concept is declared by its plain name, `{2}`, and sent in the \
         channel by its `!` name, `({1} …)`"
    )]
    BangClaim(String, String, String),
    /// A name a claim declares, its relation's or a member's of its record,
    /// `:t/Todo` or `:tags*`, that is not spelled as a declared name is
    /// ([`unspelled`](crate::syntax::unspelled)). The name, and why.
    #[error("{0} is no name to declare: {1}")]
    Unspelled(String, String),
    /// A name the document uses and does not claim, which the claims a
    /// database holds under it, with those the analyzer has been told,
    /// leave open: two of one type keep their facts under different
    /// relations, one relation is claimed both one value a subject and
    /// many, or the use fits two claims, `(text ?x)` one of `text` and one
    /// of `any`. The name as written, and those claims, each as the document
    /// would write it to say which it means.
    #[error(
        "{0} is declared in more than one way, and nothing here tells which is meant: write the \
         concept it means in this document, one of {claims}", claims = few(.1, " or ")
    )]
    Contested(String, Vec<String>),
    /// A relation no claim declares, the one given as written, where a
    /// claim declares the name it differs from by a trailing `!` or `*`,
    /// the second given.
    #[error("{0} is a relation no concept declares; {1} is declared: write {1}")]
    Misnamed(String, String),
    /// A member of a concept, or a variable, that its premises read by
    /// listings with no case in common, so that it can hold no value: the
    /// head as written, or a read of the variable, the member or the
    /// variable, and the listings, in one order whatever order the
    /// premises are in.
    #[error(
        "{0} gives {1} a value its premises read as {read}: no case is in all of them, so there \
         is no such value and nothing would be answered",
        read = .2.join(" and as ")
    )]
    Disjoint(String, String, Vec<String>),
    /// A comparison of two values of which none is ever before or after the
    /// other: the comparison, and what each side is.
    #[error(
        "{0} never holds: {1} and {2}, and only two numbers, two texts, two entities, two \
         symbols or two bytes are before or after one another"
    )]
    Unordered(String, String, String),
    /// A concept of a name no claim declares: the form, the name, and the
    /// type its body gives the relation, for the claim to write. The claim
    /// says where facts of the relation are kept; the concept only adds
    /// what it concludes.
    #[error(
        "{0} concludes `:{1}`, a relation no concept declares: declare it, `{claim}`{used}",
        claim = crate::phase::claim::to_declare(.1, .2),
        used = crate::phase::claim::used_by(&crate::phase::claim::to_declare(.1, .2))
    )]
    ClaimlessConcept(String, String, String),
    /// A claim that would take the place of the one a view or a concept has for
    /// its name: the claim as written, and the relation. What was concluded or
    /// written under the relation would stop being read by the name.
    #[error(
        "{0} would take the place of the concept a rule for {1} gave it: what reads {1} would \
         stop reading what that rule concluded or what was written under its concept; give the \
         concept another name, or uninstall the rules for {1} and write the concept and then the \
         rules, in one text or in two, and any rule that reads {1} after them"
    )]
    Supplants(String, String),
    /// Claims of one name where a value written for one can be taken for
    /// another's, as `1` is a `natural` and an `integer`, so that no use could
    /// say which it is of: the name; the claims, each as a document writes it,
    /// sorted; and the lines that take back those that stand. Claims whose types share no value stand
    /// beside each other, and a typed use tells them apart.
    #[error("{}", overlapping(.0, .1, .2))]
    Overlapping(String, Vec<String>, Box<TakingBack>),
    /// A retract or uninstall of a name alone, `(uninstall :todo/open)`: the name, and the
    /// entities of the rules known here that define it, sorted. A rule is
    /// uninstalled by its entity: a name may be defined by several, some of
    /// them other writers'.
    #[error("{}", by_name(.0, .1))]
    ByName(String, Vec<String>),
    /// A retract of a definition, by its entity or by the form of an effect,
    /// as written: `retract` takes facts alone.
    #[error(
        "`(retract {0})` says no fact: a fact is retracted by its subject, relation and value, \
         and a definition is taken out by its entity, `(uninstall deduce:1:…)`"
    )]
    Uninstalls(String),
    /// An uninstall of an entity no definition in force is stored under.
    /// Raised where the document is applied, and nothing of it is.
    #[error(
        "`(uninstall {0})` finds no definition in force under that entity here, so nothing of \
         this document is applied"
    )]
    NotInstalled(String),
    /// A handler that sends a command's required field from a variable
    /// the view reads only under `(option …)`, which a row may hold no
    /// value of: the event's kind, the command, the field and the
    /// variable.
    #[error(
        ":on{0} sends :{1} with :{2} ?{3}, and ?{3} is read optional, so a row may hold no value \
         of it, where the command declares :{2} required: write the handler as `(option (:{1} …))`, \
         bound only where ?{3} has a value, or declare :{2} `(option …)` and send `(option ?{3})`"
    )]
    Unfilled(String, String, String, String),
    /// An event's handler that posts nothing and says nothing the page
    /// does with the event, the handler as written, `:on/dragover {}` or
    /// `:on/dragover {:prevent-default false}`: it would bind an event
    /// that does nothing.
    #[error(
        "{0}: a handler posting nothing says what the page does with the event, \
         `{{:prevent-default true}}`; one that posts holds its send under `:assert`"
    )]
    Inert(String),
    /// A word a built-in macro expands, or would, taken by something
    /// else that expands it: the word, and why. A host's macro for a word
    /// of Dialog's own, or a built-in macro already
    /// registered expands (`Analyzer::with_macro`); a document's rule
    /// about syntax for a built-in macro's word. The macro is tried first,
    /// so the other would never apply.
    #[error("{1}")]
    Builtin(String, String),
    /// A macro word without a namespace defined outside the dialog core,
    /// `(?f :syntax-form `(toggle …))`: the word, and why. A word without a
    /// namespace is the core's, the written forms of the notation among them,
    /// and a document's macro carries a namespace, `app/toggle`.
    #[error("{1}")]
    Unnamespaced(String, String),
    /// A head field bound by more than one `=` among a concept's
    /// premises, one of them to a list written out, `(?h = [:h1 …]) (?h
    /// = [:h2 …])`, or bound to a list and equated to a variable the
    /// list holds, `(?h = [:h1 ?t]) (?h = ?t)`, which would make a list
    /// hold itself: the variable and the first two bindings as written.
    /// A field of a head holds one value, and the list is put wherever
    /// the variable is written ([`Error::Unsubstituted`]), so which one
    /// it holds would depend on the order they are written in.
    #[error(
        "?{0} is bound twice, by {1} and by {2}: a field of a head holds one value, so bind it \
         once"
    )]
    BoundTwice(String, String, String),
    /// A head field bound by `=` to a list written out, `(?h = [:h1
    /// ?t])`, read by a premise where the list cannot be put in its
    /// place: the variable, the binding and the premise, as written. The
    /// list is put wherever the variable is written, in the head, a
    /// fact's value, another `=` and under `unless`; anywhere else the
    /// premise would read a variable nothing binds.
    #[error(
        "?{0} is bound to a list by {1}, and {2} reads it where the list cannot stand: the \
         list is put wherever ?{0} is written, in the head, in a fact's value, in another `=` \
         and under `unless`, so read it there, or bind a variable of its own, `(?g = ?{0})`"
    )]
    Unsubstituted(String, String, String),
    /// A view of `view/html` whose head holds a variable no premise binds
    /// to markup, `(view/html (?p :app/page ?h) (?h = "x"))`: the head as
    /// written and the variable. Bound by nothing, to a value or another
    /// variable, or only under `unless`, the view is a query that draws
    /// nothing.
    #[error(
        "{0} holds ?{1}, which no premise binds to markup: a view's head holds its markup, \
         `(view/html (?p :todo/page [:main …]) premise…)`, or a variable one `=` among its \
         premises binds to it, `(?{1} = [:main …])`, or another view's, read as \
         `(?p :todo/list ?{1})`, outside any `unless`"
    )]
    Unmarked(String, String),
    /// A variable bound by `=` to a list written out that holds another
    /// variable a list is bound to, which holds the first again, `(?h =
    /// [:h1 ?x]) (?x = [:b ?h])`: the variable, and the bindings it is
    /// held again through, as written. No value holds itself, so the
    /// premises would match nothing.
    #[error(
        "?{0} is bound to a list that holds ?{0} again, through {through}: no value holds \
         itself, so nothing would match; bind one of them to a value of its own",
        through = .1.join(" and ")
    )]
    Circular(String, Vec<String>),
    /// A premise with a `_` where it needs a value, `(?a > _)`: the premise
    /// as written, and which part of it the `_` is. No premise gives `_` a
    /// value, so this one could never be asked.
    #[error(
        "{0} can never be asked: it needs a value for {1}, and a blank has none; write a value \
         there, or a variable that a premise binds"
    )]
    BlankInput(String, String),
    /// A `coalesce` whose fallback is its own source, by the same variable or
    /// by one an `=` makes equal: the premise as written, and its source. The
    /// fallback has a value where the source has one and none where it has
    /// none, so it never stands in for it.
    #[error(
        "{0} has its own value as its default, by the same variable or one an `=` makes equal \
         to it: `?{1}` can never stand in for `?{1}`; write a value as the `:default`, or a \
         variable that another premise binds, or leave the `coalesce` out and use `?{1}`"
    )]
    OwnFallback(String, String),
    /// A `coalesce` whose source or fallback is a list, a map or a set of a
    /// variable that may have no value: the premise as written, the cell, and
    /// the variable. Where it has none the list is not there to be given.
    #[error(
        "{0} builds its `:{1}` of `?{2}`, which may have no value, and there is no such value \
         then: give it one first, by a `coalesce` whose `:value` is `?{2}` alone, and build of \
         what that gives; or keep only the rows that have one, by a premise of its type, as in \
         `(text ?{2})`; under a key of a map, `(option ?{2})` leaves the entry out"
    )]
    BuiltOfOptional(String, String, String),
    /// A premise under `unless` that takes a value apart, `(unless (?i
    /// :grocery/shop {:name "Corner"}))`, in a rule: the premise as written,
    /// and how to say it.
    #[error("{0} takes a value apart, which a rule can't do under `unless` yet. {1}")]
    NegatedPattern(String, String),
    /// The `:on` of a rule that writes, as written, that no premise under its
    /// `:when` reads: the premises are checked when a fact of it comes to
    /// hold, so one of them reads it.
    #[error(
        "`:on` names {0}, and no premise under `:when` reads it: it names relations that the \
         premises read, `(rule (?t :todo/toggle! {{}}) @name :app.todo/flip …)`"
    )]
    Untriggered(String),
    /// An effect's trigger, its `:on` as written, that its premises read
    /// an entry of, `(?x :m/k* {"p" ?v})`, whether it names the collection
    /// or the entry in full, `:app.m.k/p`. The notation writes no effect
    /// that fires on an entry yet. One stored by another writer with the
    /// name of a single entry as its trigger is read, and fires on it.
    #[error(
        "`:on` cannot name an entry of a collection yet, and `{0}` is one: write the rule \
         without it, `(induce {{:when #{{(?x :todo/tags* {{\"home\" ?v}})}} :assert \
         #{{(?x :todo/home ?v)}}}})`, whose premises are checked on \
         a write of any relation they read"
    )]
    EntryTrigger(String),
    /// An effect that does not end what it acts on, with the facts it acted
    /// on: once the commit that installs it has settled, everything it reads
    /// holds as before, so it would act on them again for good. It ends a
    /// match by retracting a fact it reads, or by an `unless` its own write
    /// meets. A command ends by itself.
    #[error(
        "this rule acted on {0}, and everything it reads holds as before: it would act again \
         for good. Have it retract a fact it reads, `(retract (?m :app/inbox ?text))`, or say \
         when nothing is left to do, `(unless (?m :app/queued _))`. If a fact should \
         hold only while others do, write `deduce` in place of `assert`, `(rule (deduce FACT) \
         condition…)`"
    )]
    Unending(String),
    /// An effect's `:on` that names no relation, or a `:name` of a `deduce`
    /// that is no keyword: the key and the value, as written. An effect
    /// fires on a relation, `domain/name`.
    #[error(
        "`:{0} {1}` names no relation: `:on` names one the rule reads, `:on :app.todo/toggle`, \
         and a `deduce` is named by the one it derives into"
    )]
    Unnamed(String, String),
    /// Attributes written on a form, beside its facts, that nothing reads
    /// there, `(assert (todo:1 :todo/title "milk") :in :session)` or
    /// `(induce {:when … :assert … :in :session})`: their names, `:in`, in
    /// order. A rule that writes fires on its `:on`; a write is no rule, and
    /// a fact's layer is part of the fact.
    #[error(
        "{attributes} is written on a form, beside its facts, where nothing reads it: a layer \
         is written inside the fact, `(assert (todo:1 :todo/title \"milk\" :in :session))`, \
         and what a form itself takes is a `:description` that is text and, where it is a \
         rule that writes, an `:on`",
        attributes = .0.join(" and ")
    )]
    Unread(Vec<String>),
    /// A `deduce` written with `:on`, the value given as written: a
    /// deduction holds while its premises do, whatever is written. The
    /// premises of an `induce` are checked on a write of the relations it
    /// names.
    #[error(
        "`:on {0}` is written on a `deduce`, which holds while its premises do and takes no `:on`: \
         leave it out"
    )]
    Untriggerable(String),
    /// A short name of an effect's trigger that names several attributes:
    /// the name as written and the attributes, each `:domain/name`. An
    /// `induce`'s `:on` whose premises read it as two claims. It
    /// names one attribute, so it is written in full.
    #[error(
        "{0} names {attributes}: `:on` names one attribute, so write the one meant in full",
        attributes = .1.join(" and ")
    )]
    Ambiguous(String, Vec<String>),
    /// A command a page posts, in markup a macro wrote, that the document does
    /// not claim as the author of the macro does, or claims otherwise too, and
    /// the author's claim.
    #[error(
        "the page posts `{0}`, which this document has to declare as the author of the macro does, \
         and in no other way: what a page posts is read later by the concepts of the document. Write \
         the author's here too, `{1}`. Where this document declares `{0}` as another command, call \
         that one by another name, or have the macro take the command as a part of its form"
    )]
    Posted(String, String),
    /// A form a macro made, as the rules about it read it, and a short name
    /// it holds twice: as the macro's author claims it, and as it was given
    /// or as another author claims it. A rule that reads the name takes
    /// either, so nothing says which it means in what the rule makes.
    #[error(
        "{0} holds `:{1}` as two relations, one that the author of a macro declares and another by \
         the same name, and a rule about it reads the name: declare one of them by another name"
    )]
    TwoMeanings(String, String),
    /// A top-level `retract` written with premises, the form as written. A
    /// `retract` on its own takes one fact back. What is retracted while
    /// conditions are met is written as a rule.
    #[error(
        "{0} has premises, and a `retract` on its own takes one fact back: to retract \
         while conditions are met, write a rule, `(rule (?todo :todo/drop! {{}}) \
         premise… (retract (?todo :todo/status ?status)))`; for a fact that holds only while \
         something else does, write `(rule (deduce (?todo :todo/status ?status)) premise…)`, which \
         ends by itself"
    )]
    PremisedWrite(String),
    /// A fact written on its own that is no command, the fact as written:
    /// only a command with no subject, a relation whose name ends in `!`,
    /// is sent so. Nothing says whether any other fact is asserted or
    /// asked for. The flag is whether a variable or `_` stands in it, which
    /// an `assert` of its own does not take either.
    #[error(
        "{0} is a fact on its own, and only a command is written so, naming no entity, \
         `(:todo/add! {{:title \"milk\"}})`, a relation whose name ends in `!` and what it is \
         sent: {advice}",
        advice = written_once(.0, *.1)
    )]
    Bare(String, bool),
    /// A spelling an earlier release read and this one does not: what was
    /// written, and what is written instead.
    #[error("{0} is no longer written: {1}")]
    Retired(String, String),
    /// A rule whose value is kept as a shape, and that cannot be: the
    /// refusal says which way (`design/views/differential-subscriptions.md`).
    #[error("{0}")]
    Shape(crate::view::shape::ShapeError),
}

/// How the bare `fact` is written once, which its `assert` is only where it
/// is not `open`, no variable and no `_` standing in it.
fn written_once(fact: &str, open: bool) -> String {
    if open {
        "to write the fact once, say `(assert FACT)` of it with its entity and its values written \
         out, no variable and no `_` among them"
            .into()
    } else {
        format!("to write the fact once, say `(assert {fact})`")
    }
}
