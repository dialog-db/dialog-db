//! Rules about syntax evaluated by the rule engine.
//!
//! A rule about syntax is a `deduce` over facts of a form. An author
//! reads the form by a pattern, `(?f :syntax-form `pattern)`, and
//! concludes, about the form `?f`, either
//!
//! - its results, each a core form given by a template:
//!   `:syntax-concept*`, `:syntax-induction*` and `:syntax-deduction*`,
//!   reached through whatever relations of the author's own; an error,
//!   `:syntax-error*`, which refuses the form, or a warning,
//!   `:syntax-warning*`; or
//! - its expansions, `:syntax-expansion*`, each a form compiled in its
//!   place, which a rule may take again.
//!
//! Each of these relations holds as many values as rules conclude, and
//! every one of them is kept.
//!
//! [`lower`] makes each such rule the ordinary rules it is, over the
//! facts kept of a form. [`Rules`] holds the rules of one text,
//! checked and compiled as any rule is, and expands forms by them:
//!
//! 1. Each form of a text is read once by the patterns of its word, as
//!    the tree it is, and what the rules read of it is held as facts in
//!    memory, nothing committed. A pattern is matched by the notation's
//!    matcher ([`every`](crate::pattern::every::every), the one way
//!    [`matches_in`](crate::pattern::matches_in) fits), the same that
//!    reads any pattern of the notation.
//! 2. The engine is asked one query a relation of the notation's own,
//!    over every form at once. The query ends: no rule in it makes a
//!    form that the same query reads.
//! 3. Each answer fills the template of the rule that gave it, as a
//!    tree, by the notation's fill
//!    ([`fill_in`](crate::pattern::fill_in)). A form's expansion is a
//!    form the rules are asked about in the next round.
//!
//! The loop of rounds is here, outside the engine, and so are its
//! bounds: how many expansions one written form may take
//! ([`STEPS`](crate::phase::expand::STEPS)), and how large it may grow,
//! the bounds a form of Dialog's own words is held to.
//! A form that costs more work to match or to fill than one form is
//! granted is refused alone, and the other forms of the text stand.
//!
//! # Forms inside a form
//!
//! A form is expanded before the forms inside it. Once a written form
//! has come to the forms it stands for, each of them that is a core
//! form, a rule or a write, is looked into: a form inside it whose word
//! a rule takes, among its premises, under `unless`, in its head or in
//! markup, is asked about in the next round, with the whole forms of
//! that round. What the rules conclude about a form inside means:
//!
//! - an expansion stands in the form's place, the form around it and
//!   every other part as they were, and is asked about again;
//! - nothing leaves the form as it stands, for the compiler to take or
//!   to refuse, and the forms inside it are asked about;
//! - an error refuses the written form, and a warning is said of it;
//! - a result, a claim, an induction or a deduction, is refused: it is
//!   what a form written on its own stands for;
//! - several expansions of a premise mean either: the form around it is
//!   compiled once for each, and under `(unless …)`, where none may hold,
//!   once with all of them denied. Anywhere else, where one form stands
//!   in the place of one, they are refused, naming the rules.
//!
//! A form inside a `select`, its pattern or a premise, is taken the same
//! way, and a select with a premise that means either is one query.
//!
//! The form around a form inside is not asked about again once that
//! form is expanded, and nothing inside a quote or a backtick is
//! expanded. A form of the notation's own spelling, `(deduce head
//! premise…)` or a `concept`, is brought to its core forms by the
//! notation's own rules to see which forms stand inside them, and stays
//! as it is spelled: what is given for it is the form as written with
//! each form inside expanded in its place, so the compiler reads the
//! spelling its author chose.
//!
//! # A variable only a template names
//!
//! A variable that the templates of a rule name and no pattern or
//! premise of it does is the expansion's own, new at each use of the
//! rule; one the templates name once refuses the rule. Such a variable
//! is read back as one that says it is the expansion's own, and the
//! driver names it apart where it puts the form in its place:
//! `?due-3ec40e43f933`, the name and twelve digits. The digits are of
//! the reference of the written form, the place of the use inside it and
//! the step of the chain, so the name does not depend on what other
//! forms a text holds or on the order anything is asked in, and it is
//! one a document can write, so the form made is a form like any other.
//!
//! # Two rules for one form
//!
//! Whatever rules conclude of a form written on its own is compiled:
//! several expansions, each asked about on its own, several results by
//! one relation, and both beside each other. A form given twice is
//! compiled once, and what a form comes to does not depend on the order
//! the rules are written in.
//!
//! Two rules that conclude different ones may not know of each other, so
//! the form is warned of, naming both. The warning is of two rules that
//! each concluded an expansion, a claim, a deduction or an induction of
//! the form, by one relation or two, one of them a form the other did
//! not. One rule that gives several is no pair, nor are two rules that
//! give the same, and what an error or a warning says is not compared.
//! Which pairs there are is said by rules of Dialog's own over the
//! origin (`apart`).
//!
//! A member who means both says so once for the two rules,
//! `(assert (rule:A :syntax-approved-with* rule:B))`, and no form warns of
//! that pair again ([`Approvals`]). Approved or not, both rules take part.
//!
//! A rule leaves a shape to another by reading the form under `unless`,
//! `(unless (?f :syntax-form `pattern))`: it takes no form that fits
//! the pattern. The pattern is lowered to a rule of its own, which
//! concludes that a form fits it, and the rule negates that one fact.
//!
//! # Which rule concluded
//!
//! Beside each conclusion the driver gives a row of `:syntax-origin*`
//! on the form the conclusion is about ([`Origin`]): what was concluded,
//! by which relation, and the entity of the rule ([`Rules::told`]). The
//! rows are of one compile, held in no layer, and nothing concludes
//! them: a rule that concludes the relation is refused. The warning of
//! two rules that differ is decided from them.
//!
//! A rule reads them as it reads the form, with no `:in`:
//! ``(?f :syntax-origin* {:concluded ?made :rule ?rule})``. By which
//! relation `?made` was concluded is read from that relation,
//! `(?f :syntax-expansion* ?made)`, which is given beside the rows; a
//! rule may read it with no row too. Such a rule, and one that reads a relation such a rule concludes, is
//! asked after the others in a round, with what the others concluded
//! about the forms of that round given. It reads no row another such
//! rule concludes and no row of another round.
//!
//! The relations the driver keeps for itself, under `syntax-rule/`,
//! `syntax-match/` and `syntax-form/`, are named by no rule and no claim
//! an author writes ([`lower::OWNED`]): the driver trusts what it reads
//! of them, the rule a row names among it.
//!
//! # A text that defines rules and uses them
//!
//! `check` here takes a text that both defines rules about syntax and
//! uses them, and gives what [`crate::check`] gives for a text of core
//! forms: the rules are told from the other forms, lowered and compiled;
//! every other form is expanded by them; and what the forms come to goes
//! through the compiler as it is.
//!
//! No other code evaluates a rule about syntax. What the rules here give
//! is a core form or a form of one of Dialog's own words
//! ([`crate::phase::expand`]), which the compiler takes as it does a form
//! a document writes.

mod apart;
pub mod lower;
mod mark;
mod origin;
mod stored;

/// How the rules about syntax of a text are evaluated.
///
/// What a rule about syntax means is what the engine gives for the rule
/// its author wrote ([`Eval::Engine`]), and that is how one is evaluated.
/// Matching a form before the engine is asked ([`Eval::Inverted`]) is to
/// be a way to get the same answer sooner. It does not give the same
/// answer yet: where the two differ is listed in
/// `design/macros/engine-gaps.md` and held by
/// `tests/syntax_differential.rs`. Until that list is empty it is chosen
/// by nothing but a test or [`Eval::VARIABLE`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Eval {
    /// Each form is matched against each pattern of its word by the
    /// notation's matcher before the engine is asked, what the rules
    /// read of it is kept as facts, and the driver fills the templates
    /// of the notation's own relations ([`lower`]).
    Inverted,
    /// The engine evaluates the rule whole: a form is kept as the value
    /// it is, the pattern is the engine's own patterns over that value,
    /// and the engine builds what a template concludes
    /// ([`lower::whole`]).
    #[default]
    Engine,
}

impl Eval {
    /// The variable of the environment that chooses how rules are
    /// evaluated where the caller does not: `engine` or `inverted`.
    pub const VARIABLE: &'static str = "SYNTAX_EVAL";

    /// The way the environment chooses ([`Eval::VARIABLE`]), read once;
    /// [`Eval::Engine`] where it says nothing or names no way.
    pub fn chosen() -> Eval {
        static CHOSEN: std::sync::OnceLock<Eval> = std::sync::OnceLock::new();
        *CHOSEN.get_or_init(|| match std::env::var(Eval::VARIABLE).as_deref() {
            Ok("inverted") => Eval::Inverted,
            _ => Eval::default(),
        })
    }
}

pub use crate::select::empty_set;
pub use lower::{CLAIMS, Conclusion, Lowered, lower, lower_by};
pub(crate) use origin::Origins;
pub use origin::{ORIGIN_ATTRIBUTE, Origin};

mod ahead;
mod approval;
mod checked;
mod documents;
pub(crate) use documents::{Document, documents};
mod engine;
mod fit;
mod names;
mod node;
pub(crate) use names::is_marked;
pub(crate) use node::quoted_as_nodes;
pub(crate) use stored::saved;
mod reading;
mod record;
mod spelling;

#[doc(hidden)]
pub use checked::check_written;
pub(crate) use checked::relations;
pub use checked::{StoredRules, check, check_forms, check_trees};

pub use approval::Approvals;
pub use engine::{Answers, Either, Expanded, Held, Outcome, Rules};
pub use stored::{Compiled, expand_stored, stored, told};
