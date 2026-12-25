//! The rules about syntax of a text, compiled, and the rounds that
//! expand forms by them. See the [module](super).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use base58::ToBase58 as _;
use dialog_corpus::{Entity, Value};
use dialog_query::concept::descriptor::ConceptStatement;
use dialog_query::query::PremiseQuery;
use dialog_query::{AttributeDescriptor, AttributeQuery, ConceptQuery, DeductiveRule, Term};
use dialog_repository::{Ephemeral, KeptRules, QueryLayer};
use serde_json::json;

use super::lower::whole::{
    AFTER_ATTRIBUTE, FORM_CLAIMS, KEY_ATTRIBUTE, KEYED_ATTRIBUTE, OPERATOR_ATTRIBUTE,
    VALUE_ATTRIBUTE, keyed,
};
use super::lower::{
    self, CLAIMS, Conclusion, FRESH, Head, LATER, LATER_CLAIMS, Lowered, ORIGIN, ORIGIN_CONCLUDED,
    ORIGIN_KIND, ORIGIN_RULE, Pattern, READ, READ_CLAIMS, Reads, Survey, Takes, tested,
};
use super::origin::{self as row, ORIGIN_ATTRIBUTE, Origin};
use super::{Eval, fit, record};
use crate::live::Reader;
use crate::pattern::every::{GaveUp, every};
use crate::pattern::{Binding, Bindings, Order, bounded_with, fill_in, row_key};
use crate::phase::expand::{DEEPEST, FORM_WORK, GROWTH, SPARE, STEPS, grant, several};
use crate::phase::{self, Kind};
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::syntax::{Parameters, Syntax, numbered, tagged};
use crate::{Analyzer, Error, Path, Segment, Step, check, data};

/// How many characters of what tells a rule from another are said beside
/// its name.
const SEGMENT: usize = 6;

/// What to do about two rules that disagree about a form.
const ADVICE: &str = "retract one of the rules, rename the operator one of them takes, or \
                      have one leave this shape to the other with an `unless`";

/// The rules about syntax of one text, lowered, checked and compiled.
#[derive(Debug)]
pub struct Rules {
    /// How the rules are evaluated.
    eval: Eval,
    /// The attributes a form is kept under where the engine evaluates
    /// the rules whole ([`Eval::Engine`]): the word it applies, the
    /// value it is, and each name of its named parts.
    form: [AttributeDescriptor; 5],
    /// The text of the rules, kept only where what the driver is given
    /// is written down ([`record`]).
    source: Option<String>,
    lowered: Vec<Lowered>,
    /// The words the rules' patterns apply: a form of another word is
    /// none of theirs.
    words: BTreeSet<String>,
    /// The notation's own rules, which bring a form a document writes
    /// to its core forms.
    prelude: phase::Rules,
    /// Each lowered rule compiled: see [`Compiled`].
    compiled: Vec<Compiled>,
    /// For each rule about syntax, by its place in `lowered`, the first
    /// rule there that is compiled to the same ordinary rules: itself,
    /// but for a rule written again. Two rules that are the same
    /// ordinary rules are one rule, whatever each is called.
    same: Vec<usize>,
    /// The first rule about syntax of each name a copy says its rule by
    /// ([`lower::origin`]), by its place in `lowered`.
    said: HashMap<String, usize>,
    /// What tells each rule about syntax from another, by its place in
    /// `lowered`: see [`Rules::told`].
    told: OnceLock<Vec<Entity>>,
    /// The rules as they were read and the claims written beside them:
    /// what tells a rule from another is the ordinary rules it is on the
    /// engine alone, and those are compiled when it is first asked.
    written: Written,
    /// The query of what the rules conclude about a form, every
    /// relation at once and each row with its rule ([`origin`]); `None`
    /// where no rule concludes anything about a form.
    ask: Option<PremiseQuery>,
    /// The query of what the rules that read `:syntax/origin*` conclude
    /// about a form, asked once the others have answered and their rows
    /// are given beside the forms; `None` where no rule reads it.
    later: Option<PremiseQuery>,
    /// The attribute the rows are given under to those rules.
    given: AttributeDescriptor,
    /// What is asked of a round, by the words its forms apply that some
    /// pattern applies: see [`Asked`]. The rules do not change between
    /// two rounds, so what the forms of one word are asked is built
    /// once and serves every later round of that word.
    asked: Mutex<HashMap<Vec<String>, Arc<Asked>>>,
    /// Each pattern the rules read a form by, once, with the attributes
    /// the forms that fit it are kept under.
    patterns: Vec<Read>,
    /// The patterns of each word, by their place in `patterns`.
    by_word: BTreeMap<String, Vec<usize>>,
    /// The place of each pattern in `patterns`, by its name.
    by_name: HashMap<String, usize>,
    /// What the rules test of single parts of a form, by the word the
    /// form applies: each test's word, and the attribute the parts it
    /// holds of are kept under.
    tests: BTreeMap<String, Vec<(String, AttributeDescriptor)>>,
    /// The template of each conclusion a rule fills, by its key.
    heads: HashMap<String, Head>,
}

/// An ordinary rule a rule about syntax is compiled to.
#[derive(Debug)]
struct Compiled {
    rule: DeductiveRule,
    /// The words of the patterns it reads a form by outside `unless`
    /// ([`Lowered::needs`]); `None` for a rule laid over every round,
    /// whatever its forms apply.
    needs: Option<Vec<String>>,
    /// Whether it is the copy of a rule that says which rule concluded
    /// ([`lower::origin`]): the driver asks these, and no rule is told
    /// from another by one.
    origin: bool,
    /// Whether it is the copy of a rule that reads `:syntax/origin*`, in
    /// a premise of its own or through a relation such a rule concludes:
    /// it answers the later query.
    later: bool,
}

/// What the rules about syntax of a text were read from.
#[derive(Debug)]
struct Written {
    read: Vec<lower::Read>,
    survey: Survey,
    /// The claims the text writes, each as its text.
    claims: Vec<String>,
    /// Whether a rule reads `:syntax/origin*`.
    reads: bool,
}

/// What is known of each text submitted to the check, by its place among
/// them.
#[derive(Default)]
struct Laid {
    /// The words a lowered rule needs.
    needed: HashMap<usize, Vec<String>>,
    /// A lowered rule as its core form.
    cores: HashMap<usize, String>,
    /// The rule about syntax a lowered rule is of, by its place among
    /// the rules read.
    owners: HashMap<usize, usize>,
    /// The lowered rules submitted as the copy that says which rule
    /// concluded ([`lower::origin`]).
    copies: BTreeSet<usize>,
    /// Those of the copies that answer the later query.
    later: BTreeSet<usize>,
}

impl Laid {
    /// Submit the ordinary rules `rule`, the rule about syntax at
    /// `index`, is lowered to. Where `copies` says how the rules are
    /// evaluated and which rule `rule` is said to be, each that
    /// concludes something about a form is submitted as the copy that
    /// also says which rule concluded it ([`lower::origin`]), and not as
    /// itself: the driver asks the copies alone (a premise that reads
    /// what the rules conclude is refused), and a rule nothing asks is
    /// not checked and compiled. The copy of a rule that reads
    /// `:syntax/origin*` (`later`) concludes the relation the later
    /// query asks.
    ///
    /// The error is the driver's own: a lowered rule that concludes
    /// something about a form and has no copy would conclude a relation
    /// nothing asks.
    fn submit<'a>(
        &mut self,
        index: usize,
        rule: &Lowered,
        prelude: &phase::Rules,
        copies: Option<(Eval, &str, bool)>,
        submitted: &mut Vec<(String, Cow<'a, str>)>,
    ) -> Result<(), Error> {
        for (form, needs) in rule.rules.iter().zip(&rule.needs) {
            let text = form.to_string();
            let what = match &rule.name {
                Some(name) => format!("the rule {name}, which is the rule `{text}`,"),
                None => format!(
                    "the rule that concludes :{}, which is the rule `{text}`,",
                    rule.relations.first().map_or("nothing", String::as_str)
                ),
            };
            let copy = copies.and_then(|(eval, said, later)| {
                let relation = match later {
                    true => LATER,
                    false => ORIGIN,
                };
                lower::origin(form, said, eval, relation)
            });
            if copies.is_some() && copy.is_none() && lower::concludes(form) {
                return Err(Error::Read(format!(
                    "{what} concludes something about a form and was given no copy that says \
                     which rule concluded it: its conclusions would be lost"
                )));
            }
            let at = submitted.len();
            self.needed.insert(at, needs.clone());
            self.owners.insert(at, index);
            if copy.is_some() {
                self.copies.insert(at);
                if copies.is_some_and(|(_, _, later)| later) {
                    self.later.insert(at);
                }
            }
            let (form, text) = match &copy {
                Some(copy) => (copy, copy.to_string()),
                None => (form, text),
            };
            if let Ok(steps) = prelude.steps(form)
                && let Some(last) = steps.last()
            {
                self.cores.insert(at, last.form.to_string());
            }
            submitted.push((text, what.into()));
        }
        Ok(())
    }
}

/// `submitted` checked and compiled as any rule is, each text with what
/// a refusal of it calls it: each rule compiled, with the place of the
/// text it was compiled of.
///
/// All of them are checked as one document, so that a text of many rules
/// is analysed once and not once a rule over everything before it. A
/// document is refused whole, so when it is, each text is checked on its
/// own after the ones before it, which says which is refused and why.
/// The first text refused refuses them all; where `refused` is given,
/// the place of each text refused is noted there and the others stand.
///
/// The check keeps a rule once, so a lowered rule that is the rule an
/// earlier text is, in another spelling or the same, is given no rule
/// of its own. Each such text is compiled again after the claims alone,
/// so that every lowered rule comes with the rule it is: two rules about
/// syntax are told to be one by that.
fn compile(
    analyzer: &mut Analyzer,
    submitted: &[(String, Cow<'_, str>)],
    laid: &Laid,
    mut refused: Option<&mut Vec<usize>>,
) -> Result<Vec<(usize, DeductiveRule)>, Error> {
    let cores = &laid.cores;
    let mut skipped: BTreeSet<usize> = BTreeSet::new();
    // Each compiled rule with the text it was compiled of, by its place
    // in `submitted`.
    let mut rules: Vec<(usize, DeductiveRule)> = Vec::new();
    let mut whole = String::new();
    // The place in `submitted` of each form of the one document.
    let mut origins = Vec::new();
    for (at, (text, _)) in submitted.iter().enumerate() {
        let forms = match at {
            0 => crate::parse(text)?.len(),
            _ => 1,
        };
        origins.extend(std::iter::repeat_n(at, forms));
        // A lowered rule is written head first, and the notation's own
        // rule for `deduce` brings it to its core form each time a pass
        // of the check asks what the form stands for. The document holds
        // the core form that rule gives, which every pass takes as it
        // is.
        match cores.get(&at) {
            Some(core) => whole.push_str(core),
            None => whole.push_str(text),
        }
        whole.push('\n');
    }
    let checked = check(analyzer, &whole);
    analyzer.applied(&checked);
    if checked.refusals().next().is_some() {
        *analyzer = Analyzer::new()?;
        for (at, (text, what)) in submitted.iter().enumerate() {
            let checked = check(analyzer, text);
            analyzer.applied(&checked);
            if let Some(refusal) = checked.refusals().next() {
                match &mut refused {
                    Some(refused) => {
                        refused.push(at);
                        skipped.insert(at);
                        continue;
                    }
                    None => {
                        return Err(Error::Refused(format!(
                            "{what} is refused: {}",
                            refusal.message
                        )));
                    }
                }
            }
            for step in checked.steps() {
                if let Step::Deduce(rule) = step {
                    rules.push((at, (**rule).clone()));
                }
            }
        }
    } else {
        for (step, form) in checked.steps().iter().zip(checked.step_forms()) {
            if let Step::Deduce(rule) = step {
                let at = origins.get(*form).copied().ok_or_else(|| {
                    Error::Read(format!(
                        "a rule was compiled of form {form} of the lowered rules, which hold {}",
                        origins.len()
                    ))
                })?;
                rules.push((at, (**rule).clone()));
            }
        }
    }
    let given: BTreeSet<usize> = rules.iter().map(|(at, _)| *at).collect();
    let mut again: Vec<usize> = laid
        .owners
        .keys()
        .copied()
        .filter(|at| !given.contains(at) && !skipped.contains(at))
        .collect();
    again.sort_unstable();
    if !again.is_empty() {
        let mut claims = String::new();
        for (at, (text, _)) in submitted.iter().enumerate() {
            if !laid.owners.contains_key(&at) {
                claims.push_str(text);
                claims.push('\n');
            }
        }
        for at in again {
            let Some((text, _)) = submitted.get(at) else {
                continue;
            };
            let alone = Analyzer::new()?;
            let checked = check(&alone, &format!("{claims}{text}"));
            for step in checked.steps() {
                if let Step::Deduce(rule) = step {
                    rules.push((at, (**rule).clone()));
                }
            }
        }
    }
    Ok(rules)
}

/// The claims of the relations the tests of `rules` are read by, each
/// once.
fn test_claims<'a>(rules: impl IntoIterator<Item = &'a Lowered>) -> Vec<String> {
    let kinds: BTreeSet<&String> = rules.into_iter().flat_map(|rule| &rule.tests).collect();
    kinds.into_iter().map(|kind| tested::claim(kind)).collect()
}

/// Whether the notation made `rule` beside a rule it compiled, of a fold
/// that rule reads: it concludes a relation of the notation's own.
fn beside(rule: &DeductiveRule) -> bool {
    rule.concluded().iter().any(|field| {
        let the = field.descriptor().the().to_string();
        let domain = the
            .split_once('/')
            .map_or(the.as_str(), |(domain, _)| domain);
        domain
            .strip_prefix(crate::syntax::NAMESPACE)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
    })
}

/// `rule` as it is written, whatever its variables are called: each
/// ordinary rule it is lowered to, its variables named by the order
/// they are first met in.
fn spelled(rule: &Lowered) -> String {
    let mut text = String::new();
    for form in &rule.rules {
        text.push_str(&lower::numbered(form, &mut Vec::new()).to_string());
        text.push('\n');
    }
    text
}

/// The entity that tells from another a rule about syntax the engine
/// alone cannot say yet: a `rule:` of the reference of the rule as its
/// author wrote it, in the one spelling every way of writing it has
/// ([`lower::Read::canonical`]). It is made of what was written and of
/// nothing either way of evaluating makes of it, so it is the same
/// whichever way the rules are evaluated.
fn told_as_written(rule: &lower::Read) -> Entity {
    format!(
        "rule:{}",
        Value::String(format!("as written\n{}", rule.canonical()))
            .reference()
            .as_bytes()
            .to_base58()
    )
    .parse()
    .expect("a scheme and base58 digits make a valid entity URI")
}

/// The entity that tells a rule about syntax from another, of the
/// ordinary rules `rules` it is, sorted and each once: the entity of the
/// one rule where it is one, and where it is several, a `rule:` of the
/// reference of them all.
fn told_by(rules: &[Entity]) -> Entity {
    if let [one] = rules {
        return one.clone();
    }
    let listed: Vec<String> = rules.iter().map(ToString::to_string).collect();
    format!(
        "rule:{}",
        Value::String(listed.join("\n"))
            .reference()
            .as_bytes()
            .to_base58()
    )
    .parse()
    .expect("a scheme and base58 digits make a valid entity URI")
}

/// The ordinary rules each of `count` rules about syntax is, of `rules`
/// as they were compiled: the entity of each, sorted and each once. A
/// rule the notation made beside one is left out: it follows from the
/// rule that reads it, and two rules that read one fold share it.
fn ordinary(count: usize, rules: &[(usize, DeductiveRule)], laid: &Laid) -> Vec<Vec<Entity>> {
    let mut ordinary: Vec<Vec<Entity>> = vec![Vec::new(); count];
    for (at, rule) in rules {
        if let Some(owner) = laid.owners.get(at)
            && !beside(rule)
        {
            ordinary[*owner].push(rule.this());
        }
    }
    for entities in &mut ordinary {
        entities.sort();
        entities.dedup();
    }
    ordinary
}

/// The variable of the query of [`origin`] a row's form is bound to.
const FORM: &str = "form";
/// The variable what the copy of a rule concluded about the form is bound
/// to: what the rule concluded, by which relation, and which rule.
const CONCLUDED: &str = "concluded";

/// The query of what the copies of the rules conclude, the relation
/// `select` reads: each form and, as one record, what a rule concluded
/// about it, by which relation, and which rule. The query names its
/// layer by a variable, as `select` does.
fn origin(select: &ConceptQuery) -> Result<PremiseQuery, Error> {
    let fields = select.predicate.with();
    let mut fields = fields.iter();
    let (Some((_, field)), None) = (fields.next(), fields.next()) else {
        return Err(Error::Refused(
            "the query of what the rules conclude reads one relation".into(),
        ));
    };
    let descriptor = field.descriptor();
    let relation: dialog_corpus::Relation = descriptor
        .the()
        .to_string()
        .parse()
        .map_err(|error| refused("the relation the rules conclude", error))?;
    let read = AttributeQuery::new(
        Term::from(dialog_query::Relation::from(relation)),
        Term::<Entity>::var(FORM),
        Term::var(CONCLUDED),
        Term::blank(),
        Some(descriptor.cardinality()),
    )
    .with_layer(Term::var("layer"));
    PremiseQuery::new(vec![read.into()], [FORM, CONCLUDED])
        .map_err(|error| refused("the query of what the rules conclude", error))
}

/// What the forms of a round are asked, for one set of words: the
/// rules that can conclude something about a form of those words.
///
/// A lowered rule reads each pattern outside `unless` as a fact that a
/// form fits it, a fact the driver writes for the forms of the
/// pattern's word and nothing else writes. In a round whose forms apply
/// none of that word the rule has a premise no fact meets, so it
/// concludes nothing, and a rule that concludes nothing changes no
/// answer by being left out. So a round is asked by the rules whose
/// words its forms apply, and by the rules that read no pattern outside
/// `unless`, and costs what those rules cost, not what every rule of
/// the text does.
#[derive(Debug)]
struct Asked {
    /// The query of what the rules laid here conclude about a form;
    /// `None` where none of them concludes anything about one.
    ask: Option<PremiseQuery>,
    /// The query of what the rules laid here that read
    /// `:syntax/origin*` conclude about a form; `None` where none does.
    later: Option<PremiseQuery>,
    /// The rules laid here, as the layer every query reads them
    /// through: built once, it keeps the store its first query builds
    /// of them.
    laid: QueryLayer<'static>,
    /// The rule sets the queries assemble, kept from one round to the
    /// next and from one text of forms to the next.
    kept: KeptRules,
}

/// The most sets of words [`Rules`] keeps what is asked of: past it the
/// sets kept are let go, and a round builds its own again.
const ASKED: usize = 64;

/// A pattern the rules read a form by, and the attributes of its facts.
#[derive(Debug)]
struct Read {
    said: Pattern,
    /// That a form fits.
    fits: AttributeDescriptor,
    /// Each way a form fits, an entity.
    way: AttributeDescriptor,
    /// What each kept variable took.
    parts: Vec<AttributeDescriptor>,
    /// Whether a template is filled with a part it took: the ways a
    /// form fits it are held until the round is concluded.
    carried: bool,
    /// The rules that read a form by it, for a refusal to name, each by
    /// its place among the rules.
    rules: Vec<usize>,
}

/// The forms of a round as the facts they are kept as.
#[derive(Debug)]
pub struct Held<'f> {
    /// The facts of each form, a form given twice once.
    facts: Vec<ConceptStatement>,
    /// What is held of the forms beside their facts.
    forms: Forms<'f>,
}

/// The forms of a round as the driver holds them while the engine is
/// asked about their facts.
#[derive(Debug, Default)]
pub struct Forms<'f> {
    /// The entity of each form, in the order given.
    entities: Vec<Entity>,
    /// For each form, the first form given that is the same tree.
    first: Vec<usize>,
    /// Why a form is refused before anything is asked about it: a
    /// pattern of its word gave up matching it.
    refused: HashMap<usize, Error>,
    /// Each way a form fits a pattern a template is filled from, by the
    /// form and the pattern. A way borrows what it took from the form
    /// given, `'f`.
    ways: HashMap<(usize, usize), Vec<Bindings<'f>>>,
    /// The words the forms apply that some pattern applies.
    words: BTreeSet<String>,
}

impl Forms<'_> {
    /// How many forms are held.
    pub fn len(&self) -> usize {
        self.entities.len()
    }

    /// Whether no form is held.
    pub fn is_empty(&self) -> bool {
        self.entities.is_empty()
    }
}

/// What the engine answered a round: each conclusion about a form, with
/// the value concluded as the engine gave it and the rule it came
/// through, as [`Rules::same`] names it.
#[derive(Debug, Default)]
pub struct Answers {
    rows: Vec<(Conclusion, Entity, Value, usize)>,
}

impl Answers {
    /// How many conclusions the engine gave.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether the engine concluded nothing.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

impl Origin {
    /// `rows` as facts in a store in memory, for a query to read:
    /// each under [`ORIGIN_ATTRIBUTE`] of the entity of its form, the
    /// reference of the form's value, holding the record of the row
    /// ([`Origin::record`]): `concluded` the value as it was concluded,
    /// a text where an error or a warning says one and a form otherwise,
    /// `rule` the rule's entity, and `kind` a keyword. Nothing is
    /// committed, and no branch holds it.
    pub fn held(rows: &[Origin]) -> Result<Ephemeral, Error> {
        let attribute: AttributeDescriptor =
            serde_json::from_value(json!({ "the": ORIGIN_ATTRIBUTE, "cardinality": "many" }))
                .map_err(|error| refused("the attribute an origin is held under", error))?;
        let memory = Ephemeral::new();
        for row in rows {
            let said = row.record()?;
            let fact = ConceptStatement {
                this: Syntax::entity_of(&row.form.value()?)?,
                with: vec![
                    attribute
                        .resolve(said)
                        .map_err(|error| refused("a fact of an origin", error))?,
                ],
            };
            memory
                .assert(fact)
                .map_err(|error| refused("holding an origin in memory", error))?;
        }
        Ok(memory)
    }
}

/// What a rule concluded about a form, as the driver reads it back.
#[derive(Clone, Debug)]
enum Said {
    /// What an error or a warning says.
    Text(String),
    /// A form.
    Form(Syntax),
}

/// A row of the origin of one form as the driver holds it: the rule by
/// its place ([`Rules::same`]), and what it concluded read back, or why
/// it cannot be.
#[derive(Clone, Debug)]
struct Row {
    kind: Conclusion,
    rule: usize,
    said: Result<Said, Error>,
}

/// What the rows of a form's origin come to, each form by the place of
/// its row: see [`Rules::outcome`].
#[derive(Debug)]
enum Settled {
    /// No rule concludes anything about the form.
    Nothing,
    /// The row of the form compiled in its place, and the rule that says
    /// so.
    Expansion { row: usize, rule: String },
    /// The rows of the core forms it stands for, in order.
    Results(Vec<usize>),
    /// The form is refused.
    Refused(Error),
}

/// The rows of the origin of the forms of some rounds, each with its
/// form, as the driver gathers them: see [`Rules::origin`].
type Gathered = Vec<(Syntax, Row)>;

/// What the rules conclude about one form in one round.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    /// No rule concludes anything about it.
    Nothing,
    /// The form compiled in its place, and the rule that says so.
    Expansion {
        /// The form.
        form: Syntax,
        /// The rule that concluded it.
        rule: String,
    },
    /// The core forms it stands for: its claims, its inductions, then
    /// its deductions, each kind in the order of their text.
    Results(Vec<Syntax>),
    /// The form is refused: a rule concluded an error about it, or its
    /// rules disagree.
    Refused(Error),
}

/// What a written form came to.
#[derive(Clone, Debug, PartialEq)]
pub struct Expanded {
    /// The forms it stands for, for the compiler to take as written.
    pub forms: Vec<Syntax>,
    /// The rules whose expansions it went through, in order.
    pub through: Vec<String>,
    /// What rules said about it, or about a form on the way, without
    /// refusing it.
    pub warnings: Vec<String>,
}

fn refused(what: &str, error: impl std::fmt::Display) -> Error {
    Error::Refused(format!("{what}: {error}"))
}

impl Rules {
    /// The rules about syntax `text` writes, with the claims of the
    /// relations of their authors' own that they read and conclude. A
    /// form of `text` that is neither is refused, and so is a rule that
    /// says what the engine cannot evaluate yet.
    ///
    /// They are evaluated the way the environment chooses
    /// ([`Eval::chosen`]).
    pub fn read(text: &str) -> Result<Rules, Error> {
        Rules::read_by(text, Eval::chosen())
    }

    /// [`read`](Self::read), the rules evaluated by `eval`.
    pub fn read_by(text: &str, eval: Eval) -> Result<Rules, Error> {
        Rules::of_by(&crate::parse(text)?, eval)
    }

    /// [`read`](Self::read), of forms already read.
    pub fn of(forms: &[Syntax]) -> Result<Rules, Error> {
        Rules::of_by(forms, Eval::chosen())
    }

    /// How the rules are evaluated.
    pub fn eval(&self) -> Eval {
        self.eval
    }

    /// [`of`](Self::of), the rules evaluated by `eval`.
    pub fn of_by(forms: &[Syntax], eval: Eval) -> Result<Rules, Error> {
        let source = record::on().then(|| {
            let text: Vec<String> = forms.iter().map(ToString::to_string).collect();
            text.join("\n")
        });
        if let Some(source) = &source {
            record::note(source, &[]);
        }
        let prelude = phase::Rules::prelude();
        let mut claims = Vec::new();
        let mut read = Vec::new();
        for tree in forms {
            // The driver's own relations are the driver's to write and
            // to read: what it reads of them it trusts, the rule a copy
            // says among it.
            if let Some(name) = lower::owned(tree) {
                return Err(Error::Reserved(name));
            }
            match tree.applies() {
                Some("claim") => claims.push(tree.to_string()),
                Some(word) if word == Kind::Deduce.word() => {
                    read.push(lower::read(tree, &prelude)?);
                }
                _ => {
                    return Err(Error::Refused(format!(
                        "{tree} is neither a rule about syntax nor a claim of a relation one \
                         reads"
                    )));
                }
            }
        }
        let survey = Survey::of(&read);
        // The rules that read `:syntax/origin*`, in a premise of their
        // own or through a relation such a rule concludes: they are
        // asked after the others, with what those concluded given.
        let mut later: Vec<bool> = read
            .iter()
            .map(|rule| rule.reads().any(|relation| relation == READ))
            .collect();
        let reads = later.contains(&true);
        let mut more = reads;
        while more {
            let concluded: BTreeSet<&str> = read
                .iter()
                .zip(&later)
                .filter(|(_, later)| **later)
                .flat_map(|(rule, _)| rule.concludes.iter().map(String::as_str))
                .collect();
            more = false;
            for (rule, later) in read.iter().zip(later.iter_mut()) {
                if !*later && rule.reads().any(|relation| concluded.contains(relation)) {
                    *later = true;
                    more = true;
                }
            }
        }
        let mut lowered = Vec::new();
        for rule in &read {
            lowered.push(match eval {
                Eval::Inverted => lower::lowered(rule, &survey)?,
                Eval::Engine => lower::whole::lowered(rule, &survey)?,
            });
        }

        // Each pattern once, with the attributes of what is kept of the
        // forms that fit it.
        let attribute = |relation: &str| -> Result<AttributeDescriptor, Error> {
            serde_json::from_value(
                json!({ "the": Pattern::attribute(relation), "cardinality": "many" }),
            )
            .map_err(|error| refused("the attribute a form is kept under", error))
        };
        // What is checked and compiled, in order, each text with what a
        // refusal of it calls it: the claims of the notation's relations,
        // the claims of what is kept of the forms that fit each pattern,
        // the claims the text writes, then the lowered rules.
        const CLAIM: &str = "a claim of the rules about syntax";
        // The relation the rows of the origin are read by and the one
        // the later copies conclude are claimed only where a rule reads
        // the origin: a text with no such rule pays for neither.
        let read_claims = match reads {
            true => format!("{READ_CLAIMS}{LATER_CLAIMS}"),
            false => String::new(),
        };
        let mut submitted: Vec<(String, std::borrow::Cow<'_, str>)> = vec![(
            match eval {
                Eval::Inverted => format!("{CLAIMS}{read_claims}"),
                Eval::Engine => format!("{CLAIMS}{read_claims}{FORM_CLAIMS}"),
            },
            CLAIM.into(),
        )];
        let mut patterns: Vec<Read> = Vec::new();
        let mut by_word: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        let mut by_name: HashMap<String, usize> = HashMap::new();
        let mut heads: HashMap<String, Head> = HashMap::new();
        for (index, rule) in lowered.iter().enumerate() {
            for said in &rule.patterns {
                if by_name.contains_key(&said.id) {
                    continue;
                }
                for claim in said.claims() {
                    submitted.push((claim, CLAIM.into()));
                }
                by_name.insert(said.id.clone(), patterns.len());
                by_word
                    .entry(said.word.clone())
                    .or_default()
                    .push(patterns.len());
                patterns.push(Read {
                    fits: attribute(&said.fits())?,
                    way: attribute(&said.way())?,
                    parts: (0..said.kept.len())
                        .map(|at| attribute(&said.part(at)))
                        .collect::<Result<_, _>>()?,
                    said: said.clone(),
                    carried: false,
                    rules: Vec::new(),
                });
            }
            for said in &rule.patterns {
                let read = &mut patterns[by_name[&said.id]];
                if !read.rules.contains(&index) {
                    read.rules.push(index);
                }
            }
            for head in &rule.heads {
                let mut head = head.clone();
                head.template = as_read_back(&head.template);
                for (_, pattern) in &head.carried {
                    patterns[by_name[pattern]].carried = true;
                }
                heads.insert(head.key.clone(), head);
            }
        }
        // What the rules test of single parts, by the words of the forms
        // whose parts they are.
        let mut asked_of: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        for rule in &lowered {
            for kind in &rule.tests {
                for word in &rule.words {
                    asked_of.entry(word).or_default().insert(kind);
                }
            }
        }
        let mut tests: BTreeMap<String, Vec<(String, AttributeDescriptor)>> = BTreeMap::new();
        for (word, kinds) in asked_of {
            for kind in kinds {
                tests
                    .entry(word.to_string())
                    .or_default()
                    .push((kind.to_string(), attribute(&tested::attribute(kind))?));
            }
        }
        for claim in test_claims(&lowered) {
            submitted.push((claim, CLAIM.into()));
        }
        for claim in &claims {
            submitted.push((claim.clone(), claim.clone().into()));
        }
        // What is known of each lowered rule, by its place in `submitted`.
        // A copy says which rule it is of by a name made of the rule as
        // it is written, whatever its variables are called. The copies
        // of one rule written twice are then one rule, compiled and
        // asked once, and a copy is the same rule wherever among the
        // rules its rule is written.
        let mut said: HashMap<String, usize> = HashMap::new();
        let mut laid = Laid::default();
        for (index, rule) in lowered.iter().enumerate() {
            let name = Value::String(spelled(rule))
                .reference()
                .as_bytes()
                .to_base58();
            laid.submit(
                index,
                rule,
                &prelude,
                Some((eval, &name, later[index])),
                &mut submitted,
            )?;
            said.entry(name).or_insert(index);
        }

        // The lowered rules are checked and compiled as any rule is.
        let mut analyzer = Analyzer::new()?;
        let rules = compile(&mut analyzer, &submitted, &laid, None)?;

        // Two rules about syntax that are the same ordinary rules are one
        // rule, whatever each is called and however it is spelled.
        let ordinary = ordinary(lowered.len(), &rules, &laid);
        let same: Vec<usize> = (0..lowered.len())
            .map(|rule| {
                (0..rule)
                    .find(|before| ordinary[*before] == ordinary[rule])
                    .unwrap_or(rule)
            })
            .collect();
        // What tells a rule from another is the ordinary rules it is on
        // the engine alone, with no copy in the place of any: they are
        // compiled when it is first asked.
        let told = OnceLock::new();

        // Only a copy the driver made concludes a relation the driver
        // reads back, whatever a rule was written as: a rule that reached
        // one by a name the scan of the text does not know is refused
        // here, before anything is asked.
        for (at, rule) in &rules {
            // A rule the notation made beside one, of a fold it reads,
            // concludes a relation of the notation's own.
            if beside(rule) {
                continue;
            }
            let copy = laid.copies.contains(at);
            for field in rule.concluded() {
                let the = field.descriptor().the().to_string();
                let origin = the == "syntax.rule/origin" || the == "syntax.rule/later";
                let fits = the == "syntax.rule/fits";
                let owned = lower::OWNED
                    .iter()
                    .any(|namespace| the.starts_with(namespace));
                if (copy && !origin) || (!copy && owned && !fits) {
                    return Err(Error::Reserved(the));
                }
            }
        }

        // A rule a lowered rule compiles to is laid over a round whose
        // forms apply the words it needs. A rule the notation makes
        // beside it, of a fold it reads, concludes a relation of the
        // notation's own, and two lowered rules that read one fold
        // share it: it is laid over every round.
        let mut kept: BTreeSet<Entity> = BTreeSet::new();
        let compiled: Vec<Compiled> = rules
            .into_iter()
            .filter(|(_, rule)| kept.insert(rule.this()))
            .map(|(at, rule)| {
                let needs = match beside(&rule) {
                    true => None,
                    false => laid.needed.get(&at).cloned(),
                };
                Compiled {
                    rule,
                    needs,
                    origin: laid.copies.contains(&at),
                    later: laid.later.contains(&at),
                }
            })
            .collect();

        // One query of what the rules conclude about a form, by the
        // copies that say which rule concluded. It names a layer by a
        // variable: a rule that gathers answers in no layer of its own
        // and one that does not answers in the layer the forms are held
        // in, and a read that binds its layer is answered by both.
        let asking = |relation: &str| -> Result<Option<PremiseQuery>, Error> {
            let select = format!("(select (?form :{relation} ?concluded :in ?layer))");
            let checked = check(&analyzer, &select);
            if let Some(refusal) = checked.refusals().next() {
                return Err(Error::Refused(format!(
                    "{select} is refused: {}",
                    refusal.message
                )));
            }
            let mut ask = None;
            for step in checked.steps() {
                if let Step::Query(query) = step {
                    ask = Some(origin(&query.select)?);
                }
            }
            Ok(ask)
        };
        let ask = match lowered.iter().any(|rule| !rule.concludes.is_empty()) {
            true => asking(ORIGIN)?,
            false => None,
        };
        let later = match reads {
            true => asking(LATER)?,
            false => None,
        };

        let words = lowered
            .iter()
            .flat_map(|rule| rule.words.iter().cloned())
            .collect();
        let kept = |the: &str, cardinality: &str| -> Result<AttributeDescriptor, Error> {
            serde_json::from_value(json!({ "the": the, "cardinality": cardinality }))
                .map_err(|error| refused("the attribute a form is kept under", error))
        };
        Ok(Rules {
            eval,
            source,
            form: [
                kept(OPERATOR_ATTRIBUTE, "one")?,
                kept(VALUE_ATTRIBUTE, "one")?,
                kept(KEY_ATTRIBUTE, "many")?,
                kept(KEYED_ATTRIBUTE, "one")?,
                kept(AFTER_ATTRIBUTE, "one")?,
            ],
            lowered,
            words,
            prelude,
            compiled,
            same,
            said,
            told,
            written: Written {
                read,
                survey,
                claims,
                reads,
            },
            ask,
            later,
            given: kept(ORIGIN_ATTRIBUTE, "many")?,
            asked: Mutex::default(),
            patterns,
            by_word,
            by_name,
            tests,
            heads,
        })
    }

    /// Each rule as it was lowered.
    pub fn lowered(&self) -> &[Lowered] {
        &self.lowered
    }

    /// What tells each rule about syntax from another, in the order the
    /// rules are written: an entity, and two rules with one entity are
    /// one rule.
    ///
    /// It is the entity of the ordinary rule the rule is on the engine
    /// alone ([`Eval::Engine`]), which is the rule's meaning: the
    /// canonical entity of that rule, the same for every spelling of it,
    /// whatever its variables are called and whatever order its premises
    /// are written in. The name of a rule is no part of it. A rule about
    /// syntax that is several ordinary rules, one a conclusion or one a
    /// key its pattern may find left out, is told by a `rule:` of the
    /// reference of all their entities.
    ///
    /// The rules the driver compiles and asks are not the ones a rule is
    /// told by: the inversion lowers a rule another way, and either way
    /// a rule that concludes something about a form is compiled as the
    /// copy that says which rule concluded ([`lower::origin`]). So the
    /// rules are lowered and compiled for the engine alone the first
    /// time this is asked: to say the origin of a conclusion, to name a
    /// rule that has no name, or the rules of a conflict. A rule the
    /// engine alone cannot say yet (see `design/macros/engine-gaps.md`)
    /// has no such rule to be told by: it is told by a `rule:` of the
    /// reference of the rule as its author wrote it, in the one spelling
    /// every naming of its variables and every order of its premises
    /// has ([`told_as_written`]). That entity too is the same whichever
    /// way the rules are evaluated, since neither lowering is in it.
    pub fn told(&self) -> &[Entity] {
        self.told.get_or_init(|| self.told_whole())
    }

    /// [`told`](Self::told), worked out.
    fn told_whole(&self) -> Vec<Entity> {
        let count = self.lowered.len();
        let written = &self.written;
        let lowered: Vec<Option<Lowered>> = written
            .read
            .iter()
            .map(|rule| lower::whole::lowered(rule, &written.survey).ok())
            .collect();
        const CLAIM: &str = "a claim of the rules about syntax";
        let read_claims = match written.reads {
            true => READ_CLAIMS,
            false => "",
        };
        let mut submitted: Vec<(String, Cow<'_, str>)> =
            vec![(format!("{CLAIMS}{read_claims}{FORM_CLAIMS}"), CLAIM.into())];
        for claim in test_claims(lowered.iter().flatten()) {
            submitted.push((claim, CLAIM.into()));
        }
        for claim in &written.claims {
            submitted.push((claim.clone(), CLAIM.into()));
        }
        let mut laid = Laid::default();
        for (index, rule) in lowered.iter().enumerate() {
            // With no copy asked for, nothing of it is refused.
            if let Some(rule) = rule {
                let _ = laid.submit(index, rule, &self.prelude, None, &mut submitted);
            }
        }
        let mut refused = Vec::new();
        let rules = Analyzer::new()
            .and_then(|mut analyzer| compile(&mut analyzer, &submitted, &laid, Some(&mut refused)))
            .unwrap_or_default();
        let whole = ordinary(count, &rules, &laid);
        // A rule one of whose ordinary rules the check refuses is not
        // compiled whole.
        let refused: BTreeSet<usize> = refused
            .iter()
            .filter_map(|at| laid.owners.get(at).copied())
            .collect();
        (0..count)
            .map(
                |rule| match whole[rule].is_empty() || refused.contains(&rule) {
                    true => told_as_written(&written.read[rule]),
                    false => told_by(&whole[rule]),
                },
            )
            .collect()
    }

    /// The first rule that is the same rule as `rule`, by what tells
    /// them apart ([`told`](Self::told)).
    fn alike(&self, rule: usize) -> usize {
        let told = self.told();
        (0..rule)
            .find(|before| told[*before] == told[rule])
            .unwrap_or(rule)
    }

    /// `rule` as the driver says it: the name its author gives it and
    /// the first characters of what tells it from another,
    /// `greet/hi#4Xk9aB`, or, for a rule with no name, the relation it
    /// concludes and those characters, `syntax/expansion#4Xk9aB`. One
    /// rule written under several names is said by the least of them,
    /// and one that concludes several relations by the least of those.
    ///
    /// Without `told`, a rule with a name is said by the name alone.
    fn said(&self, rule: usize, told: bool) -> String {
        let entities = self.told();
        let entity = &entities[rule];
        let alike = || {
            self.lowered
                .iter()
                .zip(entities)
                .filter(move |(_, other)| *other == entity)
                .map(|(rule, _)| rule)
        };
        let whole = entity.to_string();
        let segment: String = whole
            .split_once(':')
            .map_or(whole.as_str(), |(_, hash)| hash)
            .chars()
            .take(SEGMENT)
            .collect();
        match alike().filter_map(|rule| rule.name.as_deref()).min() {
            Some(name) if told => format!("{name}#{segment}"),
            Some(name) => name.to_string(),
            None => {
                let relation = alike()
                    .flat_map(|rule| rule.relations.iter())
                    .min()
                    .map_or("rule", String::as_str);
                format!("{relation}#{segment}")
            }
        }
    }

    /// What `rule` is called where the driver says which rules a form
    /// went through: its name, or, for a rule with no name, the relation
    /// it concludes and the first characters of what tells it from
    /// another ([`said`](Self::said)).
    fn called(&self, rule: usize) -> String {
        let first = self.same[rule];
        let name = self
            .lowered
            .iter()
            .zip(&self.same)
            .filter(|(_, same)| **same == first)
            .filter_map(|(rule, _)| rule.name.as_deref())
            .min();
        match name {
            Some(name) => name.to_string(),
            None => self.said(rule, false),
        }
    }

    /// Each of `rules` as a conflict names it, in order and each once:
    /// by what tells it from another ([`said`](Self::said)), so that one
    /// rule is named once whatever it is called.
    fn conflicting<'a>(&self, rules: impl Iterator<Item = &'a usize>) -> Vec<String> {
        let mut named: Vec<String> = rules.map(|rule| self.said(*rule, true)).collect();
        named.sort();
        named.dedup();
        named
    }

    /// Whether some rule's pattern applies `word`.
    pub fn takes(&self, word: &str) -> bool {
        self.words.contains(word)
    }

    /// `forms` as the facts they are kept as. Each form is read once by
    /// every pattern of its word, by the notation's matcher asked for
    /// every way the form fits ([`every`]), and what is kept of it is
    /// what the rules read: that it fits a pattern, each way it does
    /// where a rule tells them apart, and the part each variable took
    /// that the rest of a rule reads. A part only a template names is
    /// not kept as a value: the way the form fits is held as the matcher
    /// gave it, and the template is filled from that.
    ///
    /// A form is named by its place among `forms`, a form given twice
    /// by its first, and nothing of it is written as a value but the
    /// parts kept.
    ///
    /// The patterns of a form's word match it within the budget one
    /// form may spend ([`FORM_WORK`]). A form a pattern gives up on is
    /// refused, that form alone ([`Outcome::Refused`]): nothing is kept
    /// of it, and the other forms stand.
    pub fn held<'f>(&self, forms: &[&'f Syntax]) -> Result<Held<'f>, Error> {
        let mut held = Held {
            facts: Vec::with_capacity(forms.len()),
            forms: Forms::default(),
        };
        let mut seen: HashMap<u64, Vec<usize>> = HashMap::new();
        let entity = |name: String| -> Result<Entity, Error> {
            name.parse()
                .map_err(|error| refused("the entity of a form", error))
        };
        let resolved = |attribute: &AttributeDescriptor, value: Value| {
            attribute
                .resolve(value)
                .map_err(|error| refused("a fact of a form", error))
        };
        for (at, form) in forms.iter().enumerate() {
            let same = seen.entry(numbered(form)).or_default();
            if let Some(before) = same.iter().find(|before| forms[**before] == *form) {
                held.forms
                    .entities
                    .push(held.forms.entities[*before].clone());
                held.forms.first.push(*before);
                continue;
            }
            same.push(at);
            held.forms.first.push(at);
            // A tree that is kept as no value is refused as it was when
            // every form was written as one.
            if !fit::valid(form) {
                form.value()?;
            }
            let this = entity(format!("form:{at}"))?;
            held.forms.entities.push(this.clone());
            let word = form.applies().unwrap_or_default();
            let mut with = self
                .parts_tested(word, form)?
                .into_iter()
                .map(|(attribute, part)| resolved(attribute, part))
                .collect::<Result<Vec<_>, _>>()?;
            // Where the engine evaluates the rules whole the form is
            // kept as it is: nothing is matched here.
            if self.eval == Eval::Engine {
                let [operator, value, key, pairs, after] = &self.form;
                with.push(resolved(operator, Value::String(word.to_string()))?);
                with.push(resolved(value, form.value()?)?);
                // The keyword pairs among its parts, read out once.
                if let Some((named, last)) = keyed(form) {
                    with.push(resolved(pairs, named.value()?)?);
                    with.push(resolved(after, last.value()?)?);
                }
                for name in form
                    .operand()
                    .into_iter()
                    .flat_map(|operand| operand.terms.keys())
                {
                    with.push(resolved(key, Value::String(name.clone()))?);
                }
                held.facts.push(ConceptStatement { this, with });
                if self.words.contains(word) && !held.forms.words.contains(word) {
                    held.forms.words.insert(word.to_string());
                }
                continue;
            }
            let Some(indices) = self.by_word.get(word) else {
                continue;
            };
            if !held.forms.words.contains(word) {
                held.forms.words.insert(word.to_string());
            }
            // Every pattern of the word, within what one form may spend.
            let (_, own) = grant(form);
            let (matched, _) = bounded_with(FORM_WORK, 0, own, || {
                let mut matched = Vec::with_capacity(indices.len());
                for index in indices {
                    let read = &self.patterns[*index];
                    match every(form, &read.said.read, Order::Written) {
                        Ok(ways) => matched.push((*index, ways)),
                        Err(gave_up) => return Err((read, gave_up)),
                    }
                }
                Ok(matched)
            });
            let matched = match matched {
                Ok(matched) => matched,
                Err((read, gave_up)) => {
                    held.forms
                        .refused
                        .insert(at, self.gave_up_on(form, read, gave_up));
                    continue;
                }
            };
            let mut each = Vec::new();
            for (index, ways) in matched {
                let read = &self.patterns[index];
                // A way in which a run the rule reads member by member
                // took no member is one the rule concludes nothing of:
                // nothing is kept of it, and the engine is asked nothing
                // about it.
                let ways: Vec<Bindings<'f>> = match read.said.members.is_empty() {
                    true => ways,
                    false => ways
                        .into_iter()
                        .filter(|way| {
                            !read.said.members.iter().any(|name| {
                                matches!(way.get(name), Some(Binding::Many(none)) if none.is_empty())
                            })
                        })
                        .collect(),
                };
                if ways.is_empty() {
                    continue;
                }
                if !read.said.each && read.said.kept.is_empty() {
                    with.push(resolved(&read.fits, Value::Boolean(true))?);
                } else {
                    for (number, way) in ways.iter().enumerate() {
                        let mut parts = Vec::with_capacity(read.parts.len());
                        for ((attribute, name), takes) in
                            read.parts.iter().zip(&read.said.kept).zip(&read.said.takes)
                        {
                            // A run the rule reads member by member is
                            // kept so: a fact a member, and no list.
                            if read.said.members.contains(name) {
                                if let Some(Binding::Many(members)) = way.get(name) {
                                    for member in members {
                                        parts.push(resolved(attribute, member.value()?)?);
                                    }
                                }
                                continue;
                            }
                            // A variable under a key the form leaves out
                            // took nothing: no fact says its part.
                            if let Some(part) = kept(way, name, *takes)? {
                                parts.push(resolved(attribute, part)?);
                            }
                        }
                        match read.said.each {
                            true => {
                                let way = entity(format!("way:{at}-{index}-{number}"))?;
                                with.push(resolved(&read.way, Value::Entity(way.clone()))?);
                                if !parts.is_empty() {
                                    each.push(ConceptStatement {
                                        this: way,
                                        with: parts,
                                    });
                                }
                            }
                            false => with.append(&mut parts),
                        }
                    }
                }
                if read.carried {
                    held.forms.ways.insert((at, index), ways);
                }
            }
            held.facts.append(&mut each);
            if !with.is_empty() {
                held.facts.push(ConceptStatement { this, with });
            }
        }
        Ok(held)
    }

    /// What the rules test of single parts of a form of `word`, as facts
    /// of the form `form`: each part one of the tests holds of.
    fn parts_tested(
        &self,
        word: &str,
        form: &Syntax,
    ) -> Result<Vec<(&AttributeDescriptor, Value)>, Error> {
        let mut with = Vec::new();
        let Some(tests) = self.tests.get(word) else {
            return Ok(with);
        };
        let mut parts = Vec::new();
        tested::parts(form, &mut parts);
        let mut values: Vec<Option<Value>> = vec![None; parts.len()];
        for (kind, attribute) in tests {
            for (part, value) in parts.iter().zip(&mut values) {
                if !tested::holds(kind, part) {
                    continue;
                }
                let value = match value {
                    Some(value) => value,
                    empty => empty.insert(part.value()?),
                };
                with.push((attribute, value.clone()));
            }
        }
        Ok(with)
    }

    /// The facts of `held` in a store in memory: nothing is committed,
    /// and no branch holds it.
    pub fn stored<'f>(&self, held: Held<'f>) -> Result<(Ephemeral, Forms<'f>), Error> {
        let memory = Ephemeral::new();
        for fact in held.facts {
            memory
                .assert(fact)
                .map_err(|error| refused("holding a form in memory", error))?;
        }
        Ok((memory, held.forms))
    }

    /// What is kept of what rounds were asked. Nothing is done while it
    /// is locked that could leave it half written, so a lock another
    /// thread let go by panicking is taken as it is.
    fn kept_asked(&self) -> MutexGuard<'_, HashMap<Vec<String>, Arc<Asked>>> {
        self.asked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What forms that apply `words` are asked: the rules that need no
    /// other word, and a query for each relation one of them concludes.
    fn asking(&self, words: &BTreeSet<String>) -> Arc<Asked> {
        let key: Vec<String> = words.iter().cloned().collect();
        if let Some(asked) = self.kept_asked().get(&key) {
            return asked.clone();
        }
        let applied = |needs: &[String]| needs.iter().all(|word| words.contains(word));
        let laid = |rule: &Compiled| rule.needs.as_deref().is_none_or(applied);
        // One query where some rule laid here concludes something about
        // a form: its copy says what, and which rule.
        let copy = |later: bool| {
            self.compiled
                .iter()
                .any(|rule| rule.origin && rule.later == later && laid(rule))
        };
        let ask = self.ask.clone().filter(|_| copy(false));
        let later = self.later.clone().filter(|_| copy(true));
        let mut layer = QueryLayer::new();
        for rule in &self.compiled {
            if laid(rule) {
                layer = layer.with(rule.rule.clone());
            }
        }
        let asked = Arc::new(Asked {
            ask,
            later,
            laid: layer,
            kept: KeptRules::new(),
        });
        let mut kept = self.kept_asked();
        if kept.len() >= ASKED {
            kept.clear();
        }
        kept.insert(key, asked.clone());
        asked
    }

    /// What the rules conclude about the forms `memory` holds, `forms`
    /// as [`stored`](Self::stored) gave them with it: one query a
    /// relation, over every form, by the rules that can conclude
    /// something about a form of the words these apply.
    pub async fn asked<E: Reader>(
        &self,
        memory: &Ephemeral,
        forms: &Forms<'_>,
        env: &E,
    ) -> Result<Answers, Error> {
        let asking = self.asking(&forms.words);
        let rows = match &asking.ask {
            Some(select) => self.answered(select, &asking, memory, env).await?,
            None => Vec::new(),
        };
        Ok(Answers { rows })
    }

    /// What the rules that read `:syntax/origin*` conclude about the
    /// forms `memory` holds, `answers` what the other rules concluded
    /// about them ([`asked`](Self::asked)): the rows of `answers` are
    /// given under [`ORIGIN_ATTRIBUTE`] of each form, in `memory` and so
    /// in no layer of a branch, and those rules are asked. What they
    /// conclude is added to `answers`.
    ///
    /// A rule that reads the origin reads what the rules that do not
    /// read it concluded, about the forms of this round: what another
    /// such rule concludes is no row it reads.
    async fn asked_later<E: Reader>(
        &self,
        forms: &[&Syntax],
        memory: &Ephemeral,
        held: &Forms<'_>,
        answers: &mut Answers,
        env: &E,
    ) -> Result<(), Error> {
        let asking = self.asking(&held.words);
        let Some(select) = &asking.later else {
            return Ok(());
        };
        let told = self.told();
        let mut by_form: HashMap<&Entity, Vec<(Conclusion, &Value, usize)>> = HashMap::new();
        for (conclusion, entity, value, rule) in &answers.rows {
            by_form
                .entry(entity)
                .or_default()
                .push((*conclusion, value, *rule));
        }
        for (at, ((form, entity), first)) in forms
            .iter()
            .zip(&held.entities)
            .zip(&held.first)
            .enumerate()
        {
            let Some(said) = by_form.get(entity).filter(|_| at == *first) else {
                continue;
            };
            let mut with = Vec::with_capacity(said.len());
            for (kind, value, rule) in said {
                // A conclusion that cannot be read back is no row.
                let concluded = match self.said_of(form, (*first, held), *kind, value) {
                    Ok(Said::Text(text)) => Value::String(text),
                    Ok(Said::Form(made)) => match made.value() {
                        Ok(value) => value,
                        Err(_) => continue,
                    },
                    Err(_) => continue,
                };
                let record = row::record(*kind, concluded, &told[*rule])?;
                with.push(
                    self.given
                        .resolve(record)
                        .map_err(|error| refused("a fact of an origin", error))?,
                );
            }
            if !with.is_empty() {
                memory
                    .assert(ConceptStatement {
                        this: entity.clone(),
                        with,
                    })
                    .map_err(|error| refused("holding an origin in memory", error))?;
            }
        }
        let mut later = self.answered(select, &asking, memory, env).await?;
        answers.rows.append(&mut later);
        Ok(())
    }

    /// The rows `select` answers over `memory` and the rules `asking`
    /// lays: each conclusion of a copy about a form, as the engine gave
    /// it, with the rule the copy says.
    async fn answered<E: Reader>(
        &self,
        select: &PremiseQuery,
        asking: &Asked,
        memory: &Ephemeral,
        env: &E,
    ) -> Result<Vec<(Conclusion, Entity, Value, usize)>, Error> {
        let mut rows = Vec::new();
        {
            let (answered, report) = QueryLayer::from(memory)
                .join(asking.laid.clone())
                .keeping(&asking.kept)
                .select(select.clone())
                .perform(env)
                .try_report()
                .await
                .map_err(|error| refused("the engine, asked what the rules conclude", error))?;
            // A rule the engine left out would be a conclusion missing
            // with nothing said.
            if let Some(left) = crate::store::left_out_of(report.entries()).first() {
                return Err(Error::Refused(format!(
                    "the engine left a rule about syntax out of its answer: {left:?}"
                )));
            }
            let unread = |what: &str| {
                Error::Read(format!(
                    "what the copy of a rule about syntax concluded has no {what}"
                ))
            };
            for row in answered {
                let (Some(Value::Entity(form)), Some(said)) = (row.get(FORM), row.get(CONCLUDED))
                else {
                    continue;
                };
                let Value::Composite(fields) = said else {
                    return Err(unread("fields"));
                };
                let (mut concluded, mut conclusion, mut rule) = (None, None, None);
                for (key, value) in fields.entries() {
                    match (key, value) {
                        (Value::String(key), value) if key == ORIGIN_CONCLUDED => {
                            concluded = Some(value);
                        }
                        (Value::String(key), Value::String(kind)) if key == ORIGIN_KIND => {
                            conclusion = Conclusion::of_kind(&kind);
                        }
                        // The copy says its rule by a name, and a rule
                        // written again is its first.
                        (Value::String(key), Value::String(name)) if key == ORIGIN_RULE => {
                            rule = self
                                .said
                                .get(&name)
                                .and_then(|rule| self.same.get(*rule).copied());
                        }
                        _ => {}
                    }
                }
                // A record with no `concluded` is the rule's own record
                // with the two fields written into it.
                let concluded = concluded.unwrap_or_else(|| said.clone());
                let conclusion = conclusion.ok_or_else(|| unread("kind"))?;
                let rule = rule.ok_or_else(|| unread("rule"))?;
                rows.push((conclusion, form.clone(), concluded, rule));
            }
        }
        Ok(rows)
    }

    /// What `answers` say about each of `forms`, held as `held`: each
    /// template filled with what its rule concluded and with the parts
    /// its patterns took, the rules that disagree about a form refused,
    /// and a form its patterns gave up on refused.
    pub fn concluded(
        &self,
        forms: &[&Syntax],
        held: &Forms<'_>,
        answers: Answers,
    ) -> Vec<(Outcome, Vec<String>)> {
        self.concluded_into(forms, held, answers, None)
    }

    /// [`concluded`](Self::concluded), the rows of each form's origin
    /// gathered into `gathered` where it is given.
    ///
    /// What the engine answered is first read back as the rows of each
    /// form's origin: what each rule concluded about it, by which
    /// relation. What becomes of the form is decided from those rows
    /// and from nothing else ([`outcome`](Self::outcome)).
    fn concluded_into(
        &self,
        forms: &[&Syntax],
        held: &Forms<'_>,
        answers: Answers,
        mut gathered: Option<&mut Gathered>,
    ) -> Vec<(Outcome, Vec<String>)> {
        let mut by_form: HashMap<Entity, Vec<(Conclusion, Value, usize)>> = HashMap::new();
        for (conclusion, entity, value, rule) in answers.rows {
            by_form
                .entry(entity)
                .or_default()
                .push((conclusion, value, rule));
        }
        forms
            .iter()
            .zip(&held.entities)
            .zip(&held.first)
            .map(|((form, entity), first)| {
                if let Some(error) = held.refused.get(first) {
                    return (Outcome::Refused(error.clone()), Vec::new());
                }
                let Some(said) = by_form.get(entity) else {
                    return (Outcome::Nothing, Vec::new());
                };
                let mut rows: Vec<Row> = said
                    .iter()
                    .map(|(kind, value, rule)| Row {
                        kind: *kind,
                        rule: *rule,
                        said: self.said_of(form, (*first, held), *kind, value),
                    })
                    .collect();
                let (settled, warnings) = self.outcome(form, &rows);
                // The rows are gathered whole where they are asked for;
                // where they are not, the forms the outcome holds are
                // taken out of them.
                if let Some(gathered) = &mut gathered {
                    gathered.extend(rows.iter().map(|row| ((*form).clone(), row.clone())));
                }
                let mut taken = |at: usize| match std::mem::replace(
                    &mut rows[at].said,
                    Ok(Said::Text(String::new())),
                ) {
                    Ok(Said::Form(made)) => made,
                    Ok(Said::Text(text)) => Syntax::Constant(Value::String(text)),
                    Err(_) => Syntax::Blank,
                };
                let outcome = match settled {
                    Settled::Nothing => Outcome::Nothing,
                    Settled::Refused(error) => Outcome::Refused(error),
                    Settled::Expansion { row, rule } => Outcome::Expansion {
                        form: taken(row),
                        rule,
                    },
                    Settled::Results(places) => {
                        Outcome::Results(places.into_iter().map(&mut taken).collect())
                    }
                };
                (outcome, warnings)
            })
            .collect()
    }

    /// What a rule concluded about `form` by `kind`, `concluded` as the
    /// engine gave it, read back: the text of an error or a warning, and
    /// otherwise the form ([`made`](Self::made)).
    fn said_of(
        &self,
        form: &Syntax,
        held: (usize, &Forms<'_>),
        kind: Conclusion,
        concluded: &Value,
    ) -> Result<Said, Error> {
        if !matches!(kind, Conclusion::Error | Conclusion::Warning) {
            return self.made(form, held, concluded).map(Said::Form);
        }
        Ok(match self.text(concluded) {
            Some(text) => Said::Text(text),
            None => match self.made(form, held, concluded) {
                Ok(form) => Said::Form(form),
                Err(_) => Said::Text(format!("{concluded:?}")),
            },
        })
    }

    /// `gathered` as rows of `:syntax/origin*`, each once, in the order
    /// of the text of their forms: the rule of each by the entity that
    /// tells it from another ([`told`](Self::told)), so one rule written
    /// twice, or in two spellings, gives one row. A conclusion that
    /// could not be read back as a form is none.
    fn origins(&self, gathered: Gathered) -> Vec<Origin> {
        let told = self.told();
        let mut rows: BTreeMap<(String, Conclusion, String, String), Origin> = BTreeMap::new();
        for (form, row) in gathered {
            let concluded = match row.said {
                Ok(Said::Form(form)) => form,
                Ok(Said::Text(text)) => Syntax::Constant(Value::String(text)),
                Err(_) => continue,
            };
            let rule = told[row.rule].clone();
            let key = (
                form.to_string(),
                row.kind,
                concluded.to_string(),
                rule.to_string(),
            );
            rows.entry(key).or_insert(Origin {
                form,
                kind: row.kind,
                concluded,
                rule,
            });
        }
        rows.into_values().collect()
    }

    /// The refusal of `form`, which the pattern `read` gave up matching.
    fn gave_up_on(&self, form: &Syntax, read: &Read, gave_up: GaveUp) -> Error {
        let rules: Vec<String> = read.rules.iter().map(|rule| self.called(*rule)).collect();
        match gave_up {
            GaveUp::Budget => spent(form, &rules),
        }
    }

    /// One round: what the rules conclude about each of `forms`.
    pub async fn round<E: Reader>(
        &self,
        forms: &[&Syntax],
        env: &E,
    ) -> Result<Vec<(Outcome, Vec<String>)>, Error> {
        self.round_into(forms, env, None).await
    }

    /// [`round`](Self::round), the rows of each form's origin gathered
    /// into `gathered` where it is given.
    async fn round_into<E: Reader>(
        &self,
        forms: &[&Syntax],
        env: &E,
        gathered: Option<&mut Gathered>,
    ) -> Result<Vec<(Outcome, Vec<String>)>, Error> {
        let (memory, held) = self.stored(self.held(forms)?)?;
        let mut answers = self.asked(&memory, &held, env).await?;
        if self.later.is_some() {
            self.asked_later(forms, &memory, &held, &mut answers, env)
                .await?;
        }
        Ok(self.concluded_into(forms, &held, answers, gathered))
    }

    /// The origin of what one round concludes about `forms`: for each
    /// conclusion, the form it is about, what was concluded, and the
    /// rule that concluded it, a form refused as ambiguous included.
    pub async fn origin<E: Reader>(
        &self,
        forms: &[&Syntax],
        env: &E,
    ) -> Result<Vec<Origin>, Error> {
        let mut gathered = Vec::new();
        self.round_into(forms, env, Some(&mut gathered)).await?;
        Ok(self.origins(gathered))
    }

    /// [`expand`](Self::expand), with the origin of every conclusion
    /// reached on the way: about each written form, each form it was
    /// expanded to, and each form inside one that a rule takes.
    pub async fn expand_with_origin<E: Reader>(
        &self,
        forms: &[Syntax],
        env: &E,
    ) -> Result<(Vec<Result<Expanded, Error>>, Vec<Origin>), Error> {
        let mut gathered = Vec::new();
        let expanded = self.expand_into(forms, env, Some(&mut gathered)).await?;
        Ok((expanded, self.origins(gathered)))
    }

    /// What each of `forms` comes to: the forms it stands for, or why
    /// it is refused. A form of a word no rule here takes stands as it
    /// is, for the compiler to take or to refuse. A form whose word a
    /// rule takes and that no rule concludes anything about is one
    /// nothing says the meaning of.
    ///
    /// What is said of a form, `(app/flip ?t @name :app.todo/flip)`, is
    /// no part of what a rule takes: the form is expanded without it, and
    /// it is said of the definitions the form comes to, which is the
    /// caller's to do, as it is of a form no rule takes.
    ///
    /// Each expansion is asked about again in the next round, a form
    /// changing only its own place. Once a form has come to the forms it
    /// stands for, the forms inside them that a rule takes are asked
    /// about the same way, each in its place ([`Rules::settled`]). One
    /// written form takes at most [`STEPS`] expansions on one chain,
    /// grows no further than today's expander lets a form grow, and
    /// never comes to a form it was before.
    ///
    /// The error is the engine's: a query that failed. A form's own
    /// refusal is its entry.
    pub async fn expand<E: Reader>(
        &self,
        forms: &[Syntax],
        env: &E,
    ) -> Result<Vec<Result<Expanded, Error>>, Error> {
        self.expand_into(forms, env, None).await
    }

    /// [`expand`](Self::expand), the rows of the origin of every form
    /// asked about gathered into `gathered` where it is given.
    async fn expand_into<E: Reader>(
        &self,
        forms: &[Syntax],
        env: &E,
        mut gathered: Option<&mut Gathered>,
    ) -> Result<Vec<Result<Expanded, Error>>, Error> {
        if let Some(source) = &self.source {
            record::note(source, forms);
        }
        let mut done: Vec<Option<Result<Expanded, Error>>> = forms.iter().map(|_| None).collect();
        let mut open: Vec<Walk> = forms
            .iter()
            .enumerate()
            .map(|(slot, form)| Walk {
                slot,
                whole: Some(match form {
                    Syntax::Said(form, _) => (**form).clone(),
                    form => form.clone(),
                }),
                seen: Vec::new(),
                through: Vec::new(),
                warnings: Vec::new(),
                parts: SPARE.saturating_add(form.extent().1.saturating_mul(GROWTH)),
                forms: Vec::new(),
                sites: Vec::new(),
                reference: None,
            })
            .collect();
        while !open.is_empty() {
            // A form of a word no rule takes stands for itself, and a
            // form with nothing left to ask about is done.
            let mut asking = Vec::new();
            for mut walk in open {
                if let Some(form) = walk
                    .whole
                    .take_if(|form| !form.applies().is_some_and(|word| self.takes(word)))
                    && let Err(error) = self.settled(&mut walk, vec![form])
                {
                    done[walk.slot] = Some(Err(error));
                    continue;
                }
                match walk.whole.is_none() && walk.sites.is_empty() {
                    true => {
                        done[walk.slot] = Some(Ok(Expanded {
                            forms: walk.forms,
                            through: walk.through,
                            warnings: walk.warnings,
                        }));
                    }
                    false => asking.push(walk),
                }
            }
            if asking.is_empty() {
                break;
            }
            // One round asks about the whole forms and the forms inside
            // together.
            let mut asked: Vec<Syntax> = Vec::new();
            for walk in &asking {
                match &walk.whole {
                    Some(form) => asked.push(form.clone()),
                    None => {
                        for site in &walk.sites {
                            let node = phase::node_at(&walk.forms[site.within], &site.path)
                                .expect("a site is a part of its form");
                            asked.push(node.clone());
                        }
                    }
                }
            }
            let references: Vec<&Syntax> = asked.iter().collect();
            let mut outcomes = self
                .round_into(&references, env, gathered.as_deref_mut())
                .await?
                .into_iter();
            open = Vec::new();
            for mut walk in asking {
                let written = &forms[walk.slot];
                let result = match walk.whole.take() {
                    Some(form) => {
                        let (outcome, warnings) = outcomes.next().expect("an outcome a form");
                        walk.warnings.extend(warnings);
                        self.whole(&mut walk, form, outcome, written)
                    }
                    None => {
                        let sites = std::mem::take(&mut walk.sites);
                        let said: Vec<_> = outcomes.by_ref().take(sites.len()).collect();
                        sites
                            .into_iter()
                            .zip(said)
                            .try_for_each(|(site, (outcome, warnings))| {
                                walk.warnings.extend(warnings);
                                self.inside(&mut walk, site, outcome, written)
                            })
                    }
                };
                match result {
                    Ok(()) => open.push(walk),
                    Err(error) => done[walk.slot] = Some(Err(error)),
                }
            }
        }
        Ok(done
            .into_iter()
            .map(|result| result.expect("every form is settled or refused"))
            .collect())
    }

    /// Take what the rules concluded about `form`, the whole form `walk`
    /// is at: its expansion is asked about next, and its results are the
    /// forms it stands for.
    fn whole(
        &self,
        walk: &mut Walk,
        form: Syntax,
        outcome: Outcome,
        written: &Syntax,
    ) -> Result<(), Error> {
        match outcome {
            Outcome::Nothing => Err(Error::Unknown(form.to_string())),
            Outcome::Refused(error) => Err(error),
            Outcome::Results(mut results) => {
                // The forms one use gives share the variables that are
                // its own.
                let count = walk.through.len();
                for result in &mut results {
                    named_apart(result, || walk.tag(written, "", count))?;
                }
                self.settled(walk, results)
            }
            Outcome::Expansion {
                form: mut made,
                rule,
            } => {
                let count = walk.through.len();
                named_apart(&mut made, || walk.tag(written, "", count))?;
                walk.through.push(rule);
                if made == form || walk.seen.contains(&made) {
                    return Err(Error::Cycle(written.to_string(), walk.through.clone()));
                }
                if walk.through.len() > STEPS {
                    return Err(endless(written, steps_past(), walk.through.clone()));
                }
                if let Some(past) = past(&made, walk.parts) {
                    return Err(endless(written, past, walk.through.clone()));
                }
                walk.seen.push(form);
                walk.whole = Some(made);
                Ok(())
            }
        }
    }

    /// Take what the rules concluded about the form at `site`, a form
    /// inside a form `walk` came to.
    ///
    /// - An expansion stands in the form's place, and is asked about
    ///   next where a rule takes its word; where none does, the forms
    ///   inside it are.
    /// - Nothing concluded leaves the form as it stands, for the
    ///   compiler to take or to refuse, and the forms inside it are
    ///   asked about next. The form around it is not asked about again.
    /// - An error refuses the written form, and a warning is said of it.
    /// - A result is refused: a claim, an induction or a deduction is
    ///   what a form written on its own stands for, and nothing says
    ///   what one means among the parts of another form.
    fn inside(
        &self,
        walk: &mut Walk,
        site: Site,
        outcome: Outcome,
        written: &Syntax,
    ) -> Result<(), Error> {
        let Site {
            within,
            path,
            place,
            count,
            mut through,
            mut seen,
        } = site;
        let node = phase::node_at(&walk.forms[within], &path)
            .expect("a site is a part of its form")
            .clone();
        let mut found = Vec::new();
        match outcome {
            Outcome::Refused(error) => return Err(error),
            Outcome::Results(results) => {
                return Err(Error::Refused(format!(
                    "{node} is written inside {written}, and its rules conclude {}: a claim, \
                     an induction or a deduction is what a form written on its own stands \
                     for. A form inside another is given the one form compiled in its place, \
                     by `:syntax/expansion`",
                    match results.len() {
                        1 => "a result of it".to_string(),
                        many => format!("{many} results of it"),
                    }
                )));
            }
            Outcome::Nothing => {
                self.sites(&node, &mut path.clone(), &mut found);
                seen = Vec::new();
            }
            Outcome::Expansion {
                form: mut made,
                rule,
            } => {
                named_apart(&mut made, || walk.tag(written, &place, count))?;
                through.push(rule.clone());
                walk.through.push(rule);
                if made == node || seen.contains(&made) {
                    return Err(Error::Cycle(written.to_string(), through));
                }
                if count >= STEPS {
                    return Err(endless(written, steps_past(), through));
                }
                self.site(&made, &mut path.clone(), &mut found);
                let found = placed(&made, path.len(), &place, found)?;
                *part_mut(&mut walk.forms[within], &path).expect("a site is a part of its form") =
                    made;
                if let Some(past) = past(&walk.forms[within], walk.parts) {
                    return Err(endless(written, past, through));
                }
                // What stands in the place now is one step further along
                // the chain; a form inside it starts a chain of its own.
                match found.as_slice() {
                    [(again, _)] if *again == path => seen.push(node),
                    _ => seen = Vec::new(),
                }
                walk.sites
                    .extend(found.into_iter().map(|(path, place)| Site {
                        within,
                        path,
                        place,
                        count: count + 1,
                        through: through.clone(),
                        seen: seen.clone(),
                    }));
                return Ok(());
            }
        }
        let found = placed(&node, path.len(), &place, found)?;
        walk.sites
            .extend(found.into_iter().map(|(path, place)| Site {
                within,
                path,
                place,
                count,
                through: through.clone(),
                seen: seen.clone(),
            }));
        Ok(())
    }

    /// `forms` are what the written form of `walk` stands for. Every
    /// form inside one of them that a rule takes, and that stands in
    /// the core forms it is, is a place to ask about.
    ///
    /// Only a core form is looked into, a rule or a write: a form of the
    /// notation's own spelling, `(deduce head premise…)`, is brought to
    /// its core forms by the notation's own rules to see what stands in
    /// them, and stays as it is spelled, so that the compiler reads
    /// what its author wrote. What is inside a quote or a backtick is
    /// data, and no place.
    fn settled(&self, walk: &mut Walk, forms: Vec<Syntax>) -> Result<(), Error> {
        for form in forms {
            let mut found = Vec::new();
            self.sites(&form, &mut Vec::new(), &mut found);
            if !found.is_empty() {
                let standing = self.standing(&form);
                found.retain(|path| {
                    phase::node_at(&form, path).is_some_and(|node| standing.contains(node))
                });
            }
            let within = walk.forms.len();
            let found = placed(&form, 0, &within.to_string(), found)?;
            walk.forms.push(form);
            walk.sites
                .extend(found.into_iter().map(|(path, place)| Site {
                    within,
                    path,
                    place,
                    count: walk.through.len(),
                    through: walk.through.clone(),
                    seen: Vec::new(),
                }));
        }
        Ok(())
    }

    /// The forms a rule takes that stand inside the core forms `form`
    /// is; none where it is no core form, or where the notation's own
    /// rules refuse it, which the compiler says of the form as it
    /// stands.
    fn standing(&self, form: &Syntax) -> Vec<Syntax> {
        let mut standing = Vec::new();
        for core in self.cores(form).unwrap_or_default() {
            if phase::Rule::is(&core) || !matches!(phase::Core::read(&core), Ok(Some(_))) {
                continue;
            }
            let mut found = Vec::new();
            self.sites(&core, &mut Vec::new(), &mut found);
            standing.extend(
                found
                    .iter()
                    .filter_map(|path| phase::node_at(&core, path).cloned()),
            );
        }
        standing
    }

    /// The core forms `form` is, as the notation's own rules make them
    /// of it: `(deduce head premise…)` is `(deduce {:when #{premise…}
    /// :assert #{head}})`. `None` where those rules refuse it, which the
    /// compiler says of the form as it stands.
    fn cores(&self, form: &Syntax) -> Option<Vec<Syntax>> {
        let steps = self.prelude.steps(form).ok()?;
        let last = steps.last().map_or(form, |step| &step.form);
        Some(match several(last) {
            Some(each) => each.to_vec(),
            None => vec![last.clone()],
        })
    }

    /// Each place inside `node` where a form a rule takes stands, in the
    /// order written: `path` is the way to `node`. A form found is not
    /// looked into, and neither is a quote.
    fn sites(&self, node: &Syntax, path: &mut Path, found: &mut Vec<Path>) {
        let mut each = |segment: Segment, part: &Syntax| {
            path.push(segment);
            self.site(part, path, found);
            path.pop();
        };
        match node {
            Syntax::Application(_, operand) => {
                for (at, item) in operand.items.iter().enumerate() {
                    each(Segment::Item(at), item);
                }
                for (label, term) in &operand.terms {
                    each(Segment::Term(label.clone()), term);
                }
            }
            Syntax::Tuple(items) => {
                for (at, item) in items.iter().enumerate() {
                    each(Segment::Item(at), item);
                }
            }
            Syntax::Map(entries) => {
                for (at, (_, value)) in entries.iter().enumerate() {
                    each(Segment::Value(at), value);
                }
            }
            _ => {}
        }
    }

    /// [`sites`](Self::sites), of `node` itself and then inside it.
    fn site(&self, node: &Syntax, path: &mut Path, found: &mut Vec<Path>) {
        match node.applies() {
            Some(QUASIQUOTE | QUOTE | "refusal") => {}
            Some(word) if self.takes(word) => found.push(path.clone()),
            _ => self.sites(node, path, found),
        }
    }

    /// What the rows of the origin of `form` come to, and the warnings
    /// among them. Nothing else is read: what each rule concluded about
    /// the form, and which rule, is all an ambiguity is told by.
    ///
    /// For one form and one relation, every rule that concludes anything
    /// concludes the same forms, or the rules disagree and the form is
    /// refused. A rule is told from another by its entity
    /// ([`told`](Self::told)) and never by its name: two rules with one
    /// entity are one rule, so a rule written twice, or under two names,
    /// disagrees with nothing, and a refusal names each rule once, by
    /// its name and its entity ([`said`](Self::said)).
    fn outcome(&self, form: &Syntax, rows: &[Row]) -> (Settled, Vec<String>) {
        // The rows, by the relation and then by the rule.
        let mut by: BTreeMap<Conclusion, BTreeMap<usize, Vec<usize>>> = BTreeMap::new();
        for (at, row) in rows.iter().enumerate() {
            by.entry(row.kind)
                .or_default()
                .entry(row.rule)
                .or_default()
                .push(at);
        }
        let texts = |conclusion: Conclusion| -> Vec<String> {
            let mut texts: Vec<String> = by
                .get(&conclusion)
                .into_iter()
                .flat_map(|rules| rules.values().flatten())
                .filter_map(|at| match &rows[*at].said {
                    Ok(Said::Text(text)) => Some(text.clone()),
                    Ok(Said::Form(form)) => Some(form.to_string()),
                    Err(_) => None,
                })
                .collect();
            texts.sort();
            texts.dedup();
            texts
        };
        let warnings = texts(Conclusion::Warning);
        let errors = texts(Conclusion::Error);
        if !errors.is_empty() {
            return (
                Settled::Refused(Error::Refused(format!("{form}: {}", errors.join("; ")))),
                warnings,
            );
        }
        let form_at = |at: usize| -> Result<&Syntax, Error> {
            match &rows[at].said {
                Ok(Said::Form(made)) => Ok(made),
                Ok(Said::Text(text)) => Err(Error::Read(format!(
                    "a rule concluded the text {text:?} where it concludes a form"
                ))),
                Err(error) => Err(error.clone()),
            }
        };

        // The forms each rule concluded by `conclusion`, each the place
        // of its row under the entity that names the form: two rows that
        // say one form are one. `one` says which rules are one rule.
        //
        // The name tells a form from another concluded by the same
        // relation, and one form alone has no other to be told from: it
        // is not written as a value, and is refused all the same where it
        // is a tree that is no form (a key or a member written twice, a
        // name too long).
        type Concluded = BTreeMap<usize, BTreeMap<String, usize>>;
        let forms_of =
            |conclusion: Conclusion, one: &dyn Fn(usize) -> usize| -> Result<Concluded, Error> {
                let mut concluded: Concluded = BTreeMap::new();
                let alone = by
                    .get(&conclusion)
                    .is_some_and(|rules| rules.values().map(Vec::len).sum::<usize>() == 1);
                for (rule, places) in by.get(&conclusion).into_iter().flatten() {
                    for at in places {
                        let made = form_at(*at)?;
                        let named = match alone {
                            true => {
                                if !fit::valid(made) {
                                    made.value()?;
                                }
                                String::new()
                            }
                            false => Syntax::entity_of(&made.value()?)?.to_string(),
                        };
                        concluded.entry(one(*rule)).or_default().insert(named, *at);
                    }
                }
                Ok(concluded)
            };
        let settle = |one: &dyn Fn(usize) -> usize| -> Result<Settled, Error> {
            let expansions = forms_of(Conclusion::Expansion, one)?;
            let mut results = Vec::new();
            let mut concluding: Vec<usize> = Vec::new();
            for conclusion in [
                Conclusion::Claim,
                Conclusion::Induction,
                Conclusion::Deduction,
            ] {
                let concluded = forms_of(conclusion, one)?;
                // Every rule that concludes by this relation concludes the
                // same forms, or they disagree.
                let mut rules = concluded.iter();
                if let Some((_, first)) = rules.next()
                    && rules.any(|(_, other)| !other.keys().eq(first.keys()))
                {
                    return Err(Error::Several(
                        form.to_string(),
                        quoted(self.conflicting(concluded.keys())),
                        format!(
                            "the rules conclude different forms by :{}: {ADVICE}",
                            conclusion.written()
                        ),
                    ));
                }
                concluding.extend(concluded.keys().copied());
                let mut places: Vec<usize> = concluded
                    .into_values()
                    .next()
                    .map(|forms| forms.into_values().collect())
                    .unwrap_or_default();
                if places.len() > 1 {
                    let mut texts: Vec<(String, usize)> = places
                        .into_iter()
                        .map(|at| Ok((form_at(at)?.to_string(), at)))
                        .collect::<Result<_, Error>>()?;
                    texts.sort();
                    places = texts.into_iter().map(|(_, at)| at).collect();
                }
                results.extend(places);
            }
            let distinct: BTreeMap<&String, usize> = expansions
                .values()
                .flatten()
                .map(|(name, at)| (name, *at))
                .collect();
            match (distinct.len(), results.is_empty()) {
                (0, true) => Ok(Settled::Nothing),
                (0, false) => Ok(Settled::Results(results)),
                (_, false) => Err(Error::Refused(format!(
                    "{form} is given an expansion by {} and a result by {}: a form is expanded \
                     to another form or stands for its results, not both",
                    named(self.conflicting(expansions.keys()).iter()),
                    named(self.conflicting(concluding.iter()).iter()),
                ))),
                (1, true) => {
                    let rule = expansions
                        .keys()
                        .map(|rule| self.called(*rule))
                        .min()
                        .expect("an expansion");
                    let row = distinct.into_values().next().expect("an expansion");
                    Ok(Settled::Expansion { row, rule })
                }
                (count, true) if expansions.len() == 1 => Err(Error::Refused(format!(
                    "{form} is given {count} expansions by the rule {}: a form has one expansion, \
                     and several forms it stands for are concluded as results, `:syntax/induction*`",
                    named(self.conflicting(expansions.keys()).iter()),
                ))),
                (_, true) => Err(Error::Several(
                    form.to_string(),
                    quoted(self.conflicting(expansions.keys())),
                    format!("the rules conclude different expansions: {ADVICE}"),
                )),
            }
        };
        // The rules are told apart first as they were compiled, which
        // asks nothing more of them. A refusal names rules, and says how
        // many disagree, so it is settled again with the rules told by
        // their entities: where the inversion evaluates them, two
        // spellings of one rule are compiled apart and are one rule all
        // the same.
        let settled = match settle(&|rule| rule) {
            Ok(outcome) => Ok(outcome),
            Err(_) => settle(&|rule| self.alike(rule)),
        };
        match settled {
            Ok(outcome) => (outcome, warnings),
            Err(error) => (Settled::Refused(error), warnings),
        }
    }

    /// The text a rule concluded, where what it concluded is a text: what
    /// an error or a warning says.
    fn text(&self, concluded: &Value) -> Option<String> {
        let said = match self.eval {
            Eval::Engine => Some(concluded.clone()),
            Eval::Inverted => data::entries(concluded)
                .ok()
                .flatten()
                .and_then(|record| record.get("is").cloned()),
        };
        match said {
            Some(Value::String(text)) => Some(text),
            _ => None,
        }
    }

    /// The form a rule concluded, `concluded` what it concluded about
    /// `form`, held as `held`.
    ///
    /// Where the engine evaluates the rules whole, it is the tree of the
    /// value concluded. Where the inversion does, the rule concluded a
    /// record: the tree of the value under `is`, or, where the rule
    /// concluded what fills a template (`by`), the template filled by
    /// the notation's own filling ([`fill_in`]) with what the rule
    /// concluded and with the parts its patterns took of `form`, as the
    /// matcher bound them.
    fn made(
        &self,
        form: &Syntax,
        (first, held): (usize, &Forms<'_>),
        concluded: &Value,
    ) -> Result<Syntax, Error> {
        if self.eval == Eval::Engine {
            return tree(concluded);
        }
        let unread = |what: &str| Error::Read(format!("what a rule concluded has no {what}"));
        let record = data::entries(concluded)?.ok_or_else(|| unread("fields"))?;
        let is = record.get("is").ok_or_else(|| unread("value"))?;
        let Some(Value::String(key)) = record.get("by") else {
            return tree(is);
        };
        let head = self.heads.get(key).ok_or_else(|| unread("template"))?;
        let values = data::items(is)?.ok_or_else(|| unread("list of values"))?;
        let ways = match record.get("of") {
            Some(ways) => data::items(ways)?.ok_or_else(|| unread("list of ways"))?,
            None => Vec::new(),
        };
        if values.len() != head.concluded.len() || ways.len() != head.ways.len() {
            return Err(unread("value for each variable of its template"));
        }
        let mut bindings = Bindings::new();
        let mut taken: Vec<(&str, &Bindings<'_>)> = Vec::new();
        for (name, pattern) in &head.carried {
            let way = match taken.iter().find(|(held, _)| held == pattern) {
                Some((_, way)) => *way,
                None => {
                    let index = *self.by_name.get(pattern).ok_or_else(|| unread("pattern"))?;
                    let number = match head.ways.iter().position(|way| way == pattern) {
                        None => 0,
                        Some(at) => match &ways[at] {
                            Value::Entity(way) => way
                                .to_string()
                                .rsplit('-')
                                .next()
                                .and_then(|number| number.parse::<usize>().ok())
                                .ok_or_else(|| unread("way its form fits"))?,
                            _ => return Err(unread("way its form fits")),
                        },
                    };
                    let way = held
                        .ways
                        .get(&(first, index))
                        .and_then(|ways| ways.get(number))
                        .ok_or_else(|| unread("way its form fits"))?;
                    taken.push((pattern, way));
                    way
                }
            };
            // A variable the form's way left unbound is given nothing,
            // and stands as the template's own.
            for key in [name.clone(), row_key(name)] {
                if let Some(binding) = way.get(&key) {
                    bindings.insert(key, binding.clone());
                }
            }
        }
        // A set the engine gave for a variable no premise says gathers
        // is written as a set where the variable stands as one form.
        let mut sets: Vec<&str> = Vec::new();
        for ((name, reads), value) in head.concluded.iter().zip(&head.reads).zip(&values) {
            let tree = |value: &Value| tree(value).map(Cow::Owned);
            let trees = |value: &Value, what: &str| -> Result<Vec<Cow<'_, Syntax>>, Error> {
                data::items(value)?
                    .ok_or_else(|| unread(what))?
                    .iter()
                    .map(tree)
                    .collect()
            };
            let row = |value: &Value| -> Result<BTreeMap<String, Cow<'_, Syntax>>, Error> {
                data::entries(value)?
                    .ok_or_else(|| unread("named parts"))?
                    .iter()
                    .map(|(label, term)| Ok((label.to_string(), tree(term)?)))
                    .collect()
            };
            match reads {
                Reads::Part(Takes::One) => {
                    bindings.insert(name.clone(), Binding::One(tree(value)?));
                }
                Reads::Part(Takes::Many) => {
                    bindings.insert(name.clone(), Binding::Many(trees(value, "list of parts")?));
                }
                Reads::Part(Takes::Row) => {
                    bindings.insert(row_key(name), Binding::Row(row(value)?));
                }
                Reads::Part(Takes::ManyRow) => {
                    let both = data::entries(value)?.ok_or_else(|| unread("parts of a call"))?;
                    let (Some(items), Some(terms)) = (both.get(ITEMS), both.get(TERMS)) else {
                        return Err(unread("parts of a call"));
                    };
                    bindings.insert(name.clone(), Binding::Many(trees(items, "list of parts")?));
                    bindings.insert(row_key(name), Binding::Row(row(terms)?));
                }
                Reads::Gathered => {
                    let mut members = trees(value, "set of members")?;
                    members.retain(|member| **member != Syntax::Blank);
                    bindings.insert(name.clone(), Binding::Many(members));
                }
                Reads::Other => match value {
                    Value::Composite(composite) if composite.is_set() => {
                        let mut members = trees(value, "set of members")?;
                        members.retain(|member| **member != Syntax::Blank);
                        bindings.insert(name.clone(), Binding::Many(members));
                        sets.push(name);
                    }
                    Value::Composite(composite) if !composite.is_map() => {
                        bindings
                            .insert(name.clone(), Binding::Many(trees(value, "list of parts")?));
                    }
                    Value::Composite(_) if head.rows.contains(name) => {
                        bindings.insert(row_key(name), Binding::Row(row(value)?));
                    }
                    _ => {
                        bindings.insert(name.clone(), Binding::One(tree(value)?));
                    }
                },
            }
        }
        let written;
        let template = match sets.is_empty() {
            true => &head.template,
            false => {
                written = lower::as_sets(&head.template, &|name| sets.contains(&name));
                &written
            }
        };
        // Filling spends what one form may, as matching does.
        let (_, own) = grant(form);
        let (filled, ran_out) = bounded_with(FORM_WORK, 0, own, || {
            fill_in(template, &bindings, "", Order::Written)
        });
        match (filled, ran_out) {
            (Ok(filled), _) => Ok(filled),
            (Err(_), true) => Err(spent(form, &[])),
            (Err(error), false) => Err(error),
        }
    }
}

/// The field a call's parts with no name are kept under, where a
/// variable took them and its named parts ([`Takes::ManyRow`]).
const ITEMS: &str = "items";

/// The field a call's named parts are kept under beside [`ITEMS`].
const TERMS: &str = "terms";

/// The value the part `name` took in `way` is kept as, by what it
/// `takes`: a form the value of its tree ([`Syntax::value`]), several a
/// list of theirs, and named parts a record of theirs. `None` where the
/// way bound nothing for it.
fn kept(way: &Bindings<'_>, name: &str, takes: Takes) -> Result<Option<Value>, Error> {
    let list = |trees: &[Cow<'_, Syntax>]| -> Result<Value, Error> {
        data::tuple(
            trees
                .iter()
                .map(|tree| tree.value())
                .collect::<Result<Vec<_>, _>>()?,
        )
    };
    let record = |row: &BTreeMap<String, Cow<'_, Syntax>>| -> Result<Value, Error> {
        data::map(
            row.iter()
                .map(|(label, term)| Ok((label.clone(), term.value()?)))
                .collect::<Result<Vec<_>, Error>>()?,
        )
    };
    let many = match way.get(name) {
        Some(Binding::Many(trees)) => Some(trees),
        _ => None,
    };
    let row = match way.get(&row_key(name)) {
        Some(Binding::Row(row)) => Some(row),
        _ => None,
    };
    Ok(match takes {
        Takes::One => match way.get(name) {
            Some(Binding::One(tree)) => Some(tree.value()?),
            _ => None,
        },
        Takes::Many => many.map(|trees| list(trees)).transpose()?,
        Takes::Row => row.map(record).transpose()?,
        Takes::ManyRow => match (many, row) {
            (Some(trees), Some(row)) => {
                Some(data::map([(ITEMS, list(trees)?), (TERMS, record(row)?)])?)
            }
            _ => None,
        },
    })
}

/// Each of `rules` between backticks, as a refusal lists them.
fn quoted(rules: Vec<String>) -> Vec<String> {
    rules.into_iter().map(|rule| format!("`{rule}`")).collect()
}

/// The refusal of `form`, whose patterns or whose template ran out of
/// the budget one form may spend.
fn spent(form: &Syntax, through: &[String]) -> Error {
    endless(
        form,
        format!(
            "the {FORM_WORK} units of budget the rules about syntax may spend on one form, \
             trying a set's members, comparing a map's keys and filling templates (a set \
             pattern that names the members it wants before members of any shape tries far \
             less)"
        ),
        through.to_vec(),
    )
}

/// A written form on its way.
struct Walk {
    /// Which of the forms given it is.
    slot: usize,
    /// The form the rules are asked about whole; none once it has come
    /// to the forms it stands for.
    whole: Option<Syntax>,
    /// Every form it was before, whole.
    seen: Vec<Syntax>,
    /// The rules whose expansions it went through, in order.
    through: Vec<String>,
    warnings: Vec<String>,
    /// The most parts it may grow to.
    parts: usize,
    /// The forms it stands for.
    forms: Vec<Syntax>,
    /// The forms inside them still to ask about.
    sites: Vec<Site>,
    /// The reference of the form as written, in base 58, once a
    /// variable was named apart by it ([`Walk::tag`]).
    reference: Option<String>,
}

impl Walk {
    /// The tag a variable that is an expansion's own is named apart by,
    /// `?due-tag`, for the expansion that the form at `place` inside
    /// `written` takes as step `count` of its chain.
    ///
    /// It is the first six bytes, in hexadecimal, of the reference of
    /// the text that says the three: the reference of the written form,
    /// the place, and the step. So it is the same wherever and whenever
    /// the written form is expanded by the same rules, whatever other
    /// forms stand beside it and whatever order they are asked about
    /// in; and two uses of a rule at two places of one form, or in two
    /// written forms, or at two steps of one chain, are named apart.
    ///
    /// The name is one a document can write, so that a form made with
    /// it is a form like any other: it prints as text that reads back
    /// as it, and the compiler takes it as written. It is apart from
    /// every name of the written form but one that ends in the same
    /// forty-eight bits, which the form's own reference decides.
    fn tag(&mut self, written: &Syntax, place: &str, count: usize) -> Result<String, Error> {
        let top = match &self.reference {
            Some(reference) => reference.clone(),
            None => {
                let reference = written.reference()?.as_bytes().to_base58();
                self.reference.insert(reference).clone()
            }
        };
        let said = Value::String(format!("{top} {place} {count}")).reference();
        Ok(said.as_bytes()[..6]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect())
    }
}

/// A place inside a form a written form came to, where a form a rule
/// takes stands.
struct Site {
    /// Which of the forms it is in.
    within: usize,
    /// The way to it there.
    path: Path,
    /// The way to it, said so that it is the same wherever the written
    /// form is expanded ([`way`]): what its expansion's own variables
    /// are named apart by.
    place: String,
    /// How many expansions the chain it is on took before it: those of
    /// the written form, and each that gave what stands here.
    count: usize,
    /// The rules of those expansions, in order.
    through: Vec<String>,
    /// The forms that stood here before, each expanded by a step of the
    /// chain: a step that gives one of them again goes round.
    seen: Vec<Syntax>,
}

/// Name every variable of `form` that is an expansion's own, `?due[]`
/// as it is read back, apart by the tag `tag` gives: `?due-tag`. The
/// tag is asked for only where there is such a variable.
fn named_apart(
    form: &mut Syntax,
    tag: impl FnOnce() -> Result<String, Error>,
) -> Result<(), Error> {
    let mut named = Vec::new();
    form.variables(&mut named);
    if !named.iter().any(|name| name.ends_with("[]")) {
        return Ok(());
    }
    fn tagged_in(node: &mut Syntax, tag: &str) {
        match node {
            Syntax::Variable(name) => {
                if let Some(own) = name.strip_suffix("[]") {
                    *name = format!("{own}-{tag}");
                }
            }
            Syntax::Application(operator, operand) => {
                tagged_in(operator, tag);
                operand
                    .items
                    .iter_mut()
                    .chain(operand.terms.values_mut())
                    .for_each(|part| tagged_in(part, tag));
            }
            Syntax::Map(entries) => entries.iter_mut().for_each(|(key, value)| {
                tagged_in(key, tag);
                tagged_in(value, tag);
            }),
            Syntax::Said(form, said) => {
                tagged_in(form, tag);
                said.iter_mut()
                    .flat_map(|said| &mut said.values)
                    .for_each(|value| tagged_in(value, tag));
            }
            Syntax::Tuple(items) => items.iter_mut().for_each(|item| tagged_in(item, tag)),
            Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
        }
    }
    tagged_in(form, &tag()?);
    Ok(())
}

/// Each of `found`, places inside `scanned`, with the place it is said
/// by: `place`, by which `scanned` is said, and the way from `scanned`
/// to it. A way in `found` is from the form `scanned` stands in, where
/// `scanned` is `depth` steps in.
fn placed(
    scanned: &Syntax,
    depth: usize,
    place: &str,
    found: Vec<Path>,
) -> Result<Vec<(Path, String)>, Error> {
    found
        .into_iter()
        .map(|path| {
            let place = format!("{place}{}", way(scanned, &path[depth..])?);
            Ok((path, place))
        })
        .collect()
}

/// The way `path` into `node`, said so that it is the same wherever the
/// form is read: a part of a call or of a list by its number, a named
/// part and an entry of a map by its name, and a member of a set, which
/// has no order, by the reference of the member.
fn way(node: &Syntax, path: &[Segment]) -> Result<String, Error> {
    let mut said = String::new();
    let mut at = node;
    for segment in path {
        let (step, next) = match (at, segment) {
            (Syntax::Application(_, operand), Segment::Item(index)) => {
                (format!("/{index}"), operand.items.get(*index))
            }
            (Syntax::Application(_, operand), Segment::Term(name)) => {
                (format!("/:{name}"), operand.terms.get(name))
            }
            (Syntax::Tuple(items), Segment::Item(index)) => {
                (format!("/{index}"), items.get(*index))
            }
            (Syntax::Map(entries), Segment::Value(index)) => match entries.get(*index) {
                Some((_, member)) if crate::select::is_set(at) => (
                    format!("/#{}", member.reference()?.as_bytes().to_base58()),
                    Some(member),
                ),
                Some((key, value)) => (format!("/{key}"), Some(value)),
                None => (String::new(), None),
            },
            _ => (String::new(), None),
        };
        at = next.ok_or_else(|| Error::Read("a place inside a form is no part of it".into()))?;
        said.push_str(&step);
    }
    Ok(said)
}

/// The refusal of `written`, whose expansion does not end.
fn endless(written: &Syntax, past: String, through: Vec<String>) -> Error {
    Error::Endless(Box::new(crate::Endless {
        form: written.to_string(),
        past,
        through,
    }))
}

/// What a form that takes more than [`STEPS`] expansions goes past.
fn steps_past() -> String {
    format!("the limit of {STEPS} rewrites per input form")
}

/// The bound `made` goes past, where a written form may grow to `parts`
/// parts; `None` where it is within.
fn past(made: &Syntax, most: usize) -> Option<String> {
    let (depth, parts) = made.extent();
    if depth > DEEPEST {
        Some(format!(
            "the nesting limit of {DEEPEST} levels, with a result {depth} levels deep"
        ))
    } else if parts > most {
        Some(format!(
            "the limit of {most} syntax nodes for this input, with an expansion of {parts} parts"
        ))
    } else {
        None
    }
}

/// The part of `tree` at `path`, to change.
fn part_mut<'a>(tree: &'a mut Syntax, path: &[Segment]) -> Option<&'a mut Syntax> {
    let Some((first, rest)) = path.split_first() else {
        return Some(tree);
    };
    let next = match (tree, first) {
        (Syntax::Application(_, operand), Segment::Item(at)) => operand.items.get_mut(*at)?,
        (Syntax::Application(_, operand), Segment::Term(name)) => operand.terms.get_mut(name)?,
        (Syntax::Tuple(items), Segment::Item(at)) => items.get_mut(*at)?,
        (Syntax::Map(entries), Segment::Value(at)) => &mut entries.get_mut(*at)?.1,
        _ => return None,
    };
    part_mut(next, rest)
}

/// Rules by name, as a refusal lists them.
fn named<'a>(rules: impl Iterator<Item = &'a String>) -> String {
    let mut names: Vec<String> = rules.map(|rule| format!("`{rule}`")).collect();
    names.sort();
    names.dedup();
    names.join(" and ")
}

/// The set of `members`, each once: a blank is no member of a set that
/// has another, and the set of none is the empty set.
fn set(members: Vec<Syntax>) -> Syntax {
    let mut kept: Vec<Syntax> = Vec::with_capacity(members.len());
    for member in members {
        if member != Syntax::Blank && !kept.contains(&member) {
            kept.push(member);
        }
    }
    phase::set(kept)
}

/// The tree a value a rule built keeps.
///
/// It is the tree [`Syntax::value`] keeps, read leniently in one way:
/// where a collection of forms stands and the value is the engine's own
/// set or list of them, which is what a premise that gathers binds, it
/// is read as that collection. So a set node's entries may be the forms
/// themselves rather than pairs of an empty key and a form, a set of the
/// engine standing where one form stands is the set of its members, and
/// a list the list of its items.
fn tree(value: &Value) -> Result<Syntax, Error> {
    let unread = |what: &str| Error::Read(format!("a form a rule concluded has no {what}"));
    let members = |value: &Value| -> Result<Vec<Syntax>, Error> {
        data::items(value)?
            .ok_or_else(|| unread("list of parts"))?
            .iter()
            .map(tree)
            .collect()
    };
    match value {
        Value::Composite(composite) if composite.is_set() => Ok(set(members(value)?)),
        Value::Composite(composite) if !composite.is_map() => Ok(Syntax::Tuple(members(value)?)),
        Value::Composite(_) => {
            let node = data::entries(value)?.ok_or_else(|| unread("fields"))?;
            let part = |field: &str| node.get(field).ok_or_else(|| unread(field));
            let kind = match part("type")? {
                Value::Entity(entity) => entity.to_string(),
                _ => return Err(unread("type")),
            };
            Ok(match kind.trim_end_matches(':') {
                "application" => {
                    let operand =
                        data::entries(part("operand")?)?.ok_or_else(|| unread("operand"))?;
                    let items = members(operand.get("items").ok_or_else(|| unread("items"))?)?;
                    let mut terms = BTreeMap::new();
                    let named =
                        data::entries(operand.get("terms").ok_or_else(|| unread("terms"))?)?
                            .ok_or_else(|| unread("terms"))?;
                    for (label, term) in named.iter() {
                        terms.insert(label.to_string(), tree(term)?);
                    }
                    Syntax::Application(
                        Box::new(tree(part("operator")?)?),
                        Parameters { items, terms },
                    )
                }
                // A variable that is the expansion's own is named with
                // an empty tag, which no text writes, until it is named
                // apart for the use it stands in ([`named_apart`]).
                "variable" => match (part("name")?, node.get(FRESH)) {
                    (Value::String(name), None) => Syntax::Variable(name.clone()),
                    (Value::String(name), Some(_)) => Syntax::Variable(tagged(name, "")),
                    _ => return Err(unread("name")),
                },
                "blank" => Syntax::Blank,
                "constant" => Syntax::Constant(part("value")?.clone()),
                "reference" => {
                    Syntax::Reference(data::spelled(part("name")?).ok_or_else(|| unread("name"))?)
                }
                "map" => {
                    let entries =
                        data::items(part("entries")?)?.ok_or_else(|| unread("entries"))?;
                    let mut pairs = Vec::with_capacity(entries.len());
                    let mut loose = false;
                    for entry in &entries {
                        match data::items(entry)?.as_deref() {
                            Some([key, value]) => pairs.push((tree(key)?, tree(value)?)),
                            // A form where a pair stands is a member of
                            // a set.
                            _ => {
                                loose = true;
                                pairs.push((Syntax::Reference(String::new()), tree(entry)?));
                            }
                        }
                    }
                    // A template's set says that it is one, so that one
                    // with no member is the empty set and not the empty
                    // map.
                    let is_set = node.get("set").is_some()
                        || loose
                        || crate::select::is_set(&Syntax::Map(pairs.clone()));
                    match is_set {
                        true => set(pairs.into_iter().map(|(_, member)| member).collect()),
                        false => Syntax::Map(pairs),
                    }
                }
                "tuple" => Syntax::Tuple(members(part("items")?)?),
                other => {
                    return Err(Error::Read(format!(
                        "a form a rule concluded has a node of no type this reads: {other}"
                    )));
                }
            })
        }
        // A value that is no node is the constant it is.
        other => Ok(Syntax::Constant(other.clone())),
    }
}

/// A template with each part of it that says one tree as that tree is
/// read back from the value it is kept as: a set's members in the order
/// the value keeps them. Such a part is a constant of the lowered rule,
/// and stands in what the rule concludes as it reads back. A part that
/// is kept as no value stands as written, for the form filled to be
/// refused by.
fn as_read_back(template: &Syntax) -> Syntax {
    if lower::fixed(template, true) {
        return template
            .value()
            .and_then(|value| tree(&value))
            .unwrap_or_else(|_| template.clone());
    }
    match template {
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(as_read_back(operator)),
            Parameters {
                items: operand.items.iter().map(as_read_back).collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), as_read_back(term)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (as_read_back(key), as_read_back(value)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(as_read_back).collect()),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A lowered rule that concludes something about a form and that no
    /// copy can be made of is refused where it is submitted, with what it
    /// is: compiled as it stands it would conclude a relation nothing
    /// asks, and its conclusions would be gone with nothing said. Where
    /// no copy is asked for, as when the rules are compiled to be told
    /// apart, it is submitted as it is.
    #[test]
    fn a_rule_that_concludes_and_has_no_copy_is_refused() -> Result<(), Error> {
        // What it concludes is not written as a fact of a form.
        let form = crate::parse("(deduce [?f :syntax-rule/expansion* 1] (?f :app/x 1))")?.remove(0);
        assert!(lower::concludes(&form), "{form}");
        assert!(
            lower::origin(&form, "marker", Eval::Engine, ORIGIN).is_none(),
            "{form}"
        );
        let rule = Lowered {
            name: Some("app/odd".into()),
            relations: vec!["syntax/expansion".into()],
            words: Vec::new(),
            concludes: vec![Conclusion::Expansion],
            rules: vec![form],
            needs: vec![Vec::new()],
            patterns: Vec::new(),
            heads: Vec::new(),
            tests: BTreeSet::new(),
        };
        let prelude = phase::Rules::prelude();
        for eval in [Eval::Inverted, Eval::Engine] {
            let mut submitted = Vec::new();
            let refused = Laid::default().submit(
                0,
                &rule,
                &prelude,
                Some((eval, "marker", false)),
                &mut submitted,
            );
            assert!(
                matches!(&refused, Err(Error::Read(why))
                    if why.contains("app/odd") && why.contains("was given no copy")),
                "{eval:?}: {refused:?}"
            );
            assert!(submitted.is_empty(), "{eval:?}: nothing is submitted");
        }
        let mut submitted = Vec::new();
        Laid::default().submit(0, &rule, &prelude, None, &mut submitted)?;
        assert_eq!(submitted.len(), 1);
        Ok(())
    }
}
