//! The rules about syntax of a text, compiled, and the rounds that
//! expand forms by them. See the [module](super).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use base58::ToBase58 as _;
use dialog_corpus::{Entity, Value};
use dialog_query::concept::descriptor::ConceptStatement;
use dialog_query::{AttributeDescriptor, ConceptQuery, DeductiveRule};
use dialog_repository::{Ephemeral, KeptRules, QueryLayer};
use serde_json::json;

use super::lower::whole::{
    AFTER_ATTRIBUTE, FORM_CLAIMS, KEY_ATTRIBUTE, KEYED_ATTRIBUTE, OPERATOR_ATTRIBUTE,
    VALUE_ATTRIBUTE, keyed,
};
use super::lower::{self, CLAIMS, Conclusion, FRESH, Head, Lowered, Pattern, Reads, Takes};
use super::{Eval, fit, record};
use crate::live::Reader;
use crate::pattern::every::{GaveUp, MOST, every};
use crate::pattern::{Binding, Bindings, Order, bounded_with, fill_in, row_key};
use crate::phase::expand::{DEEPEST, FORM_WORK, GROWTH, SPARE, STEPS, grant, several};
use crate::phase::{self, Kind};
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::syntax::{Parameters, Syntax, numbered, tagged};
use crate::{Analyzer, Error, Path, Segment, Step, check, data};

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
    /// Each lowered rule compiled, with the words of the patterns it
    /// reads a form by outside `unless` ([`Lowered::needs`]); `None`
    /// for a rule laid over every round, whatever its forms apply.
    compiled: Vec<(DeductiveRule, Option<Vec<String>>, Option<usize>)>,
    /// TRIAL: the lowered rules a compiled rule's entity is of.
    through: HashMap<Entity, Vec<usize>>,
    /// For each relation a rule concludes about a form: the query of
    /// it over every form, the rules of that query alone, and the words
    /// of each rule that concludes it, as `compiled` holds them.
    asks: Vec<Ask>,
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
    /// The template of each conclusion a rule fills, by its key.
    heads: HashMap<String, Head>,
}

/// The query of one relation the rules conclude about a form.
#[derive(Debug)]
struct Ask {
    conclusion: Conclusion,
    select: ConceptQuery,
    /// The rules of the query alone, laid over it beside the lowered
    /// rules.
    own: Vec<DeductiveRule>,
    /// For each rule about syntax that concludes the relation, the words
    /// of the patterns it reads a form by outside `unless`: where the
    /// forms apply none of one of them for every such rule, nothing
    /// concludes the relation and it is not asked.
    needs: Vec<Vec<String>>,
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
    /// Each relation some rule laid here concludes, with its query and
    /// the rules laid over it, as the layer a query reads them through:
    /// built once, it keeps the store its first query builds of them.
    asks: Vec<(Conclusion, ConceptQuery, QueryLayer<'static>, Option<usize>)>,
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
    /// The rules that read a form by it, for a refusal to name.
    rules: Vec<String>,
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
/// the value concluded as the engine gave it.
#[derive(Debug, Default)]
pub struct Answers {
    rows: Vec<(Conclusion, Entity, Value)>,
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

/// TRIAL: how the driver is told which rule a row came through.
fn trial() -> Option<&'static str> {
    static CHOSEN: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    CHOSEN
        .get_or_init(|| std::env::var("SYNTAX_TELL").ok())
        .as_deref()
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
        let survey = lower::Survey::of(&read);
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
        let mut submitted: Vec<(String, std::borrow::Cow<'_, str>)> = vec![(
            match eval {
                Eval::Inverted => CLAIMS.to_string(),
                Eval::Engine => format!("{CLAIMS}{FORM_CLAIMS}"),
            },
            CLAIM.into(),
        )];
        let mut patterns: Vec<Read> = Vec::new();
        let mut by_word: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        let mut by_name: HashMap<String, usize> = HashMap::new();
        let mut heads: HashMap<String, Head> = HashMap::new();
        for rule in &lowered {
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
                if !read.rules.contains(&rule.name) {
                    read.rules.push(rule.name.clone());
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
        for claim in &claims {
            submitted.push((claim.clone(), claim.clone().into()));
        }
        // The words each lowered rule needs, by its place in `submitted`.
        let mut needed: HashMap<usize, Vec<String>> = HashMap::new();
        // Each lowered rule as its core form, likewise.
        let mut cores: HashMap<usize, String> = HashMap::new();
        let mut owners: HashMap<usize, usize> = HashMap::new();
        for (index, rule) in lowered.iter().enumerate() {
            for (form, needs) in rule.rules.iter().zip(&rule.needs) {
                let text = form.to_string();
                let what = format!("the rule {}, which is the rule `{text}`,", rule.name);
                needed.insert(submitted.len(), needs.clone());
                owners.insert(submitted.len(), index);
                if let Ok(steps) = prelude.steps(form)
                    && let Some(last) = steps.last()
                {
                    cores.insert(submitted.len(), last.form.to_string());
                }
                submitted.push((text, what.into()));
            }
        }

        // The lowered rules are checked and compiled as any rule is: all
        // of them as one document, so that a text of many rules is
        // analysed once and not once a rule over everything before it.
        // A document is refused whole, so when it is, each text is
        // checked on its own after the ones before it, which says which
        // is refused and why.
        let mut analyzer = Analyzer::new()?;
        // Each compiled rule with the text it was compiled of, by its
        // place in `submitted`.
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
            // A lowered rule is written head first, and the notation's
            // own rule for `deduce` brings it to its core form each time
            // a pass of the check asks what the form stands for. The
            // document holds the core form that rule gives, which every
            // pass takes as it is.
            match cores.get(&at) {
                Some(core) => whole.push_str(core),
                None => whole.push_str(text),
            }
            whole.push('\n');
        }
        let checked = check(&mut analyzer, &whole);
        if checked.refusals().next().is_some() {
            analyzer = Analyzer::new()?;
            for (at, (text, what)) in submitted.iter().enumerate() {
                let checked = check(&mut analyzer, text);
                if let Some(refusal) = checked.refusals().next() {
                    return Err(Error::Refused(format!(
                        "{what} is refused: {}",
                        refusal.message
                    )));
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
                            "a rule was compiled of form {form} of the lowered rules, which \
                             hold {}",
                            origins.len()
                        ))
                    })?;
                    rules.push((at, (**rule).clone()));
                }
            }
        }
        // A rule a lowered rule compiles to is laid over a round whose
        // forms apply the words it needs. A rule the notation makes
        // beside it, of a fold it reads, concludes a relation of the
        // notation's own, and two lowered rules that read one fold
        // share it: it is laid over every round. So is every rule where
        // a rule of the text names a relation the forms are kept under,
        // which only the driver is taken to write.
        let own = |rule: &DeductiveRule| {
            rule.concluded().iter().any(|field| {
                let the = field.descriptor().the().to_string();
                let domain = the
                    .split_once('/')
                    .map_or(the.as_str(), |(domain, _)| domain);
                domain
                    .strip_prefix(crate::syntax::NAMESPACE)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
            })
        };
        let written = forms.iter().any(|tree| {
            let text = tree.to_string();
            text.contains("syntax-match") || text.contains("syntax.match")
        });
        let compiled: Vec<(DeductiveRule, Option<Vec<String>>, Option<usize>)> = rules
            .into_iter()
            .map(|(at, rule)| {
                let needs = match written || own(&rule) {
                    true => None,
                    false => needed.get(&at).cloned(),
                };
                (rule, needs, owners.get(&at).copied())
            })
            .collect();
        let mut through: HashMap<Entity, Vec<usize>> = HashMap::new();
        for (rule, _, owner) in &compiled {
            if let Some(owner) = owner {
                let of = through.entry(rule.this()).or_default();
                if !of.contains(owner) {
                    of.push(*owner);
                }
            }
        }

        // One query a relation the rules conclude about a form. It names
        // a layer by a variable: a rule that gathers answers in no layer
        // of its own and one that does not answers in the layer the
        // forms are held in, and a read that binds its layer is answered
        // by both.
        let mut asks = Vec::new();
        for conclusion in Conclusion::ALL {
            if !lowered
                .iter()
                .any(|rule| rule.concludes.contains(&conclusion))
            {
                continue;
            }
            let select = format!(
                "(select (?form :{} ?concluded :in ?layer))",
                conclusion.concluded()
            );
            let checked = check(&mut analyzer, &select);
            if let Some(refusal) = checked.refusals().next() {
                return Err(Error::Refused(format!(
                    "{select} is refused: {}",
                    refusal.message
                )));
            }
            for step in checked.steps() {
                if let Step::Query(query) = step {
                    asks.push(Ask {
                        conclusion,
                        select: query.select.clone(),
                        own: query.laid.iter().chain(&query.rule).cloned().collect(),
                        needs: lowered
                            .iter()
                            .filter(|rule| rule.concludes.contains(&conclusion))
                            .map(|rule| match written {
                                true => Vec::new(),
                                false => rule.needs.first().cloned().unwrap_or_default(),
                            })
                            .collect(),
                    });
                }
            }
        }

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
            through,
            asks,
            asked: Mutex::default(),
            patterns,
            by_word,
            by_name,
            heads,
        })
    }

    /// Each rule as it was lowered.
    pub fn lowered(&self) -> &[Lowered] {
        &self.lowered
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
    /// form may spend ([`FORM_WORK`]), and a pattern gives no more than
    /// [`MOST`] ways. A form a pattern gives up on is refused, that
    /// form alone ([`Outcome::Refused`]): nothing is kept of it, and the
    /// other forms stand.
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
            // Where the engine evaluates the rules whole the form is
            // kept as it is: nothing is matched here.
            if self.eval == Eval::Engine {
                let [operator, value, key, pairs, after] = &self.form;
                let mut with = vec![
                    resolved(operator, Value::String(word.to_string()))?,
                    resolved(value, form.value()?)?,
                ];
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
                        .insert(at, gave_up_on(form, read, gave_up));
                    continue;
                }
            };
            let mut with = Vec::new();
            let mut each = Vec::new();
            for (index, ways) in matched {
                let read = &self.patterns[index];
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
        let mut asks = Vec::new();
        for ask in &self.asks {
            if !ask.needs.iter().any(|needs| applied(needs)) {
                continue;
            }
            if trial() == Some("each") {
                let the = ask.conclusion.concluded().trim_end_matches('*').replacen(
                    "syntax-rule",
                    "syntax.rule",
                    1,
                );
                let concludes = |rule: &DeductiveRule| {
                    rule.concluded()
                        .iter()
                        .any(|field| field.descriptor().the().to_string() == the)
                };
                let mut owners: Vec<usize> = Vec::new();
                for (rule, needs, owner) in &self.compiled {
                    if let Some(owner) = owner
                        && needs.as_deref().is_none_or(applied)
                        && concludes(rule)
                        && !owners.contains(owner)
                    {
                        owners.push(*owner);
                    }
                }
                for this in owners {
                    let mut layer = QueryLayer::new();
                    for (rule, needs, owner) in &self.compiled {
                        if needs.as_deref().is_none_or(applied)
                            && (!concludes(rule) || *owner == Some(this))
                        {
                            layer = layer.with(rule.clone());
                        }
                    }
                    for rule in &ask.own {
                        layer = layer.with(rule.clone());
                    }
                    asks.push((ask.conclusion, ask.select.clone(), layer, Some(this)));
                }
                continue;
            }
            let mut layer = QueryLayer::new();
            for (rule, needs, _) in &self.compiled {
                if needs.as_deref().is_none_or(applied) {
                    layer = layer.with(rule.clone());
                }
            }
            for rule in &ask.own {
                layer = layer.with(rule.clone());
            }
            asks.push((ask.conclusion, ask.select.clone(), layer, None));
        }
        let asked = Arc::new(Asked {
            asks,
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
        let mut rows = Vec::new();
        let asking = self.asking(&forms.words);
        let tell = trial() == Some("engine");
        dialog_query::concept::query::TELL_RULE.store(tell, std::sync::atomic::Ordering::Relaxed);
        let mut told = 0usize;
        for (conclusion, select, laid, owner) in &asking.asks {
            let (answered, report) = QueryLayer::from(memory)
                .join(laid.clone())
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
            for row in answered {
                let mut form = None;
                let mut concluded = None;
                let mut owners: Option<&Vec<usize>> = None;
                for (field, term) in row.terms().iter() {
                    if field.ends_with("/in") {
                        if tell
                            && let Ok(Value::Entity(rule)) = row
                                .source()
                                .lookup(term)
                                .and_then(|binding| binding.content())
                        {
                            owners = self.through.get(&rule);
                            if owners.is_none() {
                                return Err(Error::Refused(format!("TRIAL: no rule {rule}")));
                            }
                        }
                        continue;
                    }
                    let Ok(value) = row
                        .source()
                        .lookup(term)
                        .and_then(|binding| binding.content())
                    else {
                        continue;
                    };
                    match (field.as_str(), value) {
                        ("this", Value::Entity(entity)) => form = Some(entity),
                        ("this", _) => {}
                        (_, value) => concluded = Some(value),
                    }
                }
                if tell && owners.is_none() {
                    return Err(Error::Refused("TRIAL: a row with no rule".to_string()));
                }
                told += owners.map_or(0, Vec::len) + owner.map_or(0, |_| 1);
                if let (Some(form), Some(concluded)) = (form, concluded) {
                    rows.push((*conclusion, form, concluded));
                }
            }
        }
        std::hint::black_box(told);
        dialog_query::concept::query::TELL_RULE.store(false, std::sync::atomic::Ordering::Relaxed);
        Ok(Answers { rows })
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
        let mut by_form: HashMap<Entity, Vec<(Conclusion, Value)>> = HashMap::new();
        for (conclusion, entity, value) in answers.rows {
            by_form.entry(entity).or_default().push((conclusion, value));
        }
        forms
            .iter()
            .zip(&held.entities)
            .zip(&held.first)
            .map(|((form, entity), first)| {
                if let Some(error) = held.refused.get(first) {
                    return (Outcome::Refused(error.clone()), Vec::new());
                }
                match by_form.get(entity) {
                    None => (Outcome::Nothing, Vec::new()),
                    Some(said) => self.outcome(form, (*first, held), said),
                }
            })
            .collect()
    }

    /// One round: what the rules conclude about each of `forms`.
    pub async fn round<E: Reader>(
        &self,
        forms: &[&Syntax],
        env: &E,
    ) -> Result<Vec<(Outcome, Vec<String>)>, Error> {
        let (memory, held) = self.stored(self.held(forms)?)?;
        let answers = self.asked(&memory, &held, env).await?;
        Ok(self.concluded(forms, &held, answers))
    }

    /// What each of `forms` comes to: the forms it stands for, or why
    /// it is refused. A form of a word no rule here takes stands as it
    /// is, for the compiler to take or to refuse. A form whose word a
    /// rule takes and that no rule concludes anything about is one
    /// nothing says the meaning of.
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
        if let Some(source) = &self.source {
            record::note(source, forms);
        }
        let mut done: Vec<Option<Result<Expanded, Error>>> = forms.iter().map(|_| None).collect();
        let mut open: Vec<Walk> = forms
            .iter()
            .enumerate()
            .map(|(slot, form)| Walk {
                slot,
                whole: Some(form.clone()),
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
            let mut outcomes = self.round(&references, env).await?.into_iter();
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

    /// What the conclusions `said` about `form` come to, and the warnings
    /// among them.
    fn outcome(
        &self,
        form: &Syntax,
        held: (usize, &Forms<'_>),
        said: &[(Conclusion, Value)],
    ) -> (Outcome, Vec<String>) {
        // Each value concluded, by the relation and then by the rule.
        let mut by: BTreeMap<Conclusion, BTreeMap<String, Vec<&Value>>> = BTreeMap::new();
        for (conclusion, value) in said {
            let Ok(Some(record)) = data::entries(value) else {
                return (
                    Outcome::Refused(Error::Read(format!(
                        "what a rule concluded about {form} by :{} names no rule",
                        conclusion.written()
                    ))),
                    Vec::new(),
                );
            };
            let (Some(Value::String(rule)), Some(_)) = (record.get("rule"), record.get("is"))
            else {
                return (
                    Outcome::Refused(Error::Read(format!(
                        "what a rule concluded about {form} by :{} names no rule",
                        conclusion.written()
                    ))),
                    Vec::new(),
                );
            };
            by.entry(*conclusion)
                .or_default()
                .entry(rule.clone())
                .or_default()
                .push(value);
        }
        let texts = |conclusion: Conclusion| -> Vec<String> {
            let mut texts: Vec<String> = by
                .get(&conclusion)
                .into_iter()
                .flat_map(|rules| rules.values().flatten())
                .filter_map(|value| data::entries(value).ok().flatten())
                .filter_map(|record| match record.get("is") {
                    Some(Value::String(text)) => Some(text.clone()),
                    Some(other) => Some(match self.made(form, held, &record) {
                        Ok(form) => form.to_string(),
                        Err(_) => format!("{other:?}"),
                    }),
                    None => None,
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
                Outcome::Refused(Error::Refused(format!("{form}: {}", errors.join("; ")))),
                warnings,
            );
        }

        // The forms each rule concluded by `conclusion`, each with the
        // entity that names it: two values that say one form are one.
        //
        // The name tells a form from another concluded by the same
        // relation, and one form alone has no other to be told from: it
        // is not written as a value, and is refused all the same where it
        // is a tree that is no form (a key or a member written twice, a
        // name too long).
        let forms_of =
            |conclusion: Conclusion| -> Result<BTreeMap<String, BTreeMap<String, Syntax>>, Error> {
                let mut concluded: BTreeMap<String, BTreeMap<String, Syntax>> = BTreeMap::new();
                let alone = by
                    .get(&conclusion)
                    .is_some_and(|rules| rules.values().map(Vec::len).sum::<usize>() == 1);
                for (rule, values) in by.get(&conclusion).into_iter().flatten() {
                    for value in values {
                        let record = data::entries(value)?.expect("read as a record above");
                        let made = self.made(form, held, &record)?;
                        let named = match alone {
                            true => {
                                if !fit::valid(&made) {
                                    made.value()?;
                                }
                                String::new()
                            }
                            false => Syntax::entity_of(&made.value()?)?.to_string(),
                        };
                        concluded
                            .entry(rule.clone())
                            .or_default()
                            .insert(named, made);
                    }
                }
                Ok(concluded)
            };
        let settle = || -> Result<Outcome, Error> {
            let expansions = forms_of(Conclusion::Expansion)?;
            let mut results = Vec::new();
            let mut concluding: Vec<String> = Vec::new();
            for conclusion in [
                Conclusion::Claim,
                Conclusion::Induction,
                Conclusion::Deduction,
            ] {
                let concluded = forms_of(conclusion)?;
                // Every rule that concludes by this relation concludes the
                // same forms, or they disagree.
                let mut rules = concluded.iter();
                if let Some((_, first)) = rules.next()
                    && rules.any(|(_, other)| !other.keys().eq(first.keys()))
                {
                    return Err(Error::Several(
                        form.to_string(),
                        concluded.keys().map(|rule| format!("`{rule}`")).collect(),
                        format!(
                            "the rules conclude different forms by :{}: {ADVICE}",
                            conclusion.written()
                        ),
                    ));
                }
                concluding.extend(concluded.keys().cloned());
                let mut forms: Vec<Syntax> = concluded
                    .into_values()
                    .next()
                    .map(|forms| forms.into_values().collect())
                    .unwrap_or_default();
                forms.sort_by_key(|form| form.to_string());
                results.extend(forms);
            }
            let distinct: BTreeMap<&String, &Syntax> = expansions.values().flatten().collect();
            match (distinct.len(), results.is_empty()) {
                (0, true) => Ok(Outcome::Nothing),
                (0, false) => Ok(Outcome::Results(results)),
                (_, false) => Err(Error::Refused(format!(
                    "{form} is given an expansion by {} and a result by {}: a form is expanded \
                     to another form or stands for its results, not both",
                    named(expansions.keys()),
                    named(concluding.iter()),
                ))),
                (1, true) => {
                    let rule = expansions.keys().next().expect("an expansion").clone();
                    let form = distinct.into_values().next().expect("an expansion").clone();
                    Ok(Outcome::Expansion { form, rule })
                }
                (count, true) if expansions.len() == 1 => Err(Error::Refused(format!(
                    "{form} is given {count} expansions by the rule {}: a form has one expansion, \
                     and several forms it stands for are concluded as results, `:syntax/induction*`",
                    named(expansions.keys()),
                ))),
                (_, true) => Err(Error::Several(
                    form.to_string(),
                    expansions.keys().map(|rule| format!("`{rule}`")).collect(),
                    format!("the rules conclude different expansions: {ADVICE}"),
                )),
            }
        };
        match settle() {
            Ok(outcome) => (outcome, warnings),
            Err(error) => (Outcome::Refused(error), warnings),
        }
    }

    /// The form a rule concluded, `record` what it concluded about
    /// `form`, held as `held`: the tree of the value under `is`, or,
    /// where the rule concluded what fills a template (`by`), the
    /// template filled by the notation's own filling ([`fill_in`]) with
    /// what the rule concluded and with the parts its patterns took of
    /// `form`, as the matcher bound them.
    fn made(
        &self,
        form: &Syntax,
        (first, held): (usize, &Forms<'_>),
        record: &data::Entries,
    ) -> Result<Syntax, Error> {
        let unread = |what: &str| Error::Read(format!("what a rule concluded has no {what}"));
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
                    Value::Composite(composite) if composite.is_list() => {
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
        data::list(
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

/// The refusal of `form`, which the pattern `read` gave up matching.
fn gave_up_on(form: &Syntax, read: &Read, gave_up: GaveUp) -> Error {
    match gave_up {
        GaveUp::Ways => Error::Refused(format!(
            "{form}: the pattern {} of {} matches it in more than {MOST} ways. Each way is a \
             fact the rule reads, so the form is refused rather than given some of them: name \
             fewer members of a set in one pattern, or one member in each of several rules",
            read.said.tree,
            named(read.rules.iter()),
        )),
        GaveUp::Budget => spent(form, &read.rules),
    }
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
        Value::Composite(composite) if composite.is_list() => Ok(Syntax::Tuple(members(value)?)),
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
