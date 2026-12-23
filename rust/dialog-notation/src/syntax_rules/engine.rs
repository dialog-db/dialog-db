//! The rules about syntax of a text, compiled, and the rounds that
//! expand forms by them. See the [module](super).

use std::collections::{BTreeMap, BTreeSet, HashMap};

use base58::ToBase58 as _;
use dialog_corpus::{Changes, Entity, Value};
use dialog_query::concept::descriptor::ConceptStatement;
use dialog_query::{AttributeDescriptor, ConceptQuery};
use dialog_repository::{Ephemeral, KeptRules, QueryLayer};
use serde_json::json;

use super::lower::{
    self, CLAIMS, Conclusion, FRESH, KEY_ATTRIBUTE, Lowered, OPERATOR_ATTRIBUTE, VALUE_ATTRIBUTE,
};
use crate::live::Reader;
use crate::phase::expand::{DEEPEST, GROWTH, SPARE, STEPS, several};
use crate::phase::{self, Kind};
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::syntax::{Parameters, Syntax, tagged};
use crate::{Analyzer, Error, Path, Segment, Step, check, data};

/// What to do about two rules that disagree about a form.
const ADVICE: &str = "retract one of the rules, rename the operator one of them takes, or \
                      have one leave this shape to the other with an `unless`";

/// The rules about syntax of one text, lowered, checked and compiled.
#[derive(Debug)]
pub struct Rules {
    lowered: Vec<Lowered>,
    /// The words the rules' patterns apply: a form of another word is
    /// none of theirs.
    words: BTreeSet<String>,
    /// The notation's own rules, which bring a form a document writes
    /// to its core forms.
    prelude: phase::Rules,
    /// For each relation a rule concludes about a form: the query of
    /// it over every form, and the rules laid over it, every lowered
    /// rule and the ones of that query alone, as the facts a query
    /// layer holds them as. They are the same for every round, so they
    /// are written once here and not once a query.
    asks: Vec<(Conclusion, ConceptQuery, Changes)>,
    /// The rule sets the queries assemble, kept from one round to the
    /// next and from one text of forms to the next: the rules change
    /// when a text of rules is read again, which makes another of
    /// these, and never between two rounds.
    kept: KeptRules,
    operator: AttributeDescriptor,
    value: AttributeDescriptor,
    key: AttributeDescriptor,
}

/// The forms of a round as the facts they are kept as.
#[derive(Debug)]
pub struct Held {
    /// The entity of each form, in the order given.
    entities: Vec<Entity>,
    /// The facts of each form, a form given twice once.
    facts: Vec<ConceptStatement>,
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

fn refused(what: &str, error: impl std::fmt::Display) -> Error {
    Error::Refused(format!("{what}: {error}"))
}

impl Rules {
    /// The rules about syntax `text` writes, with the claims of the
    /// relations of their authors' own that they read and conclude. A
    /// form of `text` that is neither is refused, and so is a rule that
    /// says what the engine cannot evaluate yet.
    pub fn read(text: &str) -> Result<Rules, Error> {
        Rules::of(&crate::parse(text)?)
    }

    /// [`read`](Self::read), of forms already read.
    pub fn of(forms: &[Syntax]) -> Result<Rules, Error> {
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
            lowered.push(lower::lowered(rule, &survey)?);
        }

        // The lowered rules are checked and compiled as any rule is.
        let mut analyzer = Analyzer::new()?;
        let mut rules = Vec::new();
        let mut submit = |text: &str, what: &str| -> Result<(), Error> {
            let checked = check(&mut analyzer, text);
            if let Some(refusal) = checked.refusals().next() {
                return Err(Error::Refused(format!(
                    "{what} is refused: {}",
                    refusal.message
                )));
            }
            for step in checked.steps() {
                if let Step::Deduce(rule) = step {
                    rules.push((**rule).clone());
                }
            }
            Ok(())
        };
        submit(CLAIMS, "a claim of the rules about syntax")?;
        for claim in &claims {
            submit(claim, claim)?;
        }
        for rule in &lowered {
            for form in &rule.rules {
                let text = form.to_string();
                submit(
                    &text,
                    &format!("the rule {}, which is the rule `{text}`,", rule.name),
                )?;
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
                    let mut layer = QueryLayer::new();
                    for rule in rules.iter().chain(&query.laid).chain(&query.rule) {
                        layer = layer.with(rule.clone());
                    }
                    asks.push((conclusion, query.select.clone(), layer.changes().clone()));
                }
            }
        }

        let words = lowered
            .iter()
            .flat_map(|rule| rule.words.iter().cloned())
            .collect();
        let attribute = |the: &str, kind: &str, many: bool| -> Result<AttributeDescriptor, Error> {
            let cardinality = if many { "many" } else { "one" };
            serde_json::from_value(json!({ "the": the, "as": kind, "cardinality": cardinality }))
                .map_err(|error| refused("the attribute a form is kept under", error))
        };
        Ok(Rules {
            lowered,
            words,
            prelude,
            asks,
            kept: KeptRules::new(),
            operator: attribute(OPERATOR_ATTRIBUTE, "text:", false)?,
            value: attribute(VALUE_ATTRIBUTE, "composite:map", false)?,
            key: attribute(KEY_ATTRIBUTE, "text:", true)?,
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

    /// `forms` as the facts they are kept as: for each, its entity, the
    /// word it applies, the value its tree is and the name of each of
    /// its named parts.
    pub fn held(&self, forms: &[&Syntax]) -> Result<Held, Error> {
        let mut entities = Vec::with_capacity(forms.len());
        let mut facts = Vec::with_capacity(forms.len());
        let mut seen: BTreeSet<Entity> = BTreeSet::new();
        for form in forms {
            let value = form.value()?;
            let entity: Entity = format!("form:{}", value.reference().as_bytes().to_base58())
                .parse()
                .map_err(|error| refused("the entity of a form", error))?;
            entities.push(entity.clone());
            if !seen.insert(entity.clone()) {
                continue;
            }
            let word = form.applies().unwrap_or_default().to_string();
            let resolved = |attribute: &AttributeDescriptor, value: Value| {
                attribute
                    .resolve(value)
                    .map_err(|error| refused("a fact of a form", error))
            };
            let mut with = vec![
                resolved(&self.operator, Value::String(word))?,
                resolved(&self.value, value)?,
            ];
            for key in form
                .operand()
                .into_iter()
                .flat_map(|operand| operand.terms.keys())
            {
                with.push(resolved(&self.key, Value::String(key.clone()))?);
            }
            facts.push(ConceptStatement { this: entity, with });
        }
        Ok(Held { entities, facts })
    }

    /// The facts of `held` in a store in memory: nothing is committed,
    /// and no branch holds it.
    pub fn stored(&self, held: Held) -> Result<(Ephemeral, Vec<Entity>), Error> {
        let memory = Ephemeral::new();
        for fact in held.facts {
            memory
                .assert(fact)
                .map_err(|error| refused("holding a form in memory", error))?;
        }
        Ok((memory, held.entities))
    }

    /// What the rules conclude about the forms `memory` holds: one
    /// query a relation, over every form.
    pub async fn asked<E: Reader>(&self, memory: &Ephemeral, env: &E) -> Result<Answers, Error> {
        let mut rows = Vec::new();
        for (conclusion, select, laid) in &self.asks {
            let (answered, report) = QueryLayer::from(memory)
                .with(laid.clone())
                .keeping(&self.kept)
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
                for (field, term) in row.terms().iter() {
                    if field.ends_with("/in") {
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
                if let (Some(form), Some(concluded)) = (form, concluded) {
                    rows.push((*conclusion, form, concluded));
                }
            }
        }
        Ok(Answers { rows })
    }

    /// What `answers` say about each of `forms`, whose entities are
    /// `entities`: the values read back into forms, and the rules that
    /// disagree about a form refused.
    pub fn concluded(
        &self,
        forms: &[&Syntax],
        entities: &[Entity],
        answers: Answers,
    ) -> Vec<(Outcome, Vec<String>)> {
        let mut by_form: HashMap<Entity, Vec<(Conclusion, Value)>> = HashMap::new();
        for (conclusion, entity, value) in answers.rows {
            by_form.entry(entity).or_default().push((conclusion, value));
        }
        forms
            .iter()
            .zip(entities)
            .map(|(form, entity)| match by_form.get(entity) {
                None => (Outcome::Nothing, Vec::new()),
                Some(said) => outcome(form, said),
            })
            .collect()
    }

    /// One round: what the rules conclude about each of `forms`.
    pub async fn round<E: Reader>(
        &self,
        forms: &[&Syntax],
        env: &E,
    ) -> Result<Vec<(Outcome, Vec<String>)>, Error> {
        let (memory, entities) = self.stored(self.held(forms)?)?;
        let answers = self.asked(&memory, env).await?;
        Ok(self.concluded(forms, &entities, answers))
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

/// What the conclusions `said` about `form` come to, and the warnings
/// among them.
fn outcome(form: &Syntax, said: &[(Conclusion, Value)]) -> (Outcome, Vec<String>) {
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
        let (Some(Value::String(rule)), Some(_)) = (record.get("rule"), record.get("is")) else {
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
                Some(other) => Some(match tree(other) {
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
    // relation, and one form alone has no other to be told from. It is
    // still written as the value it is kept as, which refuses a tree
    // that is no form (a key or a member written twice, a name too
    // long), and the value is not hashed to name it.
    let forms_of =
        |conclusion: Conclusion| -> Result<BTreeMap<String, BTreeMap<String, Syntax>>, Error> {
            let mut concluded: BTreeMap<String, BTreeMap<String, Syntax>> = BTreeMap::new();
            let alone = by
                .get(&conclusion)
                .is_some_and(|rules| rules.values().map(Vec::len).sum::<usize>() == 1);
            for (rule, values) in by.get(&conclusion).into_iter().flatten() {
                for value in values {
                    let record = data::entries(value)?.expect("read as a record above");
                    let made = tree(record.get("is").expect("read above"))?;
                    let kept = made.value()?;
                    let named = match alone {
                        true => String::new(),
                        false => Syntax::entity_of(&kept)?.to_string(),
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

/// Rules by name, as a refusal lists them.
fn named<'a>(rules: impl Iterator<Item = &'a String>) -> String {
    let mut names: Vec<String> = rules.map(|rule| format!("`{rule}`")).collect();
    names.sort();
    names.dedup();
    names.join(" and ")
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
