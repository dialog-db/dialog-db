//! The rules about syntax of a text, compiled, and the rounds that
//! expand forms by them. See the [module](super).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use base58::ToBase58 as _;
use dialog_corpus::tree::APPROVED_WITH;
use dialog_corpus::{Entity, MAX_DEPTH, Value, memory_layer};
use dialog_query::concept::descriptor::ConceptStatement;
use dialog_query::query::PremiseQuery;
use dialog_query::session::{QuarantineReason, RuleRegistry};
use dialog_query::{AttributeDescriptor, AttributeQuery, ConceptQuery, DeductiveRule, Term};
use dialog_repository::{Entry, Ephemeral, KeptRules, QueryLayer, Report};
use serde_json::json;

use super::apart::{ONE, OTHER, apart};
use super::approval::Approvals;
use super::lower::whole::{
    AFTER_ATTRIBUTE, FORM_CLAIMS, KEY_ATTRIBUTE, KEYED_ATTRIBUTE, KEYWORDS_ATTRIBUTE,
    MAP_KEY_ATTRIBUTE, OPERATOR_ATTRIBUTE, VALUE_ATTRIBUTE, keyed,
};
use super::lower::{
    self, CLAIMS, Conclusion, FRESH, Head, LATER, LATER_CLAIMS, Lowered, ORIGIN, ORIGIN_CONCLUDED,
    ORIGIN_KIND, ORIGIN_RULE, Pattern, READ_CLAIMS, Reads, Survey, Takes, tested,
};
use super::names::{Marked, Meanings};
use super::origin::{self as row, ORIGIN_ATTRIBUTE, Origin};
use super::spelling::Kept;
use super::{Eval, fit, record, stored};
use crate::check::check;
use crate::live::Reader;
use crate::pattern::every::{GaveUp, every};
use crate::pattern::{
    Binding, Bindings, Order, bounded, dots, fill_in, optional, rest_of, row_key,
};
use crate::phase;
use crate::phase::claim::APPROVED;
use crate::phase::expand::{DEEPEST, FORM_WORK, GROWTH, SPARE, STEPS, several};
use crate::primitive::{FOLDS, QUASIQUOTE, QUOTE, listed};
use crate::store::LeftOut;
use crate::syntax::{ASK, EACH, Parameters, QUERY, Syntax, WHILE, numbered, tagged};
use crate::{Analyzer, Error, Path, Segment, Step, data, select};

/// How many characters of what tells a rule from another are said beside
/// its name.
const SEGMENT: usize = 6;

/// What to do about two rules that conclude different things of a form,
/// where one of them is to stand.
const ADVICE: &str = "uninstall one of the rules, rename the operator one of them takes, or \
                      have one leave this shape to the other with an `unless`";

/// The most rules one written form may come to by premises that mean either
/// of several forms: two such premises of two expansions each make four.
const EITHER: usize = 64;

/// The form that asks.
const SELECT: &str = ASK;

/// What a form is given as its one part to find where it comes to stand
/// ([`Rules::premise`]).
const MARKED: &str = "\0here";

/// The rules about syntax of one text, lowered, checked and compiled.
#[derive(Debug)]
pub struct Rules {
    /// How the rules are evaluated.
    eval: Eval,
    /// The attributes a form is kept under where the engine evaluates
    /// the rules whole ([`Eval::Engine`]): the word it applies, the
    /// value it is, and each name of its fields.
    form: [AttributeDescriptor; 7],
    /// Whether a rule reads the keyword pairs of a form one at a time, and
    /// whether one reads the keys of its maps: neither is kept where none
    /// does.
    reads: (bool, bool),
    /// The text of the rules, kept only where what the driver is given
    /// is written down ([`record`]).
    source: Option<String>,
    lowered: Vec<Lowered>,
    /// The words the rules' patterns apply: a form of another word is
    /// none of theirs.
    words: BTreeSet<String>,
    /// The notation's own rules, which bring a form a document writes
    /// to its core forms.
    prelude: phase::Words,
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
    /// The same of single rules, each worked out alone the first time it
    /// is asked: see [`Rules::told_of`].
    told_alone: Vec<OnceLock<Entity>>,
    /// The rules as they were read and the claims written beside them:
    /// what tells a rule from another is what it is stored as, and that is
    /// worked out when it is first asked.
    written: Written,
    /// The query of what the rules conclude about a form, every
    /// relation at once and each row with its rule ([`origin`]); `None`
    /// where no rule concludes anything about a form.
    ask: Option<PremiseQuery>,
    /// The query of what the rules that read what other rules concluded
    /// ([`Kept::reads_concluded`]) conclude about a form, asked once the others have answered and their rows
    /// are given beside the forms; `None` where no rule reads it.
    later: Option<PremiseQuery>,
    /// The attribute the rows of the origin are given under to those
    /// rules.
    given: AttributeDescriptor,
    /// The attribute what is concluded by each relation is given under,
    /// beside the rows.
    given_by: BTreeMap<Conclusion, AttributeDescriptor>,
    /// What is asked of a round, by the words its forms apply that some
    /// pattern applies: see [`Asked`]. The rules do not change between
    /// two rounds, so what the forms of one word are asked is built
    /// once and serves every later round of that word.
    asked: Mutex<HashMap<Vec<String>, Arc<Asked>>>,
    /// What is kept of each rule laid over a round, whichever words the
    /// round is of: a rule two words need is read back once.
    kept: KeptRules,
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
    tests: BTreeMap<String, Vec<(tested::Test, AttributeDescriptor)>>,
    /// The template of each conclusion a rule fills, by its key.
    heads: HashMap<String, Head>,
    /// What the names their templates write mean.
    meanings: Meanings,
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
    /// Whether it is the copy of a rule that reads `:syntax-origin*`, in
    /// a premise of its own or through a relation such a rule concludes:
    /// it answers the later query.
    later: bool,
    /// The rule about syntax it is of, by its place in `lowered`; `None`
    /// for one the driver lays for itself.
    owner: Option<usize>,
}

/// What the rules about syntax of a text were read from.
#[derive(Debug)]
struct Written {
    read: Vec<lower::Read>,
    /// Each rule in the one spelling it has ([`lower::Read::canonical`]).
    spelled: Vec<String>,
    /// The claims the text writes, each as its text.
    claims: Vec<String>,
    /// Whether a rule reads which rule concluded.
    reads_origin: bool,
}

/// What is known of each text submitted to the check, by its place among
/// them.
#[derive(Default)]
struct Laid {
    /// The words a lowered rule needs.
    needed: HashMap<usize, Vec<String>>,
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
    /// `index`, is lowered to. The rules are evaluated by `eval` and
    /// `rule` is said to be `said`: each that
    /// concludes something about a form is submitted as the copy that
    /// also says which rule concluded it ([`lower::origin`]), and not as
    /// itself: the driver asks the copies alone (a premise that reads
    /// what the rules conclude is refused), and a rule nothing asks is
    /// not checked and compiled. The copy of a rule that reads
    /// `:syntax-origin*` (`later`) concludes the relation the later
    /// query asks.
    ///
    /// The error is the driver's own: a lowered rule that concludes
    /// something about a form and has no copy would conclude a relation
    /// nothing asks.
    fn submit<'a>(
        &mut self,
        index: usize,
        rule: &Lowered,
        (eval, said, later): (Eval, &str, bool),
        submitted: &mut Vec<(String, Cow<'a, str>)>,
    ) -> Result<(), Error> {
        for (form, needs) in rule.rules.iter().zip(&rule.needs) {
            let text = written(form);
            let what = match &rule.name {
                Some(name) => format!("the rule {name}, which is the rule `{text}`,"),
                None => format!(
                    "the rule that concludes :{}, which is the rule `{text}`,",
                    rule.relations.first().map_or("nothing", String::as_str)
                ),
            };
            let relation = match later {
                true => LATER,
                false => ORIGIN,
            };
            let copy = lower::origin(form, said, eval, relation);
            if copy.is_none() && lower::concludes(form) {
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
                if later {
                    self.later.insert(at);
                }
            }
            let text = copy.as_ref().map_or(text, written);
            submitted.push((text, what.into()));
        }
        Ok(())
    }
}

/// `rule`, a lowered rule, which is held head first, as the text of the
/// `deduce` of a map it is.
fn written(rule: &Syntax) -> String {
    let rule = &phase::fold::as_lowered(rule.clone());
    match rule
        .operand()
        .and_then(|operand| operand.items.split_first())
    {
        Some((head, premises)) => phase::expand::word::deduce::concluding(head, premises),
        None => rule.clone(),
    }
    .to_string()
}

/// `submitted` checked and compiled as any rule is, each text with what
/// a refusal of it calls it: each rule compiled, with the place of the
/// text it was compiled of.
///
/// All of them are checked as one document, so that a text of many rules
/// is analysed once and not once a rule over everything before it. A
/// document is refused whole, so when it is, each text is checked on its
/// own after the ones before it, which says which is refused and why.
/// The first text refused refuses them all.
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
) -> Result<Vec<(usize, DeductiveRule)>, Error> {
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
        whole.push_str(text);
        whole.push('\n');
    }
    let checked = check(analyzer, &whole);
    analyzer.applied(&checked);
    if checked.refusals().next().is_some() {
        *analyzer = Analyzer::for_lowered()?;
        for (at, (text, what)) in submitted.iter().enumerate() {
            let checked = check(analyzer, text);
            analyzer.applied(&checked);
            if let Some(refusal) = checked.refusals().next() {
                return Err(Error::Refused(format!(
                    "{what} is refused: {}",
                    refusal.message
                )));
            }
            for step in checked.steps() {
                if let Step::Deduce(rule) = step {
                    rules.push((at, rule.rule.clone().laid()));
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
                rules.push((at, rule.rule.clone().laid()));
            }
        }
    }
    let given: BTreeSet<usize> = rules.iter().map(|(at, _)| *at).collect();
    let mut again: Vec<usize> = laid
        .owners
        .keys()
        .copied()
        .filter(|at| !given.contains(at))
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
            let alone = Analyzer::for_lowered()?;
            let checked = check(&alone, &format!("{claims}{text}"));
            for step in checked.steps() {
                if let Step::Deduce(rule) = step {
                    rules.push((at, rule.rule.clone().laid()));
                }
            }
        }
    }
    Ok(rules)
}

/// The claims of the relations the tests of `rules` are read by, each
/// once.
fn test_claims<'a>(rules: impl IntoIterator<Item = &'a Lowered>) -> Vec<String> {
    let kinds: BTreeSet<&String> = rules
        .into_iter()
        .flat_map(|rule| rule.tests.keys())
        .collect();
    kinds.into_iter().map(|kind| tested::claim(kind)).collect()
}

/// Whether the engine may leave one of `read` out where it takes them all
/// ([`together`]): some of them read what they conclude in a circle, where
/// the engine wants one type of each relation too. No other set has a rule
/// left out of it, and asking the engine costs a good part of what reading
/// the rules does.
fn may_part(read: &[lower::Read], kept: &Kept) -> bool {
    // A rule that reads nothing the rules left conclude is on no circle.
    let mut left: Vec<&lower::Read> = read.iter().collect();
    loop {
        let concluded: BTreeSet<&str> = left
            .iter()
            .flat_map(|rule| &rule.concludes)
            .flat_map(|relation| kept.attributes(relation))
            .collect();
        let before = left.len();
        left.retain(|rule| {
            rule.reads()
                .flat_map(|relation| kept.attributes(relation))
                .any(|the| concluded.contains(the))
        });
        if left.len() == before {
            return !left.is_empty();
        }
    }
}

/// The rules about syntax, by their places in `read`, that the engine
/// cannot evaluate together, and why; `None` where it can evaluate them
/// all. `rules` are the ordinary rules they are compiled to.
///
/// Rules that are each fine can close a cycle through what one of them
/// says is not so: each reads under `unless`, or gathers, what the other
/// concludes. The engine then leaves one out, and a rule left out is a
/// conclusion missing. Two rounds do not lay the same rules, so it would be
/// met only by a form that both take: the whole set is asked of here, where
/// their author can act on it. Fewer rules close no cycle that more do not,
/// so a set taken here is taken in every round.
fn together(
    rules: &[(usize, DeductiveRule)],
    read: &[lower::Read],
    kept: &Kept,
    laid: &Laid,
) -> Result<Option<(Vec<usize>, String)>, Error> {
    if !may_part(read, kept) {
        return Ok(None);
    }
    // What the engine leaves out of the rules about syntax `of` alone.
    let aside = |of: &dyn Fn(usize) -> bool| -> Result<Option<QuarantineReason>, Error> {
        let failed = |error| {
            refused(
                "the rules, asked whether they can be evaluated together",
                error,
            )
        };
        let mut registry = RuleRegistry::new();
        for (at, rule) in rules {
            if laid.owners.get(at).is_none_or(|owner| of(*owner)) {
                registry.register(rule.clone()).map_err(failed)?;
            }
        }
        let analysis = registry.analysis().map_err(failed)?;
        Ok(analysis
            .quarantined()
            .first()
            .map(|aside| aside.reason.clone()))
    };
    let Some(reason) = aside(&|_| true)? else {
        return Ok(None);
    };
    let (relations, why): (Vec<&str>, String) = match &reason {
        QuarantineReason::Cycle { cycle, .. } => (
            cycle
                .iter()
                .filter_map(|node| node.as_str().strip_prefix("on:"))
                .collect(),
            "each reads what another concludes, one of them to say it is not so or to gather all \
             of it, which is settled only once every rule has answered"
                .to_string(),
        ),
        QuarantineReason::TypedRecursion { relation, .. } => {
            let relation = relation.as_str();
            let relation = relation.strip_prefix("on:").unwrap_or(relation);
            (
                vec![relation],
                format!(
                    "they read what they conclude in a circle, and give the values of \
                     :{relation} different types there"
                ),
            )
        }
        // No rule about syntax asks this of a relation today: it takes no
        // `:deduced`, and it gathers where an ordinary rule picks.
        QuarantineReason::Unkept {
            relation, asked, ..
        } => {
            let relation = relation.as_str();
            let relation = relation.strip_prefix("on:").unwrap_or(relation);
            (
                vec![relation],
                format!(
                    "they conclude :{relation} in a circle, and one of them asks {asked}, which \
                     no fact concluded in a circle keeps"
                ),
            )
        }
        // Found by an evaluation over facts alone, and this asks of none.
        // The rules an evaluation leaves out are refused where it answers.
        QuarantineReason::Unsettled { .. } => return Ok(None),
    };
    // Of the rules that conclude one of those relations, no more than it
    // takes: a rule the others fail without is not of the cause.
    let mut among: BTreeSet<usize> = (0..read.len())
        .filter(|rule| {
            read[*rule]
                .concludes
                .iter()
                .flat_map(|relation| kept.attributes(relation))
                .any(|the| relations.contains(&the))
        })
        .collect();
    if aside(&|rule| among.contains(&rule))?.is_none() {
        among = (0..read.len()).collect();
    }
    for rule in among.clone() {
        if aside(&|other| other != rule && among.contains(&other))?.is_some() {
            among.remove(&rule);
        }
    }
    Ok(Some((among.into_iter().collect(), why)))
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

/// The entity that tells from another a rule about syntax that has no
/// stored form yet: a `rule:` of the reference of the rule as its
/// author wrote it, in the one spelling every way of writing it has
/// ([`lower::Read::canonical`]). It is made of what was written and of
/// nothing either way of evaluating makes of it, so it is the same
/// whichever way the rules are evaluated.
fn told_as_written(spelled: &str) -> Entity {
    format!(
        "rule:{}",
        Value::String(format!("as written\n{spelled}"))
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
/// about it, by which relation, and which rule. It reads the primary, as
/// `select` does, where what rules conclude is found.
pub(super) fn origin(select: &ConceptQuery) -> Result<PremiseQuery, Error> {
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
    .with_layer(Term::from(memory_layer()));
    PremiseQuery::new(vec![read.into()], [FORM, CONCLUDED])
        .map_err(|error| refused("the query of what the rules conclude", error))
}

/// The attribute an approval of two rules is given under.
fn approved() -> Result<AttributeDescriptor, Error> {
    serde_json::from_value(json!({ "the": APPROVED_WITH, "cardinality": "many" }))
        .map_err(|error| refused("the attribute of an approval", error))
}

/// The attribute what is concluded by each relation is given under to a
/// rule that reads the relation ([`Conclusion::attribute`]).
fn given_by() -> Result<BTreeMap<Conclusion, AttributeDescriptor>, Error> {
    Conclusion::ALL
        .into_iter()
        .map(|conclusion| {
            let attribute = serde_json::from_value(
                json!({ "the": conclusion.attribute(), "cardinality": "many" }),
            )
            .map_err(|error| refused("the attribute a conclusion is given under", error))?;
            Ok((conclusion, attribute))
        })
        .collect()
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
    /// `:syntax-origin*` conclude about a form; `None` where none does.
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
    /// and `rule` the rule's entity. Beside it, what was concluded is held
    /// of the form under the relation it was concluded by
    /// ([`Conclusion::attribute`]), which is how a query tells an
    /// expansion from a claim. Nothing is committed, and no branch holds
    /// it.
    pub fn held(rows: &[Origin]) -> Result<Ephemeral, Error> {
        let attribute: AttributeDescriptor =
            serde_json::from_value(json!({ "the": ORIGIN_ATTRIBUTE, "cardinality": "many" }))
                .map_err(|error| refused("the attribute an origin is held under", error))?;
        let by = given_by()?;
        let memory = Ephemeral::new();
        for row in rows {
            let said = row.record()?;
            let fact = ConceptStatement {
                this: Syntax::entity_of(&row.form.value()?)?,
                with: vec![
                    attribute
                        .resolve(said)
                        .map_err(|error| refused("a fact of an origin", error))?,
                    by[&row.relation]
                        .resolve(row.value()?)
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
pub(super) enum Said {
    /// What an error or a warning says.
    Text(String),
    /// What an error says, with the code its author chose for it.
    Coded(String, String),
    /// A form.
    Form(Syntax),
}

/// A row of the origin of one form as the driver holds it: the rule by
/// its place ([`Rules::same`]), and what it concluded read back, or why
/// it cannot be.
#[derive(Clone, Debug)]
pub(super) struct Row {
    kind: Conclusion,
    rule: usize,
    said: Result<Said, Error>,
}

/// What the rows of a form's origin come to, each form by the place of
/// its row: see [`Rules::outcome`].
#[derive(Debug)]
enum Settled {
    /// The rows of the forms compiled in its place, each with the rule
    /// that says so, and of the core forms it stands for, in order;
    /// neither where no rule concludes anything about the form.
    Made {
        expansions: Vec<(usize, usize)>,
        results: Vec<usize>,
    },
    /// The form is refused.
    Refused(Error),
}

/// The rows of the origin of the forms of some rounds, each with its
/// form, as the driver gathers them: see [`Rules::origin`].
pub(super) type Gathered = Vec<(Syntax, Row)>;

/// What the rules conclude about one form in one round.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    /// No rule concludes anything about it that is compiled.
    Nothing,
    /// What is compiled in its place: every form some rule concludes of
    /// it, each once, whichever rules conclude them.
    Made {
        /// Its expansions, each with the rule that concluded it, in the
        /// order of their text. Where several rules conclude one
        /// expansion it is the one of them named first. A rule is said by
        /// its place ([`Rules::said_as`]).
        expansions: Vec<(Syntax, usize)>,
        /// The core forms it stands for: its claims, its inductions, then
        /// its deductions, each kind in the order of their text.
        results: Vec<Syntax>,
    },
    /// The form is refused: a rule concluded an error about it, or what
    /// one concluded is no form.
    Refused(Error),
}

/// A form two rules or more concluded forms of that are not all one, and
/// each of those forms with the relation and the rule it was concluded by.
type Candidate = Vec<(Conclusion, Value, usize)>;

/// What a written form came to.
#[derive(Clone, Debug, PartialEq)]
pub struct Expanded {
    /// The forms it stands for, for the compiler to take as written.
    pub forms: Vec<Syntax>,
    /// The rules whose expansions it went through, in order: where a form
    /// has several expansions, those of every one of them, a step of each
    /// at a time. Each is said by its place among the rules, and
    /// [`Rules::names`] says what they are called: a rule with no name is
    /// compiled again to be named, which only who reads it pays for.
    pub through: Vec<usize>,
    /// What rules said about it, or about a form on the way, without
    /// refusing it.
    pub warnings: Vec<String>,
    /// Which of `forms` are one form with a premise that means either of
    /// several, written once for each. A select so written answers what any
    /// of its forms does, each row once.
    pub either: Vec<Either>,
}

impl Expanded {
    /// This as one who is no compiler of it is given it: each name as its
    /// author wrote it, with no mark of what it means.
    pub(super) fn shown(mut self, rules: &Rules) -> Expanded {
        let meanings = rules.meanings();
        for form in &mut self.forms {
            *form = meanings.shown(form);
        }
        for either in &mut self.either {
            either.read = meanings.shown(&either.read);
        }
        self
    }
}

/// One form with premises that mean either of several.
#[derive(Clone, Debug, PartialEq)]
pub struct Either {
    /// The places among [`Expanded::forms`] of the forms it is.
    pub places: Vec<usize>,
    /// The form with each such premise read of [`EITHER_PREMISE`], as a
    /// relation that every expansion concludes would be: what the notation
    /// asks of a rule as a whole is asked of this.
    pub read: Syntax,
    /// Each such premise, with the rules that expand it.
    pub premises: Vec<(String, Vec<String>)>,
}

/// The relation, of many values, that an [`Either`]'s premises are read of.
pub(super) const EITHER_PREMISE: &str = "either-premise/holds";

/// The first thing `report` says the engine left out that leaves what the
/// rules conclude unknown. Rows left out for a value past a limit do not: a
/// form nothing else is concluded of is refused as such, and the others
/// answer.
fn unanswered(report: &Report) -> Option<LeftOut> {
    let mut entries = report.entries();
    entries.retain(|entry| !matches!(entry, Entry::RowsLeftOut { .. }));
    crate::store::left_out_of(entries).into_iter().next()
}

fn refused(what: &str, error: impl std::fmt::Display) -> Error {
    Error::Refused(format!("{what}: {error}"))
}

/// `error`, said of `form`.
fn about(form: &Syntax, error: Error) -> Error {
    match error {
        Error::Refused(why) => Error::Refused(format!("{form}: {why}")),
        error => error,
    }
}

/// How deep a form nests before a value that holds it may pass
/// [`MAX_DEPTH`]: a node is up to three composites deep.
const DEEP: usize = MAX_DEPTH / 4;

fn entity(name: String) -> Result<Entity, Error> {
    name.parse()
        .map_err(|error| refused("the entity of a form", error))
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
        Rules::of_at(forms, eval, &mut None)
    }

    /// [`of_by`](Self::of_by). Where what one rule says is refused beside the
    /// others, `at` is its place among `forms`.
    pub(super) fn of_at(
        forms: &[Syntax],
        eval: Eval,
        at: &mut Option<usize>,
    ) -> Result<Rules, Error> {
        let source = record::on().then(|| {
            let text: Vec<String> = forms.iter().map(ToString::to_string).collect();
            text.join("\n")
        });
        if let Some(source) = &source {
            record::note(source, &[]);
        }
        let prelude = phase::Words::new();
        let mut claims = Vec::new();
        let mut read = Vec::new();
        // The place of each rule among `forms`.
        let mut places = Vec::new();
        let each = |(place, tree)| {
            let rules = crate::rule::each(tree).into_iter();
            rules.map(move |rule| (place, rule))
        };
        for (place, tree) in forms.iter().enumerate().flat_map(each) {
            let tree = &*tree;
            // The driver's own relations are the driver's to write and
            // to read: what it reads of them it trusts, the rule a copy
            // says among it.
            if let Some(name) = lower::owned(tree) {
                return Err(Error::Reserved(name));
            }
            match tree.applies() {
                Some("concept") => claims.push(tree.to_string()),
                _ if lower::written_as_rule(tree) => {
                    read.push(lower::read(tree, &prelude)?);
                    places.push(place);
                }
                _ => {
                    return Err(Error::Refused(format!(
                        "{tree} is neither a rule about syntax nor a concept of a relation one \
                         reads"
                    )));
                }
            }
        }
        // The rules as they are evaluated: each name of a template marked with
        // what it means.
        let (meanings, marked) = Meanings::mark(&read)?;
        let survey = Survey::of(&marked, Kept::of(forms));
        let kept = survey.kept();
        // A rule concludes no relation another reads its conclusions by:
        // what is given under one is the driver's to say.
        for rule in &read {
            for relation in &rule.concludes {
                if Conclusion::of(relation).is_none()
                    && let Some(the) = kept.reads_concluded(relation)
                {
                    return Err(Error::DialogOwned(the.to_string()));
                }
            }
        }
        let spellings = marked
            .iter()
            .map(|rule| rule.canonical(kept))
            .collect::<Result<Vec<_>, _>>()?;
        // The rules that read what other rules concluded about a form,
        // `:syntax-origin*` or a relation of a conclusion, in a premise of
        // their own or through a relation such a rule concludes: they are
        // asked after the others, with what those concluded given. A
        // relation is what it is kept under, whatever it is called.
        let mut later: Vec<bool> = read
            .iter()
            .map(|rule| {
                rule.reads()
                    .any(|relation| kept.reads_concluded(relation).is_some())
            })
            .collect();
        let reads = later.contains(&true);
        let reads_origin = read
            .iter()
            .any(|rule| rule.reads().any(|relation| kept.reads_origin(relation)));
        let mut more = reads;
        while more {
            more = false;
            let concluded: BTreeSet<&str> = read
                .iter()
                .zip(&later)
                .filter(|(_, later)| **later)
                .flat_map(|(rule, _)| &rule.concludes)
                .flat_map(|relation| kept.attributes(relation))
                .collect();
            for (rule, later) in read.iter().zip(later.iter_mut()) {
                if !*later
                    && rule
                        .reads()
                        .flat_map(|relation| kept.attributes(relation))
                        .any(|the| concluded.contains(the))
                {
                    *later = true;
                    more = true;
                }
            }
        }
        let mut lowered = Vec::new();
        for (rule, place) in marked.iter().zip(&places) {
            *at = Some(*place);
            lowered.push(match eval {
                Eval::Inverted => lower::lowered(rule, &survey)?,
                Eval::Engine => lower::whole::lowered(rule, &survey)?,
            });
        }
        *at = None;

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
        const CLAIM: &str = "a concept of the rules about syntax";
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
        let mut asked_of: BTreeMap<&str, BTreeMap<&str, &tested::Test>> = BTreeMap::new();
        for rule in &lowered {
            for (kind, test) in &rule.tests {
                for word in &rule.words {
                    asked_of.entry(word).or_default().insert(kind, test);
                }
            }
        }
        let mut tests: BTreeMap<String, Vec<(tested::Test, AttributeDescriptor)>> = BTreeMap::new();
        for (word, kinds) in asked_of {
            for (kind, test) in kinds {
                tests
                    .entry(word.to_string())
                    .or_default()
                    .push((test.clone(), attribute(&tested::attribute(kind))?));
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
            laid.submit(index, rule, (eval, &name, later[index]), &mut submitted)?;
            said.entry(name).or_insert(index);
        }

        // The lowered rules are checked and compiled as any rule is.
        let mut analyzer = Analyzer::for_lowered()?;
        let rules = compile(&mut analyzer, &submitted, &laid)?;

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
        // What tells a rule from another is what it is stored as, which is
        // worked out when it is first asked.
        let told = OnceLock::new();
        let told_alone = lowered.iter().map(|_| OnceLock::new()).collect();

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

        if let Some((aside, why)) = together(&rules, &read, kept, &laid)? {
            let named = |rule: &usize| {
                let rule = &read[*rule];
                let relation = || rule.concludes.first().cloned();
                rule.name.clone().or_else(relation).unwrap_or_default()
            };
            return Err(Error::Together(
                aside.iter().map(|rule| places[*rule]).collect(),
                aside.iter().map(named).collect(),
                why,
            ));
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
                    owner: laid.owners.get(&at).copied(),
                }
            })
            .collect();

        // One query of what the rules conclude about a form, by the
        // copies that say which rule concluded. What they conclude is in
        // no layer, and a read that names none finds it.
        let asking = |relation: &str| -> Result<Option<PremiseQuery>, Error> {
            let select = format!("(?form :{relation} ?concluded)");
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
        let reading = |relation: &str| {
            let mut rules = lowered.iter().flat_map(|rule| &rule.rules);
            rules.any(|rule| lower::names(rule, relation).is_some())
        };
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
                kept(KEYWORDS_ATTRIBUTE, "one")?,
                kept(MAP_KEY_ATTRIBUTE, "many")?,
            ],
            reads: (
                reading(lower::whole::KEYWORDS),
                reading(lower::whole::MAP_KEY),
            ),
            lowered,
            words,
            prelude,
            compiled,
            same,
            said,
            told,
            told_alone,
            written: Written {
                read,
                spelled: spellings,
                claims,
                reads_origin,
            },
            ask,
            later,
            given: kept(ORIGIN_ATTRIBUTE, "many")?,
            given_by: given_by()?,
            asked: Mutex::default(),
            kept: KeptRules::new(),
            patterns,
            by_word,
            by_name,
            tests,
            heads,
            meanings,
        })
    }

    /// What the marked names mean in the forms the rules make.
    pub(super) fn meanings(&self) -> &Meanings {
        &self.meanings
    }

    /// Each rule as it was lowered.
    pub fn lowered(&self) -> &[Lowered] {
        &self.lowered
    }

    /// What tells each rule about syntax from another, in the order the
    /// rules are written: an entity, and two rules with one entity are
    /// one rule.
    ///
    /// It is the entity the rule is stored under: the reference of its
    /// [`Definition`](dialog_query::definition::Definition), the same for
    /// every spelling of it, whatever its variables are called and whatever
    /// order its premises are written in. The name of a rule is no part of
    /// it, and nothing the driver makes of a rule is either: an approval
    /// names two rules by these entities and syncs, so a release that
    /// evaluates a rule another way must not change them.
    ///
    /// A rule that has no stored form ([`stored`](super::stored())) is told
    /// by a `rule:` of the reference of the rule as its author wrote it, in
    /// the one spelling every way of writing it has ([`told_as_written`]).
    /// Where a later release stores such a rule, it is told by the entity it
    /// is stored under from then on, and an approval of it is written again.
    pub fn told(&self) -> &[Entity] {
        self.told.get_or_init(|| {
            let every: Vec<usize> = (0..self.lowered.len()).collect();
            self.told_apart_from(&every)
        })
    }

    /// These rules, each told by the entity of `told` at its place: the one
    /// it is stored under.
    pub(super) fn told_as(mut self, told: Vec<Entity>) -> Rules {
        self.told = OnceLock::from(told);
        self
    }

    /// What tells `rule` from another ([`told`](Self::told)), the other
    /// rules left as they are: to say one rule is no reason to compile
    /// them all again.
    fn told_of(&self, rule: usize) -> &Entity {
        match self.told.get() {
            Some(told) => &told[rule],
            None => self.told_alone[rule].get_or_init(|| {
                let mut told = self.told_apart_from(&[rule]);
                told.remove(0)
            }),
        }
    }

    /// What tells each of `rules` from another ([`told`](Self::told)),
    /// worked out.
    fn told_apart_from(&self, rules: &[usize]) -> Vec<Entity> {
        let written = &self.written;
        let read = rules.iter().map(|rule| &written.read[*rule]);
        stored::entities(read, &written.claims)
            .into_iter()
            .zip(rules)
            .map(|(stored, rule)| {
                stored.unwrap_or_else(|| told_as_written(&written.spelled[*rule]))
            })
            .collect()
    }

    /// `rule` as the driver says it: the name its author gives it and
    /// the first characters of what tells it from another,
    /// `greet/hi#4Xk9aB`, or, for a rule with no name, the relation it
    /// concludes and those characters, `syntax-expansion*#4Xk9aB`. One
    /// rule written under several names is said by the least of them,
    /// and one that concludes several relations by the least of those.
    ///
    /// Without `told`, a rule with a name is said by the name alone.
    fn said(&self, rule: usize, told: bool) -> String {
        let entity = self.told_of(rule);
        // One rule in two spellings applies the same words in both, so
        // only the rules that do are told.
        let words = |rule: usize| self.lowered[rule].words.iter().collect::<BTreeSet<_>>();
        let applied = words(rule);
        let alike: Vec<&Lowered> = (0..self.lowered.len())
            .filter(|other| words(*other) == applied && self.told_of(*other) == entity)
            .map(|other| &self.lowered[other])
            .collect();
        let segment = || -> String {
            let whole = entity.to_string();
            whole
                .rsplit_once(':')
                .map_or(whole.as_str(), |(_, hash)| hash)
                .chars()
                .take(SEGMENT)
                .collect()
        };
        match alike.iter().filter_map(|rule| rule.name.as_deref()).min() {
            Some(name) if told => format!("{name}#{}", segment()),
            Some(name) => name.to_string(),
            None => {
                let relation = alike
                    .iter()
                    .flat_map(|rule| rule.relations.iter())
                    .min()
                    .map_or("rule", String::as_str);
                format!("{relation}#{}", segment())
            }
        }
    }

    /// What the rule at `rule` is called where the driver says which
    /// rules a form went through: its name, or, for a rule with no name,
    /// the relation it concludes and the first characters of what tells
    /// it from another ([`said`](Self::said)).
    pub fn said_as(&self, rule: usize) -> String {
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

    /// The words the forms that `rules` take apply, each once.
    pub(super) fn words_of(&self, rules: &[usize]) -> Vec<String> {
        let words = rules.iter().flat_map(|rule| &self.lowered[*rule].words);
        words
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// What each of `rules` is called ([`said_as`](Self::said_as)): the
    /// names of [`Expanded::through`], in order.
    pub fn names(&self, rules: &[usize]) -> Vec<String> {
        rules.iter().map(|rule| self.said_as(*rule)).collect()
    }

    /// Whether some rule's pattern applies `word`.
    pub fn takes(&self, word: &str) -> bool {
        self.words.contains(word)
    }

    /// The words the rules' patterns apply.
    pub(crate) fn words(&self) -> impl Iterator<Item = &str> {
        self.words.iter().map(String::as_str)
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
            let this = entity(format!("form:{at}"))?;
            held.forms.entities.push(this.clone());
            // A tree that is kept as no value, one that nests too deep
            // among them, is refused at its form, and the others stand.
            if let Err(error) = self.hold(at, form, this, &mut held) {
                held.forms.refused.insert(at, about(form, error));
            }
        }
        Ok(held)
    }

    /// Keep `form`, the one at `at`, as facts of `this` in `held`. Where
    /// it cannot be kept no fact of it is.
    fn hold<'f>(
        &self,
        at: usize,
        form: &'f Syntax,
        this: Entity,
        held: &mut Held<'f>,
    ) -> Result<(), Error> {
        let resolved = |attribute: &AttributeDescriptor, value: Value| {
            attribute
                .resolve(value)
                .map_err(|error| refused("a fact of a form", error))
        };
        if !fit::valid(form) {
            form.node()?;
        }
        let word = form.applies().unwrap_or_default();
        let mut with = self
            .parts_tested(word, form)?
            .into_iter()
            .map(|(attribute, part)| resolved(attribute, part))
            .collect::<Result<Vec<_>, _>>()?;
        // Where the engine evaluates the rules whole the form is
        // kept as it is: nothing is matched here.
        if self.eval == Eval::Engine {
            let [operator, value, key, named, after, pairs, map_key] = &self.form;
            let (keywords, map_keys) = self.reads;
            with.push(resolved(operator, Value::String(word.to_string()))?);
            with.push(resolved(value, form.node()?)?);
            // The keyword pairs among its parts, read out once.
            if let Some((form, last, each)) = keyed(form) {
                with.push(resolved(named, keywords_apart(&form)?)?);
                with.push(resolved(after, last.node()?)?);
                if keywords {
                    with.push(resolved(pairs, each.node()?)?);
                }
            }
            if map_keys {
                for pair in lower::whole::map_keys(form) {
                    with.push(resolved(map_key, pair.node()?)?);
                }
            }
            for name in lower::whole::fields(form) {
                with.push(resolved(key, Value::String(name))?);
            }
            held.facts.push(ConceptStatement { this, with });
            if self.words.contains(word) && !held.forms.words.contains(word) {
                held.forms.words.insert(word.to_string());
            }
            return Ok(());
        }
        let Some(indices) = self.by_word.get(word) else {
            return Ok(());
        };
        if !held.forms.words.contains(word) {
            held.forms.words.insert(word.to_string());
        }
        // Every pattern of the word, within what one form may spend.
        let (matched, _) = bounded(FORM_WORK, || {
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
                return Ok(());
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
                                matches!(way.get(name), Some(Binding::Many(none) | Binding::Set(none)) if none.is_empty())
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
                            if let Some(Binding::Many(members) | Binding::Set(members)) =
                                way.get(name)
                            {
                                for member in members {
                                    parts.push(resolved(attribute, member.node()?)?);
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
        Ok(())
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
                if !kind.holds(part) {
                    continue;
                }
                let value = match value {
                    Some(value) => value,
                    empty => empty.insert(part.node()?),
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
            kept: self.kept.beside(),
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

    /// What the rules that read what others concluded say about the forms
    /// `memory` holds, `answers` what the other rules concluded about
    /// them ([`asked`](Self::asked)): the rows of `answers` are given
    /// under [`ORIGIN_ATTRIBUTE`] of each form, and what was concluded
    /// under the relation it was concluded by, in `memory` and so in no
    /// layer of a branch, and those rules are asked. What they
    /// conclude is added to `answers`.
    ///
    /// Such a rule reads what the rules that read none of it concluded, about the forms of this round: what another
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
        // Which rule concluded is worked out only where a rule reads it.
        let told = self.written.reads_origin.then(|| self.told());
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
                    Ok(Said::Text(text) | Said::Coded(_, text)) => Value::String(text),
                    Ok(Said::Form(made)) => match made.node() {
                        Ok(value) => value,
                        Err(_) => continue,
                    },
                    Err(_) => continue,
                };
                with.extend(self.given(*kind, concluded, told.map(|told| &told[*rule]))?);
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

    /// The facts that say, of a form, that `rule` concluded `concluded`
    /// by `kind`: the row of its origin where `rule` is given, and what
    /// was concluded.
    fn given(
        &self,
        kind: Conclusion,
        concluded: Value,
        rule: Option<&Entity>,
    ) -> Result<Vec<dialog_query::attribute::Attribution>, Error> {
        let fact = |attribute: &AttributeDescriptor, value: Value| {
            attribute
                .resolve(value)
                .map_err(|error| refused("a fact of an origin", error))
        };
        let mut facts = Vec::with_capacity(2);
        if let Some(rule) = rule {
            facts.push(fact(&self.given, row::record(concluded.clone(), rule)?)?);
        }
        facts.push(fact(&self.given_by[&kind], concluded)?);
        Ok(facts)
    }

    /// The warnings of each of `candidates`: for each two rules that
    /// concluded different things of the form, one that names both. Which
    /// two they are is what Dialog's own rules say over what the rules
    /// concluded ([`apart`]), in a store of these forms alone.
    async fn told_apart<E: Reader>(
        &self,
        forms: &[&Syntax],
        candidates: Vec<(usize, Candidate)>,
        approvals: &Approvals<'_>,
        env: &E,
    ) -> Result<Vec<(usize, Vec<String>)>, Error> {
        let apart = apart()?;
        let memory = Ephemeral::new();
        let mut places: HashMap<Entity, usize> = HashMap::new();
        // The rules that concluded, each once and by what tells it apart.
        let concluding: BTreeSet<usize> = candidates
            .iter()
            .flat_map(|(_, concluded)| concluded.iter().map(|(_, _, rule)| *rule))
            .collect();
        let mut disagree: BTreeMap<&Entity, usize> = BTreeMap::new();
        for rule in concluding {
            disagree.entry(self.told_of(rule)).or_insert(rule);
        }
        let entities: BTreeSet<&Entity> = disagree.keys().copied().collect();
        let together = approvals.among(&entities, env).await?;
        // Of rules that are all approved together none are told of, and to
        // compare what they concluded is work that grows with its square.
        let apart_of = |concluded: &Candidate| {
            let by = concluded.iter().map(|(_, _, rule)| self.told_of(*rule));
            let by: Vec<&Entity> = by.collect::<BTreeSet<_>>().into_iter().collect();
            let mut pairs = (by.iter().enumerate())
                .flat_map(|(at, one)| by[at + 1..].iter().map(move |other| (*one, *other)));
            pairs.any(|(one, other)| {
                !(together.iter()).any(|(a, b)| (a, b) == (one, other) || (a, b) == (other, one))
            })
        };
        let candidates: Vec<_> = (candidates.into_iter())
            .filter(|(_, concluded)| apart_of(concluded))
            .collect();
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        for (one, other) in &together {
            for (one, other) in [(one, other), (other, one)] {
                let with = approved()?
                    .resolve(Value::Entity(other.clone()))
                    .map_err(|error| refused("the approval of two rules", error))?;
                memory
                    .assert(ConceptStatement {
                        this: one.clone(),
                        with: vec![with],
                    })
                    .map_err(|error| refused("holding an approval in memory", error))?;
            }
        }
        for (at, concluded) in candidates {
            let this: Entity = format!("form:{at}")
                .parse()
                .map_err(|error| refused("the entity of a form", error))?;
            let mut with = Vec::with_capacity(concluded.len() * 2);
            for (kind, value, rule) in concluded {
                with.extend(self.given(kind, value, Some(self.told_of(rule)))?);
            }
            places.insert(this.clone(), at);
            memory
                .assert(ConceptStatement { this, with })
                .map_err(|error| refused("holding an origin in memory", error))?;
        }
        let mut layer = QueryLayer::new();
        for rule in &apart.rules {
            layer = layer.with(rule.clone());
        }
        let (answered, report) = QueryLayer::from(&memory)
            .join(layer)
            .select(apart.ask.clone())
            .perform(env)
            .try_report()
            .await
            .map_err(|error| refused("the engine, asked which rules differ", error))?;
        if let Some(left) = unanswered(&report) {
            return Err(Error::Refused(format!(
                "the engine left a rule of Dialog's own out of its answer: {left:?}"
            )));
        }
        // Each pair once, by the names the driver says its rules by.
        let mut pairs: BTreeMap<usize, BTreeSet<[(String, Entity); 2]>> = BTreeMap::new();
        for row in answered {
            let unread = || Error::Read("a pair of rules that differ is not two rules".into());
            let (Some(Value::Entity(form)), Some(pair)) = (row.get(FORM), row.get(CONCLUDED))
            else {
                return Err(unread());
            };
            let pair = data::entries(pair)?.ok_or_else(unread)?;
            let named = |field: &str| -> Result<(String, Entity), Error> {
                let Some(Value::Entity(entity)) = pair.get(field) else {
                    return Err(unread());
                };
                disagree
                    .get(entity)
                    .map(|rule| (self.said(*rule, true), entity.clone()))
                    .ok_or_else(unread)
            };
            let mut names = [named(ONE)?, named(OTHER)?];
            names.sort();
            let at = places.get(form).ok_or_else(unread)?;
            pairs.entry(*at).or_default().insert(names);
        }
        Ok(pairs
            .into_iter()
            .map(|(at, pairs)| {
                let warnings = pairs
                    .into_iter()
                    .map(|[(one, first), (other, second)]| {
                        format!(
                            "{}: the rules `{one}` and `{other}` conclude different forms of it, \
                             and every one of them is compiled. Where that is meant, approve the \
                             two together, once for every form: `(assert ({first} :{APPROVED} \
                             {second}))`. Where it is not, {ADVICE}",
                            forms[at]
                        )
                    })
                    .collect();
                (at, warnings)
            })
            .collect())
    }

    /// The error that `left`, which the engine left out of an answer, is:
    /// of a rule with which a recursion does not end, the rule about syntax
    /// it is of and why.
    fn left_out(&self, left: &LeftOut) -> Error {
        let (rule, reason) = match left {
            LeftOut::Rule { rule, reason, .. } => (rule, reason),
            LeftOut::Other(what) => {
                return Error::Refused(format!(
                    "the engine left something out of what the rules about syntax answer: {what}"
                ));
            }
        };
        // A relation is laid under a name of the driver's.
        let reason = reason.replace("on:", ":");
        let laid = (self.compiled.iter()).find(|compiled| compiled.rule.this() == *rule);
        match laid.and_then(|compiled| compiled.owner) {
            Some(owner) => Error::Unsettled(self.told_of(owner).clone(), reason),
            None => Error::Refused(format!(
                "the engine left a rule about syntax out of its answer: {reason}"
            )),
        }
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
            if let Some(left) = unanswered(&report) {
                return Err(self.left_out(&left));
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
    /// its patterns took, and a form its patterns gave up on refused. The
    /// warnings are those the rules concluded: that two rules conclude
    /// different things is asked of the engine, by [`round`](Self::round).
    pub fn concluded(
        &self,
        forms: &[&Syntax],
        held: &Forms<'_>,
        answers: Answers,
    ) -> Vec<(Outcome, Vec<String>)> {
        let marks = vec![Marked::default(); forms.len()];
        let concluded = self.concluded_into(forms, &marks, held, answers, None, &mut Vec::new());
        self.shown(concluded)
    }

    /// `outcomes` as one who is no compiler of them is given them: with no
    /// name marked.
    fn shown(&self, outcomes: Vec<(Outcome, Vec<String>)>) -> Vec<(Outcome, Vec<String>)> {
        let shown = |(outcome, warnings)| match outcome {
            Outcome::Made {
                expansions,
                results,
            } => {
                let expansions = (expansions.iter())
                    .map(|(form, rule)| (self.meanings.shown(form), *rule))
                    .collect();
                let results = results.iter().map(|form| self.meanings.shown(form));
                let results = results.collect();
                let made = Outcome::Made {
                    expansions,
                    results,
                };
                (made, warnings)
            }
            outcome => (outcome, warnings),
        };
        outcomes.into_iter().map(shown).collect()
    }

    /// [`concluded`](Self::concluded), the rows of each form's origin
    /// gathered into `gathered` where it is given, and each form that two
    /// rules concluded different things of put in `apart`, by its place.
    ///
    /// What the engine answered is first read back as the rows of each
    /// form's origin: what each rule concluded about it, by which
    /// relation. What becomes of the form is decided from those rows
    /// and from nothing else ([`outcome`](Self::outcome)).
    fn concluded_into(
        &self,
        forms: &[&Syntax],
        marks: &[Marked],
        held: &Forms<'_>,
        answers: Answers,
        mut gathered: Option<&mut Gathered>,
        apart: &mut Vec<(usize, Candidate)>,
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
            .enumerate()
            .map(|(at, ((form, entity), first))| {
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
                if !self.meanings.is_empty() {
                    for row in &mut rows {
                        if let Ok(Said::Form(made)) = &mut row.said {
                            *made = marks[at].again(made);
                        }
                    }
                }
                let (settled, warnings) = self.outcome(form, &rows);
                if matches!(settled, Settled::Made { .. })
                    && let Some(candidate) = candidate(&rows)
                {
                    apart.push((at, candidate));
                }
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
                    Ok(Said::Text(text) | Said::Coded(_, text)) => {
                        Syntax::Constant(Value::String(text))
                    }
                    Err(_) => Syntax::Blank,
                };
                let outcome = match settled {
                    Settled::Refused(error) => Outcome::Refused(error),
                    Settled::Made {
                        expansions,
                        results,
                    } if expansions.is_empty() && results.is_empty() => Outcome::Nothing,
                    Settled::Made {
                        expansions,
                        results,
                    } => Outcome::Made {
                        expansions: expansions
                            .into_iter()
                            .map(|(row, rule)| (taken(row), rule))
                            .collect(),
                        results: results.into_iter().map(&mut taken).collect(),
                    },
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
            Some((text, None)) => Said::Text(text),
            Some((text, Some(code))) => Said::Coded(code, text),
            None => match self.made(form, held, concluded) {
                Ok(form) => Said::Form(form),
                Err(_) => Said::Text(format!("{concluded:?}")),
            },
        })
    }

    /// `gathered` as rows of `:syntax-origin*`, each once, in the order
    /// of the text of their forms: the rule of each by the entity that
    /// tells it from another ([`told`](Self::told)), so one rule written
    /// twice, or in two spellings, gives one row. A conclusion that
    /// could not be read back as a form is none.
    pub(super) fn origins(&self, gathered: &Gathered) -> Vec<Origin> {
        let told = self.told();
        let mut rows: BTreeMap<(String, Conclusion, String, String), Origin> = BTreeMap::new();
        for (form, row) in gathered {
            let form = &self.meanings.shown(form);
            let concluded = match &row.said {
                Ok(Said::Form(form)) => self.meanings.shown(form),
                Ok(Said::Text(text) | Said::Coded(_, text)) => {
                    Syntax::Constant(Value::String(text.clone()))
                }
                Err(_) => continue,
            };
            let rule = told[row.rule].clone();
            let key = (
                form.to_string(),
                row.kind,
                concluded.to_string(),
                rule.to_string(),
            );
            rows.entry(key).or_insert_with(|| Origin {
                form: form.clone(),
                relation: row.kind,
                concluded,
                rule,
            });
        }
        rows.into_values().collect()
    }

    /// The refusal of `form`, which the pattern `read` gave up matching.
    fn gave_up_on(&self, form: &Syntax, read: &Read, gave_up: GaveUp) -> Error {
        let rules: Vec<String> = read.rules.iter().map(|rule| self.said_as(*rule)).collect();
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
        let outcomes = self
            .round_into(forms, &Approvals::default(), env, None)
            .await?;
        Ok(self.shown(outcomes))
    }

    /// [`round`](Self::round), the rows of each form's origin gathered
    /// into `gathered` where it is given.
    async fn round_into<E: Reader>(
        &self,
        forms: &[&Syntax],
        approvals: &Approvals<'_>,
        env: &E,
        gathered: Option<&mut Gathered>,
    ) -> Result<Vec<(Outcome, Vec<String>)>, Error> {
        // The rules read a form with no mark on a name their patterns say.
        let document = (!self.meanings.is_empty())
            .then(|| approvals.document())
            .flatten();
        let (plain, marks): (Vec<Cow<'_, Syntax>>, Vec<Marked>) = (forms.iter())
            .map(|form| match !self.meanings.is_empty() {
                true => {
                    let (plain, marks) = self.meanings.plain(form, document);
                    (Cow::Owned(plain), marks)
                }
                false => (Cow::Borrowed(*form), Marked::default()),
            })
            .unzip();
        // The matcher reads a struct as the one part it is.
        let plain: Vec<Cow<'_, Syntax>> = match self.eval {
            Eval::Engine => plain,
            Eval::Inverted => plain
                .into_iter()
                .map(|form| Cow::Owned(form.structured()))
                .collect(),
        };
        let plain: Vec<&Syntax> = plain.iter().map(AsRef::as_ref).collect();
        let forms = plain.as_slice();
        let (memory, held) = self.stored(self.held(forms)?)?;
        let mut answers = self.asked(&memory, &held, env).await?;
        if self.later.is_some() {
            self.asked_later(forms, &memory, &held, &mut answers, env)
                .await?;
        }
        let mut apart = Vec::new();
        let mut outcomes = self.concluded_into(forms, &marks, &held, answers, gathered, &mut apart);
        for (at, marks) in marks.iter().enumerate() {
            if let Some(refusal) = marks.refusal(forms[at])
                && matches!(outcomes[at].0, Outcome::Made { .. })
            {
                outcomes[at].0 = Outcome::Refused(refusal);
            }
        }
        if !apart.is_empty() {
            for (at, warnings) in self.told_apart(forms, apart, approvals, env).await? {
                outcomes[at].1.extend(warnings);
            }
        }
        Ok(outcomes)
    }

    /// The origin of what one round concludes about `forms`: for each
    /// conclusion, the form it is about, what was concluded, and the
    /// rule that concluded it, a form a rule refused included.
    pub async fn origin<E: Reader>(
        &self,
        forms: &[&Syntax],
        env: &E,
    ) -> Result<Vec<Origin>, Error> {
        let mut gathered = Vec::new();
        self.round_into(forms, &Approvals::default(), env, Some(&mut gathered))
            .await?;
        Ok(self.origins(&gathered))
    }

    /// [`expand`](Self::expand), with the origin of every conclusion
    /// reached on the way: about each written form, each form it was
    /// expanded to, and each form inside one that a rule takes.
    pub async fn expand_with_origin<E: Reader>(
        &self,
        forms: &[Syntax],
        env: &E,
    ) -> Result<(Vec<Result<Expanded, Error>>, Vec<Origin>), Error> {
        let (expanded, gathered) = self
            .expand_gathered(forms, &Approvals::default(), env)
            .await?;
        let expanded = expanded.into_iter().map(|form| Ok(form?.shown(self)));
        Ok((expanded.collect(), self.origins(&gathered)))
    }

    /// [`expand_with_origin`](Self::expand_with_origin), each row with its
    /// rule by its place: what tells the rules apart is a second compile
    /// of them all ([`told`](Self::told)), and is worked out where the
    /// rows are read ([`origins`](Self::origins)).
    pub(super) async fn expand_gathered<E: Reader>(
        &self,
        forms: &[Syntax],
        approvals: &Approvals<'_>,
        env: &E,
    ) -> Result<(Vec<Result<Expanded, Error>>, Gathered), Error> {
        let mut gathered = Vec::new();
        let expanded = self
            .expand_into(forms, approvals, env, Some(&mut gathered))
            .await?;
        Ok((expanded, gathered))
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
    /// changing only its own place. A form with several expansions comes
    /// to what each of them comes to, in the order of their text, and a
    /// form two of them come to is given once. Once a form has come to the forms it
    /// stands for, the forms inside them that a rule takes are asked
    /// about the same way, each in its place ([`Rules::settled`]). One
    /// written form takes at most [`STEPS`] expansions on one chain,
    /// grows no further than today's expander lets a form grow, the
    /// expansions it has at once counted together, and on no chain comes
    /// to a form it was before.
    ///
    /// The error is the engine's: a query that failed. A form's own
    /// refusal is its entry.
    pub async fn expand<E: Reader>(
        &self,
        forms: &[Syntax],
        env: &E,
    ) -> Result<Vec<Result<Expanded, Error>>, Error> {
        self.expand_approved(forms, &Approvals::default(), env)
            .await
    }

    /// [`expand`](Self::expand), with no warning of two rules a member
    /// approved together by `approvals`.
    pub async fn expand_approved<E: Reader>(
        &self,
        forms: &[Syntax],
        approvals: &Approvals<'_>,
        env: &E,
    ) -> Result<Vec<Result<Expanded, Error>>, Error> {
        let expanded = self.expand_into(forms, approvals, env, None).await?;
        let expanded = expanded.into_iter().map(|form| Ok(form?.shown(self)));
        Ok(expanded.collect())
    }

    /// [`expand`](Self::expand), the rows of the origin of every form
    /// asked about gathered into `gathered` where it is given.
    async fn expand_into<E: Reader>(
        &self,
        forms: &[Syntax],
        approvals: &Approvals<'_>,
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
                whole: vec![Chain {
                    form: match form {
                        Syntax::Said(form, _) => (**form).clone(),
                        form => form.clone(),
                    },
                    place: Vec::new(),
                    seen: Vec::new(),
                    through: Vec::new(),
                }],
                through: Vec::new(),
                warnings: Vec::new(),
                said: Vec::new(),
                parts: SPARE.saturating_add(form.extent().1.saturating_mul(GROWTH)),
                several: false,
                made: 0,
                forms: Vec::new(),
                places: Vec::new(),
                roots: Vec::new(),
                either: Vec::new(),
                sites: Vec::new(),
                reference: None,
            })
            .collect();
        while !open.is_empty() {
            // A form of a word no rule takes stands for itself, and a
            // form with nothing left to ask about is done.
            let mut asking = Vec::new();
            for mut walk in open {
                let (open, stand): (Vec<Chain>, Vec<Chain>) = std::mem::take(&mut walk.whole)
                    .into_iter()
                    .partition(|chain| chain.form.applies().is_some_and(|word| self.takes(word)));
                walk.whole = open;
                if let Err(error) = stand.into_iter().try_for_each(|chain| {
                    let form = chain.form.clone();
                    self.settled(&mut walk, &chain, vec![form])
                }) {
                    done[walk.slot] = Some(Err(error));
                    continue;
                }
                match walk.whole.is_empty() && walk.sites.is_empty() {
                    true => {
                        let (forms, either) =
                            in_place(walk.forms, walk.places, walk.roots, walk.either);
                        done[walk.slot] = Some(Ok(Expanded {
                            forms,
                            through: walk.through,
                            warnings: walk.warnings,
                            either,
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
                asked.extend(walk.whole.iter().map(|chain| chain.form.clone()));
                if walk.whole.is_empty() {
                    for site in &walk.sites {
                        let node = phase::node_at(&walk.forms[site.within], &site.path)
                            .expect("a site is a part of its form");
                        asked.push(node.clone());
                    }
                }
            }
            let references: Vec<&Syntax> = asked.iter().collect();
            let mut outcomes = self
                .round_into(&references, approvals, env, gathered.as_deref_mut())
                .await?
                .into_iter();
            open = Vec::new();
            for mut walk in asking {
                let written = &forms[walk.slot];
                let whole = std::mem::take(&mut walk.whole);
                let result = match whole.is_empty() {
                    false => {
                        let said: Vec<_> = outcomes.by_ref().take(whole.len()).collect();
                        whole
                            .into_iter()
                            .zip(said)
                            .try_for_each(|(chain, (outcome, warnings))| {
                                walk.warned(&chain.form, warnings);
                                self.whole(&mut walk, chain, outcome, written)
                            })
                    }
                    true => {
                        let sites = std::mem::take(&mut walk.sites);
                        let mut rest: VecDeque<_> =
                            sites.into_iter().zip(outcomes.by_ref()).collect();
                        loop {
                            let Some((site, (outcome, warnings))) = rest.pop_front() else {
                                break Ok(());
                            };
                            let taken =
                                self.inside(&mut walk, site, outcome, warnings, &mut rest, written);
                            if taken.is_err() {
                                break taken;
                            }
                        }
                    }
                };
                // Several expansions of one written form grow it together,
                // a rule that gives two at each step among them, so all it
                // has come to is counted at every step after the first
                // that gave several.
                let result = result.and_then(|()| match walk.several {
                    true => walk.together(self, written, walk.held()),
                    false => Ok(()),
                });
                walk.made = 0;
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

    /// The one shape the rules take a form of the word of `form` in, where
    /// `form` is not of it: `(app/toggle _ _)`, a `_` for each variable.
    pub(crate) fn shape(&self, form: &Syntax) -> Option<String> {
        let form = &form.structured();
        let patterns = self.written.read.iter().flat_map(lower::Read::patterns);
        let mut shapes = BTreeSet::new();
        for pattern in patterns.filter(|pattern| pattern.applies() == form.applies()) {
            let (fits, _) = bounded(FORM_WORK, || every(form, pattern, Order::Written));
            if fits.map_or(true, |ways| !ways.is_empty()) {
                return None;
            }
            // A rule is read with its variables numbered, which says nothing.
            let mut names = Vec::new();
            pattern.variables(&mut names);
            let blank = names.into_iter().map(|name| (name, Syntax::Blank));
            let blank = blank.collect();
            shapes.insert(crate::pattern::replaced(pattern, &blank).to_string());
        }
        let shape = shapes.pop_first()?;
        shapes.is_empty().then_some(shape)
    }

    /// The refusal of `form`, which no rule concludes anything of: it names
    /// the keys a rule of its word would take it with, where it leaves out
    /// those and fits otherwise, and else the keys no such rule takes, where
    /// it fits without them.
    fn unfit(&self, form: &Syntax) -> Error {
        let written = form;
        let form = &written.structured();
        let patterns = || {
            let patterns = self.written.read.iter().flat_map(lower::Read::patterns);
            patterns.filter(|pattern| pattern.applies() == form.applies())
        };
        for pattern in patterns() {
            let mut keys = Vec::new();
            let without = lacking(form, pattern, &mut keys);
            if keys.is_empty() {
                continue;
            }
            let (fits, _) = bounded(FORM_WORK, || every(form, &without, Order::Written));
            if fits.is_ok_and(|ways| !ways.is_empty()) {
                return Error::Lacking(written.to_string(), keys.join(" and "));
            }
        }
        for pattern in patterns() {
            let mut beyond = Beyond::default();
            let within = beyond.without(form, pattern);
            let Some(wider) = beyond.wider else {
                continue;
            };
            let (fits, _) = bounded(FORM_WORK, || every(&within, pattern, Order::Written));
            if fits.is_ok_and(|ways| !ways.is_empty()) {
                let keys = beyond.keys.join(" and ");
                return Error::Beyond(written.to_string(), keys, wider);
            }
        }
        Error::Unknown(written.to_string())
    }

    /// Take what the rules concluded about the whole form `chain` of
    /// `walk` is at: each of its expansions is asked about next, on a
    /// chain of its own, and its results are forms it stands for.
    fn whole(
        &self,
        walk: &mut Walk,
        chain: Chain,
        outcome: Outcome,
        written: &Syntax,
    ) -> Result<(), Error> {
        let (expansions, mut results) = match outcome {
            Outcome::Nothing => {
                let (deep, _) = chain.form.extent();
                return Err(match self.eval == Eval::Engine && deep >= DEEP {
                    // The engine gives no row of a value it cannot build,
                    // and says which rule would have made one, not of
                    // which form ([`unanswered`]).
                    true => Error::Refused(format!(
                        "{}: no rule concludes anything of it. It nests {deep} deep, and a \
                         form a rule makes of it is not kept where its value nests more than \
                         {MAX_DEPTH} deep",
                        chain.form
                    )),
                    false => self.unfit(&chain.form),
                });
            }
            Outcome::Refused(error) => return Err(error),
            Outcome::Made {
                expansions,
                results,
            } => (expansions, results),
        };
        // The forms one use gives share the variables that are its own.
        let count = chain.through.len();
        if !results.is_empty() {
            for result in &mut results {
                named_apart(result, || walk.tag(written, "", count))?;
            }
            self.settled(walk, &chain, results)?;
        }
        walk.several |= expansions.len() > 1;
        for (at, (mut made, rule)) in expansions.into_iter().enumerate() {
            named_apart(&mut made, || walk.tag(written, "", count))?;
            // By itself it asks for the fact, whole as an author writes it.
            if let Some(fact) = phase::read::one_fact(&made) {
                made = fact;
            }
            let mut next = Chain {
                form: made,
                place: chain.place.clone(),
                seen: chain.seen.clone(),
                through: chain.through.clone(),
            };
            // The forms it stands for as results come before those its
            // expansions come to.
            next.place.push(at + 1);
            next.through.push(rule);
            walk.through.push(rule);
            if next.form == chain.form || next.seen.contains(&next.form) {
                return Err(Error::Cycle(written.to_string(), self.names(&next.through)));
            }
            if next.through.len() > STEPS {
                return Err(endless(written, steps_past(), self.names(&next.through)));
            }
            if let Some(past) = past(&next.form, walk.parts) {
                return Err(endless(written, past, self.names(&next.through)));
            }
            if walk.several {
                walk.made += next.form.extent().1;
                walk.together(self, written, walk.made)?;
            }
            next.seen.push(chain.form.clone());
            walk.whole.push(next);
        }
        Ok(())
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
    /// - A premise with several expansions means either of them, as a
    ///   concept defined twice does: the rule around it is a rule an
    ///   expansion. Under `unless` none of them may hold, and each is
    ///   denied in the one rule. `rest` is what is still to be taken this
    ///   round, and what of it stands in a rule stands in each it becomes.
    /// - Several expansions of a form that is no premise are refused, and
    ///   of a premise the rule cannot be parted at ([`Rules::premise`]):
    ///   one form stands in the place of one.
    fn inside(
        &self,
        walk: &mut Walk,
        site: Site,
        outcome: Outcome,
        warnings: Vec<String>,
        rest: &mut VecDeque<(Site, (Outcome, Vec<String>))>,
        written: &Syntax,
    ) -> Result<(), Error> {
        let node = phase::node_at(&walk.forms[site.within], &site.path)
            .expect("a site is a part of its form")
            .clone();
        walk.warned(&node, warnings);
        let expansions = match outcome {
            Outcome::Refused(error) => return Err(error),
            Outcome::Made { results, .. } if !results.is_empty() => {
                return Err(Error::Refused(format!(
                    "{node} is written inside {written}, and its rules conclude {}: a concept, \
                     an induction or a deduction is what a form written on its own stands \
                     for. A form inside another is given the one form compiled in its place, \
                     by `:syntax-expansion*`",
                    match results.len() {
                        1 => "a result of it".to_string(),
                        many => format!("{many} results of it"),
                    }
                )));
            }
            Outcome::Nothing => {
                let mut found = Vec::new();
                self.sites(&node, &mut site.path.clone(), &mut found);
                let found = placed(&node, site.path.len(), &site.place, found)?;
                walk.sites
                    .extend(found.into_iter().map(|(path, place)| Site {
                        path,
                        place,
                        seen: Vec::new(),
                        ..site.clone()
                    }));
                return Ok(());
            }
            Outcome::Made { expansions, .. } => expansions,
        };
        if expansions.is_empty() {
            return Err(Error::Read("a form was given nothing in its place".into()));
        }
        // Where each expansion stands: the first in the form's place.
        let mut stands = vec![site];
        if expansions.len() > 1 {
            let refused = |why: String| {
                Error::Several(
                    node.to_string(),
                    quoted(
                        expansions
                            .iter()
                            .map(|(_, rule)| self.said_as(*rule))
                            .collect(),
                    ),
                    format!("it is written inside {written}, and {why}: {ADVICE}"),
                )
            };
            let site = stands[0].clone();
            let denied = self
                .premise(&walk.forms[site.within], &site.path)
                .map_err(refused)?;
            let more = expansions.len() - 1;
            let (_, parts) = walk.forms[site.within].extent();
            if !denied
                && (walk.forms.len() + more > EITHER || walk.held() + more * parts > walk.parts)
            {
                return Err(refused(format!(
                    "a premise with several expansions makes a rule of each, which here comes \
                     past the limit of {EITHER} rules of one written form, or of {} syntax \
                     nodes for this input",
                    walk.parts
                )));
            }
            walk.several = true;
            let rules = quoted(
                expansions
                    .iter()
                    .map(|(_, rule)| self.said_as(*rule))
                    .collect(),
            );
            let root = walk.roots[site.within];
            if !denied
                && !walk
                    .either
                    .iter()
                    .any(|(of, at, ..)| (*of, at) == (root, &site.path))
            {
                let premise = (root, site.path.clone(), node.clone(), rules);
                walk.either.push(premise);
            }
            for other in 1..=more {
                let place = format!("{}+{other}", site.place);
                stands.push(match denied {
                    true => walk.denied(&site, place)?,
                    false => walk.parted(&site, place, other, rest),
                });
            }
        }
        for (site, (made, rule)) in stands.into_iter().zip(expansions) {
            self.stand(walk, site, made, rule, written)?;
        }
        Ok(())
    }

    /// Put `made`, which `rule` concluded of the form at `site`, in its
    /// place, and find the forms inside it still to ask about.
    fn stand(
        &self,
        walk: &mut Walk,
        site: Site,
        mut made: Syntax,
        rule: usize,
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
        named_apart(&mut made, || walk.tag(written, &place, count))?;
        // A fact asked for by itself is compiled as it is written, one of
        // several relations whole, and no set stands for its facts.
        if walk.forms[within].applies() == Some(ASK)
            && let Some(fact) = phase::read::one_fact(&made)
        {
            made = fact;
        }
        through.push(rule);
        walk.through.push(rule);
        if made == node || seen.contains(&made) {
            return Err(Error::Cycle(written.to_string(), self.names(&through)));
        }
        if count >= STEPS {
            return Err(endless(written, steps_past(), self.names(&through)));
        }
        let mut found = Vec::new();
        self.site(&made, &mut path.clone(), &mut found);
        let found = placed(&made, path.len(), &place, found)?;
        *part_mut(&mut walk.forms[within], &path).expect("a site is a part of its form") = made;
        if let Some(past) = past(&walk.forms[within], walk.parts) {
            return Err(endless(written, past, self.names(&through)));
        }
        // What stands in the place now is one step further along the chain;
        // a form inside it starts a chain of its own.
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
        Ok(())
    }

    /// Whether the form at `path` of `form` is a premise that must not hold,
    /// `true`, or one that must, where it may mean either of several forms;
    /// otherwise why it may not.
    ///
    /// It is told by where the form comes to stand in the core forms `form`
    /// is, however `form` is spelled. A premise may, in a rule that gathers
    /// nothing in what it concludes: `(count ?n)` there is over every row of
    /// the premises, and of two rules each would count its own. So is
    /// one a premise names, `(?n = (count ?t))`.
    ///
    /// A fact asked by itself has no premise.
    fn premise(&self, form: &Syntax, path: &[Segment]) -> Result<bool, String> {
        if form.applies() == Some(SELECT) {
            return Err("it is what is asked, or a part of it, where one form stands".into());
        }
        let mut marked = as_kept(form).into_owned();
        let node = part_mut(&mut marked, path).expect("a site is a part of its form");
        let word = node.applies().unwrap_or_default().to_string();
        let marker = phase::apply(&word, vec![Syntax::Constant(Value::String(MARKED.into()))]);
        *node = marker.clone();
        let cores: Vec<phase::Core> = self
            .cores(&marked)
            .unwrap_or_default()
            .iter()
            .filter_map(|core| phase::Core::read(core).ok().flatten())
            .collect();
        let among = |members: &[phase::Member]| members.iter().any(|member| member.form == marker);
        let stands: Vec<&phase::Core> = cores
            .iter()
            .filter(|core| mentions(&core.form(), &marker))
            .collect();
        let holds = stands.iter().all(|core| among(&core.when));
        let denied = stands
            .iter()
            .all(|core| core.unless.iter().any(|fact| among(fact)));
        if stands.is_empty() || holds == denied {
            return Err("one form stands in its place, which is no premise of a rule".into());
        }
        let gathers = |core: &&phase::Core| {
            let mut concluded = core.assert.iter().chain(&core.retract);
            concluded.any(|member| gathered(&member.form))
        };
        if holds && stands.iter().any(gathers) {
            return Err(
                "the rule around it gathers in what it concludes, which would be over the rows \
                 of each expansion apart"
                    .into(),
            );
        }
        // Each of the other expansions stands in an `unless` beside it.
        let unless = path
            .split_last()
            .and_then(|(_, around)| phase::node_at(form, around));
        if denied && unless.and_then(Syntax::applies) != Some("unless") {
            return Err("the `unless` it stands under is not written around it".into());
        }
        Ok(denied)
    }

    /// `forms` are what the form `chain` of `walk` is at stands for. Every
    /// form inside one of them that a rule takes, and that stands in
    /// the core forms it is, is a place to ask about.
    ///
    /// Only a core form or a `select` is looked into: a form of the
    /// notation's own spelling, `(deduce head premise…)`, is brought to
    /// its core forms by the notation's own rules to see what stands in
    /// them, and stays as it is spelled, so that the compiler reads
    /// what its author wrote. What is inside a quote or a backtick is
    /// data, and no place.
    fn settled(&self, walk: &mut Walk, chain: &Chain, forms: Vec<Syntax>) -> Result<(), Error> {
        for (at, form) in forms.into_iter().enumerate() {
            let mut stands = chain.place.clone();
            stands.extend([0, at]);
            // A form two chains come to is one form, and the forms inside
            // it are asked about once. Those are asked about only when no
            // chain is left, so each form held is as a chain came to it.
            if let Some(held) = walk.forms.iter().position(|held| *held == form) {
                let place = &mut walk.places[held];
                if stands < *place {
                    *place = stands;
                }
                continue;
            }
            let mut found = Vec::new();
            self.sites(&form, &mut Vec::new(), &mut found);
            // A select is no core form. What it reads is written in it as
            // it stands, its pattern and its premises.
            if !found.is_empty() && form.applies() != Some(SELECT) {
                let standing = self.standing(&form);
                found.retain(|path| {
                    phase::node_at(&form, path).is_some_and(|node| standing.contains(node))
                });
            }
            let within = walk.forms.len();
            let found = placed(&form, 0, &within.to_string(), found)?;
            walk.forms.push(form);
            walk.places.push(stands);
            walk.roots.push(within);
            walk.sites
                .extend(found.into_iter().map(|(path, place)| Site {
                    within,
                    path,
                    place,
                    count: chain.through.len(),
                    through: chain.through.clone(),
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
        for core in self.cores(&as_kept(form)).unwrap_or_default() {
            // A query is a rule in all but that it is not kept.
            if core.applies() != Some(QUERY) && !matches!(phase::Core::read(&core), Ok(Some(_))) {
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
    /// among them. Nothing else is read.
    ///
    /// Every form some rule concludes of it is kept, by whichever
    /// relation: its expansions, and the claims, inductions and
    /// deductions it stands for. Two rows that say one form by one
    /// relation are one, whichever rules concluded them, so the order the
    /// rules are written in and the names they have change nothing. An
    /// error refuses the form, and so does a conclusion that is no form.
    fn outcome(&self, form: &Syntax, rows: &[Row]) -> (Settled, Vec<String>) {
        let texts = |conclusion: Conclusion| -> Vec<String> {
            let mut texts: Vec<String> = rows
                .iter()
                .filter(|row| row.kind == conclusion)
                .filter_map(|row| match &row.said {
                    Ok(Said::Text(text) | Said::Coded(_, text)) => Some(text.clone()),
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
            let why = format!("{form}: {}", errors.join("; "));
            // A caller tells a refusal by its code, so it is the form's where
            // every error of the form says it, and no error's where they differ.
            let codes: BTreeSet<Option<&str>> = (rows.iter())
                .filter(|row| row.kind == Conclusion::Error)
                .map(|row| match &row.said {
                    Ok(Said::Coded(code, _)) => Some(code.as_str()),
                    _ => None,
                })
                .collect();
            let error = match codes.into_iter().collect::<Vec<_>>().as_slice() {
                [Some(code)] => Error::Coded(code.to_string(), why),
                _ => Error::Refused(why),
            };
            return (Settled::Refused(error), warnings);
        }
        // The value of the form of the row at a place, or why it has none:
        // it nests too deep, say.
        let value_at = |at: usize, made: &Syntax| -> Result<Value, Error> {
            made.node().map_err(|error| match error {
                Error::Refused(why) => Error::Refused(format!(
                    "{form}: what {} concludes of it is no form: {why}",
                    self.said_as(rows[at].rule)
                )),
                error => error,
            })
        };
        let form_at = |at: usize| -> Result<&Syntax, Error> {
            match &rows[at].said {
                Ok(Said::Form(made)) => Ok(made),
                Ok(Said::Text(text) | Said::Coded(_, text)) => Err(Error::Read(format!(
                    "a rule concluded the text {text:?} where it concludes a form"
                ))),
                Err(error) => Err(error.clone()),
            }
        };
        // The forms concluded by `conclusion` in the order of their text,
        // each the place of a row that says it with the rules that do.
        //
        // The entity that names a form tells it from another concluded by
        // the same relation, and one form alone has no other to be told
        // from: it is not written as a value, and is refused all the same
        // where it is a tree that is no form (a key or a member written
        // twice, a name too long).
        let forms_of = |conclusion: Conclusion| -> Result<Vec<(usize, Vec<usize>)>, Error> {
            let places: Vec<usize> = (0..rows.len())
                .filter(|at| rows[*at].kind == conclusion)
                .collect();
            if let [at] = places.as_slice() {
                let made = form_at(*at)?;
                if !fit::valid(made) {
                    value_at(*at, made)?;
                }
                return Ok(vec![(*at, vec![rows[*at].rule])]);
            }
            let mut distinct: BTreeMap<Entity, (usize, Vec<usize>)> = BTreeMap::new();
            for at in places {
                let named = Syntax::entity_of(&value_at(at, form_at(at)?)?)?;
                let (_, rules) = distinct.entry(named).or_insert_with(|| (at, Vec::new()));
                rules.push(rows[at].rule);
            }
            let mut texts = distinct
                .into_iter()
                .map(|(named, (at, rules))| Ok((form_at(at)?.to_string(), named, at, rules)))
                .collect::<Result<Vec<_>, Error>>()?;
            texts.sort();
            Ok(texts
                .into_iter()
                .map(|(_, _, at, rules)| (at, rules))
                .collect())
        };
        let settle = || -> Result<Settled, Error> {
            let expansions = forms_of(Conclusion::Expansion)?
                .into_iter()
                .map(|(at, rules)| {
                    // One rule alone is not named: a name can take a
                    // compile to work out.
                    let rule = match rules.as_slice() {
                        [rule] => *rule,
                        _ => rules
                            .into_iter()
                            .min_by_key(|rule| self.said_as(*rule))
                            .expect("a rule concluded the expansion"),
                    };
                    (at, rule)
                })
                .collect();
            let mut results = Vec::new();
            for conclusion in [
                Conclusion::Claim,
                Conclusion::Induction,
                Conclusion::Deduction,
            ] {
                results.extend(forms_of(conclusion)?.into_iter().map(|(at, _)| at));
            }
            Ok(Settled::Made {
                expansions,
                results,
            })
        };
        (settle().unwrap_or_else(Settled::Refused), warnings)
    }

    /// The text a rule concluded, where what it concluded is a text: what
    /// an error or a warning says, with the code an error gives itself.
    fn text(&self, concluded: &Value) -> Option<(String, Option<String>)> {
        let said = match self.eval {
            Eval::Engine => Some(concluded.clone()),
            Eval::Inverted => data::entries(concluded)
                .ok()
                .flatten()
                .and_then(|record| record.get("is").cloned()),
        };
        match said {
            Some(Value::String(text)) => Some((text, None)),
            // `{:at ?part :reason "…" :code :app/code}`: the reason, said of
            // the part, and the code beside it.
            Some(said) => {
                let record = data::entries(&said).ok().flatten()?;
                let Some(Value::String(reason)) = record.get("reason") else {
                    return None;
                };
                // At the form itself, `{:at ?form …}`, the entity is one the
                // driver made up, and the form is told beside the text.
                let part = record.get("at").filter(
                    |at| !matches!(at, Value::Entity(at) if at.to_string().starts_with("form:")),
                );
                let code = record.get("code").and_then(|code| tree(code).ok());
                let code = code.and_then(|code| code.as_label().map(str::to_string));
                let text = match part.and_then(|part| tree(part).ok()) {
                    Some(part) => format!("{part}: {reason}"),
                    None => reason.clone(),
                };
                Some((text, code))
            }
            None => None,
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
            let made = tree(concluded)?;
            // What the form left out is left out of what is made of it.
            let mut named = Vec::new();
            made.mentioned(&mut named);
            let left_out = tagged(lower::LEFT_OUT, "");
            return Ok(match named.contains(&left_out) {
                false => made,
                // A struct is one part while a field of it is left out.
                true => crate::pattern::optional::settled(&made.structured(), &|name| {
                    (name == left_out).then_some(false)
                })
                .folded(),
            });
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
                    .ok_or_else(|| unread("fields"))?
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
                Reads::Part(Takes::Set) => {
                    bindings.insert(name.clone(), Binding::Set(trees(value, "set of parts")?));
                }
                Reads::Part(Takes::Row) => {
                    bindings.insert(row_key(name), Binding::Row(row(value)?));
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
        let settled;
        let template = match head.nothing.is_empty() {
            true => template,
            false => {
                settled = optional::settled(template, &|name| {
                    let may = head.nothing.contains(name);
                    may.then(|| !matches!(bindings.get(name), Some(Binding::Nothing) | None))
                });
                &settled
            }
        };
        // Filling spends what one form may, as matching does.
        let (filled, ran_out) = bounded(FORM_WORK, || {
            fill_in(template, &bindings, "", Order::Written)
        });
        match (filled, ran_out) {
            (Ok(filled), _) => Ok(filled.folded()),
            (Err(_), true) => Err(spent(form, &[])),
            (Err(error), false) => Err(error),
        }
    }
}

/// The value the part `name` took in `way` is kept as, by what it
/// `takes`: a form the value of its tree ([`Syntax::node`]), several a
/// list of theirs, and fields a record of theirs. `None` where the
/// way bound nothing for it.
fn kept(way: &Bindings<'_>, name: &str, takes: Takes) -> Result<Option<Value>, Error> {
    let list = |trees: &[Cow<'_, Syntax>]| -> Result<Value, Error> {
        data::tuple(
            trees
                .iter()
                .map(|tree| tree.node())
                .collect::<Result<Vec<_>, _>>()?,
        )
    };
    let record = |row: &BTreeMap<String, Cow<'_, Syntax>>| -> Result<Value, Error> {
        data::map(
            row.iter()
                .map(|(label, term)| Ok((label.clone(), term.node()?)))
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
            Some(Binding::One(tree)) => Some(tree.node()?),
            _ => None,
        },
        Takes::Many => many.map(|trees| list(trees)).transpose()?,
        Takes::Set => match way.get(name) {
            Some(Binding::Set(members)) => {
                let members = members
                    .iter()
                    .map(|member| member.node())
                    .collect::<Result<Vec<_>, _>>()?;
                Some(data::set(members)?)
            }
            _ => None,
        },
        Takes::Row => row.map(record).transpose()?,
    })
}

/// The value the parts of a form before its keyword pairs and the pairs are
/// kept as ([`keyed`]).
fn keywords_apart(form: &Syntax) -> Result<Value, Error> {
    let no_parts = Parameters::default();
    let Parameters { items, terms } = form.operand().unwrap_or(&no_parts);
    let items = items
        .iter()
        .map(Syntax::node)
        .collect::<Result<Vec<_>, _>>()?;
    let terms = terms
        .iter()
        .map(|(label, term)| Ok((label.clone(), term.node()?)))
        .collect::<Result<Vec<_>, Error>>()?;
    data::map([("items", data::tuple(items)?), ("terms", data::map(terms)?)])
}

/// Whether `part` stands anywhere in `form`.
fn mentions(form: &Syntax, part: &Syntax) -> bool {
    form == part || parts_of(form).any(|inside| mentions(inside, part))
}

/// Whether `form`, what a rule concludes, gathers or picks among the rows
/// of the premises.
fn gathered(form: &Syntax) -> bool {
    let folds = form
        .applies()
        .is_some_and(|word| FOLDS.contains(&word) || word == "distinct")
        || listed(form).is_some();
    folds || parts_of(form).any(gathered)
}

/// The parts of `form`, one level down.
fn parts_of(form: &Syntax) -> Box<dyn Iterator<Item = &Syntax> + '_> {
    match form {
        Syntax::Application(_, operand) => {
            Box::new(operand.items.iter().chain(operand.terms.values()))
        }
        Syntax::Map(entries) => Box::new(entries.iter().flat_map(|(key, value)| [key, value])),
        Syntax::Tuple(items) => Box::new(items.iter()),
        _ => Box::new(std::iter::empty()),
    }
}

/// Each of `rules` between backticks, as a refusal lists them.
fn quoted(rules: Vec<String>) -> Vec<String> {
    rules.into_iter().map(|rule| format!("`{rule}`")).collect()
}

/// `pattern` without the keys it needs and `form` leaves out, each noted in
/// `keys`. Parts in order are looked at up to a `...`, where the two no
/// longer stand side by side.
fn lacking(form: &Syntax, pattern: &Syntax, keys: &mut Vec<String>) -> Syntax {
    match (form, pattern) {
        (Syntax::Application(_, given), Syntax::Application(operator, asked)) => {
            let mut aligned = true;
            let mut items = Vec::with_capacity(asked.items.len());
            for (at, item) in asked.items.iter().enumerate() {
                aligned &= rest_of(item).is_none();
                items.push(match given.items.get(at) {
                    Some(part) if aligned => lacking(part, item, keys),
                    _ => item.clone(),
                });
            }
            let terms = BTreeMap::new();
            Syntax::Application(operator.clone(), Parameters { items, terms })
        }
        (Syntax::Map(given), Syntax::Map(asked)) if !select::is_set(pattern) => {
            let mut entries = Vec::with_capacity(asked.len());
            for (key, held) in asked {
                let part = given.iter().find(|(other, _)| other == key);
                match (part, phase::member(key)) {
                    (Some((_, part)), _) => {
                        entries.push((key.clone(), lacking(part, held, keys)));
                    }
                    (None, Some(name)) if phase::option(held).is_none() => {
                        keys.push(format!("`:{name}`"));
                    }
                    (None, _) => entries.push((key.clone(), held.clone())),
                }
            }
            Syntax::Map(entries)
        }
        _ => pattern.clone(),
    }
}

/// What a form says that a pattern of its word does not take.
#[derive(Default)]
struct Beyond {
    /// The keys, as written.
    keys: Vec<String>,
    /// The pattern's first record that lacks one, taking any other key.
    wider: Option<String>,
}

impl Beyond {
    /// `form` without the keys that no record of `pattern` in their place
    /// names, where that record takes no others.
    fn without(&mut self, form: &Syntax, pattern: &Syntax) -> Syntax {
        match (form, pattern) {
            (Syntax::Application(operator, given), Syntax::Application(_, asked)) => {
                let aligned = (asked.items.iter())
                    .take_while(|item| rest_of(item).is_none())
                    .count();
                let items = given.items.iter().enumerate();
                let items = items.map(|(at, part)| match asked.items.get(at) {
                    Some(item) if at < aligned => self.without(part, item),
                    _ => part.clone(),
                });
                let items = items.collect();
                let terms = given.terms.clone();
                Syntax::Application(operator.clone(), Parameters { items, terms })
            }
            (Syntax::Map(given), Syntax::Map(asked))
                if !select::is_set(pattern) && !asked.iter().any(|(key, _)| dots(key)) =>
            {
                let mut kept = Vec::with_capacity(given.len());
                let before = self.keys.len();
                for (key, part) in given {
                    match asked.iter().find(|(other, _)| other == key) {
                        Some((_, held)) => kept.push((key.clone(), self.without(part, held))),
                        None => self.keys.push(match phase::member(key) {
                            Some(name) => format!("`:{name}`"),
                            None => format!("`{key}`"),
                        }),
                    }
                }
                if self.keys.len() > before && self.wider.is_none() {
                    let named = pattern.to_string();
                    let named = named.strip_suffix('}').unwrap_or(&named);
                    let between = if asked.is_empty() { "" } else { " " };
                    self.wider = Some(format!("{named}{between}...}}"));
                }
                Syntax::Map(kept)
            }
            _ => form.clone(),
        }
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

/// A chain of expansions of a written form, at the form it has come to.
struct Chain {
    form: Syntax,
    /// Which expansion was taken at each step, by the order of their
    /// text: what orders the forms the chains come to, whichever comes to
    /// its own first.
    place: Vec<usize>,
    /// Every form it was before.
    seen: Vec<Syntax>,
    /// The rules whose expansions it went through, in order.
    through: Vec<usize>,
}

/// `forms` in the order of `places`, a form that stands twice kept where
/// it stands first.
///
/// Those of one root, `roots`, are one form whose premises, `either`, mean
/// either of several, and are told as such by their places among the forms
/// given. A select stands for itself only among those of its own root, or
/// it would answer for another; a rule is given once.
fn in_place(
    forms: Vec<Syntax>,
    places: Vec<Vec<usize>>,
    roots: Vec<usize>,
    either: Vec<(usize, Path, Syntax, Vec<String>)>,
) -> (Vec<Syntax>, Vec<Either>) {
    if forms.len() < 2 {
        return (forms, Vec::new());
    }
    let mut placed: Vec<_> = places
        .into_iter()
        .zip(roots.into_iter().zip(forms))
        .collect();
    placed.sort_by(|(one, _), (other, _)| one.cmp(other));
    let mut groups: Vec<(usize, Vec<Syntax>)> = Vec::new();
    for (_, (root, form)) in placed {
        match groups.iter_mut().find(|(of, _)| *of == root) {
            Some((_, held)) if held.contains(&form) => {}
            Some((_, held)) => held.push(form),
            None => groups.push((root, vec![form])),
        }
    }
    let mut given: Vec<Syntax> = Vec::new();
    let mut told: Vec<Either> = Vec::new();
    for (_, group) in &mut groups {
        if let Some(one) = one_query(group) {
            *group = vec![one];
        }
    }
    // The places of each select, those of one root together.
    let mut asked: Vec<Vec<usize>> = Vec::new();
    for (root, group) in groups {
        let selects = group.iter().all(|form| form.applies() == Some(SELECT));
        let again = |held: &Vec<usize>| {
            held.len() == group.len() && held.iter().all(|at| group.contains(&given[*at]))
        };
        if selects && asked.iter().any(again) {
            continue;
        }
        let first = group.first().cloned();
        let mut stands = Vec::new();
        for form in group {
            let held = given.iter().position(|held| *held == form);
            stands.push(match held.filter(|_| !selects) {
                Some(held) => held,
                None => {
                    given.push(form);
                    given.len() - 1
                }
            });
        }
        let mut premises: Vec<_> = either.iter().filter(|(of, ..)| *of == root).collect();
        if let Some(read) = first.filter(|read| {
            (stands.len() > 1 || read.applies() == Some(QUERY)) && !premises.is_empty()
        }) {
            // A premise inside another's expansion goes with that one.
            premises.sort_by_key(|(_, path, ..)| path.len());
            let mut read = read;
            let mut taken: Vec<&Path> = Vec::new();
            for (_, path, premise, _) in &premises {
                if taken.iter().any(|around| path.starts_with(around)) {
                    continue;
                }
                taken.push(path);
                if let Some(node) = part_mut(&mut read, path) {
                    *node = read_of(premise, taken.len());
                }
            }
            told.push(Either {
                places: stands.clone(),
                read,
                premises: premises
                    .iter()
                    .map(|(_, _, premise, rules)| (premise.to_string(), rules.clone()))
                    .collect(),
            });
        }
        if selects {
            asked.push(stands);
        }
    }
    (given, told)
}

/// The rule that `form` is where it is a query, which is read as one that is
/// kept is.
fn as_kept(form: &Syntax) -> Cow<'_, Syntax> {
    match form {
        Syntax::Application(_, operand) if form.applies() == Some(QUERY) => Cow::Owned(
            Syntax::Application(Box::new(Syntax::Reference(WHILE.into())), operand.clone()),
        ),
        form => Cow::Borrowed(form),
    }
}

/// The one query that `group` is, each of them it with another expansion of a
/// premise: the facts it shows, and the premises of each in a part of its own,
/// [`EACH`]. `None` where they are no queries, or one alone.
fn one_query(group: &[Syntax]) -> Option<Syntax> {
    let [first, _, ..] = group else {
        return None;
    };
    let mut parts = vec![first.operand()?.items.first()?.clone()];
    for form in group {
        let (_, premises) = form
            .operand()
            .filter(|_| form.applies() == Some(QUERY))?
            .items
            .split_first()?;
        parts.push(phase::apply(EACH, premises.to_vec()));
    }
    Some(phase::apply(QUERY, parts))
}

/// `premise`, the `count`th of its form, as a read of [`EITHER_PREMISE`]: of
/// an entity of its own, one of many values, which says each variable that
/// the premise names.
fn read_of(premise: &Syntax, count: usize) -> Syntax {
    let mut named = Vec::new();
    premise.mentioned(&mut named);
    let mut said: Vec<String> = Vec::new();
    for name in named {
        if !said.contains(&name) {
            said.push(name);
        }
    }
    let value = match said.is_empty() {
        true => Syntax::Blank,
        false => Syntax::Tuple(said.into_iter().map(Syntax::Variable).collect()),
    };
    let text = format!("(?premise :{EITHER_PREMISE}* _)");
    let mut read = crate::parse(&text)
        .ok()
        .and_then(|trees| trees.into_iter().next())
        .expect("a read of a relation is a form");
    if let Syntax::Application(of, operand) = &mut read {
        **of = Syntax::Variable(format!("either-premise-{count}"));
        operand.items[1] = value;
    }
    read
}

/// What the rules concluded of one form, `rows`, where two of them or
/// more concluded forms of it that are not all one: what the driver asks
/// the engine to tell apart ([`Rules::told_apart`]). `None` for every
/// other form, so that nothing is asked of one.
fn candidate(rows: &[Row]) -> Option<Candidate> {
    let compiled = || rows.iter().filter(|row| row.kind.compiles());
    let first = compiled().next()?.rule;
    if compiled().all(|row| row.rule == first) {
        return None;
    }
    let concluded: Candidate = compiled()
        .filter_map(|row| match &row.said {
            Ok(Said::Form(made)) => Some((row.kind, made.node().ok()?, row.rule)),
            _ => None,
        })
        .collect();
    let (_, value, _) = concluded.first()?;
    concluded
        .iter()
        .any(|(_, other, _)| other != value)
        .then_some(concluded)
}

/// A written form on its way.
struct Walk {
    /// Which of the forms given it is.
    slot: usize,
    /// The forms the rules are asked about whole, one a chain of
    /// expansions; none once every chain has come to the forms it stands
    /// for.
    whole: Vec<Chain>,
    /// The rules whose expansions it went through, in order.
    through: Vec<usize>,
    warnings: Vec<String>,
    /// What was said of each form it was whole.
    said: Vec<(Syntax, String)>,
    /// The most parts it may grow to.
    parts: usize,
    /// Whether a form on its way was given several expansions: from then
    /// on all it comes to is counted together.
    several: bool,
    /// The parts of the expansions it was given this round, counted where
    /// `several` is.
    made: usize,
    /// The forms it stands for, as the chains came to them.
    forms: Vec<Syntax>,
    /// Where each of `forms` stands among them: the place of its chain
    /// and its own there.
    places: Vec<Vec<usize>>,
    /// The place in `forms` of the form each one was parted from by a premise
    /// that means either of several, or its own.
    roots: Vec<usize>,
    /// Each premise that means either of several forms: the root of the form
    /// it stands in, the way to it there, the premise, and the rules that
    /// expand it.
    either: Vec<(usize, Path, Syntax, Vec<String>)>,
    /// The forms inside them still to ask about.
    sites: Vec<Site>,
    /// The reference of the form as written, in base 58, once a
    /// variable was named apart by it ([`Walk::tag`]).
    reference: Option<String>,
}

impl Walk {
    /// The parts of all it has come to.
    fn held(&self) -> usize {
        self.whole
            .iter()
            .map(|chain| &chain.form)
            .chain(&self.forms)
            .map(|form| form.extent().1)
            .sum()
    }

    /// Refuse `written` where what it came to, `parts` parts together, is
    /// past what it may grow to.
    fn together(&self, rules: &Rules, written: &Syntax, parts: usize) -> Result<(), Error> {
        match parts > self.parts {
            true => Err(endless(
                written,
                format!(
                    "the limit of {} syntax nodes for this input, with expansions of {parts} \
                     parts together",
                    self.parts
                ),
                rules.names(&self.through),
            )),
            false => Ok(()),
        }
    }

    /// Take what was said of the whole form `form`: once, where two chains
    /// of expansions come to it.
    fn warned(&mut self, form: &Syntax, warnings: Vec<String>) {
        for warning in warnings {
            let said = (form.clone(), warning);
            if !self.said.contains(&said) {
                self.warnings.push(said.1.clone());
                self.said.push(said);
            }
        }
    }

    /// The rule that `site` stands in once more, for expansion `other` of
    /// the premise there, and that premise in it, its own variables named
    /// apart by `place`. What is still to be asked or taken inside the rule,
    /// among `rest` and the sites found, is inside this one too.
    fn parted(
        &mut self,
        site: &Site,
        place: String,
        other: usize,
        rest: &mut VecDeque<(Site, (Outcome, Vec<String>))>,
    ) -> Site {
        let within = self.forms.len();
        self.forms.push(self.forms[site.within].clone());
        let mut stands = self.places[site.within].clone();
        stands.push(other);
        self.places.push(stands);
        self.roots.push(self.roots[site.within]);
        let here = |other: &&Site| other.within == site.within;
        let again = |other: &Site| Site {
            within,
            ..other.clone()
        };
        let found: Vec<Site> = self.sites.iter().filter(here).map(again).collect();
        self.sites.extend(found);
        let more: Vec<_> = rest
            .iter()
            .filter(|(other, _)| here(&other))
            .map(|(other, (outcome, _))| (again(other), (outcome.clone(), Vec::new())))
            .collect();
        rest.extend(more);
        Site {
            within,
            place,
            ..site.clone()
        }
    }

    /// The form at `site`, which stands under `(unless …)`, once more in an
    /// `unless` of its own after the premises around that one: an `unless`
    /// takes one premise, and each of several is denied by itself.
    fn denied(&mut self, site: &Site, place: String) -> Result<Site, Error> {
        let form = &mut self.forms[site.within];
        let node = phase::node_at(form, &site.path).cloned();
        let around = &site.path[..site.path.len().saturating_sub(2)];
        let premises = part_mut(form, around);
        let (Some(node), Some(premises)) = (node, premises) else {
            return Err(Error::Read("a denied premise stands in no `unless`".into()));
        };
        let unless = phase::apply("unless", vec![node]);
        let at = match premises {
            Syntax::Map(entries) => {
                entries.push((Syntax::Reference(String::new()), unless));
                Segment::Value(entries.len() - 1)
            }
            Syntax::Application(_, operand) => {
                operand.items.push(unless);
                Segment::Item(operand.items.len() - 1)
            }
            _ => {
                return Err(Error::Read(
                    "a denied premise stands among no premises".into(),
                ));
            }
        };
        let path = phase::joined(&around.to_vec(), [at, Segment::Item(0)]);
        Ok(Site {
            path,
            place,
            ..site.clone()
        })
    }

    /// The tag a variable that is an expansion's own is named apart by,
    /// `?due-tag`, for the expansion that the form at `place` inside
    /// `written` takes as step `count` of its chain.
    ///
    /// It is the first six bytes, in hexadecimal, of the reference of
    /// the text that says the three: the reference of the written form
    /// ([`Syntax::node`], which tells `:a` from `"a"`),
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
                let reference = written.node()?.reference().as_bytes().to_base58();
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
#[derive(Clone)]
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
    through: Vec<usize>,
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
    form.mentioned(&mut named);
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
                    format!("/#{}", member.node()?.reference().as_bytes().to_base58()),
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

/// The members `value` stands for, where it is the node that spreads
/// several in one place ([`lower::SPREAD`]).
fn spread(value: &Value) -> Result<Option<Vec<Syntax>>, Error> {
    if !matches!(value, Value::Composite(composite) if composite.is_map()) {
        return Ok(None);
    }
    let Some(node) = data::entries(value)? else {
        return Ok(None);
    };
    let Some(members) = node.get("members").filter(|_| {
        matches!(node.get("type"), Some(Value::Entity(kind))
            if kind.to_string().trim_end_matches(':') == lower::SPREAD)
    }) else {
        return Ok(None);
    };
    let trees = |of: &Value| -> Result<Vec<Syntax>, Error> {
        let items = data::items(of)?
            .ok_or_else(|| Error::Read("what a rule spreads has no list of parts".into()))?;
        items.iter().map(tree).collect()
    };
    let mut members = trees(members)?;
    if let Some(beside) = node.get(lower::BESIDE) {
        let beside = trees(beside)?;
        for member in &mut members {
            stand_beside(member, &beside);
        }
    }
    Ok(Some(members))
}

/// The name a form that stands in each part of a template has until it is put
/// in, which no text writes.
fn standing(at: impl std::fmt::Display) -> String {
    format!("{}{at}[]", lower::BESIDE)
}

/// Put each of `forms` where `node` says it stands ([`standing`]).
fn stand_beside(node: &mut Syntax, forms: &[Syntax]) {
    match node {
        Syntax::Variable(name) => {
            if let Some(form) = (0..forms.len()).find(|at| *name == standing(at)) {
                *node = forms[form].clone();
            }
        }
        Syntax::Application(operator, operand) => {
            stand_beside(operator, forms);
            for part in operand.items.iter_mut().chain(operand.terms.values_mut()) {
                stand_beside(part, forms);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                stand_beside(key, forms);
                stand_beside(value, forms);
            }
        }
        Syntax::Tuple(items) => {
            for item in items {
                stand_beside(item, forms);
            }
        }
        Syntax::Said(form, said) => {
            stand_beside(form, forms);
            for said in said {
                for value in &mut said.values {
                    stand_beside(value, forms);
                }
            }
        }
        Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
    }
}

/// The tree a value a rule built keeps.
///
/// It is the tree [`Syntax::node`] keeps, read leniently in one way:
/// where a collection of forms stands and the value is the engine's own
/// set or tuple of them, which is what a premise that gathers binds, it
/// is read as that collection. So a set node's entries may be the forms
/// themselves rather than pairs of an empty key and a form, a set of the
/// engine standing where one form stands is the set of its members, and
/// a tuple the list of its items.
fn tree(value: &Value) -> Result<Syntax, Error> {
    let unread = |what: &str| Error::Read(format!("a form a rule concluded has no {what}"));
    let members = |value: &Value| -> Result<Vec<Syntax>, Error> {
        let mut members = Vec::new();
        for item in data::items(value)?.ok_or_else(|| unread("list of parts"))? {
            match spread(&item)? {
                Some(spread) => members.extend(spread),
                None => members.push(tree(&item)?),
            }
        }
        Ok(members)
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
                    // The struct a call is applied to alone is held by its
                    // fields, as the reader holds one a text writes.
                    crate::pattern::called(Syntax::Application(
                        Box::new(tree(part("operator")?)?),
                        Parameters {
                            items: members(part("operand")?)?,
                            terms: BTreeMap::new(),
                        },
                    ))
                }
                // A variable that is the expansion's own is named with
                // an empty tag, which no text writes, until it is named
                // apart for the use it stands in ([`named_apart`]).
                "variable" => match (part("name")?, node.get(FRESH)) {
                    (Value::String(name), None) => Syntax::Variable(name.clone()),
                    (Value::String(name), Some(_)) => Syntax::Variable(tagged(name, "")),
                    _ => return Err(unread("name")),
                },
                // What the form left out is `(option ?name)` of a name no
                // text writes, for [`Rules::made`] to leave out.
                lower::LEFT_OUT => match match node.get("values") {
                    Some(values) => members(values)?.into_iter().next(),
                    None => node.get("value").map(tree).transpose()?,
                } {
                    Some(value) => value,
                    None => phase::apply(
                        "option",
                        vec![Syntax::Variable(tagged(lower::LEFT_OUT, ""))],
                    ),
                },
                lower::BESIDE => match part("at")? {
                    Value::String(at) => Syntax::Variable(standing(at)),
                    _ => return Err(unread("place")),
                },
                "blank" => Syntax::Blank,
                "constant" => Syntax::Constant(part("value")?.clone()),
                "reference" => {
                    Syntax::Reference(data::spelled(part("name")?).ok_or_else(|| unread("name"))?)
                }
                "said" => {
                    let said = data::items(part("relations")?)?
                        .ok_or_else(|| unread("relations"))?
                        .iter()
                        .map(|pair| match data::items(pair)?.as_deref() {
                            Some([Value::String(key), values]) => Ok(crate::syntax::Said {
                                key: key.clone(),
                                values: members(values)?,
                            }),
                            _ => Err(unread("relation said of it")),
                        })
                        .collect::<Result<Vec<_>, Error>>()?;
                    Syntax::Said(Box::new(tree(part("form")?)?), said)
                }
                "map" => {
                    let entries =
                        data::items(part("entries")?)?.ok_or_else(|| unread("entries"))?;
                    let mut pairs = Vec::with_capacity(entries.len());
                    let mut loose = false;
                    for entry in &entries {
                        if let Some(spread) = spread(entry)? {
                            loose = true;
                            for member in spread {
                                pairs.push((Syntax::Reference(String::new()), member));
                            }
                            continue;
                        }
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
                    // The fields of a call a template spreads in it.
                    if let Some(terms) = node.get("terms") {
                        for (label, term) in
                            data::entries(terms)?.ok_or_else(|| unread("terms"))?.iter()
                        {
                            pairs.push((Syntax::Reference(label.to_string()), tree(term)?));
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
            .node()
            .and_then(|value| Ok(tree(&value)?.structured()))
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
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use dialog_query::Output as _;

    use super::*;

    /// A lowered rule that concludes something about a form and that no
    /// copy can be made of is refused where it is submitted, with what it
    /// is: compiled as it stands it would conclude a relation nothing
    /// asks, and its conclusions would be gone with nothing said.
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
            relations: vec!["syntax-expansion".into()],
            words: Vec::new(),
            concludes: vec![Conclusion::Expansion],
            rules: vec![form],
            needs: vec![Vec::new()],
            patterns: Vec::new(),
            heads: Vec::new(),
            tests: BTreeMap::new(),
            marks: Vec::new(),
        };
        for eval in [Eval::Inverted, Eval::Engine] {
            let mut submitted = Vec::new();
            let refused = Laid::default().submit(0, &rule, (eval, "marker", false), &mut submitted);
            assert!(
                matches!(&refused, Err(Error::Read(why))
                    if why.contains("app/odd") && why.contains("was given no copy")),
                "{eval:?}: {refused:?}"
            );
            assert!(submitted.is_empty(), "{eval:?}: nothing is submitted");
        }
        Ok(())
    }

    /// A compile does not work out what tells its rules apart, a second
    /// compile of them: not where none reads which rule concluded, a rule
    /// with no name and one that reads what was concluded among them.
    /// Reading the rows of its origin does, and so does saying the name
    /// of the rule that has none, of that rule alone.
    #[dialog_common::test]
    async fn a_compile_tells_its_rules_apart_only_where_that_is_read() -> anyhow::Result<()> {
        let text = "(rule (deduce (?f :syntax-expansion* `(assert (?t :app/x 1))))
               (?f :syntax-form `(app/one ?t)))
             (rule (deduce (?f :syntax-expansion* `(assert (?t :app/y 1)))) @name :app/other
               (?f :syntax-form `(app/one ?t))
               (unless (?f :syntax-expansion* _)))";
        for eval in [Eval::Inverted, Eval::Engine] {
            let (operator, _profile) = test_session_with_peer().await;
            let rules = Rules::read_by(text, eval)?;
            let forms = crate::parse("(app/one todo:1)")?;
            let (expanded, gathered) = rules
                .expand_gathered(&forms, &Approvals::default(), &operator)
                .await?;
            assert!(matches!(expanded.as_slice(), [Ok(_)]), "{expanded:?}");
            assert!(rules.told.get().is_none(), "{eval:?}: told by the compile");
            assert!(
                rules.told_alone.iter().all(|told| told.get().is_none()),
                "{eval:?}: a rule told by the compile"
            );
            let through = expanded.iter().flatten().flat_map(|form| &form.through);
            let names = rules.names(&through.copied().collect::<Vec<_>>());
            assert!(
                matches!(names.as_slice(), [name] if name.starts_with("syntax-expansion*#")),
                "{eval:?}: {names:?}"
            );
            assert!(rules.told.get().is_none(), "{eval:?}: told to name one");
            let origins = super::super::Origins::of(rules, gathered);
            assert_eq!(origins.rows().len(), 1, "{eval:?}");
        }
        Ok(())
    }

    /// A rule about syntax reads the facts of the forms it is asked about,
    /// which the driver holds in the session. The same facts committed to
    /// `:memory`, of another form, are not read: by a pattern, one under
    /// `unless`, or a rule that gathers.
    #[dialog_common::test]
    async fn no_rule_reads_the_facts_of_a_form_that_are_committed() -> anyhow::Result<()> {
        let text = "(concept :app/part :the demo.app/part :as any)
             (rule (deduce (?f :syntax-expansion* `(assert (?t :app/x 1))))
               (?f :syntax-form `(app/one ?t)))
             (rule (deduce (?f :syntax-expansion* `(assert (?t :app/y 1))))
               (?f :syntax-form `(app/one ?t))
               (unless (?f :syntax-form `(app/one 7))))
             (rule (deduce (?f :app/part* ?t)) (?f :syntax-form `(app/one ?t)))
             (rule (deduce (?f :syntax-expansion* `(assert (?t :app/z ?n))))
               (?f :syntax-form `(app/one ?t))
               (?f :app/part* ?each) (?n = (count ?each)))
             (rule (deduce (?f :syntax-warning* \"it is expanded\"))
               (?f :syntax-expansion* _))";
        let none: Vec<Entity> = Vec::new();
        for eval in [Eval::Inverted, Eval::Engine] {
            let (operator, profile) = test_session_with_peer().await;
            let repo = test_repo(&operator, &profile).await;
            let branch = repo.branch("main").open().perform(&operator).await?;
            let rules = Rules::read_by(text, eval)?;
            let committed = crate::parse("(app/one todo:1)")?;
            let asked = crate::parse("(app/one todo:2)")?;
            let committed: Vec<&Syntax> = committed.iter().collect();
            let asked: Vec<&Syntax> = asked.iter().collect();

            let facts = rules.held(&committed)?.facts;
            branch
                .transact(|mut transaction| {
                    let facts = facts.clone();
                    async move {
                        for fact in facts {
                            transaction = transaction.assert(fact);
                        }
                        Ok::<_, dialog_repository::CommitError>(transaction)
                    }
                })
                .perform(&operator)
                .await?;

            let (session, forms) = rules.stored(rules.held(&asked)?)?;
            let asking = rules.asking(&forms.words);
            let answers = |select: PremiseQuery, laid: QueryLayer<'static>| {
                let layers = QueryLayer::from(&branch).join(&session).join(laid);
                let operator = &operator;
                async move {
                    let rows = layers.select(select).perform(operator).try_vec().await?;
                    let forms = rows.iter().filter_map(|row| match row.get(FORM) {
                        Some(Value::Entity(form)) => Some(form.clone()),
                        _ => None,
                    });
                    anyhow::Ok(forms.collect::<Vec<_>>())
                }
            };
            let ask = asking.ask.clone().expect("a rule concludes");
            let first = answers(ask, asking.laid.clone()).await?;
            assert_eq!(first, vec![forms.entities[0].clone(); 3], "{eval:?}");

            let later = asking
                .later
                .clone()
                .expect("a rule reads what was concluded");
            assert_eq!(answers(later, asking.laid.clone()).await?, none, "{eval:?}");
        }
        Ok(())
    }

    /// What rules concluded is given to a rule that reads it in the session
    /// too, under attributes a commit refuses but a peer could have stored.
    /// Every read of it names the layer, whichever way it is lowered, and so
    /// does each of the rules that tell two rules apart.
    #[test]
    fn a_read_of_what_was_concluded_names_the_layer() -> Result<(), Error> {
        fn unplaced(form: &Syntax, found: &mut Vec<String>) {
            let Syntax::Application(_, operand) = form else {
                return;
            };
            let relation = operand.items.first().and_then(Syntax::as_label);
            if relation.is_some_and(optional::of_syntax)
                && phase::applied_layer(form).and_then(Syntax::as_label) != Some(lower::LAYER)
            {
                found.push(form.to_string());
            }
            operand.items.iter().for_each(|part| unplaced(part, found));
        }
        let text = "(rule (deduce (?f :syntax-warning* \"it is expanded\"))
               (?f :syntax-expansion* ?made)
               (?f :syntax-origin* {:concluded ?made :rule ?rule})
               (unless (?f :syntax-concept* _)))
             (rule (deduce (?f :syntax-error* \"it is expanded twice\"))
               (?f :syntax-expansion* _) (?f :syntax-expansion* ?each) (?n = (count ?each))
               (?n > 1))";
        let mut found = Vec::new();
        for eval in [Eval::Inverted, Eval::Engine] {
            let rules = Rules::read_by(text, eval)?;
            let lowered = rules.lowered.iter().flat_map(|rule| &rule.rules);
            lowered.for_each(|rule| unplaced(rule, &mut found));
        }
        for rule in crate::parse(super::super::apart::RULES)? {
            if rule.applies() == Some("deduce") {
                unplaced(&rule, &mut found);
            }
        }
        assert_eq!(found, Vec::<String>::new());
        Ok(())
    }
}
