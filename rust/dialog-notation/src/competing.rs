//! The warning on a value that is stored where a rule counts, or where one
//! puts a record together.
//!
//! `(rule (deduce (?shop :shop/size (count ?item))) …)` gives a shop how many
//! items it has. `(assert (shop:corner :shop/size 7))` stores a number beside
//! it, and a read finds the newer of the two: the 7, until the count changes,
//! and the 7 again once the item that changed it is gone. It may be meant, an
//! old order of which only the total is known, so it is stored, and said.
//!
//! A rule is held to count where what it concludes comes of several rows: an
//! aggregator in its head or a premise, or what a formula makes of one. A rule
//! that only hands on a fact, `(rule (deduce (?x :a/name ?n)) (?x :b/name
//! ?n))`, is no such rule: a stored value beside it is one more source. A name
//! written with a `*` on either side holds several values, and none hides
//! another. A read that names no layer reads `:memory`, so nothing is said of
//! what another layer holds.
//!
//! A rule puts a record together where it concludes a map whose fields are
//! facts of the same subject: `(rule (deduce (?task :app/task {:title ?t}))
//! (?task :task/title ?t))`. `(assert (task:1 :app/task {:title "Milk"}))`
//! stores the record, and none of its fields: whoever reads `:task/title` finds
//! nothing, and a `:task/title` saved later is in the record only once every
//! field the rule asks for is there. So the author is shown the fields to save.

use std::collections::{BTreeMap, BTreeSet};

use crate::analyze::Analyzer;
use crate::check::Checked;
use crate::diagnostic::Diagnostic;
use crate::phase::primitive::{Definition, Fact, Premise, Selector, The};
use crate::phase::{self, core::Kind};
use crate::syntax::Syntax;
use crate::written::Segment;

/// A value a form of a document stores, of a relation no rule the analyzer
/// knows counts into. A stored one may.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Stored {
    /// The form that stores it.
    pub(crate) at: usize,
    /// What it is stored of.
    of: Syntax,
    /// The attribute it is stored under.
    pub(crate) the: String,
    /// The name the attribute is read by.
    name: String,
    /// The fact, by that name.
    fact: String,
    /// What takes it back.
    retract: String,
    /// The value.
    is: Syntax,
}

impl Stored {
    /// The value `fact` stores, by the name `analyzer` knows its relation by.
    fn of(at: usize, fact: &Fact, analyzer: &Analyzer) -> Option<Self> {
        let the = attribute(fact)?.to_string();
        let name = name(analyzer, &the);
        let is = value(analyzer, &the, &fact.is);
        // A rule's own values are known when it runs: any of them goes.
        let taken = match variables(&fact.is).is_empty() && variables(&fact.of).is_empty() {
            true => is.to_string(),
            false => "_".to_string(),
        };
        Some(Stored {
            at,
            of: fact.of.clone(),
            fact: format!("({} :{name} {is})", fact.of),
            retract: format!("(retract ({} :{name} {taken}))", fact.of),
            name,
            the,
            is,
        })
    }

    /// The fields of the record it is, if it is one.
    fn entries(&self) -> &[(Syntax, Syntax)] {
        match &self.is {
            Syntax::Map(entries) => entries,
            _ => &[],
        }
    }

    /// Whether each field of the record it is, is one of `parts`.
    fn held_by(&self, parts: &[Part]) -> bool {
        self.entries().iter().all(|(key, _)| {
            let mut labels = parts.iter().filter_map(|part| part.label.as_deref());
            labels.any(|label| self::label(key) == Some(label))
        })
    }

    /// What is said of it beside a rule that puts the record together out of
    /// `parts`.
    fn whole(&self, parts: &[Part]) -> String {
        let Stored { name, fact, of, .. } = self;
        let read: Vec<String> = parts
            .iter()
            .map(|part| match part.known {
                true => format!("`:{}`", part.name),
                false => format!("`{}`", part.name),
            })
            .collect();
        let fields: Vec<String> = parts
            .iter()
            .filter_map(|part| {
                let label = part.label.as_deref()?;
                let (_, is) = self
                    .entries()
                    .iter()
                    .find(|(key, _)| self::label(key) == Some(label))?;
                Some(format!(":{} {is}", part.name))
            })
            .collect();
        // No text says how to save what is known by its attribute alone, or a
        // field the rule works out or gives itself.
        let said = !fields.is_empty() && self.held_by(parts);
        let instead = match said && parts.iter().all(|part| part.known) {
            true => format!(": `(assert ({of} {}))`", fields.join(" ")),
            false => ", each by its own name".to_string(),
        };
        format!(
            "{fact} stores a whole `:{name}`, and a rule puts it together from {}. None of \
             those is stored by it: who reads one finds nothing, and one saved later may not \
             show in the record. Save them instead{instead}",
            read.join(", ")
        )
    }

    /// What is said of it beside `rule`, if anything is.
    fn against(&self, rule: &Rival<'_>, analyzer: Option<&Analyzer>) -> String {
        let named = |the: &str, is: &Syntax| match analyzer {
            Some(analyzer) => value(analyzer, the, is),
            None => is.clone(),
        };
        match rule {
            Rival::Counts(fact) => self.beside(&said(fact, &self.name, named(&self.the, &fact.is))),
            Rival::Builds(_, parts) => match analyzer {
                Some(analyzer) => {
                    let known = parts.iter().map(|part| Part {
                        name: name(analyzer, &part.name),
                        known: !analyzer.relations().kept_under(&part.name).is_empty(),
                        ..part.clone()
                    });
                    self.whole(&known.collect::<Vec<_>>())
                }
                None => self.whole(parts),
            },
        }
    }

    /// What is said of it beside a rule that gives the relation `counted`.
    pub(crate) fn beside(&self, counted: &Syntax) -> String {
        let Stored {
            name,
            fact,
            retract,
            ..
        } = self;
        format!(
            "{fact} stores a value of `:{name}`, and a rule gives it one too, worked out from \
             several facts: `{counted}`. The two compete, and the newest is read: the stored \
             value hides the rule's until that changes, and comes back when the change is \
             undone. To read the rule's alone, take the stored one back: `{retract}`"
        )
    }
}

/// What a rule concludes that a stored value stands beside.
enum Rival<'r> {
    /// A value worked out of several rows.
    Counts(&'r Fact),
    /// A record, put together from what its subject has.
    Builds(&'r Fact, Vec<Part>),
}

impl<'r> Rival<'r> {
    fn fact(&self) -> &'r Fact {
        match self {
            Rival::Counts(fact) | Rival::Builds(fact, _) => fact,
        }
    }
}

/// A relation a rule reads of the subject whose record it puts together.
#[derive(Clone, Debug, PartialEq)]
struct Part {
    /// The field of the record it is, where it is one.
    label: Option<String>,
    /// The attribute, or the name it is read by where that is `known`: a rule
    /// the database holds says the attribute, and to look its name up would be
    /// one more wait.
    name: String,
    known: bool,
}

/// The attribute `fact` is of, where it holds one value a subject that a read
/// naming no layer finds.
fn attribute(fact: &Fact) -> Option<&str> {
    let read = matches!(fact.layer, Syntax::Blank) || fact.layer.as_label() == Some("memory");
    match &fact.the {
        The::Attribute(the) if read && fact.selector == Selector::One => Some(the),
        _ => None,
    }
}

/// The field `key` names in a record.
fn label(key: &Syntax) -> Option<&str> {
    match key {
        Syntax::Reference(name) => Some(name),
        key => key.as_label(),
    }
}

fn variables(term: &Syntax) -> BTreeSet<String> {
    let mut found = Vec::new();
    term.variables(&mut found);
    found.into_iter().collect()
}

/// `form` with the subject of each fact it writes out in place, where a
/// premise says which it is, `(?this = shop:corner)`, as a stored rule does.
pub(crate) fn settled(mut form: Definition) -> Definition {
    for fact in &mut form.assert {
        let is = form.when.iter().find_map(|premise| match premise {
            Premise::Constraint { left, name, right } if name == "=" => match (left, right) {
                (of, is @ Syntax::Constant(_)) | (is @ Syntax::Constant(_), of)
                    if *of == fact.of =>
                {
                    Some(is.clone())
                }
                _ => None,
            },
            _ => None,
        });
        if let Some(is) = is {
            fact.of = is;
        }
    }
    form
}

/// Whether a fact of `left` and one of `right` may be of one subject: two
/// that are written out are where they are the same.
fn meet(left: &Syntax, right: &Syntax) -> bool {
    !matches!((left, right), (Syntax::Constant(left), Syntax::Constant(right)) if left != right)
}

/// `facts` by the attribute each is of.
fn by_attribute<'f>(facts: impl Iterator<Item = &'f Fact>) -> BTreeMap<&'f str, Vec<&'f Fact>> {
    let mut found: BTreeMap<&str, Vec<&Fact>> = BTreeMap::new();
    for fact in facts {
        if let Some(the) = attribute(fact) {
            found.entry(the).or_default().push(fact);
        }
    }
    found
}

/// The one of `facts`, by the attribute each is of, that `fact` competes with.
fn rival<'f>(facts: &BTreeMap<&str, Vec<&'f Fact>>, the: &str, fact: &Fact) -> Option<&'f Fact> {
    let mut facts = facts.get(the)?.iter();
    facts.find(|other| meet(&other.of, &fact.of)).copied()
}

/// What is said of `stored` beside those of `rivals`, by the attribute each is
/// of, that it stands beside: a record a rule puts together is stood beside by
/// another record alone. Of several, the same one is spoken of whatever order
/// they were told in: a count, then one whose fields hold all of the record.
fn beaten(
    rivals: &BTreeMap<&str, Vec<Rival<'_>>>,
    stored: &Stored,
    analyzer: &Analyzer,
) -> Option<String> {
    let rivals = rivals.get(stored.the.as_str())?.iter();
    let said = rivals
        .filter(|rival| stands_beside(stored, rival))
        .map(|rival| {
            let after = match rival {
                Rival::Counts(_) => 0,
                Rival::Builds(_, parts) if stored.held_by(parts) => 1,
                Rival::Builds(..) => 2,
            };
            (after, stored.against(rival, Some(analyzer)))
        });
    Some(said.min()?.1)
}

fn stands_beside(stored: &Stored, rival: &Rival<'_>) -> bool {
    let fact = rival.fact();
    let same = matches!(rival, Rival::Counts(_)) || matches!(stored.is, Syntax::Map(_));
    same && attribute(fact) == Some(&stored.the) && meet(&fact.of, &stored.of)
}

/// Whether an aggregator stands in `term`, the value of a head. None does in
/// a quoted form, which is the value itself.
fn aggregates(term: &Syntax) -> bool {
    const WORDS: [&str; 6] = ["count", "distinct", "list", "max", "min", "sum"];
    let word = term.applies();
    if word == Some(crate::primitive::QUOTE) {
        return false;
    }
    word.is_some_and(|word| WORDS.contains(&word))
        || match term {
            Syntax::Application(_, operand) => operand
                .items
                .iter()
                .chain(operand.terms.values())
                .any(aggregates),
            Syntax::Tuple(items) => items.iter().any(aggregates),
            Syntax::Map(entries) => entries.iter().any(|(_, value)| aggregates(value)),
            _ => false,
        }
}

/// The facts `rule` concludes of values that come of several rows.
fn counted(rule: &Definition) -> Vec<&Fact> {
    if rule.kind != Kind::Deduce {
        return Vec::new();
    }
    let mut gathered: BTreeSet<String> = BTreeSet::new();
    for premise in &rule.when {
        if let Premise::Fact(fact) = premise {
            let folded =
                matches!(&fact.the, The::Attribute(the) if crate::phase::fold::is_folded(the));
            if folded || matches!(fact.selector, Selector::Max | Selector::Min) {
                gathered.extend(variables(&fact.is));
            }
        }
    }
    // And what is made of one, in whatever order the premises stand.
    loop {
        let held = gathered.len();
        for premise in &rule.when {
            let (from, to) = match premise {
                Premise::Formula { input, output, .. } => (input, output),
                Premise::Constraint { left, name, right } if name == "coalesce" => (left, right),
                Premise::Constraint { left, name, right } if name == "=" => {
                    if !variables(right).is_disjoint(&gathered) {
                        gathered.extend(variables(left));
                    }
                    (left, right)
                }
                _ => continue,
            };
            if !variables(from).is_disjoint(&gathered) {
                gathered.extend(variables(to));
            }
        }
        if gathered.len() == held {
            break;
        }
    }
    rule.assert
        .iter()
        .filter(|fact| aggregates(&fact.is) || !variables(&fact.is).is_disjoint(&gathered))
        .filter(|fact| attribute(fact).is_some())
        .collect()
}

/// Whether `value`, of a field of a head, is what a premise reads, and not
/// worked out of it: a variable, also one of a written type, or one that may
/// have no value.
fn takes(value: &Syntax) -> bool {
    let held = phase::option(value).unwrap_or(value);
    let held = phase::written_type(held).map_or(held, |(_, inner)| inner);
    matches!(held, Syntax::Variable(_))
}

/// The records `rule` puts together from facts of the same subject, each with
/// those facts: every one read into a field, or, of a record that holds
/// nothing, every one there has to be.
fn built(rule: &Definition) -> Vec<Rival<'_>> {
    if rule.kind != Kind::Deduce {
        return Vec::new();
    }
    let built = rule.assert.iter().filter_map(|fact| {
        attribute(fact)?;
        let Syntax::Map(entries) = &fact.is else {
            return None;
        };
        let read = rule.when.iter().filter_map(|premise| match premise {
            Premise::Fact(read) if read.of == fact.of => match &read.the {
                The::Attribute(the) => Some((the, variables(&read.is))),
                _ => None,
            },
            _ => None,
        });
        let mut parts: Vec<Part> = Vec::new();
        for (the, bound) in read {
            let label = entries.iter().find_map(|(key, value)| {
                let taken = bound.len() == 1 && takes(value) && variables(value) == bound;
                taken
                    .then(|| self::label(key).map(str::to_string))
                    .flatten()
            });
            if label.is_none() && !entries.is_empty() {
                continue;
            }
            let part = Part {
                label,
                name: the.clone(),
                known: false,
            };
            if !parts.contains(&part) {
                parts.push(part);
            }
        }
        (!parts.is_empty()).then_some(Rival::Builds(fact, parts))
    });
    built.collect()
}

/// What `rule` concludes that a stored value stands beside.
fn rivals(rule: &Definition) -> Vec<Rival<'_>> {
    let counted = counted(rule).into_iter().map(Rival::Counts);
    counted.chain(built(rule)).collect()
}

/// What a rule concludes, `fact`, by the name its relation is read by, with
/// the value `is`.
fn said(fact: &Fact, name: &str, is: Syntax) -> Syntax {
    Syntax::Application(
        Box::new(fact.of.clone()),
        crate::syntax::Parameters {
            items: vec![crate::phase::keyword(name), is],
            terms: Default::default(),
        },
    )
}

/// The shortest name `analyzer` knows `the` by, or its own.
fn name(analyzer: &Analyzer, the: &str) -> String {
    let claims = analyzer.relations().kept_under(the);
    let names = claims.iter().map(|claim| claim.name.trim_end_matches('*'));
    names.min().unwrap_or(the).to_string()
}

/// `is`, a value of `the`, without the type its concept says already: the 9
/// of `(natural 9)`.
fn value(analyzer: &Analyzer, the: &str, is: &Syntax) -> Syntax {
    let claims = analyzer.relations().kept_under(the);
    match claims.iter().min_by_key(|claim| &claim.name) {
        Some(claim) => crate::phase::claim::untyped(is, &claim.value),
        None => is.clone(),
    }
}

/// The facts `form` stores, once or each time it runs.
fn stores(form: &Definition) -> impl Iterator<Item = &Fact> {
    let writes = form.kind != Kind::Deduce;
    form.assert
        .iter()
        .filter(move |fact| writes && attribute(fact).is_some())
}

/// Warn of each value the document stores where a rule `analyzer` keeps
/// counts or puts a record together, this document's included, and of each rule
/// of it that counts where one kept stores. What it stores beside none that is
/// known is kept in [`Checked::stored`], to be held to the rules the database
/// has.
pub(crate) fn warn(checked: &mut Checked, trees: &[Syntax], analyzer: &Analyzer) {
    let forms: Vec<(usize, Definition)> = checked
        .analyzed
        .iter()
        .zip(&checked.analyzed_forms)
        .filter_map(|(tree, at)| Some((*at, settled(Definition::read(tree).ok()?))))
        .collect();
    let touches = |(_, form): &(usize, Definition)| {
        stores(form).next().is_some() || !counted(form).is_empty()
    };
    if !forms.iter().any(touches) {
        return;
    }
    let kept: Vec<Definition> = analyzer
        .kept()
        .filter_map(|tree| Definition::read(tree).ok().map(settled))
        .collect();
    // Each rule is looked at once, however many facts the document stores.
    let mut concluding: BTreeMap<&str, Vec<Rival<'_>>> = BTreeMap::new();
    for rival in kept.iter().flat_map(rivals) {
        if let Some(the) = attribute(rival.fact()) {
            concluding.entry(the).or_default().push(rival);
        }
    }
    let storing = by_attribute(kept.iter().flat_map(stores));
    let here = by_attribute(forms.iter().flat_map(|(_, form)| stores(form)));
    let mut found = Vec::new();
    let mut unknown = Vec::new();
    for (at, form) in &forms {
        for fact in stores(form) {
            let Some(stored) = Stored::of(*at, fact, analyzer) else {
                continue;
            };
            match beaten(&concluding, &stored, analyzer) {
                Some(said) => found.push((*at, said)),
                None => unknown.push(stored),
            }
        }
        for rule in counted(form) {
            let Some(the) = attribute(rule) else { continue };
            // One the document stores is said there.
            if rival(&here, the, rule).is_none()
                && let Some(fact) = rival(&storing, the, rule)
                && let Some(stored) = Stored::of(*at, fact, analyzer)
            {
                let message = format!(
                    "another rule stores what this one works out: {}",
                    stored.beside(&said(rule, &stored.name, value(analyzer, the, &rule.is)))
                );
                found.push((*at, message));
            }
        }
    }
    for (at, message) in found {
        let mut diagnostic =
            Diagnostic::warned(trees.get(at).cloned(), vec![Segment::Item(at)], message);
        diagnostic.span = diagnostic.place(&checked.written);
        if !checked.diagnostics.contains(&diagnostic) {
            checked.diagnostics.push(diagnostic);
        }
    }
    #[cfg(feature = "repository")]
    {
        checked.stored = unknown;
    }
    #[cfg(not(feature = "repository"))]
    drop(unknown);
}

/// The warning on `stored`, which a rule the database has, `rule`, concludes
/// too.
#[cfg(feature = "repository")]
pub(crate) fn beside(stored: &Stored, rule: &Definition, checked: &Checked) -> Option<Diagnostic> {
    let rivals = rivals(rule);
    let rival = rivals.iter().find(|rival| stands_beside(stored, rival))?;
    let message = stored.against(rival, None);
    let mut diagnostic = Diagnostic::warned(None, vec![Segment::Item(stored.at)], message);
    diagnostic.span = diagnostic.place(&checked.written);
    Some(diagnostic)
}
