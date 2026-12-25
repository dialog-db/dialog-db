//! What a `deduce` that takes no map is refused with: the form that says
//! the rule, put through the check itself first, so the error never shows
//! one that is refused.

use std::collections::BTreeMap;

use crate::Error;
use crate::analyze::Analyzer;
use crate::phase::{closure, fact_parts, is_fact, wrapped};
use crate::syntax::{Parameters, Said, Syntax};
use crate::written::Segment;

use super::{Checked, check_forms};

/// Replaces, in `checked`, the refusal of each `deduce` of `trees` that
/// takes no map, and of each `deduce*`, with the form that says it. That is
/// a `concept` where one can say it, and otherwise a map; where the rule
/// itself is refused, the refusal is that reason and shows no form.
pub(super) fn advise(analyzer: &Analyzer, trees: &[Syntax], checked: &mut Checked) {
    let mut open: BTreeMap<usize, Short> = trees
        .iter()
        .enumerate()
        .filter_map(|(at, tree)| Some((at, Short::of(tree)?)))
        .collect();
    let mut answers: BTreeMap<usize, Error> = BTreeMap::new();
    // The text of each answered: what the others may read of it.
    let mut stands: BTreeMap<usize, String> = BTreeMap::new();
    // Each round tries the next form of every one still open, all in one
    // document, and none has more than three.
    while !open.is_empty() {
        let tried = Tried::of(analyzer, trees, &open, &stands);
        let mut left = BTreeMap::new();
        for (at, mut short) in open {
            match tried.verdict(at, &short) {
                Verdict::Accepted => {
                    let written = short.form;
                    let shown = short.next.remove(0);
                    let why = match shown.concept {
                        true => {
                            ", unless a text also asserts or retracts its relation: a concept's \
                             relation is only read, and a rule deriving one that is written too \
                             takes a map, `(deduce {:when #{premise…} :assert #{fact…}})`"
                        }
                        false => ": a rule that is no `concept` takes a map",
                    };
                    let text = shown.text;
                    let error =
                        Error::Refused(format!("{text} is how this `{written}` is written{why}"));
                    answers.insert(at, error);
                    stands.insert(at, text);
                }
                Verdict::Next if short.next.len() > 1 => {
                    short.next.remove(0);
                    left.insert(at, short);
                }
                Verdict::Next => {
                    let written = short.form;
                    answers.insert(
                        at,
                        Error::Refused(format!(
                            "a `{written}` takes a map, and no form says this rule: what it \
                             derives is written elsewhere in the text"
                        )),
                    );
                }
                Verdict::Refused(why) => {
                    let written = short.form;
                    answers.insert(
                        at,
                        Error::Refused(format!(
                            "this rule is refused however it is written, and a `{written}` takes \
                             a map: {why}"
                        )),
                    );
                }
            }
        }
        for at in answers.keys() {
            stands.entry(*at).or_insert_with(|| NOTHING.into());
        }
        open = left;
    }
    for diagnostic in &mut checked.diagnostics {
        if diagnostic.refusal.is_some()
            && let Some(Segment::Item(at)) = diagnostic.path.first()
            && let Some(error) = answers.get(at)
        {
            diagnostic.message = error.to_string();
            diagnostic.refusal = Some(error.clone());
        }
    }
}

/// A form that is refused and gives the others nothing, in place of a rule
/// that is refused.
const NOTHING: &str = "(claim)";

/// A form that may say a rule, as text.
struct Candidate {
    text: String,
    concept: bool,
}

/// A rule written in the short form that is none any more.
struct Short {
    /// `deduce` or `deduce*`.
    form: &'static str,
    /// What may say it, the first tried first.
    next: Vec<Candidate>,
    /// A select of its premises, where one is an `unless`: a map is taken
    /// with a tie under it that every other form refuses (#1274).
    guard: Option<String>,
    /// The relation its head derives, where it is a concept's.
    derives: Option<String>,
    /// Whether its head folds a value its premises tie to a constant.
    folds_tied: bool,
}

/// What came of the form tried for a rule.
enum Verdict {
    Accepted,
    /// It is not what says the rule: the next may.
    Next,
    /// The rule itself is refused.
    Refused(Error),
}

impl Short {
    fn of(tree: &Syntax) -> Option<Short> {
        let (form, said) = match tree {
            Syntax::Said(form, said) => (&**form, said.as_slice()),
            form => (form, [].as_slice()),
        };
        let operand = form.operand()?;
        let (head, rest) = operand.items.split_first()?;
        let (name, heads) = match (form.applies()?, head) {
            ("deduce", head) if is_fact(head) => ("deduce", std::slice::from_ref(head)),
            ("deduce*", Syntax::Tuple(heads)) => ("deduce*", heads.as_slice()),
            _ => return None,
        };
        let mut next = Vec::new();
        let mut derives = None;
        let mut folds_tied = false;
        // A concept is called by its relation, and takes no other `:name`.
        let named = operand.terms.contains_key("name")
            || rest.iter().any(|part| part.as_label() == Some("name"));
        let derived = match fact_parts(head) {
            Some((Some(_), relation, _)) if name == "deduce" && !named => relation.as_label(),
            _ => None,
        };
        // Tied variables are put in place in a map as they were in the short
        // form, so the rule is the one stored of it.
        let closed = match name {
            "deduce" => closure::closed_deduce(form).ok(),
            _ => None,
        };
        if let Some(relation) = derived {
            let concept = Syntax::Application(
                Box::new(Syntax::Reference("concept".into())),
                operand.clone(),
            );
            next.push(Candidate {
                text: with(concept, said).to_string(),
                concept: true,
            });
            derives = Some(relation.to_string());
            folds_tied = closure::closed_definition(form)
                .ok()
                .is_some_and(|closed| folds_a_constant(&closed));
        }
        if let Some(closed) = &closed
            && let Some((head, rest)) = closed.operand()?.items.split_first()
            && rest.iter().any(is_premise)
        {
            next.push(map(std::slice::from_ref(head), rest, operand, said));
        }
        let plain = map(heads, rest, operand, said);
        if next.last().is_none_or(|last| last.text != plain.text) {
            next.push(plain);
        }
        let premises: Vec<String> = rest
            .iter()
            .filter(|part| is_premise(part))
            .map(Syntax::to_string)
            .collect();
        let guard = rest
            .iter()
            .any(|part| part.applies() == Some("unless"))
            .then(|| format!("(select {})", premises.join(" ")));
        Some(Short {
            form: name,
            next,
            guard,
            derives,
            folds_tied,
        })
    }
}

/// The round's document: every short form in place of which one is tried,
/// with what each refusal of it is of.
struct Tried {
    refused: BTreeMap<usize, Error>,
    /// The forms refused for writing what a concept derives, as text.
    derived: Vec<String>,
    /// The refusal of the select of a rule's premises, by the rule.
    guards: BTreeMap<usize, Error>,
}

impl Tried {
    fn of(
        analyzer: &Analyzer,
        trees: &[Syntax],
        open: &BTreeMap<usize, Short>,
        stands: &BTreeMap<usize, String>,
    ) -> Tried {
        let mut forms: Vec<String> = Vec::with_capacity(trees.len());
        for (at, tree) in trees.iter().enumerate() {
            forms.push(match (open.get(&at), stands.get(&at)) {
                (Some(short), _) => short.next[0].text.clone(),
                (None, Some(text)) => text.clone(),
                (None, None) => tree.to_string(),
            });
        }
        let mut guarded = Vec::new();
        for (at, short) in open {
            if let Some(guard) = &short.guard {
                guarded.push(*at);
                forms.push(guard.clone());
            }
        }
        let checked = check_forms(analyzer, &forms.join("\n"));
        let mut tried = Tried {
            refused: BTreeMap::new(),
            derived: Vec::new(),
            guards: BTreeMap::new(),
        };
        for refusal in checked.refusals() {
            let (Some(Segment::Item(at)), Some(error)) = (refusal.path.first(), &refusal.refusal)
            else {
                continue;
            };
            match at.checked_sub(trees.len()) {
                Some(guard) => {
                    if let Some(at) = guarded.get(guard) {
                        tried.guards.entry(*at).or_insert_with(|| error.clone());
                    }
                }
                None => {
                    if matches!(error, Error::Derived(_)) {
                        tried.derived.push(forms[*at].clone());
                    }
                    tried.refused.entry(*at).or_insert_with(|| error.clone());
                }
            }
        }
        tried
    }

    fn guard(&self, at: usize) -> Option<&Error> {
        self.guards.get(&at)
    }

    fn verdict(&self, at: usize, short: &Short) -> Verdict {
        let concept = short.next[0].concept;
        match self.refused.get(&at) {
            None if concept => match &short.derives {
                Some(relation) if self.derived.iter().any(|form| names(form, relation)) => {
                    Verdict::Next
                }
                _ => Verdict::Accepted,
            },
            None => match self.guard(at) {
                Some(why) => Verdict::Refused(why.clone()),
                None => Verdict::Accepted,
            },
            // What a concept cannot say, a map can.
            Some(_) if concept && short.folds_tied => Verdict::Next,
            Some(Error::Refused(why))
                if concept && why.contains(crate::phase::document::UNCLAIMED_RECORD) =>
            {
                Verdict::Next
            }
            Some(_) if !concept && short.next.len() > 1 => Verdict::Next,
            Some(why) => Verdict::Refused(why.clone()),
        }
    }
}

/// Whether `form`, as written, names `relation`.
fn names(form: &str, relation: &str) -> bool {
    let relation = format!(":{relation}");
    form.match_indices(&relation).any(|(at, _)| {
        !form[at + relation.len()..]
            .starts_with(|next: char| next.is_alphanumeric() || matches!(next, '-' | '/' | '.'))
    })
}

/// Whether the head of `definition` folds a value that is a constant.
fn folds_a_constant(definition: &Syntax) -> bool {
    definition
        .operand()
        .and_then(|operand| operand.items.first())
        .and_then(fact_parts)
        .is_some_and(|(_, _, value)| {
            ["count", "distinct"]
                .iter()
                .filter_map(|fold| wrapped(&value, fold))
                .any(|inner| matches!(inner, Syntax::Constant(_)))
        })
}

fn is_premise(part: &Syntax) -> bool {
    matches!(part, Syntax::Application(..))
}

/// `form` with `said` said of it.
fn with(form: Syntax, said: &[Said]) -> Syntax {
    match said.is_empty() {
        true => form,
        false => Syntax::Said(Box::new(form), said.to_vec()),
    }
}

/// The `deduce` of a map that concludes `heads` while the premises among
/// `rest` hold, with the attributes of `written`.
fn map(heads: &[Syntax], rest: &[Syntax], written: &Parameters, said: &[Said]) -> Candidate {
    let set = |facts: &mut dyn Iterator<Item = &Syntax>| {
        let mut entries: Vec<(Syntax, Syntax)> = Vec::new();
        for fact in facts {
            if entries.iter().all(|(_, held)| held != fact) {
                entries.push((Syntax::Reference(String::new()), fact.clone()));
            }
        }
        Syntax::Map(entries)
    };
    let key = |name: &str| Syntax::Reference(name.to_string());
    let mut entries = vec![
        (
            key("when"),
            set(&mut rest.iter().filter(|part| is_premise(part))),
        ),
        (key("assert"), set(&mut heads.iter())),
    ];
    for part in rest {
        if let Syntax::Map(attributes) = part {
            entries.extend(attributes.iter().cloned());
        }
    }
    entries.extend(
        written
            .terms
            .iter()
            .map(|(name, value)| (key(name), value.clone())),
    );
    let form = Syntax::Application(
        Box::new(key("deduce")),
        Parameters {
            items: vec![Syntax::Map(entries)],
            terms: BTreeMap::new(),
        },
    );
    Candidate {
        text: with(form, said).to_string(),
        concept: false,
    }
}
