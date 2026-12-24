//! Telling an analyzer what a branch holds: every document on it read
//! together, so that none depends on the order they are told in.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Entity;
use dialog_query::EvaluationError;
use dialog_query::attribute::query::all::AttributeQueryAll;
use dialog_query::rule::statement::source_attr;
use dialog_query::{Relation, Term};
use dialog_repository::Branch;
use futures_util::future::try_join_all;

use crate::analyze::{Analyzer, Landing};
use crate::check::{Checked, check_landed};
use crate::diagnostic::Diagnostic;
use crate::live::Reader;
use crate::store::Read;
use crate::written::Segment;
use crate::{Error, Syntax, parse_document};

/// The forms of a document set aside, with what was said of each.
type Aside = BTreeMap<usize, Vec<Diagnostic>>;

/// Put in force in `analyzer` what `texts`, documents `branch` holds,
/// define: what a host opening a branch again tells a new analyzer, and
/// what it tells the one it has when documents arrive with a pull. Given back
/// is each document as read, in the order of `texts`, its refusals the
/// forms set aside.
///
/// The documents may come of several replicas, each accepted where it was
/// written by an author who did not know the others, so none is refused
/// for what another defines. Of two that define one name both definitions
/// stand, and a new document that uses the name is refused where both fit
/// ([`Error::Several`]). A document reads a name it claims itself as its
/// own claim says. A form that only uses such a name does not say which
/// was meant: it is set aside, reported and never guessed, and the rest of
/// its document is in force. So is a form that reads what no document
/// given defines, or what a form set aside does, which names the form it
/// began with ([`Error::Unfounded`]). A rule the branch holds answers whether or not
/// the form it came of is set aside: what is lost is what the form defines
/// for documents to come.
///
/// What a document says of a rule is not taken from its text: a rule may
/// have been retracted since, or retracted and written again. A form whose
/// rules the branch does not hold defines nothing, [`Error::Unheld`]. A
/// branch holding rules of an earlier release holds them under other
/// identities: run `Branch::upgrade_rules` before this.
///
/// The documents are read together, whatever their order. It decides one
/// thing alone: of a word of the notation, or of a view's shape, that two
/// documents define, the later in `texts` stands, as the branch keeps
/// neither and cannot say which came last.
///
/// Documents told later are read by what is in force then, and those told
/// before are not read again: a form in force stays so where a document
/// told later claims a name it uses. To come to what a host opening the
/// branch now has, tell a new analyzer every document again.
///
/// It fails where the branch cannot be read, and `analyzer` is then as it
/// was.
///
/// ```no_run
/// # use dialog_notation::{Analyzer, landed};
/// # async fn open<E: dialog_notation::live::Reader>(
/// #     branch: &dialog_repository::Branch,
/// #     env: &E,
/// #     documents: &[&str],
/// # ) -> anyhow::Result<()> {
/// let mut analyzer = Analyzer::new()?;
/// for document in landed(&mut analyzer, branch, documents, env).await? {
///     for aside in document.refusals() {
///         println!("set aside: {}", aside.message);
///     }
/// }
/// # Ok(())
/// # }
/// ```
pub async fn landed<E: Reader>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    texts: &[&str],
    env: &E,
) -> Result<Vec<Checked>, EvaluationError> {
    let mut aside = vec![Aside::new(); texts.len()];
    let mut held: BTreeMap<Entity, bool> = BTreeMap::new();
    loop {
        let gone: BTreeSet<Entity> = held
            .iter()
            .filter(|(_, held)| !**held)
            .map(|(rule, _)| rule.clone())
            .collect();
        let settled = settle(Readings::new(analyzer, texts), &mut aside, &gone);
        let unasked: BTreeSet<Entity> = settled
            .documents
            .iter()
            .flat_map(|document| document.landing.kept())
            .map(|(_, rule)| rule.clone())
            .filter(|rule| !held.contains_key(rule))
            .collect();
        if unasked.is_empty() {
            *analyzer = settled.analyzer;
            return Ok(settled.documents);
        }
        let mut missing = false;
        for (rule, holds) in holding(branch, unasked, env).await? {
            missing |= !holds;
            held.insert(rule, holds);
        }
        if !missing {
            *analyzer = settled.analyzer;
            return Ok(settled.documents);
        }
        for ((document, text), aside) in settled.documents.iter().zip(texts).zip(&mut aside) {
            unheld(document, &parse_document(text).trees, &held, aside);
        }
    }
}

/// Whether `branch` holds each of `rules`, all asked for together.
async fn holding<E: Reader>(
    branch: &Branch,
    rules: BTreeSet<Entity>,
    env: &E,
) -> Result<Vec<(Entity, bool)>, EvaluationError> {
    try_join_all(rules.into_iter().map(|rule| async move {
        let source = AttributeQueryAll::new(
            Term::from(Relation::from(source_attr())),
            Term::from(rule.clone()),
            Term::var("is"),
            Term::var("cause"),
        );
        let found = branch.read(source, &[], env).await?;
        Ok((rule, !found.rows.is_empty()))
    }))
    .await
}

/// Set aside each form of `document`, of its `trees`, that comes to rules
/// none of which is `held`.
fn unheld(document: &Checked, trees: &[Syntax], held: &BTreeMap<Entity, bool>, aside: &mut Aside) {
    let mut forms: BTreeMap<usize, Vec<&Entity>> = BTreeMap::new();
    for (at, rule) in document.landing.kept() {
        forms.entry(at).or_default().push(rule);
    }
    for (at, rules) in forms {
        if rules.iter().any(|rule| held.get(rule) != Some(&false)) {
            continue;
        }
        let path = vec![Segment::Item(at)];
        let form = trees.get(at).cloned();
        let error = Error::Unheld(
            form.as_ref().map(ToString::to_string).unwrap_or_default(),
            rules.iter().map(ToString::to_string).collect(),
        );
        let mut diagnostic = Diagnostic::refused(form, path, error);
        diagnostic.span = diagnostic.place(&document.written);
        aside.insert(at, vec![diagnostic]);
    }
}

/// Documents read together, come to rest.
struct Settled {
    /// What was in force before with what they define.
    analyzer: Analyzer,
    /// Each as last read.
    documents: Vec<Checked>,
    /// The most rounds it took with one set of forms set aside.
    #[cfg_attr(not(test), allow(dead_code))]
    rounds: usize,
}

/// Read the documents of `readings` together, their rules `gone` held by no
/// branch, and set aside in `aside` each form that clashes with what the
/// others define.
///
/// The claims the documents write are in force from the start: they rest on
/// nothing, and a concept read before the claim written for it is known
/// would declare one of its own for a round, which a form beside the claim
/// would be refused for and set aside.
///
/// It goes in rounds. Each reads every document, form by form, by what all
/// the others defined in the round before, and none sees another of its own
/// round, so the order they are given in tells nothing. A form that reads
/// what is not in force yet is read again the next round. One in force that
/// is then refused clashes with what came into force since: it is set aside
/// for good, and the rounds start again without it, so that nothing rests
/// on what it defined. Were it read again, two forms could take turns at
/// being in force for ever.
///
/// Once a round puts no new form in force the next finds the same, as a
/// form is typed by its own text and written claims and by no definition it
/// reads. Should some go on changing all the same, they are set aside and
/// said ([`unsettled`]), so that no document a peer wrote keeps a branch
/// from opening.
///
/// So the rounds end. Each puts one more form in force, or changes one more
/// form, or is one of the few that go beyond; and each start sets one more
/// form aside.
fn settle(mut readings: Readings<'_>, aside: &mut [Aside], gone: &BTreeSet<Entity>) -> Settled {
    let (before, texts) = (readings.before, readings.texts);
    let mut most = 0;
    loop {
        let mut landings = readings.claims(aside);
        let mut rounds = 0;
        // The rounds since one put a form in force, and the forms that
        // changed in them.
        let mut quiet = 0;
        let mut changed: BTreeSet<(usize, usize)> = BTreeSet::new();
        let settled = loop {
            let documents = readings.round(&landings, aside);
            rounds += 1;
            most = most.max(rounds);
            let mut clashed = false;
            for ((document, landing), aside) in
                documents.iter().zip(&landings).zip(aside.iter_mut())
            {
                clashed |= clashing(document, landing, aside);
            }
            if clashed {
                break None;
            }
            let given: Vec<Landing> = documents
                .iter()
                .map(|document| document.landing.clone().without(gone))
                .collect();
            if given == landings {
                break Some(documents);
            }
            let taken = |landing: &Landing| landing.forms - landing.refused.len();
            if !given.iter().map(taken).eq(landings.iter().map(taken)) {
                quiet = 0;
                changed.clear();
            }
            quiet += 1;
            let restless: BTreeSet<(usize, usize)> = given
                .iter()
                .zip(&landings)
                .enumerate()
                .flat_map(|(document, (given, landing))| {
                    let restless = given.restless(landing);
                    restless.into_iter().map(move |form| (document, form))
                })
                .collect();
            changed.extend(&restless);
            if quiet > 2 * changed.len() + 2 {
                // With no form left to set aside, what differs is of forms
                // refused, which give nothing.
                match unsettled(&restless, &given, texts, aside) {
                    true => break None,
                    false => break Some(documents),
                }
            }
            landings = given;
        };
        if let Some(mut documents) = settled {
            let given: Vec<_> = texts.iter().copied().zip(&landings).collect();
            let analyzer = knowing(before, &given);
            // A document was read by those it names alone; what reads a
            // command it sends may be of any.
            for document in &mut documents {
                document.diagnostics.retain(|said| {
                    said.unread
                        .as_ref()
                        .is_none_or(|command| !analyzer.reads_command(command))
                });
            }
            founded(&mut documents, texts);
            return Settled {
                analyzer,
                documents,
                rounds: most,
            };
        }
    }
}

/// `before` with `landings`, each beside its text, in force.
fn knowing(before: &Analyzer, landings: &[(&str, &Landing)]) -> Analyzer {
    let mut known = before.clone();
    known.put_all(landings);
    known
}

/// What a reading of a document rests on: the documents that give what it
/// names, each by which of its landings, and its forms set aside.
type Rests = (Vec<(usize, usize)>, BTreeSet<usize>);

/// The readings of the documents, each made once for what it rests on. A
/// document is read by the documents that give a name it writes, or one
/// they write, and no others: reading it by all of them costs as much as
/// they all define, for every document, every round.
struct Readings<'a> {
    before: &'a Analyzer,
    texts: &'a [&'a str],
    /// The names each document writes.
    written: Vec<BTreeSet<String>>,
    /// Every landing each document gave, once.
    landings: Vec<Vec<Landing>>,
    made: Vec<BTreeMap<Rests, Checked>>,
    /// What the claims of each document give, by the forms left out.
    claimed: Vec<BTreeMap<BTreeSet<usize>, Landing>>,
    /// Whether every document is read by all of them.
    #[cfg(test)]
    whole: bool,
}

impl<'a> Readings<'a> {
    fn new(before: &'a Analyzer, texts: &'a [&'a str]) -> Self {
        Readings {
            before,
            texts,
            written: texts.iter().map(|text| written(text)).collect(),
            landings: vec![Vec::new(); texts.len()],
            made: vec![BTreeMap::new(); texts.len()],
            claimed: vec![BTreeMap::new(); texts.len()],
            #[cfg(test)]
            whole: false,
        }
    }

    /// What the claims alone of each document give, but those `aside`: every
    /// other form is as one refused, in force not yet.
    fn claims(&mut self, aside: &[Aside]) -> Vec<Landing> {
        let known = self.before;
        (0..self.texts.len())
            .map(|at| {
                let mut waiting = aside[at].clone();
                for (form, tree) in parse_document(self.texts[at]).trees.iter().enumerate() {
                    if tree.applies() != Some("claim") {
                        waiting.entry(form).or_default();
                    }
                }
                let forms: BTreeSet<usize> = waiting.keys().copied().collect();
                self.claimed[at]
                    .entry(forms.clone())
                    .or_insert_with(|| {
                        let read = check_landed(&known.landed(waiting), self.texts[at]);
                        let mut landing = read.landing;
                        landing.refused.extend(forms);
                        landing
                    })
                    .clone()
            })
            .collect()
    }

    /// Read each document by what `landings` give, its forms `aside` set
    /// aside.
    fn round(&mut self, landings: &[Landing], aside: &[Aside]) -> Vec<Checked> {
        let which: Vec<usize> = landings
            .iter()
            .zip(&mut self.landings)
            .map(|(landing, known)| {
                known
                    .iter()
                    .position(|known| known == landing)
                    .unwrap_or_else(|| {
                        known.push(landing.clone());
                        known.len() - 1
                    })
            })
            .collect();
        let mut giving: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
        for (at, landing) in landings.iter().enumerate() {
            for name in landing.names() {
                giving.entry(bare(name).to_string()).or_default().insert(at);
            }
        }
        // A rule about syntax may write names its use does not.
        let whole = landings.iter().any(Landing::expands) || self.before.expands();
        #[cfg(test)]
        let whole = whole || self.whole;
        (0..self.texts.len())
            .map(|at| {
                let mut by: BTreeSet<usize> = match whole {
                    true => (0..self.texts.len()).collect(),
                    false => self.given_to(at, &giving),
                };
                // Not by what it gave itself: it gives that again, and a
                // concept that reads itself would be typed from its own
                // type, a level deeper every round.
                by.remove(&at);
                let rests = (
                    by.iter().map(|by| (*by, which[*by])).collect(),
                    aside[at].keys().copied().collect(),
                );
                if let Some(made) = self.made[at].get(&rests) {
                    return made.clone();
                }
                let given: Vec<_> = by
                    .iter()
                    .map(|by| (self.texts[*by], &landings[*by]))
                    .collect();
                let known = knowing(self.before, &given);
                let made = check_landed(&known.landed(aside[at].clone()), self.texts[at]);
                self.made[at].insert(rests, made.clone());
                made
            })
            .collect()
    }

    /// The documents that give a name the one at `at` writes, or that one
    /// of those writes.
    fn given_to(&self, at: usize, giving: &BTreeMap<String, BTreeSet<usize>>) -> BTreeSet<usize> {
        let mut by = BTreeSet::new();
        let mut reading = vec![at];
        while let Some(at) = reading.pop() {
            for name in &self.written[at] {
                for giver in giving.get(name).into_iter().flatten() {
                    if by.insert(*giver) {
                        reading.push(*giver);
                    }
                }
            }
        }
        by
    }
}

/// `name` as names that are taken for each other are the same: without the
/// colon it is written with, or the `!` or `*` it ends in.
fn bare(name: &str) -> &str {
    name.trim_start_matches(':').trim_end_matches(['!', '*'])
}

/// Every word `text` writes, the names among them.
fn written(text: &str) -> BTreeSet<String> {
    text.split(|at: char| at.is_whitespace() || "()[]{}\",".contains(at))
        .map(bare)
        .filter(|word| !word.is_empty())
        .map(str::to_string)
        .collect()
}

/// Set aside the forms `restless`, each by its document of `texts` and its
/// place there, that still give other than they did a round earlier, and
/// say whether there was one. One that only reads such a form, and that no
/// other of them reads, changes for what it reads and is left.
fn unsettled(
    restless: &BTreeSet<(usize, usize)>,
    given: &[Landing],
    texts: &[&str],
    aside: &mut [Aside],
) -> bool {
    let parsed: BTreeMap<usize, _> = restless
        .iter()
        .map(|(document, _)| (*document, parse_document(texts[*document])))
        .collect();
    let mut forms: BTreeMap<(usize, usize), (Option<Syntax>, String)> = restless
        .iter()
        .filter(|(document, form)| !aside[*document].contains_key(form))
        .map(|(document, form)| {
            let tree = parsed[document].trees.get(*form).cloned();
            let said = tree.as_ref().map(ToString::to_string).unwrap_or_default();
            ((*document, *form), (tree, said))
        })
        .collect();
    loop {
        let read: BTreeMap<(usize, usize), BTreeSet<String>> = forms
            .iter()
            .map(|(at, (_, said))| (*at, written(said)))
            .collect();
        let causes: BTreeSet<(usize, usize)> = forms
            .keys()
            .filter(|at| {
                given[at.0].defines(at.1).any(|name| {
                    read.iter()
                        .any(|(other, read)| other != *at && read.contains(bare(name)))
                })
            })
            .copied()
            .collect();
        if causes.is_empty() || causes.len() == forms.len() {
            break;
        }
        forms.retain(|at, _| causes.contains(at));
    }
    for ((document, at), (tree, said)) in &forms {
        let error = Error::Unsupported(format!(
            "{said}, read with the other documents of the branch, does not come to one meaning"
        ));
        let mut diagnostic = Diagnostic::refused(tree.clone(), vec![Segment::Item(*at)], error);
        diagnostic.span = diagnostic.place(&parsed[document].written);
        aside[*document].insert(*at, vec![diagnostic]);
    }
    !forms.is_empty()
}

/// Say of each form of `documents` refused for a relation nothing
/// declares, where a form set aside defines it, which form it began with
/// and why ([`Error::Unfounded`]): the first in the chain refused for
/// another reason. Of several, the least by its form, whatever the order
/// of the documents.
fn founded(documents: &mut [Checked], texts: &[&str]) {
    /// The form each name is defined by, and what it was refused for.
    type Refused = BTreeMap<String, BTreeSet<(String, String, Option<String>)>>;
    let undeclared = |said: &Diagnostic| match &said.refusal {
        Some(Error::Undeclared(name)) => Some(name.clone()),
        _ => None,
    };
    let any = |document: &Checked| {
        let mut refused = document.refusals();
        refused.any(|said| undeclared(said).is_some())
    };
    if !documents.iter().any(any) {
        return;
    }
    let mut refused = Refused::new();
    for (document, text) in documents.iter().zip(texts) {
        let trees = parse_document(text).trees;
        for said in document.refusals() {
            let Some(Segment::Item(at)) = said.path.first() else {
                continue;
            };
            if let Some(tree) = trees.get(*at)
                && let Some(name) = declares(tree)
            {
                refused.entry(bare(name).to_string()).or_default().insert((
                    tree.to_string(),
                    said.message.clone(),
                    undeclared(said),
                ));
            }
        }
    }
    let cause = |name: &str| {
        let mut seen = BTreeSet::new();
        let mut reading = BTreeSet::from([bare(name).to_string()]);
        let mut causes = BTreeSet::new();
        while let Some(name) = reading.pop_first() {
            if !seen.insert(name.clone()) {
                continue;
            }
            for (form, why, through) in refused.get(&name).into_iter().flatten() {
                match through {
                    Some(name) if refused.contains_key(bare(name)) => {
                        reading.insert(bare(name).to_string());
                    }
                    _ => {
                        causes.insert((form.clone(), why.clone()));
                    }
                }
            }
        }
        causes.pop_first()
    };
    for document in documents {
        for said in &mut document.diagnostics {
            if let Some(name) = undeclared(said)
                && let Some((form, why)) = cause(&name)
            {
                let error = Error::Unfounded(name, form, why);
                said.message = error.to_string();
                said.refusal = Some(error);
            }
        }
    }
}

/// The name that `tree`, a claim or a concept, declares.
fn declares(tree: &Syntax) -> Option<&str> {
    let head = tree.operand()?.items.first()?;
    match tree.applies()? {
        "claim" => match head {
            Syntax::Application(name, _) => name.as_label(),
            _ => None,
        },
        "concept" => head.operand()?.items.first()?.as_label(),
        _ => None,
    }
}

/// Set aside each form of `document` refused now that was in force by
/// `landing`, what the document gave the round before, or that the compiler
/// refused, and say whether there was one.
fn clashing(document: &Checked, landing: &Landing, aside: &mut Aside) -> bool {
    let now = &document.landing;
    let clashing: Vec<usize> = now
        .refused
        .iter()
        .filter(|at| !aside.contains_key(at))
        .filter(|at| {
            now.uncompiled.contains(at) || (landing.forms > 0 && !landing.refused.contains(at))
        })
        .copied()
        .collect();
    for at in &clashing {
        let said = document
            .refusals()
            .filter(|refused| refused.path.first() == Some(&Segment::Item(*at)))
            .cloned()
            .collect();
        aside.insert(*at, said);
    }
    !clashing.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The rounds `texts` take to come to rest, and how many forms are set
    /// aside or refused.
    fn rounds(texts: &[String]) -> Result<(usize, usize), Error> {
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        let mut aside = vec![Aside::new(); texts.len()];
        let before = Analyzer::new()?;
        let readings = Readings::new(&before, &texts);
        let settled = settle(readings, &mut aside, &BTreeSet::new());
        let refused = settled
            .documents
            .iter()
            .map(|document| document.landing.refused.len())
            .sum();
        Ok((settled.rounds, refused))
    }

    /// A chain of documents each reading the one before, told backwards,
    /// is the most rounds valid documents take: each puts one more in
    /// force, the claim it begins with being so from the start, and one more
    /// finds that nothing changed.
    #[dialog_common::test]
    fn it_takes_a_round_for_each_link_of_a_chain() -> Result<(), Error> {
        for length in [1, 2, 10, 30] {
            let mut chain = vec!["(claim (:x/c0 text) :app.x/c0)".to_string()];
            for at in 1..length {
                chain.push(format!("(concept (?t :x/c{at} ?n) (?t :x/c{} ?n))", at - 1));
            }
            chain.reverse();
            assert_eq!(rounds(&chain)?, (length, 0), "{length} documents");
        }
        Ok(())
    }

    /// A concept that one document defines by reading it within a record and
    /// another by a plain value comes to rest, and every form is in force.
    #[dialog_common::test]
    fn it_comes_to_rest_where_a_concept_reads_itself_in_a_record() -> Result<(), Error> {
        let nested = "(concept (?t :x/a {:left ?n}) (?t :x/a ?n))";
        let texts = [
            nested,
            "(concept (?t :x/b ?n) (?t :x/a ?n))\n(concept (?t :x/a {:left ?n}) (?t :x/b ?n))",
            "(concept (?t :x/a ?n) (?t :x/z ?n))",
            "(claim (:x/z integer) :app.x/z)",
        ];
        let (rounds, refused) = rounds(&texts.map(String::from))?;
        assert_eq!(refused, 0);
        assert!(rounds < 6, "{rounds}");
        Ok(())
    }

    /// Of the forms that go on changing, those that the others read are set
    /// aside and said, and one that only reads them is left.
    #[dialog_common::test]
    fn it_sets_aside_what_does_not_come_to_rest() -> Result<(), Error> {
        let one = "(concept (?t :x/a ?n) (?t :x/b ?n))";
        let other = "(concept (?t :x/b ?n) (?t :x/a ?n))";
        let texts = [one, other, "(concept (?t :x/c ?n) (?t :x/a ?n))"];
        let mut aside = vec![Aside::new(); texts.len()];
        let before = Analyzer::new()?;
        let mut claimed = before.clone();
        claimed.applied(&crate::check(
            &before,
            "(claim (:x/a text) :app.x/a) (claim (:x/b text) :app.x/b)",
        ));
        let given = texts.map(|text| crate::check(&claimed, text).landing);
        let restless = (0..texts.len()).map(|at| (at, 0)).collect();
        assert!(unsettled(&restless, &given, &texts, &mut aside));
        for (text, aside) in [one, other].iter().zip(&aside) {
            assert!(
                matches!(&aside[&0][0].refusal, Some(Error::Unsupported(why)) if why.starts_with(text)),
                "{aside:?}"
            );
        }
        assert!(aside[2].is_empty(), "{:?}", aside[2]);
        assert!(!unsettled(&restless, &given, &texts[..], &mut {
            let mut every = aside.clone();
            every[2].insert(0, Vec::new());
            every
        }));
        Ok(())
    }

    /// A form that reads what a form set aside defines says where that
    /// began and why, however far along the chain, and never that its
    /// author should declare the name again.
    #[dialog_common::test]
    fn it_names_the_clash_at_the_end_of_a_chain() -> Result<(), Error> {
        let mut texts = vec![
            "(claim (:both/n text) :app.one/n)".to_string(),
            "(claim (:both/n text) :app.two/n)".to_string(),
            "(concept (?t :x/c0 ?n) (?t :both/n ?n))".to_string(),
        ];
        for at in 1..10 {
            texts.push(format!("(concept (?t :x/c{at} ?n) (?t :x/c{} ?n))", at - 1));
        }
        texts.push("(concept (?t :x/other ?n) (?t :x/nowhere ?n))".to_string());
        for _ in 0..2 {
            let borrowed: Vec<&str> = texts.iter().map(String::as_str).collect();
            let before = Analyzer::new()?;
            let mut aside = vec![Aside::new(); texts.len()];
            let settled = settle(
                Readings::new(&before, &borrowed),
                &mut aside,
                &BTreeSet::new(),
            );
            for (text, document) in texts.iter().zip(&settled.documents) {
                let said: Vec<&Error> = document
                    .refusals()
                    .filter_map(|said| said.refusal.as_ref())
                    .collect();
                let expected = match text {
                    text if text.starts_with("(claim") => said.is_empty(),
                    text if text.contains(":x/c0 ?n) (?t :both") => {
                        matches!(said[..], [Error::Several(..)])
                    }
                    text if text.contains("nowhere") => {
                        matches!(said[..], [Error::Undeclared(name)] if name == ":x/nowhere")
                    }
                    _ => matches!(said[..], [Error::Unfounded(name, form, why)]
                        if text.contains(&format!("(?t {name} ?n))"))
                            && form == "(concept (?t :x/c0 ?n) (?t :both/n ?n))"
                            && why.contains("(?t :both/n ?n) fits more than one definition")),
                };
                assert!(expected, "{text}: {said:?}");
            }
            texts.reverse();
        }
        Ok(())
    }

    /// A concept that another replica defines for a name one claims derives
    /// into that claim, whoever wrote either, and the forms beside the claim
    /// that read it are in force: none is refused for what the concept would
    /// have declared had the claim not been there.
    #[dialog_common::test]
    fn it_reads_a_concept_beside_the_claim_written_for_it() -> Result<(), Error> {
        let texts = [
            "(claim (:x/n text) :app.x/n)
             (claim (:x/z text) :app.x/z)
             (claim (:x/out text) :app.x/out)
             (deduce (?t :x/out ?v) (?t :x/n ?v))",
            "(concept (?t :x/c ?v) (?t :x/n ?v))",
            "(concept (?t :x/n ?v) (?t :x/z ?v))",
            "(concept (?t :x/n ?v) (?t :x/c ?v))",
        ];
        for order in [[0, 1, 2, 3], [3, 2, 1, 0], [2, 0, 3, 1]] {
            let texts = order.map(|at| texts[at]);
            let (analyzer, said) = told(&texts, false)?;
            assert!(said.iter().all(|(_, said)| said.is_empty()), "{said:?}");
            assert_eq!(analyzer.relations().claims("x/n").len(), 1);
        }
        Ok(())
    }

    /// A document of a few forms over a few names, so that several claim,
    /// define and read the same ones.
    fn document(rng: &mut impl FnMut(usize) -> usize, macros: bool) -> String {
        const NAMES: [&str; 5] = ["a/x", "a/y", "b/x", "b/y*", "b/z"];
        const TYPES: [&str; 3] = ["text", "integer", "any"];
        let mut text = String::new();
        for _ in 0..1 + rng(4) {
            let (name, other) = (NAMES[rng(5)], NAMES[rng(5)]);
            let (one, two) = (TYPES[rng(3)], ["one", "two"][rng(2)]);
            text += &match rng(if macros { 11 } else { 8 }) {
                0..=2 => format!(
                    "(claim (:{name} {one}) :app.{two}/{})",
                    name.replace(['/', '*'], "")
                ),
                3 | 4 => format!("(concept (?t :{name} ?n) (?t :{other} ?n))"),
                5 => format!("(concept (?t :{name} {{:left ?n}}) (?t :{other} ?n))"),
                6 => format!("(deduce (?t :{name} ?n) (?t :{other} ({one} ?n)))"),
                7 => format!("(select (?t :{name} ?n))"),
                8 => format!(
                    "(deduce {{:when #{{(expand (app/both ?a))}} :assert #{{(syntax (concept (?t :{name} ?n) (?t :{other} ?n)))}} :name :app/both}})"
                ),
                9 => format!(
                    "(claim (:app/v {{:html any}}) :app.app/v)\n(view/html (?t :app/v [:p ?n]) (?t :{name} ?n))"
                ),
                _ => "(app/both 1)".to_string(),
            };
            text.push('\n');
        }
        text
    }

    /// What is said of each document, by its text.
    type Said = Vec<(String, Vec<String>)>;

    /// What reading `texts` comes to: what is in force, and what is said.
    fn told(texts: &[&str], whole: bool) -> Result<(Analyzer, Said), Error> {
        let before = Analyzer::new()?;
        let mut readings = Readings::new(&before, texts);
        readings.whole = whole;
        let mut aside = vec![Aside::new(); texts.len()];
        let settled = settle(readings, &mut aside, &BTreeSet::new());
        let mut said: Said = texts
            .iter()
            .zip(&settled.documents)
            .map(|(text, document)| {
                let said = document.diagnostics.iter().map(|said| said.message.clone());
                (text.to_string(), said.collect())
            })
            .collect();
        said.sort();
        Ok((settled.analyzer, said))
    }

    /// Documents of random forms over a few names come to one state in
    /// whatever order they are told, and reading each by the documents that
    /// give what it names comes to what reading it by all of them does.
    #[dialog_common::test]
    fn it_reads_by_what_is_named_as_by_all_in_any_order() -> Result<(), Error> {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut rng = |below: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            ((state >> 11) % below as u64) as usize
        };
        let plain = Analyzer::new()?;
        let (mut refused, mut taken, mut expanded, mut reordered) = (0, 0, 0, 0);
        for round in 0..80 {
            let macros = round % 3 == 0;
            let texts: Vec<String> = (0..2 + rng(4))
                .map(|_| document(&mut rng, macros))
                .collect();
            let mut texts: Vec<&str> = texts.iter().map(String::as_str).collect();
            let told_first = texts.clone();
            let (known, said) = told(&texts, false)?;
            let (all, all_said) = told(&texts, true)?;
            assert_eq!(said, all_said, "{texts:#?}");
            assert_eq!(known.relations(), all.relations(), "{texts:#?}");
            expanded += usize::from(known.expands() && known.relations() != plain.relations());
            refused += said.iter().filter(|(_, said)| !said.is_empty()).count();
            taken += said.iter().filter(|(_, said)| said.is_empty()).count();
            // The order decides one thing: of two rules about syntax for
            // one word, or two views, the later stands. So those keep
            // their order, and all else is told the other way around.
            let words = |text: &&str| text.contains("(expand ") || text.contains("view/html");
            let mut kept: Vec<&str> = texts.iter().filter(|text| words(text)).copied().collect();
            texts.reverse();
            for text in texts.iter_mut().rev().filter(|text| words(text)) {
                *text = kept.pop().unwrap_or(*text);
            }
            reordered += usize::from(macros && texts != told_first);
            let (other, other_said) = told(&texts, false)?;
            assert_eq!(said, other_said, "{texts:#?}");
            assert_eq!(known.relations(), other.relations(), "{texts:#?}");
        }
        assert!(
            refused > 10 && taken > 10 && expanded > 2 && reordered > 5,
            "{refused} {taken} {expanded} {reordered}"
        );
        Ok(())
    }
}
