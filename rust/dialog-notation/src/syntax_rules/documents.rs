//! Documents a branch holds already, read again: what each form of them comes
//! to by the rules about syntax the branch stores, found once for all of
//! them, before any is checked ([`crate::landed()`]).

use std::collections::BTreeSet;
use std::sync::Arc;

use dialog_corpus::Entity;
use dialog_query::definition::syntax::SyntaxRule;
use dialog_repository::SyntaxRules;

use super::checked::{
    Expansion, Made, Own, StoredRules, approving, joined, placed, relations, said_of_text,
};
use super::engine::{Either, Rules};
use super::stored::{Evaluated, applied, evaluate};
use crate::live::Reader;
use crate::phase::claim::{Claim, Relations};
use crate::{
    Analyzer, Checked, Diagnostic, Error, Parsed, Segment, Syntax, Written, parse_document,
};

/// A document a branch holds, its forms as the rules about syntax of the
/// branch make them.
pub(crate) struct Document {
    /// The forms of the text.
    trees: Vec<Syntax>,
    written: Written,
    /// What its forms came to, each a form to be read and set aside by itself.
    /// The rules about syntax among them are none: those are the branch's.
    pub(crate) made: Parsed,
    /// Of each of those, the form it came of and whether it is that one as
    /// written.
    origin: Vec<(usize, bool)>,
    /// The selects among them that are one form, by their places.
    selects: Vec<Either>,
    /// What the reader said of the text, and then what the rules did.
    said: Vec<Diagnostic>,
    /// The rules the forms were made by, and what the names they wrote are
    /// taken to mean, where they wrote any that mean another relation.
    by: Option<(Arc<Rules>, Arc<Relations>)>,
}

impl Document {
    /// The document `text` where no rule about syntax takes a form of it.
    pub(crate) fn plain(parsed: Parsed) -> Document {
        let origin = (0..parsed.trees.len()).map(|at| (at, true)).collect();
        Document {
            trees: parsed.trees.clone(),
            written: parsed.written.clone(),
            origin,
            selects: Vec::new(),
            said: parsed.diagnostics,
            by: None,
            made: Parsed {
                trees: parsed.trees,
                written: parsed.written,
                diagnostics: Vec::new(),
            },
        }
    }

    /// The form of the text that the one at `made` came of.
    pub(crate) fn form(&self, made: usize) -> Option<&Syntax> {
        let (from, _) = self.origin.get(made)?;
        self.trees.get(*from)
    }

    /// `checked`, of what the forms came to, as it is of the text.
    pub(crate) fn told(&self, mut checked: Checked) -> Checked {
        let refused = checked
            .refusals()
            .filter_map(|said| match said.path.first() {
                Some(Segment::Item(at)) => Some(*at),
                _ => None,
            });
        let refused: BTreeSet<usize> = refused.collect();
        let stands = |one: &&Either| !one.places.iter().any(|at| refused.contains(at));
        let selects = self.selects.iter().filter(stands).cloned().collect();
        let failed = joined(&mut checked, selects);
        checked.diagnostics.extend(failed);
        let names = self.by.as_ref();
        let mut checked = said_of_text(
            checked,
            &self.trees,
            (&self.made.trees, &self.origin),
            self.said.clone(),
            &self.written,
            names.map(|(rules, known)| (rules.meanings(), &**known)),
        );
        placed(&mut checked, self.written.clone());
        checked
    }
}

/// The rules about syntax one of the documents defines, with their places in
/// it, and what is said of those that no longer do.
struct Defined {
    others: Vec<usize>,
    rules: Vec<(usize, SyntaxRule)>,
    said: Vec<Diagnostic>,
}

/// `texts`, documents that `stored` holds, as its rules about syntax make
/// them, and the claims to read them by beside those in force: of the names
/// the rules wrote that mean another relation than the documents say.
///
/// What a word expands to is the branch's to say, not a text's: a rule about
/// syntax a document defines takes part as the branch holds it. Where the
/// branch holds none for the word any more, the document's own is taken, so
/// that a form its author wrote by it is still found to come to the rules
/// stored for it, and the form that defines the rule is refused as held no
/// more ([`Error::Unheld`]): it defines no word for documents to come.
///
/// The rules of all the words are looked up together, and documents of no
/// words but Dialog's own look up nothing.
///
/// A rule that does not end about the forms of one document takes no part in
/// that one, and in the others as it does.
///
/// The error is a read that failed.
pub(crate) async fn documents<E: Reader>(
    analyzer: &Analyzer,
    texts: &[&str],
    stored: StoredRules<'_>,
    env: &E,
) -> Result<(Vec<Document>, Vec<Claim>), Error> {
    let parsed: Vec<Parsed> = texts.iter().map(|text| parse_document(text)).collect();
    let every: Vec<Syntax> = parsed.iter().flat_map(|one| one.trees.clone()).collect();
    let mut rules = stored.rules().except(analyzer.words().builtins());

    // The rules the documents define, each by what its own document claims
    // and, where that is not how the branch holds it, by what all do.
    let known = Arc::new(relations(analyzer, &every));
    let claims = every
        .iter()
        .filter(|tree| tree.applies() == Some("claim"))
        .filter_map(|tree| Claim::read(tree).ok());
    let among = analyzer.beside(claims);
    let own: Vec<_> = parsed
        .iter()
        .map(|one| {
            let (alone, said) = Own::each(analyzer, &one.trees);
            let beside = alone.written_any.then(|| Own::each(&among, &one.trees).0);
            (alone, beside, said)
        })
        .collect();
    let mut words = BTreeSet::new();
    every.iter().for_each(|form| applied(form, &mut words));
    for (alone, beside, _) in &own {
        let written = [Some(alone), beside.as_ref()].into_iter().flatten();
        for (_, rule) in written.flat_map(|own| &own.rules) {
            words.extend(rule.operators().iter().cloned());
        }
    }
    let read = |error: dialog_corpus::DialogCorpusError| Error::Read(error.to_string());
    rules
        .take(words.iter().map(String::as_str), env)
        .await
        .map_err(read)?;

    let on_branch = matches!(stored, StoredRules::Of(_));
    let mut lost: Vec<SyntaxRule> = Vec::new();
    let mut defined: Vec<Defined> = Vec::new();
    for (one, (alone, beside, said)) in parsed.iter().zip(own) {
        let beside = beside.unwrap_or_else(|| Own::each(analyzer, &[]).0);
        let about: BTreeSet<usize> = {
            let rules = alone.rules.iter().chain(&beside.rules);
            rules.map(|(at, _)| *at).collect()
        };
        // One refused by what its own document claims, and not by what all
        // do, is no refusal.
        let said = said.into_iter().filter(|said| match said.path.first() {
            Some(Segment::Item(at)) => !about.contains(at),
            _ => true,
        });
        let mut found = Defined {
            others: (0..one.trees.len())
                .filter(|at| alone.others.contains(at) && !about.contains(at))
                .collect(),
            rules: Vec::new(),
            said: said.collect(),
        };
        for at in about {
            let of = |own: &Own| -> Option<SyntaxRule> {
                let rule = own.rules.iter().find(|(place, _)| *place == at)?;
                Some(rule.1.clone())
            };
            let ways: Vec<SyntaxRule> = [&alone, &beside].into_iter().filter_map(of).collect();
            if let Some(rule) = ways.iter().find(|rule| holds(&rules, rule.entity())) {
                found.rules.push((at, rule.clone()));
                continue;
            }
            if on_branch {
                let entities: BTreeSet<String> =
                    ways.iter().map(|rule| rule.entity().to_string()).collect();
                let error =
                    Error::Unheld(one.trees[at].to_string(), entities.into_iter().collect());
                let path = vec![Segment::Item(at)];
                let form = Some(one.trees[at].clone());
                found.said.push(Diagnostic::refused(form, path, error));
            }
            let taken = |rule: &SyntaxRule| {
                let mut held = rules.rules();
                held.any(|held| !held.operators().is_disjoint(rule.operators()))
            };
            if let Some(rule) = ways.into_iter().next().filter(|rule| !taken(rule)) {
                lost.push(rule);
            }
        }
        defined.push(found);
    }
    if !lost.is_empty() {
        rules.lay(lost, env).await.map_err(read)?;
    }

    let forms = |at: usize| -> Vec<Syntax> {
        let others = defined[at].others.iter();
        others.map(|form| parsed[at].trees[*form].clone()).collect()
    };
    let approvals = stored.approvals().for_text(analyzer, &every);
    let all: Vec<Syntax> = (0..parsed.len()).flat_map(&forms).collect();
    // Together, which reads the rules of every word at once. Where a rule was
    // refused about them, each document is asked of alone: it was refused for
    // the forms of one, whoever wrote that.
    let together = match evaluate(&all, &mut rules, &approvals, env).await {
        Ok(evaluated) if evaluated.refused.is_empty() => Some(evaluated),
        Err(Error::Read(why)) => return Err(Error::Read(why)),
        _ => None,
    };
    let mut evaluated: Vec<Part> = Vec::new();
    match together {
        Some(together) => {
            let mut forms = together.forms.into_iter();
            for one in &defined {
                let mine = forms.by_ref().take(one.others.len()).collect();
                evaluated.push(Part::Whole(Evaluated {
                    forms: mine,
                    by: together.by.clone(),
                    refused: Default::default(),
                }));
            }
        }
        None => {
            for at in 0..parsed.len() {
                let part = match evaluate(&forms(at), &mut rules, &approvals, env).await {
                    Ok(evaluated) => Part::Whole(evaluated),
                    Err(Error::Read(why)) => return Err(Error::Read(why)),
                    Err(error) => Part::Refused(error.to_string()),
                };
                evaluated.push(part);
            }
        }
    }

    let approve = approving(analyzer, &every);
    let mut beside: Vec<Claim> = Vec::new();
    let mut documents = Vec::new();
    for ((one, defined), evaluated) in parsed.into_iter().zip(defined).zip(evaluated) {
        let evaluated = match evaluated {
            Part::Whole(evaluated) => evaluated,
            // The engine gives nothing of these forms: each that a rule may
            // take is refused, and the rest are read as they stand.
            Part::Refused(why) => {
                documents.push(unexpanded(one, &defined, &rules, &why));
                continue;
            }
        };
        let mut said = Expansion::said(
            analyzer,
            &one.trees,
            &defined.others,
            &defined.rules,
            &rules,
            &evaluated,
        );
        said.extend(defined.said);
        let taken = evaluated.forms.iter().zip(&defined.others).any(|(form, at)| {
            !matches!(form, Ok(form) if form.forms.as_slice() == std::slice::from_ref(&one.trees[*at]))
        });
        if !taken && defined.others.len() == one.trees.len() {
            let mut document = Document::plain(one);
            document.said.extend(said);
            documents.push(document);
            continue;
        }
        let meanings = evaluated.by.0.meanings();
        let made = Made::of(
            &one.trees,
            &defined.others,
            (meanings, evaluated.forms),
            (!meanings.is_empty()).then_some(&*known),
            &approve,
            &mut said,
        );
        beside.extend(meanings.claims(&made.used));
        documents.push(Document {
            made: Parsed {
                written: one.written.of_made(&made.origin),
                trees: made.trees,
                diagnostics: Vec::new(),
            },
            trees: one.trees,
            written: one.written,
            origin: made.origin,
            selects: made
                .either
                .into_iter()
                .filter(|either| either.read.applies() == Some("select"))
                .collect(),
            said: one.diagnostics.into_iter().chain(said).collect(),
            by: (!meanings.is_empty()).then(|| (evaluated.by.0.clone(), known.clone())),
        });
    }
    Ok((documents, beside))
}

/// What the forms of one document came to.
enum Part {
    Whole(Evaluated),
    /// The engine failed on them, and why.
    Refused(String),
}

/// Whether `rules` found `rule` on the branch, one set aside among them: that
/// it is held is what is asked, and why it takes no part is said of the forms.
fn holds(rules: &SyntaxRules, rule: &Entity) -> bool {
    let mut taking = rules.rules();
    taking.any(|held| held.entity() == rule) || rules.set_aside().contains_key(rule)
}

/// The document `parsed`, of which nothing could be expanded for `why`.
fn unexpanded(parsed: Parsed, defined: &Defined, rules: &SyntaxRules, why: &str) -> Document {
    let mut forms = Vec::new();
    let mut said = Vec::new();
    for at in &defined.others {
        let tree = &parsed.trees[*at];
        let mut words = BTreeSet::new();
        applied(tree, &mut words);
        let expands = |rule: &SyntaxRule| !rule.operators().is_disjoint(&words);
        match rules.rules().any(expands) {
            true => said.push(Diagnostic::refused(
                Some(tree.clone()),
                vec![Segment::Item(*at)],
                Error::Refused(why.to_string()),
            )),
            false => forms.push(*at),
        }
    }
    let origin: Vec<(usize, bool)> = forms.iter().map(|at| (*at, true)).collect();
    said.extend(defined.said.iter().cloned());
    Document {
        made: Parsed {
            trees: forms.iter().map(|at| parsed.trees[*at].clone()).collect(),
            written: parsed.written.of_made(&origin),
            diagnostics: Vec::new(),
        },
        trees: parsed.trees,
        written: parsed.written,
        origin,
        selects: Vec::new(),
        said: parsed.diagnostics.into_iter().chain(said).collect(),
        by: None,
    }
}
