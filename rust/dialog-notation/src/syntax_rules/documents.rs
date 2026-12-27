//! Documents a branch holds already, read again: what each form of them comes
//! to by the rules about syntax the branch stores, found once for all of
//! them, before any is checked ([`crate::landed()`]).

use std::collections::BTreeSet;
use std::sync::Arc;

use dialog_corpus::Entity;
use dialog_query::definition::syntax::{SyntaxRule, is_dialog_operator};
use dialog_repository::SyntaxRules;

use super::checked::{
    Expansion, Made, Own, StoredRules, approving, joined, placed, relations, said_of_text,
};
use super::engine::{Either, Expanded, Rules};
use super::names::Meanings;
use super::stored::{Evaluated, applied, evaluate};
use crate::live::Reader;
use crate::phase::claim::{Claim, Relations};
use crate::{Analyzer, Checked, Diagnostic, Error, Parsed, Segment, Syntax, Written};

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
    by: Vec<(Arc<Rules>, Arc<Relations>)>,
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
            by: Vec::new(),
            made: Parsed {
                trees: parsed.trees,
                written: parsed.written,
                diagnostics: Vec::new(),
            },
        }
    }

    /// The document `parsed` with those of its forms alone that no rule about
    /// syntax can take, whatever a branch stores: a rule is of the words an
    /// author made, and `analyzer` says which a host expands itself. `None`
    /// where that is all of them.
    pub(crate) fn wordless(analyzer: &Analyzer, parsed: &Parsed) -> Option<Document> {
        let kept: BTreeSet<&str> = analyzer.words().builtins().collect();
        let wordless = |tree: &Syntax| Document::expands_ahead(&kept, tree);
        let trees = parsed.trees.iter().enumerate();
        let origin = trees.filter(|(_, tree)| wordless(tree));
        let origin: Vec<(usize, bool)> = origin.map(|(at, _)| (at, true)).collect();
        if origin.len() == parsed.trees.len() {
            return None;
        }
        let mut document = Document::plain(parsed.clone());
        document.made = Parsed {
            trees: (origin.iter())
                .map(|(at, _)| parsed.trees[*at].clone())
                .collect(),
            written: parsed.written.of_made(&origin),
            diagnostics: Vec::new(),
        };
        document.origin = origin;
        Some(document)
    }

    /// Whether no rule about syntax a branch may store can take the form
    /// `tree`: it writes Dialog's words alone, and those of `kept`, which the
    /// host expands.
    pub(crate) fn expands_ahead(kept: &BTreeSet<&str>, tree: &Syntax) -> bool {
        let mut words = BTreeSet::new();
        applied(tree, &mut words);
        let mut words = words.iter();
        words.all(|word| is_dialog_operator(word) || kept.contains(word.as_str()))
    }

    /// The place in the text of the form that the one at `made` came of.
    pub(crate) fn place(&self, made: usize) -> Option<usize> {
        self.origin.get(made).map(|(from, _)| *from)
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
        let names: Vec<_> = (self.by.iter())
            .map(|(rules, known)| (rules.meanings(), &**known))
            .collect();
        let mut checked = said_of_text(
            checked,
            &self.trees,
            (&self.made.trees, &self.origin),
            self.said.clone(),
            &self.written,
            &names,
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

/// What one form of a document came to, and the rules that made it.
#[derive(Clone)]
struct Came {
    expanded: Result<Expanded, Error>,
    /// `None` where the engine gave nothing.
    by: Option<Arc<Rules>>,
}

impl Came {
    /// Whether it is `tree`, the form as it was written.
    fn as_written(&self, tree: &Syntax) -> bool {
        matches!(&self.expanded, Ok(made) if made.forms.as_slice() == std::slice::from_ref(tree))
    }
}

/// Another reading of a form: what it comes to by other rules for its word than
/// all those the branch holds today.
pub(crate) struct Trial {
    /// The document, and the place of the form in its text.
    pub(crate) at: usize,
    pub(crate) form: usize,
    /// Whether it is by the rules a document told defines.
    pub(crate) told: bool,
    came: Came,
}

/// Whose rules a form is [tried](Documents::otherwise) by.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Whose {
    /// Those the documents told define, as each defines them.
    Documents,
    /// Those the branch holds of a word, one at a time.
    Branch,
}

/// Documents a branch holds, and what each form of them comes to.
pub(crate) struct Documents<'a> {
    parsed: Vec<Parsed>,
    /// The forms of each that a rule may take, by their places.
    others: Vec<Vec<usize>>,
    /// What each of those came to.
    came: Vec<Vec<Came>>,
    /// What is said of the rules, of each document.
    said: Vec<Vec<Diagnostic>>,
    /// The rules of the words of all of them, as the branch holds them.
    rules: SyntaxRules,
    /// The rules that documents define, those of each together.
    told: Vec<Vec<SyntaxRule>>,
    analyzer: &'a Analyzer,
    stored: StoredRules<'a>,
    /// The forms of all of them.
    every: Vec<Syntax>,
    known: Arc<Relations>,
    /// The names an approval of two rules is written by.
    approve: BTreeSet<String>,
}

/// `parsed`, documents that `stored` holds, as its rules about syntax make
/// them ([`Documents::made`]).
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
pub(crate) async fn documents<'a, E: Reader>(
    analyzer: &'a Analyzer,
    parsed: Vec<Parsed>,
    stored: StoredRules<'a>,
    env: &E,
) -> Result<Documents<'a>, Error> {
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
    let mut told: Vec<Vec<SyntaxRule>> = Vec::new();
    for (one, (alone, beside, said)) in parsed.iter().zip(own) {
        let beside = beside.unwrap_or_else(|| Own::each(analyzer, &[]).0);
        for own in [&alone, &beside] {
            let rules: Vec<SyntaxRule> = own.rules.iter().map(|(_, rule)| rule.clone()).collect();
            if !rules.is_empty() && !told.contains(&rules) {
                told.push(rules);
            }
        }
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

    let mut came: Vec<Vec<Came>> = Vec::new();
    let mut said: Vec<Vec<Diagnostic>> = Vec::new();
    for ((one, defined), evaluated) in parsed.iter().zip(&defined).zip(evaluated) {
        let mut of_rules = Vec::new();
        came.push(match evaluated {
            Part::Whole(evaluated) => {
                of_rules = Expansion::said(
                    analyzer,
                    &one.trees,
                    &defined.others,
                    &defined.rules,
                    &rules,
                    &evaluated,
                );
                let by = evaluated.by.0;
                let forms = evaluated.forms.into_iter();
                let forms = forms.map(|expanded| Came {
                    expanded,
                    by: Some(by.clone()),
                });
                forms.collect()
            }
            // The engine gives nothing of these forms: each that a rule may
            // take is refused, and the rest are read as they stand.
            Part::Refused(why) => {
                let trees = defined.others.iter().map(|at| &one.trees[*at]);
                trees.map(|tree| unexpanded(tree, &rules, &why)).collect()
            }
        });
        of_rules.extend(defined.said.iter().cloned());
        said.push(of_rules);
    }
    Ok(Documents {
        approve: approving(analyzer, &every),
        others: defined.into_iter().map(|one| one.others).collect(),
        parsed,
        came,
        said,
        rules,
        told,
        analyzer,
        stored,
        every,
        known,
    })
}

impl Documents<'_> {
    /// Each document as its forms came to, and the claims to read them by
    /// beside those in force: of the names the rules wrote that mean another
    /// relation than the documents say.
    pub(crate) fn made(&self) -> (Vec<Document>, Vec<Claim>) {
        let mut beside = Vec::new();
        let mut documents = Vec::new();
        for (at, one) in self.parsed.iter().enumerate() {
            let forms: Vec<(usize, &Came)> = self.others[at]
                .iter()
                .copied()
                .zip(&self.came[at])
                .collect();
            let as_written = forms.len() == one.trees.len()
                && (forms.iter()).all(|(form, came)| came.as_written(&one.trees[*form]));
            documents.push(match as_written {
                true => {
                    let mut document = Document::plain(one.clone());
                    document.said.extend(self.said[at].iter().cloned());
                    // A form a rule warns of may stand as it is written.
                    for (form, came) in forms {
                        let warnings = came.expanded.iter().flat_map(|made| &made.warnings);
                        document.said.extend(warnings.map(|warning| {
                            Diagnostic::warned(
                                Some(one.trees[form].clone()),
                                vec![Segment::Item(form)],
                                warning.clone(),
                            )
                        }));
                    }
                    document
                }
                false => self.document(at, &forms, self.said[at].clone(), &mut beside),
            });
        }
        (documents, beside)
    }

    /// The document that is `forms` alone of the one at `at`, with what is
    /// `said` of it. What the names mean that their rules wrote is put in
    /// `beside`.
    fn document(
        &self,
        at: usize,
        forms: &[(usize, &Came)],
        mut said: Vec<Diagnostic>,
        beside: &mut Vec<Claim>,
    ) -> Document {
        let one = &self.parsed[at];
        let none = Meanings::default();
        let mut made = Made::default();
        let mut by: Vec<(Arc<Rules>, Arc<Relations>)> = Vec::new();
        for (form, came) in forms {
            let meanings = came.by.as_ref().map_or(&none, |by| by.meanings());
            let each = Made::of(
                &one.trees,
                &[*form],
                (meanings, vec![came.expanded.clone()]),
                (!meanings.is_empty()).then_some(&*self.known),
                &self.approve,
                &mut said,
            );
            for claim in meanings.claims(&each.used) {
                if !beside.contains(&claim) {
                    beside.push(claim);
                }
            }
            if let Some(rules) = came.by.as_ref().filter(|_| !meanings.is_empty())
                && !by.iter().any(|(known, _)| Arc::ptr_eq(known, rules))
            {
                by.push((rules.clone(), self.known.clone()));
            }
            let from = made.trees.len();
            made.either
                .extend(each.either.into_iter().map(|one| Either {
                    places: one.places.iter().map(|at| from + at).collect(),
                    ..one
                }));
            made.trees.extend(each.trees);
            made.origin.extend(each.origin);
        }
        let selects = made.either.into_iter();
        let selects = selects.filter(|either| either.read.applies() == Some("select"));
        Document {
            made: Parsed {
                written: one.written.of_made(&made.origin),
                trees: made.trees,
                diagnostics: Vec::new(),
            },
            trees: one.trees.clone(),
            written: one.written.clone(),
            origin: made.origin,
            selects: selects.collect(),
            said: one.diagnostics.iter().cloned().chain(said).collect(),
            by,
        }
    }

    /// The forms of the document at `at` that came to nothing, as rules of
    /// their word refuse them.
    pub(crate) fn refused(&self, at: usize) -> impl Iterator<Item = usize> {
        let forms = self.others[at].iter().zip(&self.came[at]);
        forms.filter_map(|(form, came)| came.expanded.is_err().then_some(*form))
    }

    /// The forms the one at `form` of the document at `at` came to.
    pub(crate) fn forms(&self, at: usize, form: usize) -> &[Syntax] {
        let place = self.others[at].iter().position(|other| *other == form);
        let came = place.map(|place| &self.came[at][place].expanded);
        came.and_then(|came| came.as_ref().ok())
            .map_or(&[], |made| made.forms.as_slice())
    }

    /// What the forms `pending` of each document come to by other rules for
    /// their words than all those the branch holds today, each where it is
    /// something else than now, and once: a form was written by the rules its
    /// author had, and those may have been retracted since, or more stored
    /// beside them.
    ///
    /// The rules are taken in place of every rule for a word of theirs, and
    /// those of the other words are as the branch holds them. A form whose
    /// words are all said anew since, each by another document, is not tried by
    /// the old rules of both.
    pub(crate) async fn otherwise<E: Reader>(
        &self,
        pending: &[BTreeSet<usize>],
        whose: Whose,
        env: &E,
    ) -> Result<Vec<Trial>, Error> {
        let mut trials: Vec<Trial> = Vec::new();
        if pending.iter().all(BTreeSet::is_empty) {
            return Ok(trials);
        }
        for group in self.groups(whose) {
            let words: BTreeSet<&String> = group.iter().flat_map(|rule| rule.operators()).collect();
            let of_word =
                |rule: &SyntaxRule| rule.operators().iter().any(|word| words.contains(word));
            let instead = self.rules.rules().filter(|rule| of_word(rule));
            let instead: Vec<Entity> = instead.map(|rule| rule.entity().clone()).collect();
            let takes = |form: &Syntax| {
                let mut applies = BTreeSet::new();
                applied(form, &mut applies);
                applies.iter().any(|word| {
                    let led = self.rules.leads_to(word);
                    words.contains(word) || instead.iter().any(|rule| led.contains(rule))
                })
            };
            let mut places = Vec::new();
            let mut forms = Vec::new();
            for (at, pending) in pending.iter().enumerate() {
                for form in pending.iter().filter(|form| self.others[at].contains(form)) {
                    let tree = &self.parsed[at].trees[*form];
                    if takes(tree) {
                        places.push((at, *form));
                        forms.push(tree.clone());
                    }
                }
            }
            if forms.is_empty() {
                continue;
            }
            let mut rules = self.rules.clone().without(&instead);
            let laid = rules.lay(group, env).await;
            laid.map_err(|error| Error::Read(error.to_string()))?;
            for ((at, form), came) in places.iter().zip(self.each(&forms, &mut rules, env).await?) {
                let same = |known: &[Syntax]| matches!(&came.expanded, Ok(made) if made.forms.as_slice() == known);
                let known = trials.iter().any(|trial| {
                    (trial.at, trial.form) == (*at, *form)
                        && matches!(&trial.came.expanded, Ok(made) if same(&made.forms))
                });
                if came.expanded.is_ok() && !same(self.forms(*at, *form)) && !known {
                    trials.push(Trial {
                        at: *at,
                        form: *form,
                        told: whose == Whose::Documents,
                        came,
                    });
                }
            }
        }
        Ok(trials)
    }

    /// The rules to try in place of those of their words, those to be used
    /// together in one.
    fn groups(&self, whose: Whose) -> Vec<Vec<SyntaxRule>> {
        match whose {
            Whose::Documents => {
                let mut groups = self.told.clone();
                if groups.len() > 1 {
                    let mut every: Vec<SyntaxRule> = Vec::new();
                    for rule in self.told.iter().flatten() {
                        if !every.iter().any(|held| held.entity() == rule.entity()) {
                            every.push(rule.clone());
                        }
                    }
                    groups.push(every);
                }
                groups
            }
            Whose::Branch => {
                let shares = |rule: &&SyntaxRule| {
                    let mut others = self.rules.rules();
                    others.any(|other| {
                        other.entity() != rule.entity()
                            && !other.operators().is_disjoint(rule.operators())
                    })
                };
                let alone = self.rules.rules().filter(shares);
                alone.map(|rule| vec![rule.clone()]).collect()
            }
        }
    }

    /// What each of `forms` comes to by `rules`: all together, and each by
    /// itself where a rule does not end about one of them.
    async fn each<E: Reader>(
        &self,
        forms: &[Syntax],
        rules: &mut SyntaxRules,
        env: &E,
    ) -> Result<Vec<Came>, Error> {
        let came = |evaluated: Evaluated| -> Vec<Came> {
            let by = evaluated.by.0;
            let forms = evaluated.forms.into_iter();
            let forms = forms.map(|expanded| Came {
                expanded,
                by: Some(by.clone()),
            });
            forms.collect()
        };
        let approvals = self.stored.approvals();
        let approvals = approvals.for_text(self.analyzer, &self.every);
        match evaluate(forms, rules, &approvals, env).await {
            Ok(evaluated) if evaluated.refused.is_empty() => return Ok(came(evaluated)),
            Err(Error::Read(why)) => return Err(Error::Read(why)),
            _ => {}
        }
        let mut each = Vec::new();
        for form in forms {
            let form = std::slice::from_ref(form);
            match evaluate(form, rules, &approvals, env).await {
                Ok(evaluated) => each.extend(came(evaluated)),
                Err(Error::Read(why)) => return Err(Error::Read(why)),
                Err(error) => each.push(Came {
                    expanded: Err(error),
                    by: None,
                }),
            }
        }
        Ok(each)
    }

    /// The form of `trial` alone as a document, by what it comes to there, and
    /// the claims to read it by, as of [`made`](Self::made).
    pub(crate) fn tried(&self, trial: &Trial) -> (Document, Vec<Claim>) {
        let mut beside = Vec::new();
        let forms = [(trial.form, &trial.came)];
        let document = self.document(trial.at, &forms, Vec::new(), &mut beside);
        (document, beside)
    }

    /// Read the form of `trial` as it does from here on.
    pub(crate) fn take(&mut self, trial: Trial) {
        let mut others = self.others[trial.at].iter();
        if let Some(place) = others.position(|other| *other == trial.form) {
            self.came[trial.at][place] = trial.came;
        }
    }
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

/// What `tree` is where nothing of its document could be expanded for `why`:
/// itself, but where one of `rules` may take it.
fn unexpanded(tree: &Syntax, rules: &SyntaxRules, why: &str) -> Came {
    let mut words = BTreeSet::new();
    applied(tree, &mut words);
    let expands = |rule: &SyntaxRule| !rule.operators().is_disjoint(&words);
    Came {
        expanded: match rules.rules().any(expands) {
            true => Err(Error::Refused(why.to_string())),
            false => Ok(Expanded {
                forms: vec![tree.clone()],
                through: Vec::new(),
                warnings: Vec::new(),
                either: Vec::new(),
            }),
        },
        by: None,
    }
}
