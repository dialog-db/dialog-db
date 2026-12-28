//! Documents a branch holds already, read again: what each form of them comes
//! to by the rules about syntax the branch stores, found once for all of
//! them, before any is checked ([`crate::landed()`]).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use dialog_corpus::Entity;
use dialog_query::definition::syntax::{SyntaxRule, is_dialog_operator};
use dialog_repository::SyntaxRules;

use super::approval::Approvals;
use super::checked::{
    Expansion, Made, Own, StoredRules, approving, joined, placed, relations, said_of_text,
};
use super::engine::{Either, Rules};
use super::stored::{Evaluated, applied, evaluate};
use crate::live::Reader;
use crate::phase::claim::{Claim, Relations};
use crate::rule::{self, Taken};
use crate::view::plan::renamed;
use crate::{Analyzer, Checked, Diagnostic, Error, Parsed, Segment, Syntax, Written};

/// A document a branch holds, its forms as the rules about syntax of the
/// branch make them.
pub(crate) struct Document {
    /// The forms of the text.
    trees: Vec<Syntax>,
    written: Written,
    /// What its forms came to, each a form to be read and set aside by itself.
    /// The rules about syntax among them are none: those are the branch's.
    made: Parsed,
    /// Those as they are read: each conclusion of a rule is a form, as each is
    /// stored as a rule and stands or not by itself.
    pub(crate) read: Parsed,
    /// Which of [`made`](Self::made) each of [`read`](Self::read) came of.
    parts: Taken,
    /// Of each of those, the form it came of and whether it is that one as
    /// written.
    origin: Vec<(usize, bool)>,
    /// How many relations the text says of each.
    of_text: Vec<usize>,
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
        let made = Parsed {
            trees: parsed.trees.clone(),
            written: parsed.written.clone(),
            diagnostics: Vec::new(),
        };
        let (read, parts) = parted(&made);
        Document {
            of_text: vec![0; parsed.trees.len()],
            trees: parsed.trees,
            written: parsed.written,
            origin,
            selects: Vec::new(),
            said: parsed.diagnostics,
            by: None,
            made,
            read,
            parts,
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
        (document.read, document.parts) = parted(&document.made);
        document.of_text = vec![0; origin.len()];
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

    /// The form of the text that the one read at `at` came of.
    pub(crate) fn form(&self, at: usize) -> Option<&Syntax> {
        let (from, _) = self.origin.get(self.parts.form(at))?;
        self.trees.get(*from)
    }

    /// `checked`, of what the forms came to, as it is of the text.
    pub(crate) fn told(&self, mut checked: Checked) -> Checked {
        checked.of_text(self.parts.clone());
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
            (&self.made.trees, &self.origin, &self.of_text),
            self.said.clone(),
            &self.written,
            names.map(|(rules, known)| (rules.meanings(), &**known)),
        );
        placed(&mut checked, self.written.clone());
        checked
    }
}

/// `made` with each rule as it is read, a form for each conclusion, and which
/// form each came of.
fn parted(made: &Parsed) -> (Parsed, Taken) {
    let mut read = made.clone();
    let parts = rule::take(&mut read);
    (read, parts)
}

/// The rules about syntax one of the documents defines, with their places in
/// it, and what is said of those that no longer do.
struct Defined {
    others: Vec<usize>,
    rules: Vec<(usize, SyntaxRule)>,
    said: Vec<Diagnostic>,
}

/// `parsed`, documents that `stored` holds, as its rules about syntax make
/// them, and the claims to read them by beside those in force: of the names
/// the rules wrote that mean another relation than the documents say.
///
/// What a word expands to is the branch's to say, not a text's: a rule about
/// syntax a document defines takes part as the branch holds it. Where the
/// branch holds none for the word any more, the document's own is taken, so
/// that a form its author wrote by it is still found to come to the rules
/// stored for it, and the form that defines the rule is refused as held no
/// more ([`Error::Unheld`]): it defines no word for documents to come. Where
/// the branch holds another rule for the word, a form that defined something
/// by the document's own that it does not define today is warned of
/// ([`defined_since`]).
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
    parsed: Vec<Parsed>,
    stored: StoredRules<'_>,
    env: &E,
) -> Result<(Vec<Document>, Vec<Claim>), Error> {
    let every: Vec<Syntax> = parsed.iter().flat_map(|one| one.trees.clone()).collect();
    let mut rules = stored.rules().except(analyzer.words().builtins());

    // The rules the documents define, each by what its own document claims
    // and, where that is not how the branch holds it, by what all do.
    let known = Arc::new(relations(analyzer, &every));
    let claims = every
        .iter()
        .map(Syntax::bare)
        .filter(|tree| tree.applies() == Some("concept"))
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
    // Those of a word that is said otherwise today, of each document.
    let mut replaced: Vec<Vec<SyntaxRule>> = Vec::new();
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
        let mut old = Vec::new();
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
            match ways.into_iter().next() {
                Some(rule) if taken(&rule) => old.push(rule),
                Some(rule) => lost.push(rule),
                None => {}
            }
        }
        if !old.is_empty() && !replaced.contains(&old) {
            replaced.push(old);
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

    let mut before: Vec<Vec<Diagnostic>> = vec![Vec::new(); parsed.len()];
    for old in replaced {
        let forms = parsed.iter().zip(&defined).zip(&evaluated);
        let forms = forms.enumerate().flat_map(|(at, ((one, defined), part))| {
            let today: &[_] = match part {
                Part::Whole(evaluated) => &evaluated.forms,
                Part::Refused(_) => &[],
            };
            let forms = defined.others.iter().zip(today);
            forms.filter_map(move |(form, today)| {
                let today = today.as_ref().ok()?;
                Some(((at, *form), &one.trees[*form], today.forms.as_slice()))
            })
        });
        let said = defined_since(old, &rules, forms.collect(), &approvals, env).await?;
        for (at, said) in said {
            before[at].push(said);
        }
    }

    let approve = approving(analyzer, &every);
    let mut beside: Vec<Claim> = Vec::new();
    let mut documents = Vec::new();
    for (((one, defined), evaluated), before) in
        (parsed.into_iter().zip(defined).zip(evaluated)).zip(before)
    {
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
        said.extend(before);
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
            analyzer.words(),
            (!meanings.is_empty()).then_some(&*known),
            &approve,
            &mut said,
        );
        beside.extend(meanings.claims(&made.used));
        let forms = Parsed {
            written: one.written.of_made(&made.origin),
            trees: made.trees,
            diagnostics: Vec::new(),
        };
        let (read, parts) = parted(&forms);
        documents.push(Document {
            made: forms,
            read,
            parts,
            trees: one.trees,
            written: one.written,
            origin: made.origin,
            of_text: made.of_text,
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

/// The form at a place of a document, each by its number, and what it comes to
/// today.
type Today<'a> = ((usize, usize), &'a Syntax, &'a [Syntax]);

/// What to warn of in each document, by its number: the `forms` that defined
/// something by `old`, rules of one document that the branch holds no more,
/// which they do not define by `rules`, those it holds for the same words
/// today. Whether a form was written by the old ones the branch does not say.
async fn defined_since<E: Reader>(
    old: Vec<SyntaxRule>,
    rules: &SyntaxRules,
    mut forms: Vec<Today<'_>>,
    approvals: &Approvals<'_>,
    env: &E,
) -> Result<Vec<(usize, Diagnostic)>, Error> {
    let words: BTreeSet<&String> = old.iter().flat_map(|rule| rule.operators()).collect();
    let of_word = |rule: &&SyntaxRule| rule.operators().iter().any(|word| words.contains(word));
    let instead = rules.rules().filter(of_word);
    let instead: Vec<Entity> = instead.map(|rule| rule.entity().clone()).collect();
    forms.retain(|(_, tree, _)| {
        let mut applies = BTreeSet::new();
        applied(tree, &mut applies);
        applies.iter().any(|word| {
            let led = rules.leads_to(word);
            words.contains(word) || instead.iter().any(|rule| led.contains(rule))
        })
    });
    if forms.is_empty() {
        return Ok(Vec::new());
    }
    let mut rules = rules.clone().without(instead);
    let laid = rules.lay(old, env).await;
    laid.map_err(|error| Error::Read(error.to_string()))?;
    let trees: Vec<Syntax> = forms.iter().map(|(_, tree, _)| (*tree).clone()).collect();
    let mut made = Vec::new();
    match evaluate(&trees, &mut rules, approvals, env).await {
        Ok(evaluated) if evaluated.refused.is_empty() => made = evaluated.forms,
        Err(Error::Read(why)) => return Err(Error::Read(why)),
        // A form the old rules do not end about came to nothing by them.
        _ => {
            for tree in &trees {
                match evaluate(std::slice::from_ref(tree), &mut rules, approvals, env).await {
                    Ok(evaluated) => made.extend(evaluated.forms),
                    Err(Error::Read(why)) => return Err(Error::Read(why)),
                    Err(error) => made.push(Err(error)),
                }
            }
        }
    }
    let mut said = Vec::new();
    for (((at, form), tree, today), made) in forms.into_iter().zip(made) {
        let made = made.map(|made| made.forms).unwrap_or_default();
        let made: Vec<Syntax> = made.iter().map(named_in_order).collect();
        let today: Vec<Syntax> = today.iter().map(named_in_order).collect();
        let says =
            |made: &Syntax| matches!(made.bare().applies(), Some("assert" | "retract" | "select"));
        let gone = made
            .iter()
            .filter(|made| !says(made) && !today.contains(made));
        let gone: Vec<String> = gone.map(ToString::to_string).collect();
        if !gone.is_empty() {
            let warning = format!(
                "{tree} was {} by a rule its word had, which the branch holds no more, and is \
                 not today: if it was written by that rule, what it defined is not in force",
                gone.join(" ")
            );
            let path = vec![Segment::Item(form)];
            said.push((at, Diagnostic::warned(Some(tree.clone()), path, warning)));
        }
    }
    Ok(said)
}

/// `form` with each variable of its own that a rule gave it named by its place
/// among them, `?v1`: which name it has says nothing of what the form is.
fn named_in_order(form: &Syntax) -> Syntax {
    let mut variables = Vec::new();
    form.variables(&mut variables);
    let mut named = BTreeMap::new();
    for name in &variables {
        let own = name.rsplit_once('-').is_some_and(|(_, tag)| {
            tag.len() == 12 && tag.bytes().all(|byte| byte.is_ascii_hexdigit())
        });
        if own && !named.contains_key(name) {
            let free = (1..).map(|at| format!("v{at}"));
            let mut free = free.skip(named.len());
            let name_for = free.find(|name| !variables.contains(name));
            named.extend(name_for.map(|free| (name.clone(), Syntax::Variable(free))));
        }
    }
    renamed(form, "", &named)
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
    let made = Parsed {
        trees: forms.iter().map(|at| parsed.trees[*at].clone()).collect(),
        written: parsed.written.of_made(&origin),
        diagnostics: Vec::new(),
    };
    let (read, parts) = parted(&made);
    Document {
        made,
        read,
        parts,
        trees: parsed.trees,
        written: parsed.written,
        of_text: vec![0; origin.len()],
        origin,
        selects: Vec::new(),
        said: parsed.diagnostics.into_iter().chain(said).collect(),
        by: None,
    }
}
