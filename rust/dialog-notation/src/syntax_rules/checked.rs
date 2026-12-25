//! A text that both defines rules about syntax, as the engine evaluates
//! them, and uses them, checked as [`crate::check`] checks a text of
//! core forms. See [`check`].

use std::collections::BTreeSet;

use dialog_corpus::tree::APPROVED_WITH;

use super::approval::Approvals;
use super::engine::Rules;
use super::lower;
use super::origin::Origins;
use super::spelling::Kept;
use crate::live::Reader;
use crate::phase;
use crate::phase::claim::APPROVED;
use crate::{
    Analyzer, Checked, Diagnostic, Error, Parsed, Segment, Severity, Syntax, Written, check_trees,
    parse_document,
};

/// The relation a `claim` claims, as a rule names it: `app.do/assert*`
/// of `(claim (:app.do/assert* any) :app.do.form/assert)`.
fn claimed(claim: &Syntax) -> Option<&str> {
    let head = claim.operand()?.items.first()?;
    match head {
        Syntax::Application(operator, _) => operator.as_label(),
        other => other.as_label(),
    }
}

/// Parse and check `text`, which may define rules about syntax as the
/// engine evaluates them and use them, with the definitions `analyzer`
/// has been given. It gives what [`crate::check`] gives for the text
/// with every form a rule takes written out as the core forms it stands
/// for.
///
/// 1. The rules about syntax of the text are told from its other forms.
///    A `concept` is the `deduce` it stands for. A `deduce` is one where
///    it names one of the notation's relations of syntax, `:syntax/…`, and where
///    it concludes a relation that such a rule reads. A `claim` is
///    theirs where it claims a relation that one of them concludes.
/// 2. The rules are lowered, checked and compiled ([`Rules`]), with
///    their claims and the claims of every other relation they read.
/// 3. Every other form of the text is expanded by them, the forms inside
///    it too ([`Rules::expand`]), and what the forms come to is checked
///    and compiled by the compiler as it is ([`check_trees`]).
///
/// A form the rules refuse is a refusal of the text, said at the form:
/// as for [`crate::check`], a text with a refusal in it compiles to
/// nothing and `analyzer` keeps none of its definitions. What a rule
/// warns of a form is a warning said at the form. What the compiler says
/// of a form the rules made is said at the form it was made of.
///
/// Beside what the text compiles to, the rows of `:syntax/origin*` of
/// the compile are given ([`Checked::origin`]): for each conclusion a
/// rule reached about a form of the text, about a form it was expanded
/// to or about a form inside one, what was concluded and the entity of
/// the rule. They are of this compile alone and are held nowhere else.
///
/// A form that names a relation the driver keeps for itself
/// ([`lower::OWNED`]) is refused where it is written, a rule or any
/// other form, with [`Error::Reserved`].
///
/// Two rules that conclude different forms of one form are not warned of
/// where the text approves them together, `(assert (rule:A
/// :syntax/approved-with* rule:B))`. A form a rule makes that approves two
/// is refused, [`Error::Approves`], unless the author wrote the approval in
/// the form the rule takes.
///
/// The error is of the rules themselves, one of them refused, or of the
/// engine, a query that failed. A text that does not parse, and one
/// that defines no rule about syntax, is given to [`crate::check`] as
/// it is.
pub async fn check<E: Reader>(
    analyzer: &mut Analyzer,
    text: &str,
    env: &E,
) -> Result<Checked, Error> {
    let Parsed {
        trees,
        written,
        diagnostics,
    } = parse_document(text);
    if diagnostics
        .iter()
        .any(|diagnostic| diagnostic.severity() == Severity::Error)
    {
        return Ok(crate::check(analyzer, text));
    }

    // Which forms are rules about syntax: those that say so themselves,
    // and then every rule that concludes what one of them reads.
    // A relation is what its claim keeps it under, whatever it is called.
    let kept = Kept::of(&trees);
    let prelude = phase::Rules::prelude();
    let said: Vec<Option<lower::Said>> = trees
        .iter()
        .map(|tree| lower::written_as_rule(tree).then(|| lower::said(tree, &prelude)))
        .collect();
    let mut about: BTreeSet<usize> = said
        .iter()
        .enumerate()
        .filter(|(_, said)| {
            said.as_ref().is_some_and(|said| {
                said.syntax
                    || said
                        .concludes
                        .iter()
                        .chain(&said.reads)
                        .any(|relation| kept.reads_concluded(relation).is_some())
            })
        })
        .map(|(at, _)| at)
        .collect();
    if about.is_empty() {
        return Ok(crate::check(analyzer, text));
    }
    // A text that defines rules about syntax names none of the relations
    // the driver keeps for itself, in a rule or anywhere else: each form
    // that does is refused where it is written, and the text with it.
    let mut owned = Vec::new();
    for (at, tree) in trees.iter().enumerate() {
        if let Some(name) = lower::owned(tree) {
            owned.push(Diagnostic::refused(
                Some(tree.clone()),
                vec![Segment::Item(at)],
                Error::Reserved(name),
            ));
        }
    }
    if !owned.is_empty() {
        let mut checked = check_trees(&mut analyzer.clone(), Vec::new());
        checked.diagnostics = owned;
        placed(&mut checked, written);
        return Ok(checked);
    }
    loop {
        let read: BTreeSet<&str> = about
            .iter()
            .flat_map(|at| said[*at].iter().flat_map(|said| &said.reads))
            .flat_map(|relation| kept.attributes(relation))
            .collect();
        let more: Vec<usize> = said
            .iter()
            .enumerate()
            .filter(|(at, said)| {
                !about.contains(at)
                    && said.as_ref().is_some_and(|said| {
                        said.concludes
                            .iter()
                            .flat_map(|relation| kept.attributes(relation))
                            .any(|the| read.contains(the))
                    })
            })
            .map(|(at, _)| at)
            .collect();
        if more.is_empty() {
            break;
        }
        about.extend(more);
    }
    let of = |part: fn(&lower::Said) -> &Vec<String>| -> BTreeSet<&str> {
        about
            .iter()
            .flat_map(|at| said[*at].iter().flat_map(part))
            .map(String::as_str)
            .collect()
    };
    let concluded = of(|said| &said.concludes);
    let read = of(|said| &said.reads);

    // The rules, with the claims of what they conclude and read; and
    // the text's other forms, without the claims of what the rules
    // conclude, which are relations of forms and no part of what the
    // text compiles to.
    let mut theirs = Vec::new();
    let mut from = Vec::new();
    let mut others = Vec::new();
    for (at, tree) in trees.iter().enumerate() {
        let claims = (tree.applies() == Some("claim"))
            .then(|| claimed(tree))
            .flatten();
        match claims {
            _ if about.contains(&at) => {
                theirs.push(tree.clone());
                from.push(at);
            }
            Some(relation) if concluded.contains(relation) => {
                theirs.push(tree.clone());
                from.push(at);
            }
            Some(relation) if read.contains(relation) => {
                theirs.push(tree.clone());
                from.push(at);
                others.push(at);
            }
            _ => others.push(at),
        }
    }
    // A refusal that names rules by their places names them by their
    // places in the text.
    let rules = Rules::of(&theirs).map_err(|error| match error {
        Error::Together(places, rules, why) => {
            Error::Together(places.iter().map(|at| from[*at]).collect(), rules, why)
        }
        error => error,
    })?;
    let forms: Vec<Syntax> = others.iter().map(|at| trees[*at].clone()).collect();
    let approvals = Approvals::default().beside(&trees, &kept);
    let (expanded, rows) = rules.expand_gathered(&forms, &approvals, env).await?;
    // Every name an approval of two rules can be written by.
    let approve: BTreeSet<String> = analyzer
        .relations()
        .kept_under(APPROVED_WITH)
        .into_iter()
        .map(|claim| claim.name.as_str())
        .chain(kept.named(APPROVED_WITH))
        .chain([APPROVED, APPROVED_WITH])
        .map(str::to_string)
        .collect();
    let approves = |form: &Syntax| approve.iter().any(|name| lower::mentions(form, name));

    // What each form came to, with the form it came of and whether it
    // stands as written.
    let mut made = Vec::new();
    let mut origin: Vec<(usize, bool)> = Vec::new();
    let mut said = Vec::new();
    for (at, expanded) in others.iter().zip(expanded) {
        let place = || vec![Segment::Item(*at)];
        match expanded {
            // A member approves two rules in their own words: a rule that
            // wrote it for them would approve what they have not seen.
            Ok(expanded) if !approves(&trees[*at]) && expanded.forms.iter().any(&approves) => {
                said.push(Diagnostic::refused(
                    Some(trees[*at].clone()),
                    place(),
                    Error::Approves,
                ));
            }
            Ok(expanded) => {
                for warning in expanded.warnings {
                    said.push(Diagnostic::warned(
                        Some(trees[*at].clone()),
                        place(),
                        warning,
                    ));
                }
                let as_written = expanded.forms.as_slice() == std::slice::from_ref(&trees[*at]);
                for form in expanded.forms {
                    origin.push((*at, as_written));
                    made.push(form);
                }
            }
            Err(error) => said.push(Diagnostic::refused(
                Some(trees[*at].clone()),
                place(),
                error,
            )),
        }
    }
    let refused = said
        .iter()
        .any(|diagnostic| diagnostic.severity() == Severity::Error);
    let mut checked = match refused {
        // A refusal refuses the text whole: nothing of it is compiled.
        true => check_trees(&mut analyzer.clone(), Vec::new()),
        false => check_trees(analyzer, made),
    };

    // What the compiler said of a form the rules made is said of the
    // form it was made of: a way into a form that stands as written is
    // a way into the text, and a way into one a rule made ends at the
    // form.
    let written_at = |at: &mut usize| {
        if let Some((from, _)) = origin.get(*at) {
            *at = *from;
        }
    };
    checked.step_forms.iter_mut().for_each(written_at);
    checked.declaration_forms.iter_mut().for_each(written_at);
    for (again, first) in &mut checked.repeats {
        written_at(again);
        written_at(first);
    }
    for diagnostic in &mut checked.diagnostics {
        let Some(Segment::Item(at)) = diagnostic.path.first().cloned() else {
            continue;
        };
        if let Some((from, as_written)) = origin.get(at) {
            diagnostic.path[0] = Segment::Item(*from);
            if !as_written {
                diagnostic.path.truncate(1);
                diagnostic.span = None;
            }
        }
    }
    said.append(&mut checked.diagnostics);
    checked.diagnostics = said;
    // Which rule concluded what of each form, a form the rules refused
    // among them: the rows of this compile, handed on with what it made.
    checked.origin = Origins::of(rules, rows);
    placed(&mut checked, written);
    Ok(checked)
}

/// Say where in the text each diagnostic of `checked` is, by `written`,
/// what the trees of the text leave out of it.
fn placed(checked: &mut Checked, written: Written) {
    checked.written = written;
    for diagnostic in &mut checked.diagnostics {
        diagnostic.span = diagnostic.place(&checked.written);
    }
}
