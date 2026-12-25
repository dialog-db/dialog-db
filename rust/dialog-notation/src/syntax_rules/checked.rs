//! A text that both defines rules about syntax, as the engine evaluates
//! them, and uses them, checked as [`compiler::check`] checks a text of
//! core forms. See [`check_written`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use dialog_corpus::Entity;
use dialog_corpus::tree::APPROVED_WITH;
use dialog_query::definition::syntax::SyntaxRule;
use dialog_repository::{Branch, SyntaxRules};

use super::approval::{Approvals, unwritten};
use super::engine::{Expanded, Gathered, Rules};
use super::lower;
use super::origin::Origins;
use super::spelling::Kept;
use super::stored::{applied, evaluate, form, stored};
use crate::check::{self as compiler, check_forms_parsed, check_parsed};
use crate::declare::{Declaration, DeclarationSource};
use crate::live::Reader;
use crate::phase;
use crate::phase::claim::APPROVED;
use crate::{
    Analyzer, Checked, Diagnostic, Error, Parsed, Segment, Severity, Step, Syntax, Written,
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
/// has been given. It gives what [`compiler::check`] gives for the text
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
/// as for [`compiler::check`], a text with a refusal in it compiles to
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
/// is refused, [`Error::Approves`], unless the author asserts the same two
/// in the form the rule takes.
///
/// The error is of the rules themselves, one of them refused, or of the
/// engine, a query that failed. A text that does not parse, and one
/// that defines no rule about syntax, is given to [`compiler::check`] as
/// it is.
pub async fn check_written<E: Reader>(
    analyzer: &Analyzer,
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
        return Ok(compiler::check(analyzer, text));
    }

    let Parted {
        rules: about,
        theirs,
        from,
        others,
    } = parted(&trees);
    if about.is_empty() {
        return Ok(compiler::check(analyzer, text));
    }
    // A text that defines rules about syntax names none of the relations
    // the driver keeps for itself, in a rule or anywhere else: each form
    // that does is refused where it is written, and the text with it.
    let owned = owned(&trees);
    if !owned.is_empty() {
        return Ok(refused(analyzer, owned, written));
    }

    let rules = rules_of(&theirs, &from)?;
    let forms: Vec<Syntax> = others.iter().map(|at| trees[*at].clone()).collect();
    let approvals = Approvals::default().beside(&trees, &Kept::of(&trees));
    let (expanded, rows) = rules.expand_gathered(&forms, &approvals, env).await?;
    let mut checked = compiled(
        analyzer,
        &trees,
        &others,
        expanded,
        Vec::new(),
        &written,
        By::Whole,
    );
    // Which rule concluded what of each form, a form the rules refused
    // among them: the rows of this compile, handed on with what it made.
    checked.origin = Origins::of(rules, rows);
    placed(&mut checked, written);
    Ok(checked)
}

/// The rules about syntax a document is checked by, beside those it defines
/// itself. A caller says which: there is no default, since a form of an
/// operator that a rule of the branch takes means nothing without the branch.
#[derive(Clone, Copy, Debug)]
pub enum StoredRules<'a> {
    /// Those the branch stores, which is how a document that is to be applied
    /// to it is checked.
    Of(&'a Branch),
    /// None: there is no branch yet, as in a formatter, or in an editor before
    /// its replica is open. A form that only a stored rule takes is refused as
    /// one that nothing says the meaning of.
    None,
}

impl<'a> From<&'a Branch> for StoredRules<'a> {
    fn from(branch: &'a Branch) -> Self {
        StoredRules::Of(branch)
    }
}

impl<'a> StoredRules<'a> {
    fn rules(self) -> SyntaxRules {
        match self {
            StoredRules::Of(branch) => branch.syntax_rules(),
            StoredRules::None => SyntaxRules::unstored(),
        }
    }

    fn approvals(self) -> Approvals<'a> {
        match self {
            StoredRules::Of(branch) => Approvals::of(branch),
            StoredRules::None => Approvals::default(),
        }
    }
}

/// Parse, analyze and compile `text`, by the definitions in force in
/// `analyzer`, and by the rules about syntax that `stored` says and that the
/// text defines. It changes no definition: what the document defines is in
/// force once its host says it is on the branch ([`Analyzer::applied`]).
///
/// A document with a refusal in it is refused whole: it compiles to nothing,
/// and defines nothing. To check it form by form, see [`check_forms`].
///
/// - A rule about syntax the text defines is a step of what it compiles to
///   ([`Step::Syntax`]), so applying the document stores it, and a replica
///   that pulls the branch uses it. A rule that the engine does not
///   evaluate, that has no stored form ([`stored`](super::stored())), or that
///   cannot be used beside the older rules the branch stores, is refused at
///   its form. A rule the branch holds already keeps its age, so a document
///   may be checked and applied again.
/// - A form is expanded by the rules of its operator on the branch, found by
///   the operator and fetched where this replica does not hold them, and by
///   those of the text. The operators of the text are looked up together, and
///   a text with none but Dialog's own looks up nothing. A form of the
///   text's own rules is no different: the branch does not hold them yet, or
///   holds them already.
/// - A rule of the branch that cannot be used takes no part. Each form whose
///   operator leads to it is warned of it, since what the form comes to may
///   lack what the rule says.
///
/// Two rules that conclude different forms of one form are warned of unless
/// the branch or the text approves them together ([`Approvals`]), which is
/// read once two do.
///
/// The rules are read at the revision the branch is at when it is called. The
/// error is a read that failed or the engine's: what is wrong with the
/// document is among the [`Checked::diagnostics`].
pub async fn check<'a, E: Reader>(
    analyzer: &Analyzer,
    stored: impl Into<StoredRules<'a>>,
    text: &str,
    env: &E,
) -> Result<Checked, Error> {
    check_whole(analyzer, stored.into(), parse_document(text), env).await
}

/// [`check`] of `trees`, forms already built rather than read from text: a
/// send a page's event posts, built from what the page read
/// (`dialog_html::Command::send`). What the page read is a value in the tree,
/// never text the reader reads again, so nothing it holds can end a word, open
/// a form or start a comment. A diagnostic says where by the way to its node
/// alone: there is no text.
pub async fn check_trees<'a, E: Reader>(
    analyzer: &Analyzer,
    stored: impl Into<StoredRules<'a>>,
    trees: Vec<Syntax>,
    env: &E,
) -> Result<Checked, Error> {
    let parsed = Parsed {
        trees,
        written: Written::default(),
        diagnostics: Vec::new(),
    };
    check_whole(analyzer, stored.into(), parsed, env).await
}

async fn check_whole<E: Reader>(
    analyzer: &Analyzer,
    from_branch: StoredRules<'_>,
    parsed: Parsed,
    env: &E,
) -> Result<Checked, Error> {
    let errs = |diagnostic: &Diagnostic| diagnostic.severity() == Severity::Error;
    if parsed.trees.is_empty() || parsed.diagnostics.iter().any(errs) {
        return Ok(check_parsed(analyzer, parsed));
    }
    let Own {
        others,
        rules: own,
        refused: said,
        written_any,
    } = Own::of(&parsed.trees, &BTreeSet::new());
    if !said.is_empty() {
        let said = said.into_iter().map(|(_, said)| said).collect();
        return Ok(refused(analyzer, said, parsed.written));
    }
    let expanded = Expansion::of(&parsed.trees, &others, &own, from_branch, env).await?;
    // Where no rule takes part the text is what the compiler says it is.
    if !written_any && expanded.by.0.lowered().is_empty() {
        let written = parsed.written.clone();
        let mut checked = check_parsed(analyzer, parsed);
        let mut said = expanded.said;
        said.append(&mut checked.diagnostics);
        checked.diagnostics = said;
        placed(&mut checked, written);
        return Ok(checked);
    }
    let Parsed { trees, written, .. } = parsed;
    let Expansion { forms, by, said } = expanded;
    let mut checked = compiled(analyzer, &trees, &others, forms, said, &written, By::Whole);
    checked.origin = Origins::of(by.0, by.1);
    if checked.refusals().next().is_none() {
        store(&mut checked, own);
    }
    placed(&mut checked, written);
    Ok(checked)
}

/// [`check`], form by form: a form that is refused, by whichever phase,
/// gives no tree, no step and no declaration, and every other form gives its
/// own. Each refusal says which form it is about, by its way and its place in
/// the text. What the document defines ([`Analyzer::applied`]) is what the
/// forms not refused do.
///
/// A rule about syntax that is refused defines nothing, so a form it alone
/// takes is refused after it. Of the several forms a rule makes of one, all
/// stand or none does.
///
/// A form the reader cannot read is no form: the forms after it are counted
/// from where it would have been.
pub async fn check_forms<'a, E: Reader>(
    analyzer: &Analyzer,
    stored: impl Into<StoredRules<'a>>,
    text: &str,
    env: &E,
) -> Result<Checked, Error> {
    let mut parsed = parse_document(text);
    // A rule refused is read as if it were not written, and so is one refused
    // because of it.
    let mut gone: BTreeSet<usize> = BTreeSet::new();
    let mut said: Vec<Diagnostic> = Vec::new();
    let (others, mut own, written_any) = loop {
        let own = Own::of(&parsed.trees, &gone);
        if own.refused.is_empty() {
            break (own.others, own.rules, own.written_any || !gone.is_empty());
        }
        for (at, refusal) in own.refused {
            gone.insert(at);
            said.push(refusal);
        }
    };
    let expanded = Expansion::of(&parsed.trees, &others, &own, stored.into(), env).await?;
    said.extend(expanded.said);
    if !written_any && expanded.by.0.lowered().is_empty() {
        let mut checked = check_forms_parsed(analyzer, &parsed, &BTreeSet::new());
        said.append(&mut checked.diagnostics);
        checked.diagnostics = said;
        placed(&mut checked, parsed.written);
        return Ok(checked);
    }
    let refused: BTreeSet<usize> = said.iter().filter_map(refused_at).collect();
    own.retain(|(at, _)| !refused.contains(at));
    let mut before = std::mem::take(&mut parsed.diagnostics);
    let Parsed { trees, written, .. } = parsed;
    let (forms, by) = (expanded.forms, expanded.by);
    let mut checked = compiled(analyzer, &trees, &others, forms, said, &written, By::Form);
    checked.origin = Origins::of(by.0, by.1);
    store(&mut checked, own);
    // What the reader said, and then each refusal in the order of the forms.
    checked
        .diagnostics
        .sort_by_key(|said| match refused_at(said) {
            Some(at) => (false, at),
            None => (true, 0),
        });
    before.append(&mut checked.diagnostics);
    checked.diagnostics = before;
    placed(&mut checked, written);
    Ok(checked)
}

/// The form a refusal is about.
fn refused_at(said: &Diagnostic) -> Option<usize> {
    match said.path.first() {
        Some(Segment::Item(at)) if said.severity() == Severity::Error => Some(*at),
        _ => None,
    }
}

/// Have `checked` store `own`, the rules about syntax the text defines, each
/// with its place.
fn store(checked: &mut Checked, own: Vec<(usize, SyntaxRule)>) {
    let mut stored = BTreeMap::new();
    for (at, rule) in own {
        // One rule written twice is stored once, where it is first written.
        match stored.get(rule.entity()) {
            Some(first) => checked.repeats.push((at, *first)),
            None => {
                stored.insert(rule.entity().clone(), at);
                checked.steps.push(Step::Syntax(Box::new(rule)));
                checked.step_forms.push(at);
            }
        }
    }
}

/// The rules about syntax a text defines, read as their author wrote them
/// first, so what is wrong with them is said in the author's words, and then
/// as they are stored.
struct Own {
    /// The places of the forms the rules may take.
    others: Vec<usize>,
    /// Each rule, with its place.
    rules: Vec<(usize, SyntaxRule)>,
    /// The forms refused, with their places. Where there is one, the rules
    /// are not all of them.
    refused: Vec<(usize, Diagnostic)>,
    /// Whether the text writes a rule about syntax at all.
    written_any: bool,
}

impl Own {
    /// Those of `trees`, read as if the forms `gone` were not written.
    fn of(trees: &[Syntax], gone: &BTreeSet<usize>) -> Own {
        let place: Vec<usize> = (0..trees.len()).filter(|at| !gone.contains(at)).collect();
        let standing: Vec<Syntax> = place.iter().map(|at| trees[*at].clone()).collect();
        let places =
            |of: Vec<usize>| -> Vec<usize> { of.into_iter().map(|at| place[at]).collect() };
        let Parted {
            rules: about,
            theirs,
            from,
            others,
        } = parted(&standing);
        let (about, from, others) = (places(about), places(from), places(others));
        let mut own = Own {
            others,
            rules: Vec::new(),
            refused: Vec::new(),
            written_any: !about.is_empty(),
        };
        if about.is_empty() {
            return own;
        }
        let refusal = |at: usize, error: Error| {
            let path = vec![Segment::Item(at)];
            (
                at,
                Diagnostic::refused(Some(trees[at].clone()), path, error),
            )
        };
        // As in [`check_written`]: only beside rules of the text can a form say, or
        // read, what the driver keeps for itself. A stored rule that would is
        // set aside.
        for at in &place {
            if let Some(name) = lower::owned(&trees[*at]) {
                own.refused.push(refusal(*at, Error::Reserved(name)));
            }
        }
        if !own.refused.is_empty() {
            return own;
        }
        if let Err(error) = rules_of(&theirs, &from) {
            let at = faulty(&theirs, &from, &about, &error);
            own.refused.push(refusal(at, error));
            return own;
        }
        let claims: Vec<Syntax> = standing
            .into_iter()
            .filter(|tree| tree.applies() == Some("claim"))
            .collect();
        for at in about {
            match stored(&trees[at], &claims) {
                Ok(rule) => own.rules.push((at, rule)),
                Err(error) => own.refused.push(refusal(at, error)),
            }
        }
        own
    }
}

/// What the forms of a text come to by the rules about syntax.
struct Expansion {
    /// What each form comes to.
    forms: Vec<Result<Expanded, Error>>,
    /// The rules, and what they concluded.
    by: (Arc<Rules>, Gathered),
    /// What is said of the rules that take no part: a refusal of one the text
    /// defines, and a warning of each form that leads to a stored one.
    said: Vec<Diagnostic>,
}

impl Expansion {
    /// Of the forms at `others` of `trees`, by the rules `own` and those of
    /// `from_branch`.
    async fn of<E: Reader>(
        trees: &[Syntax],
        others: &[usize],
        own: &[(usize, SyntaxRule)],
        from_branch: StoredRules<'_>,
        env: &E,
    ) -> Result<Expansion, Error> {
        let mut rules = from_branch.rules();
        rules
            .lay(own.iter().map(|(_, rule)| rule.clone()), env)
            .await
            .map_err(|error| Error::Read(error.to_string()))?;
        let forms: Vec<Syntax> = others.iter().map(|at| trees[*at].clone()).collect();
        let approvals = from_branch.approvals().beside(trees, &Kept::of(trees));
        let evaluated = evaluate(&forms, &mut rules, &approvals, env).await?;
        // Why a rule that was found takes no part.
        let aside = |rule: &Entity| {
            let of_branch = rules.set_aside().get(rule).map(ToString::to_string);
            of_branch.or_else(|| evaluated.refused.get(rule).cloned())
        };
        let mut said = Vec::new();
        for (at, rule) in own {
            if let Some(why) = aside(rule.entity()) {
                said.push(Diagnostic::refused(
                    Some(trees[*at].clone()),
                    vec![Segment::Item(*at)],
                    Error::Refused(as_stored(rule, why)),
                ));
            }
        }
        for (at, expanded) in others.iter().zip(&evaluated.forms) {
            let mut words = BTreeSet::new();
            applied(&trees[*at], &mut words);
            for form in expanded.iter().flat_map(|expanded| &expanded.forms) {
                applied(form, &mut words);
            }
            let found: BTreeSet<&Entity> =
                words.iter().flat_map(|word| rules.leads_to(word)).collect();
            for rule in found {
                let own = own.iter().any(|(_, own)| own.entity() == rule);
                if let Some(why) = aside(rule).filter(|_| !own) {
                    said.push(Diagnostic::warned(
                        Some(trees[*at].clone()),
                        vec![Segment::Item(*at)],
                        format!("the stored rule {rule} about this form takes no part: {why}"),
                    ));
                }
            }
        }
        Ok(Expansion {
            forms: evaluated.forms,
            by: evaluated.by,
            said,
        })
    }
}

/// `why` the rule `rule` of a text takes no part beside the stored ones, which
/// is said of it as it is stored. There its variables are numbered, so where
/// one is named the rule is quoted as it stands there: it is not what its
/// author wrote.
fn as_stored(rule: &SyntaxRule, why: String) -> String {
    let numbered = why
        .split('?')
        .skip(1)
        .any(|name| name.starts_with(|first: char| first.is_ascii_digit()));
    match form(rule).ok().filter(|_| numbered) {
        Some(form) => format!("stored, this rule is {form}, and of that: {why}"),
        None => why,
    }
}

/// The forms of a text, the rules about syntax told from the others.
struct Parted {
    /// The places of the rules about syntax.
    rules: Vec<usize>,
    /// The rules, with the claims of what they conclude and read.
    theirs: Vec<Syntax>,
    /// The place of each of `theirs`.
    from: Vec<usize>,
    /// The places of the other forms, without the claims of what the rules
    /// conclude, which are relations of forms and no part of what the text
    /// compiles to.
    others: Vec<usize>,
}

fn parted(trees: &[Syntax]) -> Parted {
    // Which forms are rules about syntax: those that say so themselves,
    // and then every rule that concludes what one of them reads.
    // A relation is what its claim keeps it under, whatever it is called.
    let kept = Kept::of(trees);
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
    Parted {
        rules: about.into_iter().collect(),
        theirs,
        from,
        others,
    }
}

/// The refusal of each of `trees` that names a relation the driver keeps for
/// itself.
fn owned(trees: &[Syntax]) -> Vec<Diagnostic> {
    let named = |(at, tree): (usize, &Syntax)| {
        let name = lower::owned(tree)?;
        let path = vec![Segment::Item(at)];
        let error = Error::Reserved(name);
        Some(Diagnostic::refused(Some(tree.clone()), path, error))
    };
    trees.iter().enumerate().filter_map(named).collect()
}

/// What a text refused with `diagnostics` compiles to: nothing.
fn refused(analyzer: &Analyzer, diagnostics: Vec<Diagnostic>, written: Written) -> Checked {
    let mut checked = compiler::check_trees(analyzer, Vec::new());
    checked.diagnostics = diagnostics;
    placed(&mut checked, written);
    checked
}

/// The rules `theirs` are. A refusal that names rules by their places names
/// them by their places in the text, `from`.
fn rules_of(theirs: &[Syntax], from: &[usize]) -> Result<Rules, Error> {
    Rules::of(theirs).map_err(|error| match error {
        Error::Together(places, rules, why) => {
            Error::Together(places.iter().map(|at| from[*at]).collect(), rules, why)
        }
        error => error,
    })
}

/// The place in the text of the rule that `error` is of, the refusal of the
/// rules `theirs`, which are at `from`: the last of those it names, and
/// otherwise the first of `about` that is refused alone.
fn faulty(theirs: &[Syntax], from: &[usize], about: &[usize], error: &Error) -> usize {
    if let Error::Together(places, ..) = error
        && let Some(last) = places.iter().max()
    {
        return *last;
    }
    let alone = |at: &&usize| {
        let with: Vec<Syntax> = (from.iter().zip(theirs))
            .filter(|(from, _)| *from == *at || !about.contains(from))
            .map(|(_, tree)| tree.clone())
            .collect();
        Rules::of(&with).is_err()
    };
    let found = about.iter().find(alone).or(about.first());
    found.copied().unwrap_or_default()
}

/// Whether a refusal refuses the text or its form alone.
#[derive(Clone, Copy, PartialEq, Eq)]
enum By {
    Whole,
    Form,
}

/// What the forms at `others` of `trees` compile to, each come to `expanded`,
/// with what is already said of the text.
fn compiled(
    analyzer: &Analyzer,
    trees: &[Syntax],
    others: &[usize],
    expanded: Vec<Result<Expanded, Error>>,
    mut said: Vec<Diagnostic>,
    written: &Written,
    by: By,
) -> Checked {
    // Every name an approval of two rules can be written by.
    let kept = Kept::of(trees);
    let approve: BTreeSet<String> = analyzer
        .relations()
        .kept_under(APPROVED_WITH)
        .into_iter()
        .map(|claim| claim.name.as_str())
        .chain(kept.named(APPROVED_WITH))
        .chain([APPROVED, APPROVED_WITH])
        .map(str::to_string)
        .collect();

    // What each form came to, with the form it came of and whether it
    // stands as written.
    let mut made = Vec::new();
    let mut origin: Vec<(usize, bool)> = Vec::new();
    for (at, expanded) in others.iter().zip(expanded) {
        let place = || vec![Segment::Item(*at)];
        match expanded {
            // A member approves two rules in their own words: a rule that
            // wrote it for them would approve what they have not seen.
            Ok(expanded)
                if (expanded.forms.iter()).any(|made| unwritten(made, &trees[*at], &approve)) =>
            {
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
    let parsed = Parsed {
        written: written.of_made(&origin),
        trees: made,
        diagnostics: Vec::new(),
    };
    let mut checked = match by {
        // A refusal refuses the text whole: nothing of it is compiled.
        By::Whole if refused => compiler::check_trees(analyzer, Vec::new()),
        By::Whole => check_parsed(analyzer, parsed),
        By::Form => by_form(analyzer, &parsed, &origin),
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
    for declaration in &mut checked.declarations {
        if let Declaration::Claim(claim) = declaration
            && let Some((from, _)) = origin.get(claim.source.index)
        {
            claim.source = DeclarationSource::new(*from, written);
        }
    }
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
    checked
}

/// [`check_forms`] of the forms the rules made, each of the form `origin`
/// says: where one of those made of a form is refused, so are the others.
fn by_form(analyzer: &Analyzer, made: &Parsed, origin: &[(usize, bool)]) -> Checked {
    let mut without = BTreeSet::new();
    loop {
        let checked = check_forms_parsed(analyzer, made, &without);
        let at = |made: &usize| origin.get(*made).map(|(from, _)| *from);
        let refused: BTreeSet<usize> = checked.refusals().filter_map(refused_at).collect();
        let of: BTreeSet<usize> = refused.iter().filter_map(at).collect();
        let beside: Vec<usize> = (0..origin.len())
            .filter(|made| !refused.contains(made) && !without.contains(made))
            .filter(|made| of.contains(&origin[*made].0))
            .collect();
        if beside.is_empty() {
            return checked;
        }
        without.extend(beside);
    }
}

/// Say where in the text each diagnostic of `checked` is, by `written`,
/// what the trees of the text leave out of it.
fn placed(checked: &mut Checked, written: Written) {
    checked.written = written;
    for diagnostic in &mut checked.diagnostics {
        diagnostic.span = diagnostic.place(&checked.written);
    }
}
