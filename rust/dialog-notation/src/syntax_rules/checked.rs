//! A text that both defines rules about syntax, as the engine evaluates
//! them, and uses them, checked as [`compiler::check`] checks a text of
//! core forms. See [`check_written`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use dialog_corpus::tree::APPROVED_WITH;
use dialog_corpus::{Entity, Value};
use dialog_query::definition::syntax::SyntaxRule;
use dialog_repository::{Branch, Stack, SyntaxRules};

use super::approval::{Approvals, named, unwritten};
use super::engine::{EITHER_PREMISE, Either, Expanded, Gathered, Rules};
use super::lower;
use super::names::Meanings;
use super::origin::Origins;
use super::spelling::Kept;
use super::stored::{applied, evaluate, misnamed, one_spelling, saying_names, stored_by};
use crate::check::{self as compiler, check_forms_parsed, check_parsed};
use crate::declare::{Declaration, DeclarationSource};
use crate::live::Reader;
use crate::phase;
use crate::phase::claim::{APPROVED, Claim, Relations, claimed};
use crate::phase::primitive::Definition;
use crate::syntax::{Said, WHILE};
use crate::view::policy::UI;
use crate::view::shape::{ShapeError, is_passed};
use crate::view::synced;
use crate::{
    Analyzer, Checked, Diagnostic, Error, Parsed, Query, Segment, Severity, Step, Syntax, Written,
    parse_document,
};

/// Parse and check `text`, which may define rules about syntax as the
/// engine evaluates them and use them, with the definitions `analyzer`
/// has been given. It gives what [`compiler::check`] gives for the text
/// with every form a rule takes written out as the core forms it stands
/// for.
///
/// 1. The rules about syntax of the text are told from its other forms.
///    A `concept` is the `deduce` it stands for. A `deduce` is one where
///    it names one of the notation's relations of syntax, `:syntax-…`, and where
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
/// Beside what the text compiles to, the rows of `:syntax-origin*` of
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
/// where the text approves them together, `(assert (deduce:A
/// :syntax-approved-with* deduce:B))`. A form a rule makes that approves two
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
    let mut parsed = parse_document(text);
    let marked = compiler::marked(&parsed);
    if !marked.is_empty() {
        return Ok(compiler::refused_marks(analyzer, parsed, marked));
    }
    let taken = crate::rule::take(&mut parsed);
    let Some(mut checked) = check_beside(analyzer, parsed, env).await? else {
        return Ok(compiler::check(analyzer, text));
    };
    checked.of_text(taken);
    Ok(checked)
}

/// What the forms of `parsed` come to by the rules about syntax among them:
/// nothing where there are none, or the reader refused the text.
async fn check_beside<E: Reader>(
    analyzer: &Analyzer,
    parsed: Parsed,
    env: &E,
) -> Result<Option<Checked>, Error> {
    let Parsed {
        trees,
        written,
        diagnostics,
    } = parsed;
    if diagnostics
        .iter()
        .any(|diagnostic| diagnostic.severity() == Severity::Error)
    {
        return Ok(None);
    }

    let Parted {
        rules: about,
        theirs,
        from,
        others,
    } = parted(&trees);
    if about.is_empty() {
        return Ok(None);
    }
    // A text that defines rules about syntax names none of the relations
    // the driver keeps for itself, in a rule or anywhere else: each form
    // that does is refused where it is written, and the text with it.
    let owned = owned(&trees);
    if !owned.is_empty() {
        return Ok(Some(refused(analyzer, owned, written)));
    }

    // Each says what its names mean, as it does where it is stored.
    let known = relations(analyzer, &trees);
    let theirs = theirs.iter().map(|tree| match tree.applies() {
        Some("concept") => Ok(tree.clone()),
        _ => saying_names(&one_spelling(tree)?, &known),
    });
    let theirs = theirs.collect::<Result<Vec<_>, _>>()?;
    let rules = rules_of(&theirs, &from)?;
    let mut said = left_out(analyzer, &trees, &about);
    said.extend((about.iter()).filter_map(|at| {
        let rule = one_spelling(&trees[*at]).ok()?;
        Some((*at, misnamed(&rule, &known)?))
    }));
    if !said.is_empty() {
        let said = said.into_iter().map(|(at, error)| {
            let path = vec![Segment::Item(at)];
            Diagnostic::refused(Some(trees[at].clone()), path, error)
        });
        return Ok(Some(refused(analyzer, said.collect(), written)));
    }
    let forms: Vec<Syntax> = others.iter().map(|at| trees[*at].clone()).collect();
    let approvals =
        (Approvals::default().beside(&trees, &Kept::of(&trees))).for_text(analyzer, &trees);
    let (expanded, rows) = match rules.expand_gathered(&forms, &approvals, env).await {
        // Said where the rule is written.
        Err(Error::Unsettled(rule, why)) => {
            let of = rules.told().iter().position(|told| *told == rule);
            let at = of.and_then(|of| about.get(of)).copied();
            let said = Diagnostic::refused(
                at.map(|at| trees[at].clone()),
                at.map(Segment::Item).into_iter().collect(),
                Error::Unsettled(rule, why),
            );
            return Ok(Some(refused(analyzer, vec![said], written)));
        }
        expanded => expanded?,
    };
    let mut checked = compiled(
        analyzer,
        &trees,
        &others,
        (&rules, expanded),
        Vec::new(),
        &written,
        By::Whole,
    );
    // Which rule concluded what of each form, a form the rules refused
    // among them: the rows of this compile, handed on with what it made.
    checked.origin = Origins::of(rules, rows);
    placed(&mut checked, written);
    Ok(Some(checked))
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

impl<'a> From<&'a Stack> for StoredRules<'a> {
    fn from(stack: &'a Stack) -> Self {
        StoredRules::Of(stack.primary())
    }
}

impl<'a> StoredRules<'a> {
    /// Read the rules `trees` lead to, as far as their templates say, so that
    /// a check after this one waits for that much less. What is wrong with
    /// them, and a failure, are the check's to say.
    pub(crate) async fn begin<E: Reader>(self, analyzer: &Analyzer, trees: &[Syntax], env: &E) {
        let mut words = BTreeSet::new();
        trees.iter().for_each(|tree| applied(tree, &mut words));
        let mut rules = self.rules().except(analyzer.words().builtins());
        if (rules.take(words.iter().map(String::as_str), env).await).is_ok() {
            super::ahead::reached(&mut rules, env).await;
        }
    }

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
    let (stored, parsed) = (stored.into(), parse_document(text));
    let marked = compiler::marked(&parsed);
    if !marked.is_empty() {
        return Ok(compiler::refused_marks(analyzer, parsed, marked));
    }
    check_drawn(analyzer, stored, parsed, env, By::Whole).await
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
    let stored = stored.into();
    check_drawn(analyzer, stored, parsed, env, By::Whole).await
}

/// `parsed` checked whole or form by form, as `by` says.
async fn check_as<E: Reader>(
    analyzer: &Analyzer,
    from_branch: StoredRules<'_>,
    parsed: Parsed,
    env: &E,
    by: By,
) -> Result<Checked, Error> {
    match by {
        By::Whole => check_whole(analyzer, from_branch, parsed, env).await,
        By::Form => check_by_form(analyzer, from_branch, parsed, env).await,
    }
}

/// What [`check_as`] makes of `parsed` by `analyzer`, and where it asks for a view
/// another program stored on the branch, by that view too
/// ([`crate::view::synced`]): a view is drawn by what its author wrote, which
/// a program that did not read it finds on the branch. A form that asks for
/// one that is not drawn is warned of, and is answered its value whole.
async fn check_drawn<E: Reader>(
    analyzer: &Analyzer,
    from_branch: StoredRules<'_>,
    mut parsed: Parsed,
    env: &E,
    by: By,
) -> Result<Checked, Error> {
    let taken = crate::rule::take(&mut parsed);
    let mut checked = check_taken(analyzer, from_branch, parsed, env, by).await?;
    checked.of_text(taken);
    Ok(checked)
}

/// [`check_drawn`], each rule among the forms read.
async fn check_taken<E: Reader>(
    analyzer: &Analyzer,
    from_branch: StoredRules<'_>,
    parsed: Parsed,
    env: &E,
    how: By,
) -> Result<Checked, Error> {
    let asks = |tree: &Syntax| !matches!(tree.applies(), Some("concept" | "retract" | "uninstall"));
    let StoredRules::Of(branch) = from_branch else {
        return check_as(analyzer, from_branch, parsed, env, how).await;
    };
    if analyzer.policies().of(UI).is_err() || !parsed.trees.iter().any(asks) {
        return check_as(analyzer, from_branch, parsed, env, how).await;
    }
    let mut checked = check_as(analyzer, from_branch, parsed.clone(), env, how).await?;
    let known = synced::known(analyzer, branch, &parsed.trees, &checked, env).await?;
    let Some(known) = known else {
        checked.views = synced::drawn(analyzer, &checked, Vec::new());
        return Ok(checked);
    };
    let mut by = analyzer;
    if let Some(with) = &known.analyzer {
        let by_view = check_as(with, from_branch, parsed, env, how).await?;
        // A view of a peer's refuses nothing the document said without it, but
        // a new one that would come to pass itself on: its author can act on
        // that. One the branch holds already is the peer's circle, not theirs.
        let circles = by_view.refusals().any(|refused| {
            let recursive = matches!(
                refused.refusal,
                Some(Error::Shape(ShapeError::Recursive { .. }))
            );
            match refused.path.first() {
                Some(Segment::Item(at)) if recursive => passes_on_anew(&checked, *at, &known.held),
                _ => false,
            }
        });
        if circles || by_view.refusals().count() <= checked.refusals().count() {
            checked = by_view;
            by = with;
        }
    }
    checked.views = synced::drawn(by, &checked, known.asked);
    for mut said in known.said {
        said.span = said.place(&checked.written);
        checked.diagnostics.push(said);
    }
    Ok(checked)
}

/// Whether the form `at` of `checked` is a view that passes another on and is
/// none of the rules `held`.
fn passes_on_anew(checked: &Checked, at: usize, held: &BTreeSet<Entity>) -> bool {
    let mut trees = checked.analyzed.iter().zip(&checked.analyzed_forms);
    let passes = trees.any(|(tree, form)| {
        let definition = (*form == at).then(|| Definition::read(tree).ok()).flatten();
        definition.is_some_and(|definition| {
            let mut facts = definition.assert.iter();
            facts.any(|fact| is_passed(&fact.is))
        })
    });
    let steps = checked.steps.iter().zip(&checked.step_forms);
    let of_form = steps.filter(|(_, form)| **form == at);
    let steps: Vec<Step> = of_form.map(|(step, _)| step.clone()).collect();
    passes && crate::relate::rules(&steps).any(|rule| !held.contains(&rule))
}

/// A tag is a call, but where no rule knows it the author needs the
/// spelling they used. Quoted forms are data. A surrounding macro takes
/// its arguments as written and can give a nested tag its own meaning.
fn unknown_tags(parsed: &Parsed, rules: &Rules) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();
    for (path, note) in &parsed.written.notes {
        let Some(tag) = note.tag() else {
            continue;
        };
        let Some((Segment::Item(at), rest)) = path.split_first() else {
            continue;
        };
        let Some(root) = parsed.trees.get(*at) else {
            continue;
        };
        if rules.takes(tag)
            || (0..rest.len()).any(|n| {
                phase::node_at(root, &rest[..n])
                    .and_then(Syntax::applies)
                    .is_some_and(|word| matches!(word, "quote" | "quasiquote") || rules.takes(word))
            })
        {
            continue;
        }
        if phase::node_at(root, rest).and_then(Syntax::applies) == Some(tag) {
            diagnostics.push(Diagnostic::refused(
                Some(root.clone()),
                path.clone(),
                Error::Refused(format!("no syntax rule defines the tag `#{tag}`")),
            ));
        }
    }
    diagnostics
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
        gone,
        facts,
        refused: said,
        written_any,
    } = Own::of(analyzer, &parsed.trees, &BTreeSet::new());
    if !said.is_empty() {
        let said = said.into_iter().map(|(_, said)| said).collect();
        return Ok(refused(analyzer, said, parsed.written));
    }
    let expanded = Expansion::of(
        analyzer,
        &parsed.trees,
        &others,
        (&own, gone),
        from_branch,
        env,
    )
    .await?;
    let unknown = unknown_tags(&parsed, &expanded.by.0);
    if !unknown.is_empty() {
        return Ok(refused(analyzer, unknown, parsed.written));
    }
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
    let mut checked = compiled(
        analyzer,
        &trees,
        &others,
        (&by.0, forms),
        said,
        &written,
        By::Whole,
    );
    checked.origin = Origins::of(by.0, by.1);
    if checked.refusals().next().is_none() {
        store(&mut checked, own, facts);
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
    let (stored, mut parsed) = (stored.into(), parse_document(text));
    let marked = compiler::marked(&parsed);
    let gone: BTreeSet<usize> = marked.iter().map(|(at, _)| *at).collect();
    // The others are read as if these were not written.
    for at in &gone {
        parsed.trees[*at] = Syntax::Blank;
    }
    let mut checked = check_drawn(analyzer, stored, parsed, env, By::Form).await?;
    let left_out = |said: &Diagnostic| matches!(said.path.first(), Some(Segment::Item(at)) if gone.contains(at));
    checked.diagnostics.retain(|said| !left_out(said));
    for (at, said) in marked {
        checked.say(said, at);
    }
    Ok(checked)
}

async fn check_by_form<E: Reader>(
    analyzer: &Analyzer,
    stored: StoredRules<'_>,
    mut parsed: Parsed,
    env: &E,
) -> Result<Checked, Error> {
    // A rule refused is read as if it were not written, and so is one refused
    // because of it.
    let mut gone: BTreeSet<usize> = BTreeSet::new();
    let mut said: Vec<Diagnostic> = Vec::new();
    let (others, mut own, uninstalled, mut facts, written_any) = loop {
        let own = Own::of(analyzer, &parsed.trees, &gone);
        if own.refused.is_empty() {
            let written_any = own.written_any || !gone.is_empty();
            break (own.others, own.rules, own.gone, own.facts, written_any);
        }
        for (at, refusal) in own.refused {
            gone.insert(at);
            said.push(refusal);
        }
    };
    let expanded = Expansion::of(
        analyzer,
        &parsed.trees,
        &others,
        (&own, uninstalled),
        stored,
        env,
    )
    .await?;
    let unknown = unknown_tags(&parsed, &expanded.by.0);
    gone.extend(unknown.iter().filter_map(refused_at));
    said.extend(unknown);
    said.extend(expanded.said);
    if !written_any && expanded.by.0.lowered().is_empty() {
        let mut checked = check_forms_parsed(analyzer, &parsed, &gone);
        said.append(&mut checked.diagnostics);
        checked.diagnostics = said;
        placed(&mut checked, parsed.written);
        return Ok(checked);
    }
    let refused: BTreeSet<usize> = said.iter().filter_map(refused_at).collect();
    own.retain(|(at, _)| !refused.contains(at));
    facts.retain(|(at, _)| !refused.contains(at));
    let mut before = std::mem::take(&mut parsed.diagnostics);
    let Parsed { trees, written, .. } = parsed;
    // Keep the expansion paired with its source index when a tag
    // refusal has already ruled out that form.
    let by = expanded.by;
    let (others, forms) = if gone.is_empty() {
        (others, expanded.forms)
    } else {
        others
            .into_iter()
            .zip(expanded.forms)
            .filter(|(at, _)| !gone.contains(at))
            .unzip()
    };
    let mut checked = compiled(
        analyzer,
        &trees,
        &others,
        (&by.0, forms),
        said,
        &written,
        By::Form,
    );
    checked.origin = Origins::of(by.0, by.1);
    store(&mut checked, own, facts);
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

/// Have `checked` store `own`, the rules about syntax the text defines, and
/// `facts`, what is said of them, each with its place.
fn store(checked: &mut Checked, own: Vec<(usize, SyntaxRule)>, facts: Vec<(usize, Step)>) {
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
    for (at, fact) in facts {
        checked.steps.push(fact);
        checked.step_forms.push(at);
    }
}

/// The steps and the refusals of a document, each with the place of its form.
type Placed = (Vec<(usize, Step)>, Vec<(usize, Diagnostic)>);

/// The facts said of `rules`, the rules about syntax of the text `trees`,
/// `@key value` among a rule's parts, each about the entity its rule is stored
/// under; and a refusal of each that cannot be written, with its place.
/// `beside` are the other forms of the text, which may claim a key or derive
/// its relation.
fn said_of(
    analyzer: &Analyzer,
    trees: &[Syntax],
    beside: &[Syntax],
    rules: &[(usize, SyntaxRule)],
) -> Placed {
    let mut relations = BTreeMap::new();
    let mut defined = BTreeMap::new();
    for (at, rule) in rules {
        if let Syntax::Said(_, said) = &trees[*at] {
            relations.insert(*at, said.clone());
            defined.insert(*at, BTreeSet::from([rule.entity().clone()]));
        }
    }
    if relations.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let mut judge = analyzer.clone();
    judge.analyze_forms(beside);
    // A rule about syntax is no claim, so none is stored under a name said here.
    let (claims, without) = (BTreeMap::new(), BTreeSet::new());
    let (facts, refused) = crate::relate::relate(&relations, &defined, &claims, &without, &judge);
    let refused = refused
        .into_iter()
        .filter_map(|said| Some((refused_at(&said)?, said)))
        .collect();
    (facts, refused)
}

/// The rules about syntax a text defines, read as their author wrote them
/// first, so what is wrong with them is said in the author's words, and then
/// as they are stored.
struct Own {
    /// The places of the forms the rules may take.
    others: Vec<usize>,
    /// Each rule, with its place.
    rules: Vec<(usize, SyntaxRule)>,
    /// The definitions the text uninstalls and does not write, so that
    /// no form of it is expanded by one.
    gone: BTreeSet<Entity>,
    /// What is said of the rules, each fact with the place of its rule.
    facts: Vec<(usize, Step)>,
    /// The forms refused, with their places. Where there is one, the rules
    /// are not all of them.
    refused: Vec<(usize, Diagnostic)>,
    /// Whether the text writes a rule about syntax at all.
    written_any: bool,
}

/// Each `(uninstall ENTITY)` of `trees`, with its place.
fn uninstalls(trees: &[Syntax]) -> impl Iterator<Item = (usize, &Entity)> {
    trees.iter().enumerate().filter_map(|(at, tree)| {
        let operand = tree.operand()?;
        match (tree.applies(), operand.items.as_slice()) {
            (Some(phase::document::UNINSTALL), [Syntax::Constant(Value::Entity(of))]) => {
                Some((at, of))
            }
            _ => None,
        }
    })
}

/// The definitions the forms at `place` of `trees` uninstall.
fn uninstalled(place: &[usize], trees: &[Syntax]) -> BTreeSet<Entity> {
    (uninstalls(trees).filter(|(at, _)| place.contains(at)))
        .map(|(_, of)| of.clone())
        .collect()
}

/// Why no rule of a text is for a word a host's display macro expands.
const OF_A_HOST: &str = "a display expands this word itself, and would take every form of it \
                         before the rule: write the rule for a word of your own";

impl Own {
    /// Those of `trees`, read as if the forms `gone` were not written.
    fn of(analyzer: &Analyzer, trees: &[Syntax], gone: &BTreeSet<usize>) -> Own {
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
            gone: uninstalled(&place, trees),
            facts: Vec::new(),
            refused: Vec::new(),
            written_any: !about.is_empty(),
        };
        if about.is_empty() {
            return own;
        }
        let refusal = |at: usize, error: Error| {
            let mut path = vec![Segment::Item(at)];
            if matches!(error, Error::NameWithin(_)) {
                let name = phase::expand::named(trees[at].bare())
                    .or_else(|| lower::template_named(&trees[at]))
                    .and_then(|name| trees[at].locate(name));
                path.extend(name.unwrap_or_default());
            }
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
        // What a template names that no document may, no use of its rule
        // could write.
        for at in &about {
            if let Some((_, name)) = phase::document::reserved(trees[*at].bare())
                && lower::owned(&trees[*at]).is_none()
            {
                own.refused.push(refusal(*at, Error::Reserved(name)));
            }
        }
        if !own.refused.is_empty() {
            return own;
        }
        // Each is read in the one spelling it is stored in, so every spelling
        // is taken or refused alike.
        let mut theirs = theirs;
        for (at, tree) in from.iter().zip(&mut theirs) {
            if about.contains(at) {
                let spelled = match phase::fold::misspelled(tree) {
                    Some(error) => Err(error),
                    None => phase::fold::as_stored(tree),
                };
                match spelled.and_then(|tree| one_spelling(&tree)) {
                    Ok(rule) => *tree = rule,
                    Err(error) => own.refused.push(refusal(*at, error)),
                }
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
        own.refused.extend(
            left_out(analyzer, trees, &about)
                .into_iter()
                .map(|(at, error)| refusal(at, error)),
        );
        if !own.refused.is_empty() {
            return own;
        }
        let known = relations(analyzer, &standing);
        let claims: Vec<Syntax> = standing
            .into_iter()
            .filter(|tree| tree.applies() == Some("concept"))
            .collect();
        let beside: Vec<Syntax> = (place.iter().filter(|at| !about.contains(at)))
            .map(|at| trees[*at].bare().clone())
            .collect();
        let rules = (from.iter().zip(&theirs)).filter(|(at, _)| about.contains(at));
        for (&at, rule) in rules {
            if let Some(error) = misnamed(rule, &known) {
                own.refused.push(refusal(at, error));
                continue;
            }
            match stored_by(rule, &claims, &known) {
                Ok(rule) => {
                    let taken = (analyzer.words().builtins())
                        .find(|word| rule.operators().contains(*word))
                        .map(|word| Error::Builtin(word.to_string(), OF_A_HOST.into()));
                    match taken {
                        Some(error) => own.refused.push(refusal(at, error)),
                        None => own.rules.push((at, rule)),
                    }
                }
                Err(error) => own.refused.push(refusal(at, error)),
            }
        }
        for (_, rule) in &own.rules {
            own.gone.remove(rule.entity());
        }
        let (facts, refused) = said_of(analyzer, trees, &beside, &own.rules);
        own.facts = facts;
        own.refused.extend(refused);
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
    /// `from_branch`, less the ones `gone`, which the text uninstalls.
    async fn of<E: Reader>(
        analyzer: &Analyzer,
        trees: &[Syntax],
        others: &[usize],
        (own, gone): (&[(usize, SyntaxRule)], BTreeSet<Entity>),
        from_branch: StoredRules<'_>,
        env: &E,
    ) -> Result<Expansion, Error> {
        let own: Vec<_> = (own.iter())
            .filter(|(_, rule)| !gone.contains(rule.entity()))
            .collect();
        let rules = from_branch.rules().except(analyzer.words().builtins());
        let mut rules = rules.without(gone);
        rules
            .lay(own.iter().map(|(_, rule)| rule.clone()), env)
            .await
            .map_err(|error| Error::Read(error.to_string()))?;
        let forms: Vec<Syntax> = others.iter().map(|at| trees[*at].clone()).collect();
        let approvals =
            (from_branch.approvals().beside(trees, &Kept::of(trees))).for_text(analyzer, trees);
        let evaluated = evaluate(&forms, &mut rules, &approvals, env).await?;
        // Why a rule that was found takes no part.
        let aside = |rule: &Entity| {
            let of_branch = rules.set_aside().get(rule).map(ToString::to_string);
            of_branch.or_else(|| evaluated.refused.get(rule).cloned())
        };
        // A stored rule that leaves out a key its claim now says is always
        // there still means what it says, so it takes part, and the forms
        // it may take say so.
        let marked: Vec<_> = (evaluated.by.0.lowered().iter())
            .filter(|rule| !rule.marks.is_empty())
            .collect();
        let relations = (!marked.is_empty()).then(|| {
            let mut known = relations(analyzer, trees);
            let every = evaluated.by.0.meanings().every();
            every.for_each(|claim| known.declare(claim));
            known
        });
        let mut said = Vec::new();
        for (at, rule) in &own {
            if let Some(why) = aside(rule.entity()) {
                said.push(Diagnostic::refused(
                    Some(trees[*at].clone()),
                    vec![Segment::Item(*at)],
                    Error::Refused(why),
                ));
            }
        }
        for (at, expanded) in others.iter().zip(&evaluated.forms) {
            let mut words = BTreeSet::new();
            applied(&trees[*at], &mut words);
            for form in expanded.iter().flat_map(|expanded| &expanded.forms) {
                applied(form, &mut words);
            }
            for rule in &marked {
                let Some(relations) = &relations else {
                    continue;
                };
                if !rule.words.iter().any(|word| words.contains(word)) {
                    continue;
                }
                for why in rule
                    .marks
                    .iter()
                    .filter_map(|mark| mark.check(relations).err())
                {
                    said.push(Diagnostic::warned(
                        Some(trees[*at].clone()),
                        vec![Segment::Item(*at)],
                        format!("of a stored rule about this form: {why}"),
                    ));
                }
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

/// The relations known where the text `trees` is read: those `analyzer`
/// has been given, and those the text claims.
pub(crate) fn relations(analyzer: &Analyzer, trees: &[Syntax]) -> Relations {
    let mut relations = analyzer.relations().clone();
    trees
        .iter()
        .filter(|tree| tree.applies() == Some("concept"))
        // One misspelled is refused where it is read as the document's.
        .filter_map(|tree| Claim::marked(tree).ok())
        .for_each(|(claim, _)| relations.declare(claim));
    relations
}

/// What is refused of the rules about syntax at `about` in the text whose
/// forms are `trees`, each with its place: that one leaves out, where the
/// form gives nothing for it, a key whose claim says it is always there, or
/// that it writes a rule with a name among its parts, one in the retired
/// short form of `deduce`, or a select of a fact with conditions after it,
/// each of which would refuse every use of it.
fn left_out(analyzer: &Analyzer, trees: &[Syntax], about: &[usize]) -> Vec<(usize, Error)> {
    let named: Vec<(usize, Error)> = about
        .iter()
        .filter_map(|at| {
            let name = lower::template_named(trees.get(*at)?)?;
            Some((*at, Error::NameWithin(name.to_string())))
        })
        .collect();
    if !named.is_empty() {
        return named;
    }
    let retired: Vec<(usize, Error)> = about
        .iter()
        .filter_map(|at| Some((*at, lower::template_retired(trees.get(*at)?)?)))
        .collect();
    if !retired.is_empty() {
        return retired;
    }
    let headless: Vec<(usize, Error)> = about
        .iter()
        .filter_map(|at| Some((*at, lower::template_headless(trees.get(*at)?)?)))
        .collect();
    if !headless.is_empty() {
        return headless;
    }
    let several: Vec<(usize, Error)> = about
        .iter()
        .filter_map(|at| Some((*at, lower::template_unless(trees.get(*at)?)?)))
        .collect();
    if !several.is_empty() {
        return several;
    }
    let mut marked = Vec::new();
    let mut words = None;
    for at in about {
        // Read again only where the rule says that something may be missing.
        let Some(tree) = trees
            .get(*at)
            .filter(|tree| tree.to_string().contains("(option "))
        else {
            continue;
        };
        let words = words.get_or_insert_with(phase::Words::new);
        if let Ok(read) = lower::read(tree, words) {
            marked.extend(read.marks().into_iter().map(|mark| (*at, mark)));
        }
    }
    if marked.is_empty() {
        return Vec::new();
    }
    let relations = relations(analyzer, trees);
    let refused = marked.into_iter().filter_map(|(at, mark)| {
        let why = mark.check(&relations).err()?;
        Some((at, Error::Collected(why)))
    });
    refused.collect()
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
    let prelude = phase::Words::new();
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
    // By the name with no star: a claim is of both its names.
    let of = |part: fn(&lower::Said) -> &Vec<String>| -> BTreeSet<&str> {
        about
            .iter()
            .flat_map(|at| said[*at].iter().flat_map(part))
            .map(|relation| relation.trim_end_matches('*'))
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
        let claims = (tree.applies() == Some("concept"))
            .then(|| claimed(tree))
            .flatten()
            .map(|relation| relation.trim_end_matches('*'));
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
/// with what is already said of the text. `rules` made what they come to, and
/// what a name in it means is what the author of the rule that wrote it claims.
fn compiled(
    analyzer: &Analyzer,
    trees: &[Syntax],
    others: &[usize],
    (rules, expanded): (&Rules, Vec<Result<Expanded, Error>>),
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
        // One claimed inside a form that a rule takes is a name of it too.
        .chain(trees.iter().flat_map(named))
        .collect();

    // The names the rules wrote that mean another relation than the text says.
    let meanings = rules.meanings();
    let known = (!meanings.is_empty()).then(|| relations(analyzer, trees));
    let mut used = BTreeSet::new();
    let mut place_names = |form: &Syntax| match &known {
        Some(known) => meanings.placed(form, known, &mut used),
        None => form.clone(),
    };

    // What each form came to, with the form it came of and whether it
    // stands as written.
    let mut made = Vec::new();
    let mut origin: Vec<(usize, bool)> = Vec::new();
    // How many relations the text says of each.
    let mut of_text: Vec<usize> = Vec::new();
    let words = analyzer.words();
    // Which of `made` are one form, by their places there.
    let mut either: Vec<Either> = Vec::new();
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
                // What is said of a form is no part of what the rules are
                // given: it is said of what the form came to.
                let bare = trees[*at].bare();
                let as_written = expanded.forms.as_slice() == std::slice::from_ref(bare);
                // What the text says of each form it came to.
                let about = match &trees[*at] {
                    Syntax::Said(_, about) if !as_written => {
                        match about_each(&expanded.forms, about, words) {
                            Ok(about) => about,
                            Err((relation, error)) => {
                                said.push(Diagnostic::refused(
                                    Some(trees[*at].clone()),
                                    vec![Segment::Item(*at), Segment::Said(relation, 0)],
                                    error,
                                ));
                                continue;
                            }
                        }
                    }
                    _ => vec![&[] as &[Said]; expanded.forms.len()],
                };
                let from = made.len();
                either.extend(expanded.either.into_iter().map(|one| Either {
                    places: one.places.iter().map(|at| from + at).collect(),
                    read: place_names(&one.read),
                    ..one
                }));
                for (nth, form) in expanded.forms.into_iter().enumerate() {
                    let headless = (!as_written)
                        .then(|| {
                            phase::answer::written_headless(&form).or_else(|| {
                                let words = rules.words_of(&expanded.through);
                                phase::negated::written(&form, bare, &words)
                            })
                        })
                        .flatten();
                    if let Some(error) = headless {
                        said.push(Diagnostic::refused(
                            Some(trees[*at].clone()),
                            place(),
                            error,
                        ));
                        continue;
                    }
                    let form = if as_written {
                        trees[*at].clone()
                    } else if let Some(name) = phase::expand::named(&form) {
                        // A rule an earlier release or a peer stored may
                        // still write it, and who uses the rule can't mend it.
                        said.push(Diagnostic::warned(
                            Some(trees[*at].clone()),
                            place(),
                            format!(
                                "the rule about syntax that this form is expanded by writes `:name \
                                 {name}` in the rule it gives, where it says nothing: that rule \
                                 has no name"
                            ),
                        ));
                        phase::expand::unnamed(&form)
                    } else {
                        form
                    };
                    let form = also_said(form, about[nth]);
                    of_text.push(about[nth].len());
                    origin.push((*at, as_written));
                    made.push(place_names(&form));
                }
            }
            Err(error) => {
                let mut refused = Diagnostic::refused(Some(trees[*at].clone()), place(), error);
                crate::meant::advise_rules(&mut refused, rules);
                said.push(refused);
            }
        }
    }
    let refused = said
        .iter()
        .any(|diagnostic| diagnostic.severity() == Severity::Error);
    let parsed = Parsed {
        written: written.of_made(&origin),
        trees: made.clone(),
        diagnostics: Vec::new(),
    };
    let beside = (!used.is_empty()).then(|| analyzer.beside(meanings.claims(&used)));
    let analyzer = beside.as_ref().unwrap_or(analyzer);
    let mut checked = match by {
        // A refusal refuses the text whole: nothing of it is compiled.
        By::Whole if refused => compiler::check_trees(analyzer, Vec::new()),
        By::Whole if either.is_empty() => check_parsed(analyzer, parsed),
        By::Form if either.is_empty() => by_form(analyzer, &parsed, &origin, BTreeSet::new()),
        _ => with_either(analyzer, &parsed, &origin, either, by),
    };

    // What the compiler said of a form the rules made is said of the
    // form it was made of: a way into a form that stands as written is
    // a way into the text, and a way into one a rule made ends at the
    // part its author wrote ([`written_part`]).
    let written_at = |at: &mut usize| {
        if let Some((from, _)) = origin.get(*at) {
            *at = *from;
        }
    };
    checked.step_forms.iter_mut().for_each(written_at);
    if let Some(sources) = &mut checked.sources {
        Arc::make_mut(sources).of_made(&origin);
    }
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
        crate::meant::advise_rules(diagnostic, rules);
        let Some(Segment::Item(at)) = diagnostic.path.first().cloned() else {
            continue;
        };
        if let Some((from, as_written)) = origin.get(at) {
            // What the text says of the form is said first ([`also_said`]).
            let by_text = matches!(diagnostic.path.get(1),
                Some(Segment::Said(relation, _)) if *relation < of_text[at]);
            if !as_written && !by_text {
                let part =
                    written_part(&trees[*from], &made[at], &diagnostic.path[1..], diagnostic);
                diagnostic.path.truncate(1);
                diagnostic.path.extend(part);
            }
            if !as_written {
                diagnostic.span = None;
            }
            diagnostic.path[0] = Segment::Item(*from);
            // The compiler sees only a call, sometimes in a value handed
            // through another macro. Recover the tag at its original place
            // only for the refusal of that exact call.
            if let Some(error @ Error::Refused(_)) = &diagnostic.refusal {
                let root = &trees[*from];
                for (path, note) in written.notes.range(vec![Segment::Item(*from)]..) {
                    if path.first() != diagnostic.path.first() {
                        break;
                    }
                    let Some(tag) = note.tag() else {
                        continue;
                    };
                    if let Some(call) = phase::node_at(root, &path[1..])
                        && call.applies() == Some(tag)
                        && *error == crate::primitive::not_a_term(call)
                    {
                        let why = if rules.takes(tag) {
                            format!("no syntax rule matches the tag `#{tag}` with these arguments")
                        } else {
                            format!("no syntax rule defines the tag `#{tag}`")
                        };
                        *diagnostic = Diagnostic::refused(
                            Some(root.clone()),
                            path.clone(),
                            Error::Refused(why),
                        );
                        break;
                    }
                }
            }
        }
    }
    // Several forms may be made of one, and what is said alike of two is
    // said once.
    for diagnostic in std::mem::take(&mut checked.diagnostics) {
        let alike = |held: &Diagnostic| {
            held.path == diagnostic.path
                && held.message == diagnostic.message
                && held.severity() == diagnostic.severity()
        };
        if !said.iter().any(alike) {
            said.push(diagnostic);
        }
    }
    if let Some(known) = &known {
        for diagnostic in &mut said {
            told(diagnostic, meanings, known);
        }
        shown(&mut checked, meanings);
    }
    checked.diagnostics = said;
    let by_rules = made.into_iter().zip(&origin);
    checked.made = by_rules
        .filter_map(|(form, (_, as_written))| (!as_written).then_some(form))
        .collect();
    checked
}

/// What `checked` gives of the text for one to read, each name as it is written:
/// its trees, and the facts the rows of its queries are said as.
fn shown(checked: &mut Checked, meanings: &Meanings) {
    for tree in &mut checked.analyzed {
        *tree = meanings.shown(tree);
    }
    for declared in &mut checked.declarations {
        if let Declaration::Concept(concept) = declared {
            concept.name = meanings.written(&concept.name);
        }
    }
    for step in &mut checked.steps {
        match step {
            Step::Query(query) => {
                for (relation, value) in &mut query.said {
                    *relation = meanings.written(relation);
                    *value = meanings.shown(value);
                }
                for name in query.names.values_mut() {
                    *name = meanings.written(name);
                }
            }
            Step::Subscribed(subscription) => {
                if let Some(relation) = &mut subscription.said {
                    *relation = meanings.written(relation);
                }
            }
            _ => {}
        }
    }
}

/// `said` as an author is told it: each name as it is written, and not as it
/// is marked with what `meanings` say.
fn told(said: &mut Diagnostic, meanings: &Meanings, relations: &Relations) {
    said.form = said.form.as_ref().map(|form| meanings.shown(form));
    if let Some(Error::Posted(name, _)) = &said.refusal {
        let error = Error::Posted(
            format!(":{}", meanings.written(name.trim_start_matches(':'))),
            meanings.claims_of(name),
        );
        said.message = error.to_string();
        said.refusal = Some(error);
        return;
    }
    let message = meanings.told(&said.message, relations);
    if message == said.message {
        return;
    }
    said.message = message;
    let tell = |text: &str| meanings.told(text, relations);
    said.refusal = said.refusal.take().map(|error| error.said(&tell));
}

/// [`compiled`] of the forms `made`, of which `either` says which are one
/// form with a premise that means either of several. What is refused of one
/// refuses the text, or `by` form that form alone, with all made of it.
fn with_either(
    analyzer: &Analyzer,
    made: &Parsed,
    origin: &[(usize, bool)],
    either: Vec<Either>,
    by: By,
) -> Checked {
    let selects = |one: &Either| one.read.applies() == Some("select");
    let (selects, parted): (Vec<Either>, Vec<Either>) = either.into_iter().partition(selects);
    let several = as_one_rule(analyzer, &made.trees, &parted);
    let from = |made: usize| origin.get(made).map(|(from, _)| *from);
    let mut without: BTreeSet<usize> = BTreeSet::new();
    let mut told: Vec<Diagnostic> = Vec::new();
    loop {
        let mut checked = match by {
            By::Whole => check_parsed(analyzer, made.clone()),
            By::Form => by_form(analyzer, made, origin, without.clone()),
        };
        one_shape(&mut checked, &parted);
        // A form is refused once, by what is said of it as it stands.
        let refused = checked.refusals().filter_map(refused_at);
        let gone: BTreeSet<usize> = refused.chain(without.clone()).filter_map(from).collect();
        let stands = |made: usize| from(made).is_some_and(|from| !gone.contains(&from));
        let mut failed: Vec<Diagnostic> = several
            .iter()
            .filter(|said| refused_at(said).is_some_and(stands))
            .cloned()
            .collect();
        let whole = matches!(by, By::Whole);
        if failed.is_empty() && !(whole && !gone.is_empty()) {
            let standing = selects.iter().filter(|one| {
                let first = one.places.first();
                first.is_some_and(|at| stands(*at))
            });
            failed = joined(&mut checked, standing.cloned().collect());
        }
        if failed.is_empty() || whole {
            if !failed.is_empty() {
                nothing(&mut checked);
            }
            checked.diagnostics.extend(told.into_iter().chain(failed));
            return checked;
        }
        // Read again without them, so that what uses one is refused too.
        let out: BTreeSet<usize> = failed
            .iter()
            .filter_map(refused_at)
            .filter_map(from)
            .collect();
        without.extend((0..origin.len()).filter(|made| out.contains(&origin[*made].0)));
        told.extend(failed);
    }
}

/// Make one query of the selects each of `either` is, by their places among
/// the forms `checked` was compiled from ([`Query::either`]).
///
/// A select written again is compiled once and repeats the first, so one of
/// a group may stand for a select outside it, and the other way round: each
/// is given a step of its own where the two no longer answer alike.
///
/// Gives the refusal of each that cannot be one query.
fn joined(checked: &mut Checked, either: Vec<Either>) -> Vec<Diagnostic> {
    let mut failed = Vec::new();
    if either.is_empty() {
        return failed;
    }
    let mut asked: BTreeMap<usize, Query> = BTreeMap::new();
    for (step, at) in checked.steps.iter().zip(&checked.step_forms) {
        if let Step::Query(query) = step {
            asked.insert(*at, (**query).clone());
        }
    }
    let first: BTreeMap<usize, usize> = checked.repeats.iter().copied().collect();
    let query = |at: usize| asked.get(first.get(&at).unwrap_or(&at)).cloned();
    let grouped: BTreeSet<usize> = either
        .iter()
        .flat_map(|one| one.places.iter().copied())
        .collect();

    let mut steps: Vec<(usize, Step)> = Vec::new();
    let mut repeats: Vec<(usize, usize)> = Vec::new();
    for (step, at) in std::mem::take(&mut checked.steps)
        .into_iter()
        .zip(std::mem::take(&mut checked.step_forms))
    {
        if !(grouped.contains(&at) && matches!(step, Step::Query(_))) {
            steps.push((at, step));
        }
    }
    // A select on its own that repeats one of a group: the first of them
    // asks, and the others repeat it.
    let mut alone: BTreeMap<usize, usize> = BTreeMap::new();
    for (again, first) in std::mem::take(&mut checked.repeats) {
        match (grouped.contains(&again), grouped.contains(&first)) {
            (true, _) => {}
            (false, false) => repeats.push((again, first)),
            (false, true) => match (alone.get(&first), query(first)) {
                (Some(held), _) => repeats.push((again, *held)),
                (None, Some(query)) => {
                    alone.insert(first, again);
                    steps.push((again, Step::Query(Box::new(query))));
                }
                (None, None) => repeats.push((again, first)),
            },
        }
    }
    let mut held: BTreeMap<Option<(String, String)>, usize> = BTreeMap::new();
    for Either { places: group, .. } in either {
        let Some(at) = group.first().copied() else {
            continue;
        };
        let queries: Option<Vec<Query>> = group.iter().map(|at| query(*at)).collect();
        let one = queries
            .ok_or_else(|| {
                Error::Unsupported(
                    "a select has a premise that means either of several forms, and with one \
                     of them it is no query of facts"
                        .into(),
                )
            })
            .and_then(Query::either);
        match one {
            Ok(one) => match held.get(&one.derives) {
                Some(first) => repeats.push((at, *first)),
                None => {
                    held.insert(one.derives.clone(), at);
                    steps.push((at, Step::Query(Box::new(one))));
                }
            },
            Err(error) => {
                let path = vec![Segment::Item(at)];
                failed.push(Diagnostic::refused(None, path, error));
            }
        }
    }
    // The steps of a text are in the order of its forms.
    steps.sort_by_key(|(at, _)| *at);
    (checked.step_forms, checked.steps) = steps.into_iter().unzip();
    checked.repeats = repeats;
    failed
}

/// Leave nothing of `checked` to apply: a refusal refuses the text whole.
fn nothing(checked: &mut Checked) {
    checked.steps.clear();
    checked.step_forms.clear();
    checked.analyzed.clear();
    checked.analyzed_forms.clear();
    checked.repeats.clear();
    checked.landing = Default::default();
}

/// What is refused of a rule with a premise that means either of several
/// forms, and of none of the rules it is `parted` into: that it gives a
/// relation of one value several for one subject, each from an expansion
/// that gives one.
///
/// It is what the notation says of the rule as its author wrote it, with
/// such a premise a read of a relation of many values. `made` are the forms
/// of the text, so the rule is read beside every claim of it.
fn as_one_rule(analyzer: &Analyzer, made: &[Syntax], parted: &[Either]) -> Vec<Diagnostic> {
    // Only a rule that deduces has such a check.
    let deduces = |one: &&Either| {
        let word = one.read.applies();
        !matches!(word, Some("induce" | phase::document::EFFECT))
    };
    let asked: Vec<&Either> = parted.iter().filter(deduces).collect();
    if asked.is_empty() {
        return Vec::new();
    }
    // Each is one rule here, after the other forms of the text.
    let gone: BTreeSet<usize> = asked.iter().flat_map(|one| one.places.clone()).collect();
    let others = made.iter().enumerate().filter(|(at, _)| !gone.contains(at));
    let mut trees: Vec<Syntax> = others.map(|(_, form)| form.clone()).collect();
    let from = trees.len();
    trees.extend(asked.iter().map(|one| one.read.clone()));
    let claim = format!("(concept :{EITHER_PREMISE} :the syntax.{EITHER_PREMISE} :as any)");
    trees.extend(crate::parse(&claim).into_iter().flatten());
    // Each form is checked by itself, so one that is refused hides nothing of
    // another.
    let trees = Parsed {
        trees,
        written: Written::default(),
        diagnostics: Vec::new(),
    };
    let read = check_forms_parsed(analyzer, &trees, &BTreeSet::new());
    let several = |said: &Diagnostic| {
        matches!(
            said.refusal,
            Some(Error::Shape(
                ShapeError::Undetermined(_) | ShapeError::UndeterminedEntry(_)
            ))
        )
    };
    asked
        .iter()
        .enumerate()
        .filter_map(|(count, one)| {
            let at = one.places.first()?;
            let here = |said: &&Diagnostic| said.path.first() == Some(&Segment::Item(from + count));
            let said = read.refusals().filter(|said| several(said)).find(here)?;
            let path = vec![Segment::Item(*at)];
            Some(Diagnostic::refused(None, path, said.refusal.clone()?))
        })
        .collect()
}

/// Say of a view with a premise that means either of several forms what its
/// author can act on. It is `parted` into a rule for each, and a view is
/// kept by one rule, which the check says as if two had been written.
fn one_shape(checked: &mut Checked, parted: &[Either]) {
    for said in &mut checked.diagnostics {
        let Some(Error::Shape(ShapeError::Redefined { .. })) = &said.refusal else {
            continue;
        };
        let Some(Segment::Item(at)) = said.path.first() else {
            continue;
        };
        let Some(one) = parted.iter().find(|one| one.places.contains(at)) else {
            continue;
        };
        let Some((premise, rules)) = one.premises.first() else {
            continue;
        };
        let error = Error::Several(
            premise.clone(),
            rules.clone(),
            "it is a premise of a rule whose value is kept as a shape, a view's markup or a \
             repeat, which one rule gives and not one for each expansion: hold the premise in a \
             rule of its own, and read what it concludes here"
                .into(),
        );
        *said = Diagnostic::refused(said.form.clone(), said.path.clone(), error);
    }
}

/// [`check_forms`] of the forms the rules made, each of the form `origin`
/// says: where one of those made of a form is refused, so are the others.
/// Those at `without` are left out, as refused.
fn by_form(
    analyzer: &Analyzer,
    made: &Parsed,
    origin: &[(usize, bool)],
    mut without: BTreeSet<usize>,
) -> Checked {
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

/// What of `about`, what a text says of a form, is said of each of `forms`,
/// those it came to: all of it of each that gives a definition, and none of a
/// write or a question. Where none does the first has it, and is refused for
/// it as one written by hand is.
///
/// Refused, with the place of the relation, where there is no form at all, and
/// where a form carried over from inside the one the text wrote says a relation
/// of one value too: one form says it once.
fn about_each<'a>(
    forms: &[Syntax],
    about: &'a [Said],
    words: &phase::Words,
) -> Result<Vec<&'a [Said]>, (usize, Error)> {
    let mut defines: Vec<bool> = (forms.iter())
        .map(|form| is_definition(form, words))
        .collect();
    if !defines.contains(&true) {
        match (defines.first_mut(), about.first()) {
            (Some(first), _) => *first = true,
            (None, Some(said)) => {
                return Err((0, Error::MisplacedSaid(format!("@{}", said.key))));
            }
            (None, None) => {}
        }
    }
    let relation = |said: &Said| said.key.trim_end_matches('*').to_string();
    for (form, _) in forms.iter().zip(&defines).filter(|(_, defines)| **defines) {
        let Syntax::Said(_, theirs) = form else {
            continue;
        };
        let twice = about.iter().position(|said| {
            theirs.iter().any(|theirs| {
                let several = said.key.ends_with('*') && theirs.key.ends_with('*');
                relation(said) == relation(theirs) && !several
            })
        });
        if let Some(at) = twice {
            return Err((at, Error::SaidTwice(relation(&about[at]))));
        }
    }
    let each = defines.into_iter().map(|defines| match defines {
        true => about,
        false => &[],
    });
    Ok(each.collect())
}

/// Whether `form` gives a definition, which something can be said of: a rule,
/// a concept or a claim, and no write or question. A word of a host's own,
/// `view/lines`, is what `words` make of it.
fn is_definition(form: &Syntax, words: &phase::Words) -> bool {
    let form = form.bare();
    if let Some(parts) = phase::expand::several(form) {
        return parts.iter().any(|part| is_definition(part, words));
    }
    match form.applies() {
        Some("deduce" | "deduce*" | "induce" | "rule" | WHILE | "concept") => true,
        Some(word) if words.builtins().any(|own| own == word) => {
            let made = words.steps(form).ok();
            let made = made.and_then(|mut steps| steps.pop());
            made.is_some_and(|step| {
                step.form.applies() != Some(word) && is_definition(&step.form, words)
            })
        }
        _ => false,
    }
}

/// `form`, one that a form of a text came to, with `about`, what the text says
/// of it, before what is said of it already.
fn also_said(form: Syntax, about: &[Said]) -> Syntax {
    if about.is_empty() {
        return form;
    }
    let mut all = about.to_vec();
    let form = match form {
        Syntax::Said(form, theirs) => {
            all.extend(theirs);
            form
        }
        form => Box::new(form),
    };
    Syntax::Said(form, all)
}

/// The way into `written`, a form of the text, to what its author wrote of
/// the part at `path` of `made`, a form the rules made of it: the part
/// itself where the rules carried it over as it stands, and otherwise the
/// innermost form around it that both hold in one place, which is the form
/// a rule took. The whole form where there is none.
fn written_part(
    written: &Syntax,
    made: &Syntax,
    path: &[Segment],
    said: &Diagnostic,
) -> Vec<Segment> {
    // A constant or a variable may stand in several places, and nothing says
    // which of them a rule carried over.
    if let Some(part @ (Syntax::Application(..) | Syntax::Map(_) | Syntax::Tuple(_))) = &said.form
        && let Some(path) = phase::expand::placed(written, part)
    {
        return path;
    }
    let alike = |one: &Syntax, other: &Syntax| match (one, other) {
        (Syntax::Application(one, _), Syntax::Application(other, _)) => one == other,
        (Syntax::Map(one), Syntax::Map(other)) => one.len() == other.len(),
        (Syntax::Tuple(one), Syntax::Tuple(other)) => one.len() == other.len(),
        _ => false,
    };
    let mut shared = 0;
    for length in 0..=path.len() {
        let Some(at) = phase::node_at(written, &path[..length]) else {
            break;
        };
        shared = length;
        if !phase::node_at(made, &path[..length]).is_some_and(|made| alike(at, made)) {
            break;
        }
    }
    path[..shared].to_vec()
}

/// Say where in the text each diagnostic of `checked` is, by `written`,
/// what the trees of the text leave out of it.
fn placed(checked: &mut Checked, written: Written) {
    checked.written = written;
    for diagnostic in &mut checked.diagnostics {
        diagnostic.span = diagnostic.place(&checked.written);
    }
}
