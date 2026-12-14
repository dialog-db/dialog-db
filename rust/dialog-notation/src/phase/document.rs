//! A document's forms through the phases, for the analyzer: what each
//! form in the agreed spelling is after them, a primitive form or what
//! is asked, and what it declares.
//!
//! Claims are read first, then what queries and concepts declare, so
//! the order a document writes its forms in does not matter, and each
//! stays declared for the documents after it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use crate::Error;
use crate::diagnostic::Diagnostic;
use crate::syntax::{Named, Syntax};
use crate::written::{Path, Segment};

use super::claim::{Cardinality, Claim, Relations, Type};
use super::expand::{Expanded, Rule, Rules, owned};
use super::{Refusal, ask, is_fact, node_at, resolve};

/// What the phases made of a document.
#[derive(Debug, Default)]
pub(crate) struct Phased {
    /// The trees, each a `select` in the agreed spelling
    /// given as the analyzer asks it.
    pub trees: Vec<Syntax>,
    /// The primitive forms each tree in the agreed spelling came to, by
    /// the tree: what is compiled, and not expanded again.
    pub primitive: BTreeMap<usize, Vec<Syntax>>,
    /// The trees that declare and give no rule: claims, and rules about
    /// syntax in the agreed spelling.
    pub claims: BTreeSet<usize>,
    /// The trees given to the analyzer as it asks them: a refusal of
    /// what they became is said at the tree.
    pub rewritten: BTreeSet<usize>,
    /// The trees refused here, each with its refusal.
    pub refused: BTreeMap<usize, Diagnostic>,
    /// The primitive forms of the rules each tree's folding reads derive
    /// by ([`super::fold`]): compiled before the tree's own, and laid
    /// over a select's read alone.
    pub folds: BTreeMap<usize, Vec<Syntax>>,
}

impl Phased {
    fn refuse(&mut self, at: usize, tree: &Syntax, (inside, error): Refusal) {
        let form = node_at(tree, &inside)
            .cloned()
            .unwrap_or_else(|| tree.clone());
        let mut path = vec![Segment::Item(at)];
        path.extend(inside);
        self.refused
            .insert(at, Diagnostic::refused(Some(form), path, error));
    }
}

/// The names of the `dialog` domain the prelude writes itself.
static PRELUDE_NAMES: LazyLock<BTreeSet<String>> = LazyLock::new(|| {
    let mut names = BTreeSet::new();
    let mut open = crate::parse(super::expand::PRELUDE).expect("the prelude reads");
    while let Some(part) = open.pop() {
        match &part {
            Syntax::Application(operator, operand) => {
                open.push((**operator).clone());
                open.extend(operand.items.iter().cloned());
                open.extend(operand.terms.values().cloned());
            }
            Syntax::Tuple(items) => open.extend(items.iter().cloned()),
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    open.push(key.clone());
                    open.push(value.clone());
                }
            }
            _ => {}
        }
        if let Some(name) = label(&part)
            && name
                .split_once('/')
                .is_some_and(|(domain, _)| domain.split('.').next() == Some("dialog"))
        {
            names.insert(name.to_string());
        }
    }
    names
});

/// The name `part` writes, a keyword or a word.
fn label(part: &Syntax) -> Option<&str> {
    match part {
        Syntax::Reference(name) => Some(name),
        other => other.as_label(),
    }
}

/// Whether `name` is one the notation writes itself, which no document
/// may claim, write or read: a name under its namespace, `dialog.n…`, a
/// relation it derives, `dialog.n.c.<hash>/is`, or one its prelude
/// writes.
fn notation_names(name: &str) -> bool {
    let name = name.strip_suffix(':').unwrap_or(name);
    matches!(crate::syntax::named(name), Named::Reserved | Named::Derived)
        || PRELUDE_NAMES.contains(name)
}

/// The first part of `tree` that names what the notation names itself
/// ([`notation_names`]), the way to it and the name as written; or a
/// variable the notation makes, `?x[0]`, which the reader never reads.
fn reserved(tree: &Syntax) -> Option<(Path, String)> {
    let mut open = vec![(Path::new(), tree)];
    while let Some((path, part)) = open.pop() {
        let at = |segment: Segment| {
            let mut path = path.clone();
            path.push(segment);
            path
        };
        if let Syntax::Variable(name) = part
            && crate::syntax::unwritten(name)
        {
            return Some((path, format!("?{name}")));
        }
        if let Some(name) = label(part).filter(|name| notation_names(name)) {
            return Some((path, name.to_string()));
        }
        let mut next = Vec::new();
        match part {
            Syntax::Application(operator, operand) => {
                if let Some(label) = operand.terms.keys().find(|label| notation_names(label)) {
                    return Some((path, format!("{label}:")));
                }
                next.push((at(Segment::Operator), &**operator));
                for (index, item) in operand.items.iter().enumerate() {
                    next.push((at(Segment::Item(index)), item));
                }
                for (label, term) in &operand.terms {
                    next.push((at(Segment::Term(label.clone())), term));
                }
            }
            Syntax::Tuple(items) => {
                for (index, item) in items.iter().enumerate() {
                    next.push((at(Segment::Item(index)), item));
                }
            }
            Syntax::Map(entries) => {
                for (index, (key, value)) in entries.iter().enumerate() {
                    next.push((at(Segment::Key(index)), key));
                    next.push((at(Segment::Value(index)), value));
                }
            }
            _ => {}
        }
        open.extend(next.into_iter().rev());
    }
    None
}

/// Whether `tree` is written in the agreed spelling: a claim, a rule
/// about syntax, a form a rule about syntax of `rules` applies to, or a
/// `select` the phases lower ([`ask::uses_facts`]).
fn agreed(tree: &Syntax, rules: &Rules) -> bool {
    tree.applies() == Some("claim")
        || Rule::is(tree)
        || (tree.applies() == Some("select") && ask::uses_facts(tree))
        || matches!(rules.walk(tree), (steps, refused) if !steps.is_empty() || refused.is_some())
}

/// `trees` with each one `which` takes that names what the notation
/// names itself put out of the way, a blank in its place so the others
/// keep theirs, and each of those refused as [`crate::Error::Reserved`]:
/// a document of the agreed spelling may not claim, write or read a name
/// the notation writes itself, so nothing of it is declared or kept.
fn hold(trees: &[Syntax], which: impl Fn(&Syntax) -> bool) -> (Vec<Syntax>, Vec<(usize, Refusal)>) {
    let mut kept = trees.to_vec();
    let mut refused = Vec::new();
    for (at, tree) in trees.iter().enumerate() {
        if !which(tree) {
            continue;
        }
        if let Some((path, name)) = reserved(tree) {
            kept[at] = Syntax::Blank;
            refused.push((at, (path, crate::Error::Reserved(name))));
        }
    }
    (kept, refused)
}

/// Keep into `rules` each rule about syntax `trees` write, in the order
/// written, before any other form is expanded, so that a form may come
/// before the rule it uses. What is refused is given back, by the tree;
/// the trees that are rules about syntax are given back too.
fn define(trees: &[Syntax], rules: &mut Rules) -> (BTreeSet<usize>, Vec<(usize, Refusal)>) {
    let written: Vec<(usize, &Syntax)> = trees
        .iter()
        .enumerate()
        .filter(|(_, tree)| Rule::is(tree))
        .collect();
    let defined = written.iter().map(|(at, _)| *at).collect();
    let refused = rules.define_all(written);
    (defined, refused)
}

/// Declare into `relations` what `trees` declare: each claim, and the
/// claim each concept stands on
/// ([`Relations::concept`]). Claims first, so a form may come before
/// what it uses. What is refused is given back, by the tree. The forms
/// are expanded by the prelude's rules and the rules about syntax
/// `trees` write.
pub fn declare(trees: &[Syntax], relations: &mut Relations) -> Vec<(usize, Refusal)> {
    let mut rules = Rules::prelude().clone();
    let (trees, mut refused) = hold(trees, Rule::is);
    let (_, defined) = define(&trees, &mut rules);
    refused.extend(defined);
    let (trees, held) = hold(&trees, |tree| agreed(tree, &rules));
    refused.extend(held);
    refused.extend(declare_with(&trees, relations, &rules));
    refused
}

/// Whether `tree` expands, by `rules`, through the rule of a concept or
/// a view: what declares the claim it derives into, or is refused for
/// having none.
fn derives(tree: &Syntax, rules: &Rules) -> bool {
    // The steps up to a refusal, bounded as any expansion is.
    let (steps, _) = rules.walk(tree);
    steps
        .iter()
        .any(|step| matches!(step.rule.as_str(), "concept" | "view"))
}

/// The claim `tree` is, or expands to by `rules`: a `command` is one
/// ([`super::expand::PRELUDE`]). `None` for what declares no claim, or
/// is refused as it expands, which is said where it is expanded.
fn claim(tree: &Syntax, rules: &Rules) -> Option<Syntax> {
    written_claim(tree, rules).map(|(claim, _)| claim)
}

/// [`claim`], and whether the prelude's `command` wrote it: a premise
/// may read a command's relation with no subject.
fn written_claim(tree: &Syntax, rules: &Rules) -> Option<(Syntax, bool)> {
    if tree.applies() == Some("claim") {
        return Some((tree.clone(), false));
    }
    let steps = rules.steps(tree).ok()?;
    let last = steps.last()?.form.clone();
    let command = steps.iter().any(|step| step.rule == "command");
    (last.applies() == Some("claim")).then_some((last, command))
}

/// [`declare`], expanding by `rules`.
fn declare_with(
    trees: &[Syntax],
    relations: &mut Relations,
    rules: &Rules,
) -> Vec<(usize, Refusal)> {
    let mut refused = Vec::new();
    for (at, tree) in trees.iter().enumerate() {
        let Some((tree, command)) = written_claim(tree, rules) else {
            continue;
        };
        match Claim::read_as(&tree, command) {
            Ok(claim) => match relations.uncardinal(&claim) {
                Some(known) => refused.push((
                    at,
                    (
                        Vec::new(),
                        Error::Uncardinal(claim.form.to_string(), known.form.to_string()),
                    ),
                )),
                None => relations.declare(claim),
            },
            Err(refusal) => refused.push((at, refusal)),
        }
    }
    // What each concept or view declares: the claim it expands to, typed by
    // its body, or, with no `:the`, the claim of its name and signature
    // already declared. A concept may read one written after it, which
    // reads one after that: each pass infers every claim from what the
    // pass before declared, and declares them together at its end, in
    // place of the ones before ([`Relations::infer`]), until a pass
    // declares nothing new. A chain of concepts is typed in as many
    // passes as it is long, so there are at most as many as there are
    // concepts, and one more to see that nothing changed. What is refused
    // is said of the last pass.
    let deriving: Vec<usize> = (0..trees.len())
        .filter(|at| derives(&trees[*at], rules))
        .collect();
    let mut said = Vec::new();
    // The concepts an earlier document inferred the claims of, which a
    // definition of one of them here must give the same record.
    let prior = relations.clone();
    for _ in 0..=deriving.len() + 1 {
        let before = relations.clone();
        said = infer(trees, &deriving, relations, &prior, rules);
        if *relations == before {
            break;
        }
    }
    refused.extend(said);
    refused
}

/// One pass of [`declare_with`] over the forms of `trees` at `deriving`:
/// each concept's claim inferred from `relations` as they stand, and all
/// of them declared at the end ([`Relations::infer`]). What is refused
/// is given back, by the tree.
fn infer(
    trees: &[Syntax],
    deriving: &[usize],
    relations: &mut Relations,
    prior: &Relations,
    rules: &Rules,
) -> Vec<(usize, Refusal)> {
    let mut refused = Vec::new();
    let mut inferred = Vec::new();
    // The head of the first definition of each concept that infers its
    // claim, and the record it gave.
    let mut heads: Vec<(String, Syntax, Type)> = Vec::new();
    for &at in deriving {
        let tree = &trees[at];
        let Expanded { cores, claims } = match rules.expanded_all(tree) {
            Ok(Some(expanded)) => expanded,
            Ok(None) => continue,
            Err(refusal) => {
                refused.push((at, refusal));
                continue;
            }
        };
        // A claim no rule of the form is named for is one of a
        // relation of the expansion's own, declared as written.
        for claim in claims.iter().filter(|claim| {
            !cores
                .iter()
                .any(|core| owned(&claims, core).as_ref() == Some(claim))
        }) {
            match Relations::own(claim) {
                Ok(claim) => relations.declare(claim),
                Err((_, error)) => refused.push((at, (vec![Segment::Item(0)], error))),
            }
        }
        for core in &cores {
            let declared = owned(&claims, core);
            let own = declared.is_none();
            match declare_concept(tree, core, declared, relations) {
                // Every definition of a concept that infers its claim gives
                // its head the same members.
                Ok(Some(claim)) if own => {
                    let head = core.assert.first().map(|head| head.form.clone());
                    let members = |value: &Type| match value {
                        Type::Record(members) => {
                            members.iter().map(|(name, _)| name.clone()).collect()
                        }
                        _ => Vec::new(),
                    };
                    // One of an earlier document is the same record,
                    // its members typed alike: a definition giving
                    // another is refused here, where its author can act,
                    // rather than replacing the record the earlier
                    // definition's rows are read by.
                    let alike = |value: &Type| {
                        super::claim::refines(value, &claim.value)
                            || super::claim::refines(&claim.value, value)
                    };
                    let earlier = prior
                        .claims(&claim.name)
                        .iter()
                        .filter(|known| known.concept && known.the == claim.the)
                        .find(|known| !alike(&known.value))
                        .map(|known| (known.name.clone(), known.form.clone(), known.value.clone()));
                    let unlike = heads
                        .iter()
                        .find(|(name, _, value)| {
                            *name == claim.name
                                && (members(value) != members(&claim.value) || !alike(value))
                        })
                        .cloned()
                        .or(earlier);
                    match (unlike, head) {
                        (Some((name, first, _)), Some(head)) => refused.push((
                            at,
                            (
                                vec![Segment::Item(0)],
                                crate::Error::Unlike(
                                    first.to_string(),
                                    head.to_string(),
                                    format!(":{name}"),
                                ),
                            ),
                        )),
                        (None, Some(head)) => {
                            heads.push((claim.name.clone(), head, claim.value.clone()));
                            inferred.push(claim);
                        }
                        (_, None) => inferred.push(claim),
                    }
                }
                Ok(Some(claim)) => inferred.push(claim),
                Ok(None) => {}
                Err(error) => refused.push((at, (vec![Segment::Item(0)], error))),
            }
        }
    }
    relations.infer(inferred);
    refused
}

/// The claim the rule `core`, of the form `tree`, derives into, as
/// `relations` type its body: the claim it expands to, `declared`, typed
/// by its body. A concept of a short name derives into the claim a
/// document declares of its name, and is refused where none has its
/// record; where no claim declares its name, it infers its own
/// ([`Claim::inferred`]), its record typed by its body.
fn declare_concept(
    tree: &Syntax,
    core: &super::Core,
    declared: Option<Syntax>,
    relations: &Relations,
) -> Result<Option<Claim>, crate::Error> {
    let Some(name) = core.key("name").and_then(Syntax::as_label) else {
        return Ok(None);
    };
    let when: Vec<_> = core
        .when
        .iter()
        .filter_map(|member| resolve::premise(member, relations).ok())
        .map(|(premise, _)| premise)
        .collect();
    let Some(head) = core.assert.first() else {
        return Ok(None);
    };
    let members = resolve::concept_members(&head.form, &when, &core.when, relations);
    match declared {
        Some(claim) => Relations::concept(&claim, &members)
            .map(Some)
            .map_err(|(_, error)| error),
        // No claim declares its name: it infers its own.
        None if relations.claims(name).iter().all(|claim| claim.concept) => {
            Ok(Some(Claim::inferred(
                name,
                Type::Record(members),
                match name.ends_with('*') {
                    true => Cardinality::Many,
                    false => Cardinality::One,
                },
            )))
        }
        None if !relations.has_concept(name, &Type::Record(members.clone())) => {
            Err(crate::Error::Refused(format!(
                "{tree} derives `:{name}`, and no claim of `:{name}` with its record is \
                 declared: declare a claim for it, `(claim (:{name} {}) {{:the \
                 :domain.name/{} :cardinality :many}})`, or write the relation in full \
                 in its head, `:domain.name/{}`",
                Type::Record(members.clone()).form(),
                name.rsplit('/').next().unwrap_or(name),
                name.rsplit('/').next().unwrap_or(name)
            )))
        }
        None => Ok(None),
    }
}

/// Put `trees` through the phases, declaring into `relations`, and
/// keeping into `rules` the rules about syntax they write. A view whose
/// markup repeats, or places the markup of another such view, is read as
/// the view whose head holds its markup ([`super::view`]), and kept as a
/// shape.
pub(crate) fn read(trees: &[Syntax], relations: &mut Relations, rules: &mut Rules) -> Phased {
    let mut phased = Phased {
        trees: trees.to_vec(),
        ..Phased::default()
    };
    // A form that names what the notation names itself is refused before
    // anything of it is declared or kept.
    let written = trees;
    let (trees, mut refused) = hold(written, Rule::is);
    let (defined, undefined) = define(&trees, rules);
    refused.extend(undefined);
    let (mut trees, held) = hold(&trees, |tree| agreed(tree, rules));
    refused.extend(held);
    // A read folding in its term reads the relation a rule of its own
    // derives, declared here so what reads it is typed by it. It is
    // lifted before a spread is read, so `{_ (distinct ?b)}` among
    // premises is a fold and no spread; the claims the document declares
    // say what each relation folded holds.
    let mut folds: BTreeMap<usize, Vec<Syntax>> = BTreeMap::new();
    // What the claims say is read only where a form folds or its head
    // gathers a set: a document with neither, nearly every one, copies
    // nothing.
    let folding = trees.iter().any(|tree| {
        super::fold::reads_a_fold(tree) || !super::fold::head_sets(tree, &[]).is_empty()
    });
    let mut declared = match folding {
        true => relations.clone(),
        false => Relations::default(),
    };
    if folding {
        for tree in &trees {
            if let Some((claim, command)) = written_claim(tree, rules)
                && let Ok(claim) = Claim::read_as(&claim, command)
            {
                declared.declare(claim);
            }
        }
    }
    for (at, tree) in trees.iter_mut().enumerate() {
        if refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        // A head's own `distinct` holds a set too.
        for (named, path) in super::fold::head_sets(tree, &[]) {
            let attribute = declared
                .claims(&named)
                .first()
                .map(|claim| claim.the.clone());
            if let Some(attribute) = attribute {
                relations.answer_set(attribute, path);
            }
        }
        match super::fold::lift(tree, &declared) {
            Ok(Some(lifted)) => {
                for (fold, domain, name) in lifted.answers {
                    relations.answer_fold(fold, domain, name);
                }
                for claim in &lifted.claims {
                    match Claim::read_as(claim, false) {
                        Ok(claim) => relations.declare(claim),
                        Err(refusal) => refused.push((at, refusal)),
                    }
                }
                for (named, path) in lifted.sets {
                    let attribute = declared
                        .claims(&named)
                        .first()
                        .map(|claim| claim.the.clone());
                    if let Some(attribute) = attribute {
                        relations.answer_set(attribute, path);
                    }
                }
                *tree = lifted.tree;
                folds.insert(at, lifted.rules);
            }
            Ok(None) => {}
            Err(refusal) => refused.push((at, refusal)),
        }
    }
    // Each spread of rows a definition's value holds is read as the
    // repeat its shape reads, and a repeat written `(... ROW)` is
    // refused (`crate::view::shape::spread`). A rule about syntax is a
    // template.
    for (at, tree) in trees.iter_mut().enumerate() {
        let about_syntax = tree
            .operand()
            .and_then(|operand| operand.items.first())
            .and_then(Syntax::applies)
            .is_some_and(|word| matches!(word, "syntax" | "warning"));
        let defines = matches!(
            tree.applies(),
            Some("view" | "concept" | "deduce" | "induce" | "rule")
        ) && !Rule::is(tree)
            && !about_syntax;
        if !defines || refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        match crate::view::shape::spread::collapsed(tree) {
            Ok(read) => *tree = read,
            Err(error) => refused.push((at, (Vec::new(), error.into()))),
        }
        // A head term a chain of the body's equalities ties to a constant
        // is that constant, `{:display ?d}` with `(?d = :tui)` is
        // `{:display :tui}`: every spelling is one rule, of one identity.
        let agreed_head = tree
            .operand()
            .and_then(|operand| operand.items.first())
            .is_some_and(is_fact);
        if agreed_head && matches!(tree.applies(), Some("concept" | "rule")) {
            // One whose equalities are all it holds, `(?layer = :memory)`
            // beside an `unless`, keeps them: they are what must hold.
            let holds = |tree: &Syntax| {
                tree.operand().is_some_and(|operand| {
                    operand.items[1..]
                        .iter()
                        .any(|premise| premise.applies() != Some("unless"))
                })
            };
            match crate::expand::closure::closed_definition(tree) {
                Ok(closed) if holds(&closed) || !holds(tree) => *tree = closed,
                Ok(_) => {}
                Err(error) => refused.push((at, (Vec::new(), error))),
            }
        }
    }
    // Every view is kept as a shape, its markup in its head.
    let mut kept = Vec::new();
    let mut primitives = Vec::new();
    let primitive = |tree: &Syntax| {
        tree.applies() == Some("deduce")
            && tree.operand().is_some_and(|operand| {
                operand.items.is_empty() || matches!(operand.items.first(), Some(Syntax::Map(_)))
            })
    };
    for (at, tree) in trees.iter_mut().enumerate() {
        if refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        // A rule about syntax is a template: what it matches is not read.
        let template = tree.applies() == Some("rule")
            && tree
                .operand()
                .and_then(|operand| operand.items.first())
                .and_then(Syntax::applies)
                .is_some_and(|word| matches!(word, "syntax" | "warning"));
        match super::view::shaped(tree) {
            Ok(Some(shaped)) => {
                // The view's markup is in its head, each handler lowered;
                // one anywhere in its premises is drawn by nothing.
                let premises = shaped
                    .operand()
                    .map(|operand| operand.items[1..].to_vec())
                    .unwrap_or_default();
                if let Some(error) = premises.iter().find_map(super::expand::stray_handler) {
                    refused.push((at, (Vec::new(), error)));
                    continue;
                }
                *tree = shaped;
                kept.push(at);
            }
            // A primitive `deduce` is the core form a view expands to:
            // the events in the markup of its head are a view's, and are
            // checked as a view's are, below.
            Ok(None) if primitive(tree) => {
                primitives.push(at);
            }
            Ok(None) if !template => {
                // A handler is held only in a view's markup.
                if let Some(error) = super::expand::stray_handler(tree) {
                    refused.push((at, (Vec::new(), error)));
                }
            }
            Ok(None) => {}
            Err(refusal) => refused.push((at, refusal)),
        }
    }
    for (at, tree) in trees.iter().enumerate() {
        if claim(tree, rules).is_some() {
            phased.claims.insert(at);
        }
    }
    phased.claims.extend(defined);
    for (at, refusal) in refused {
        phased.refuse(at, &written[at], refusal);
    }
    for (at, refusal) in declare_with(&trees, relations, rules) {
        phased.refuse(at, &written[at], refusal);
    }
    // Its handlers post commands the document declares.
    for at in kept {
        if phased.refused.contains_key(&at) {
            continue;
        }
        if let Err(refusal) = super::view::commands(&trees[at], &written[at], relations) {
            phased.refuse(at, &written[at], refusal);
        }
    }
    for at in primitives {
        if phased.refused.contains_key(&at) {
            continue;
        }
        if let Err(refusal) = super::view::primitive_commands(&trees[at], relations) {
            phased.refuse(at, &written[at], refusal);
        }
    }
    for (at, tree) in trees.iter().enumerate() {
        if phased.claims.contains(&at) || phased.refused.contains_key(&at) {
            continue;
        }
        // A rule about syntax is a template: what it matches is not read.
        if tree.applies() == Some("rule")
            && tree
                .operand()
                .and_then(|operand| operand.items.first())
                .and_then(Syntax::applies)
                .is_some_and(|word| matches!(word, "syntax" | "warning"))
        {
            continue;
        }
        // The rules its folding reads derive by, each its primitive form.
        if let Some(lifted) = folds.get(&at) {
            let resolved = lifted
                .iter()
                .map(|rule| {
                    rules.expand_all(rule).and_then(|cores| {
                        cores
                            .iter()
                            .map(|core| {
                                resolve::resolve(core, relations)
                                    .map(|resolved| resolved.primitive.form())
                            })
                            .collect::<Result<Vec<_>, _>>()
                    })
                })
                .collect::<Result<Vec<_>, _>>();
            match resolved {
                Ok(resolved) => {
                    phased
                        .folds
                        .insert(at, resolved.into_iter().flatten().collect());
                }
                Err(refusal) => {
                    phased.refuse(at, tree, refusal);
                    continue;
                }
            }
        }
        match ask::lower(tree, relations) {
            Ok(Some(lowered)) => {
                phased.trees[at] = lowered;
                phased.rewritten.insert(at);
                continue;
            }
            Ok(None) => {}
            Err(refusal) => {
                phased.refuse(at, tree, refusal);
                continue;
            }
        }
        // A form may stand for several rules, each its primitive form,
        // and each said to be the form's.
        let resolved = rules.expand_all(tree).and_then(|cores| {
            cores
                .iter()
                .map(|core| resolve::resolve(core, relations))
                .collect::<Result<Vec<_>, _>>()
        });
        match resolved {
            Ok(resolved) if resolved.is_empty() => {}
            Ok(resolved) => {
                phased.primitive.insert(
                    at,
                    resolved
                        .iter()
                        .map(|resolved| resolved.primitive.form())
                        .collect(),
                );
            }
            Err(refusal) => phased.refuse(at, tree, refusal),
        }
    }
    phased
}
