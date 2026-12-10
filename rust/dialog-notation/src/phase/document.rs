//! A document's forms through the phases, for the analyzer: what each
//! form in the agreed spelling is after them, a primitive form or what
//! is asked, and what it declares.
//!
//! Claims are read first, then what queries and concepts declare, so
//! the order a document writes its forms in does not matter, and each
//! stays declared for the documents after it.

use std::collections::{BTreeMap, BTreeSet};

use crate::diagnostic::Diagnostic;
use crate::syntax::Syntax;
use crate::written::Segment;

use super::claim::{Claim, Relations};
use super::expand::{Expanded, Rule, Rules, owned};
use super::{Refusal, ask, is_fact, node_at, resolve};

/// What the phases made of a document.
#[derive(Debug, Default)]
pub(crate) struct Phased {
    /// The trees, each a `select` or a `query` in the agreed spelling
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

/// The relation a head `(?s :relation value)` names.
fn named(head: &Syntax) -> Option<&str> {
    head.operand()
        .and_then(|operand| operand.items.first())
        .and_then(Syntax::as_label)
}

/// Keep into `rules` each rule about syntax `trees` write, in the order
/// written, before any other form is expanded, so that a form may come
/// before the rule it uses. What is refused is given back, by the tree;
/// the trees that are rules about syntax are given back too.
fn define(trees: &[Syntax], rules: &mut Rules) -> (BTreeSet<usize>, Vec<(usize, Refusal)>) {
    let mut defined = BTreeSet::new();
    let mut refused = Vec::new();
    for (at, tree) in trees.iter().enumerate() {
        if !Rule::is(tree) {
            continue;
        }
        defined.insert(at);
        if let Err(refusal) = rules.define(tree) {
            refused.push((at, refusal));
        }
    }
    (defined, refused)
}

/// Declare into `relations` what `trees` declare: each claim, each query
/// in the agreed spelling, and the claim each concept stands on
/// ([`Relations::concept`]). Claims first, so a form may come before
/// what it uses. What is refused is given back, by the tree. The forms
/// are expanded by the prelude's rules and the rules about syntax
/// `trees` write.
pub fn declare(trees: &[Syntax], relations: &mut Relations) -> Vec<(usize, Refusal)> {
    let mut rules = Rules::prelude().clone();
    let (_, mut refused) = define(trees, &mut rules);
    refused.extend(declare_with(trees, relations, &rules));
    refused
}

/// Whether `tree` expands, by `rules`, through the rule of a concept or
/// a view: what declares the claim it derives into, or is refused for
/// having none.
fn derives(tree: &Syntax, rules: &Rules) -> bool {
    let mut at = tree.clone();
    for _ in 0..super::expand::STEPS {
        match rules.expand_once(&at) {
            Ok(Some(step)) if matches!(step.rule.as_str(), "concept" | "view") => return true,
            Ok(Some(step)) => at = step.form,
            _ => return false,
        }
    }
    false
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
        match Claim::read(&tree) {
            Ok(mut claim) => {
                claim.command = command;
                relations.declare(claim);
            }
            Err(refusal) => refused.push((at, refusal)),
        }
    }
    let head = |tree: &Syntax| {
        tree.operand()
            .and_then(|operand| operand.items.first())
            .filter(|head| is_fact(head))
            .cloned()
    };
    for (at, tree) in trees.iter().enumerate() {
        let (Some("query"), Some(head)) = (tree.applies(), head(tree)) else {
            continue;
        };
        let (Some(name), Some(value)) = (named(&head), head.operand().and_then(|o| o.items.get(1)))
        else {
            continue;
        };
        if !relations.claims(name).is_empty() {
            let error = crate::Error::Refused(format!(
                "{tree} computes `:{name}`, which a claim declares stored: a relation is \
                 stored or computed, never both"
            ));
            refused.push((at, (vec![Segment::Item(0)], error)));
            continue;
        }
        relations.declare_query(name, matches!(value, Syntax::Map(_)));
    }
    // What each concept or view declares: the claim it expands to, typed by
    // its body, or, with no `:the`, the claim of its name and signature
    // already declared. Twice, so a concept may read one written after
    // it; what is refused is said of the second.
    let deriving: Vec<usize> = (0..trees.len())
        .filter(|at| derives(&trees[*at], rules))
        .collect();
    for pass in 0..2 {
        for &at in &deriving {
            let tree = &trees[at];
            let Expanded { cores, claims } = match rules.expanded_all(tree) {
                Ok(Some(expanded)) => expanded,
                Ok(None) => continue,
                Err(refusal) => {
                    if pass == 1 {
                        refused.push((at, refusal));
                    }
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
                    Err((_, error)) if pass == 1 => {
                        refused.push((at, (vec![Segment::Item(0)], error)));
                    }
                    Err(_) => {}
                }
            }
            for core in &cores {
                let declared = owned(&claims, core);
                declare_concept(tree, at, pass, core, declared, relations, &mut refused);
            }
        }
    }
    refused
}

/// Declare what the rule `core`, of the form `tree` at `at`, derives
/// into: the claim it expands to, `declared`, typed by its body, or, with
/// no `:the`, the claim of its name and signature already declared. What
/// is refused is said of the second `pass`.
fn declare_concept(
    tree: &Syntax,
    at: usize,
    pass: usize,
    core: &super::Core,
    declared: Option<Syntax>,
    relations: &mut Relations,
    refused: &mut Vec<(usize, Refusal)>,
) {
    let Some(name) = core.key("name").and_then(Syntax::as_label) else {
        return;
    };
    let when: Vec<_> = core
        .when
        .iter()
        .filter_map(|member| resolve::premise(member, relations).ok())
        .map(|(premise, _)| premise)
        .collect();
    let Some(head) = core.assert.first() else {
        return;
    };
    let members = resolve::concept_members(&head.form, &when);
    match declared {
        Some(claim) => match Relations::concept(&claim, &members) {
            Ok(claim) => relations.declare(claim),
            Err((_, error)) if pass == 1 => {
                refused.push((at, (vec![Segment::Item(0)], error)));
            }
            Err(_) => {}
        },
        None if pass == 1
            && !relations.has_concept(name, &super::claim::Type::Record(members.clone())) =>
        {
            refused.push((
                at,
                (
                    vec![Segment::Item(0)],
                    crate::Error::Refused(format!(
                        "{tree} derives `:{name}`, and no claim of `:{name}` with its record is \
                         declared: declare a claim for it, `(claim (:{name} {}) {{:the \
                         :domain.name/{} :cardinality :many}})`, or write the relation in full \
                         in its head, `:domain.name/{}`",
                        super::claim::Type::Record(members.clone()).form(),
                        name.rsplit('/').next().unwrap_or(name),
                        name.rsplit('/').next().unwrap_or(name)
                    )),
                ),
            ));
        }
        None => {}
    }
}

/// Put `trees` through the phases, declaring into `relations`, and
/// keeping into `rules` the rules about syntax they write.
pub(crate) fn read(trees: &[Syntax], relations: &mut Relations, rules: &mut Rules) -> Phased {
    let mut phased = Phased {
        trees: trees.to_vec(),
        ..Phased::default()
    };
    let (defined, refused) = define(trees, rules);
    for (at, tree) in trees.iter().enumerate() {
        if claim(tree, rules).is_some() {
            phased.claims.insert(at);
        }
    }
    phased.claims.extend(defined);
    for (at, refusal) in refused {
        phased.refuse(at, &trees[at], refusal);
    }
    for (at, refusal) in declare_with(trees, relations, rules) {
        phased.refuse(at, &trees[at], refusal);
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
