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
use super::{Refusal, ask, expand, is_fact, node_at, resolve};

/// What the phases made of a document.
#[derive(Debug, Default)]
pub(crate) struct Phased {
    /// The trees, each a `select` or a `query` in the agreed spelling
    /// given as the analyzer asks it.
    pub trees: Vec<Syntax>,
    /// The primitive forms each tree in the agreed spelling came to, by
    /// the tree: what is compiled, and not expanded again.
    pub primitive: BTreeMap<usize, Vec<Syntax>>,
    /// The trees that are claims: they declare and give no rule.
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

/// Declare into `relations` what `trees` declare: each claim, each query
/// in the agreed spelling, and the claim each concept stands on
/// ([`Relations::concept`]). Claims first, so a form may come before
/// what it uses. What is refused is given back, by the tree.
pub fn declare(trees: &[Syntax], relations: &mut Relations) -> Vec<(usize, Refusal)> {
    let mut refused = Vec::new();
    for (at, tree) in trees.iter().enumerate() {
        if tree.applies() != Some("claim") {
            continue;
        }
        match Claim::read(tree) {
            Ok(claim) => relations.declare(claim),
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
    for pass in 0..2 {
        for (at, tree) in trees.iter().enumerate() {
            if !matches!(tree.applies(), Some("concept" | "view")) || head(tree).is_none() {
                continue;
            }
            let declared = match expand::declared(tree) {
                Ok(declared) => declared,
                Err(refusal) => {
                    if pass == 1 {
                        refused.push((at, refusal));
                    }
                    continue;
                }
            };
            let Ok(Some(core)) = expand::expand(tree) else {
                continue;
            };
            let Some(name) = core.key("name").and_then(Syntax::as_label) else {
                continue;
            };
            let when: Vec<_> = core
                .when
                .iter()
                .filter_map(|member| resolve::premise(member, relations).ok())
                .map(|(premise, _)| premise)
                .collect();
            let Some(head) = core.assert.first() else {
                continue;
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
                    && !relations
                        .has_concept(name, &super::claim::Type::Record(members.clone())) =>
                {
                    refused.push((
                        at,
                        (
                            vec![Segment::Item(0)],
                            crate::Error::Refused(format!(
                                "{tree} derives `:{name}`, and no claim of `:{name}` with its \
                                 record is declared: declare a claim for it, `(claim (entity \
                                 :{name} {}) {{:the :domain.name/{} :cardinality :many}})`, or \
                                 write the relation in full in its head, `:domain.name/{}`",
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
    }
    refused
}

/// Put `trees` through the phases, declaring into `relations`.
pub(crate) fn read(trees: &[Syntax], relations: &mut Relations) -> Phased {
    let mut phased = Phased {
        trees: trees.to_vec(),
        ..Phased::default()
    };
    for (at, tree) in trees.iter().enumerate() {
        if tree.applies() == Some("claim") {
            phased.claims.insert(at);
        }
    }
    for (at, refusal) in declare(trees, relations) {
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
        let resolved = expand::expand(tree).and_then(|core| {
            core.map(|core| resolve::resolve(&core, relations))
                .transpose()
        });
        match resolved {
            Ok(Some(resolved)) => {
                phased.primitive.insert(at, vec![resolved.primitive.form()]);
            }
            Ok(None) => {}
            Err(refusal) => phased.refuse(at, tree, refusal),
        }
    }
    phased
}
