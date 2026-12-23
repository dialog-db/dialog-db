//! A document's forms through the phases, for the analyzer: what each
//! form in the agreed spelling is after them, a primitive form or what
//! is asked, and what it declares.
//!
//! Claims are read first, then what queries and concepts declare, so
//! the order a document writes its forms in does not matter, and each
//! stays declared for the documents after it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, LazyLock};

use crate::Error;
use crate::diagnostic::Diagnostic;
use crate::syntax::{Named, Syntax};
use crate::written::{Path, Segment};

use super::claim::{Cardinality, Claim, Concept, Defined, Relations, Type};
use super::expand::{Expanded, Rule, Rules, Walk, owned, placed, several};
use super::{Refusal, ask, is_fact, node_at, resolve};

/// What the phases made of a document.
#[derive(Debug, Default)]
pub(crate) struct Phased {
    /// The primitive forms each tree in the agreed spelling came to, by
    /// the tree: what is compiled.
    pub primitive: BTreeMap<usize, Vec<Syntax>>,
    /// The trees that declare and give no rule: claims, and rules about
    /// syntax in the agreed spelling.
    pub claims: BTreeSet<usize>,
    /// Author-declared claims, paired with the index of the pre-expansion form.
    pub declared: Vec<(usize, Claim)>,
    /// The trees refused here, each with its refusal.
    pub refused: BTreeMap<usize, Diagnostic>,
    /// The primitive forms of the rules each tree's folding reads derive
    /// by ([`super::fold`]): compiled before the tree's own, and laid
    /// over a select's read alone.
    pub folds: BTreeMap<usize, Vec<Syntax>>,
    /// The trees whose [`folds`](Self::folds) are a select's head fold's,
    /// laid over that select alone and never stored: a repeat of the
    /// select is a repeat of them.
    pub laid: BTreeSet<usize>,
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

/// `trees` with each one `which` takes that names what the notation
/// names itself put out of the way, a blank in its place so the others
/// keep theirs, and each of those refused as [`crate::Error::Reserved`]:
/// a document may not claim, write or read a name the notation writes
/// itself, so nothing of it is declared or kept.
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
/// the trees that are rules about syntax are given back too. A refused
/// rule is no clause of its word: the word's other clauses are kept
/// ([`Rules::define_all`]).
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
///
/// The built-in macros are the prelude's, `view/html` alone
/// ([`Rules::prelude`]): a macro a host registers with
/// [`Analyzer::with_macro`](crate::Analyzer::with_macro) is not known
/// here, and no macro's [`check`](super::Macro::check) is asked, so a
/// handler's command is not checked. What the analyzer declares and
/// refuses is [`crate::check`]'s.
pub fn declare(trees: &[Syntax], relations: &mut Relations) -> Vec<(usize, Refusal)> {
    let mut rules = Rules::prelude();
    let (trees, mut refused) = hold(trees, Rule::is);
    let (_, defined) = define(&trees, &mut rules);
    refused.extend(defined);
    let (trees, held) = hold(&trees, |_| true);
    refused.extend(held);
    relations.begin_declaration();
    refused.extend(declare_with(&trees, relations, &rules, &mut Vec::new()));
    refused
}

/// What the concepts `trees` define come to, before they are declared
/// ([`infer`], [`declare_concept`]): the relations each a rule of a
/// tree's expansion is named for, `(concept …)` written, a rule about
/// syntax's or `view/html`'s, or a `deduce` with a `:name`, whether it
/// infers its claim or its expansion holds one; and each claim such a
/// tree's expansion holds beside its rules, no rule of it owns, declared
/// as written (`Relations::own`), as `infer` declares it: only a tree
/// that derives, as `infer` reads only those. A claim beside an `assert`
/// or a `deduce` with no `:name` is declared by no phase.
fn concepts_of(trees: &[Syntax], rules: &Rules) -> (BTreeSet<String>, Vec<Claim>) {
    let mut named: BTreeSet<String> = BTreeSet::new();
    let mut held: Vec<Claim> = Vec::new();
    for tree in trees {
        if !derives(tree, rules) {
            continue;
        }
        let Ok(Some(Expanded { cores, claims })) = rules.expanded_all(tree) else {
            continue;
        };
        for claim in claims.iter().filter(|claim| {
            !cores
                .iter()
                .any(|core| owned(&claims, core).as_ref() == Some(claim))
        }) {
            if let Ok(claim) = Relations::own(claim) {
                held.push(claim);
            }
        }
        named.extend(
            cores
                .iter()
                .filter_map(|core| core.key("name").and_then(Syntax::as_label))
                .map(str::to_string),
        );
    }
    (named, held)
}

/// Whether `tree` expands, by `rules`, through the rule of a concept:
/// what declares the claim it derives into, or is refused for having
/// none. A display macro's view is one, once it is expanded.
fn derives(tree: &Syntax, rules: &Rules) -> bool {
    // The steps up to a refusal, bounded as any expansion is.
    let (steps, _) = rules.walk(tree);
    steps.iter().any(|step| step.rule == "concept")
}

/// A form a built-in macro expanded on the way from a tree: the macro,
/// the form as it took it, and the way to that form in the tree as
/// written, where it is written there as the macro took it.
type Macroed<'r> = (&'r dyn super::Macro, Syntax, Option<Path>);

/// Which steps made a form a tree stood for at its last step.
#[derive(Clone, Copy, Debug, Default)]
struct Made {
    /// A built-in macro: the form is what the macro gave, its display's
    /// markup checked by it.
    by_macro: bool,
}

/// What a tree is on its way through `rules`, form by form.
struct Traced<'r> {
    /// The forms a built-in macro expanded on the way, wherever on the
    /// way it reached them ([`Macroed`]).
    macroed: Vec<Macroed<'r>>,
    /// The refusal of a built-in macro, wherever on the way it reached
    /// the form it refused: a refusal of anything else is said where the
    /// form is expanded.
    refused: Option<Refusal>,
    /// Each form the tree stood for at its last step, `(all form…)` one
    /// by one, with what made it.
    forms: Vec<(Syntax, Made)>,
}

/// The forms `form` stands for: each of `(all form…)`, or the form.
fn forms_of(form: &Syntax) -> Vec<Syntax> {
    several(form)
        .map(<[Syntax]>::to_vec)
        .unwrap_or_else(|| vec![form.clone()])
}

/// `tree` traced through `rules` ([`Traced`]): which forms a built-in
/// macro took, whether one refused, and, for each form it stood for at
/// its last step, whether a macro made it. A step at one
/// of `(all form…)` makes what it gives of that one; a step at the whole
/// form makes what it gives of the whole.
fn traced<'r>(tree: &Syntax, rules: &'r Rules) -> Traced<'r> {
    let Walk {
        steps,
        refused,
        by_macro,
    } = rules.walked(tree);
    let mut macroed = Vec::new();
    let mut before = tree.clone();
    let mut made = vec![Made::default(); forms_of(tree).len()];
    for step in &steps {
        if step.builtin
            && let Some(expander) = rules.builtin(&step.rule)
        {
            let site = node_at(&before, &step.path)
                .cloned()
                .unwrap_or_else(|| before.clone());
            let written = placed(tree, &site);
            macroed.push((expander, site, written));
        }
        let stamp = |mut from: Made| {
            from.by_macro |= step.builtin;
            from
        };
        let after = forms_of(&step.form).len();
        made = match step.path.as_slice() {
            [Segment::Item(at)] if *at < made.len() && after + 1 >= made.len() => {
                let mut next = made[..*at].to_vec();
                next.extend(std::iter::repeat_n(
                    stamp(made[*at]),
                    after + 1 - made.len(),
                ));
                next.extend_from_slice(&made[*at + 1..]);
                next
            }
            _ => {
                let from = match made.as_slice() {
                    [one] => *one,
                    _ => Made::default(),
                };
                vec![stamp(from); after]
            }
        };
        before = step.form.clone();
    }
    let forms = forms_of(&before).into_iter().zip(made).collect();
    Traced {
        macroed,
        refused: refused.filter(|_| by_macro),
        forms,
    }
}

/// The first handler a form `traced` stood for holds where no built-in
/// macro made the form, a display's markup it checked: a handler a
/// concept, a rule or a select computes, or a rule about syntax writes
/// beside a display macro's form ([`super::expand::stray_handler`]). A
/// form of a macro's word left unexpanded, as a refusal of another form
/// stopped the walk, is the macro's.
fn stray(traced: &Traced, rules: &Rules) -> Option<crate::Error> {
    traced
        .forms
        .iter()
        .filter(|(form, made)| {
            !made.by_macro
                && !form
                    .applies()
                    .is_some_and(|word| rules.builtin(word).is_some())
        })
        .find_map(|(form, _)| super::expand::stray_handler(form))
}

/// The claims a declaration expands to. A concept also expands to a rule,
/// so its inferred relation is handled separately by `infer`.
fn claims(tree: &Syntax, rules: &Rules) -> Vec<Syntax> {
    if tree.applies() == Some("claim") {
        return vec![tree.clone()];
    }
    let Ok(steps) = rules.steps(tree) else {
        return Vec::new();
    };
    let Some(last) = steps.last() else {
        return Vec::new();
    };
    let forms = forms_of(&last.form);
    if forms.iter().all(|form| form.applies() == Some("claim")) {
        forms
    } else {
        Vec::new()
    }
}

/// [`declare`], expanding by `rules`.
fn declare_with(
    trees: &[Syntax],
    relations: &mut Relations,
    rules: &Rules,
    declared: &mut Vec<(usize, Claim)>,
) -> Vec<(usize, Refusal)> {
    let mut refused = Vec::new();
    for (at, tree) in trees.iter().enumerate() {
        for tree in claims(tree, rules) {
            match Claim::read(&tree) {
                Ok(claim) => match relations.uncardinal(&claim) {
                    Some(known) => refused.push((
                        at,
                        (
                            Vec::new(),
                            Error::Uncardinal(claim.form.to_string(), known.form.to_string()),
                        ),
                    )),
                    None => match relations.supplants(&claim) {
                        Some(error) => refused.push((at, (Vec::new(), error))),
                        None => {
                            declared.push((at, claim.clone()));
                            relations.declare(claim);
                        }
                    },
                },
                Err(refusal) => refused.push((at, refusal)),
            }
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
    let mut defined = Vec::new();
    // The concepts an earlier document inferred the claims of, which a
    // definition of one of them here must give the same record.
    let prior = relations.clone();
    for _ in 0..=deriving.len() + 1 {
        let before = relations.clone();
        relations.begin_pass();
        defined.clear();
        said = infer(trees, &deriving, relations, &prior, rules, &mut defined);
        if *relations == before {
            break;
        }
    }
    if !defined.is_empty() {
        relations.define(&defined);
        settle_reads(relations);
    }
    refused.extend(said);
    refused
}

/// Find what a read of each concept binds, for the check of a write
/// ([`Claim::reads`]), from every definition held, this document's and
/// the ones before it, whatever order they came in: a concept is what its
/// definitions are between them ([`super::claim::either`]).
///
/// The concepts one reads are found before it. Among concepts that read
/// each other none is known at first: each round types the definitions
/// that read what the round before told anew, once all they read is
/// known. One defined only through itself holds nothing, and reads as its
/// claim says; one whose type does not come to rest reads as `any`.
pub(crate) fn settle_reads(relations: &mut Relations) {
    let held = relations.defined().clone();
    let concepts: Vec<&Concept> = held.keys().collect();
    let at: BTreeMap<&Concept, usize> = concepts.iter().copied().zip(0..).collect();
    let definitions: Vec<(usize, &Defined)> = held
        .values()
        .enumerate()
        .flat_map(|(at, definitions)| definitions.iter().map(move |known| (at, &**known)))
        .collect();
    let mut defining: Vec<Vec<usize>> = vec![Vec::new(); concepts.len()];
    // The concepts each definition reads, and each concept reads.
    let mut needs: Vec<BTreeSet<usize>> = Vec::new();
    let mut reads: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); concepts.len()];
    for (index, (concept, definition)) in definitions.iter().enumerate() {
        let needed: BTreeSet<usize> = definition
            .when
            .iter()
            .filter_map(|premise| super::fact_parts(premise)?.1.as_label())
            .flat_map(|name| relations.claims(name))
            .filter_map(|claim| at.get(&(claim.name.clone(), claim.the.clone())).copied())
            .collect();
        defining[*concept].push(index);
        reads[*concept].extend(&needed);
        needs.push(needed);
    }
    relations.forget_reads();
    for group in super::closure::groups(&reads) {
        let within: BTreeSet<usize> = group.iter().copied().collect();
        let mut typed: BTreeMap<usize, Arc<Type>> = BTreeMap::new();
        let mut found: BTreeMap<usize, Arc<Type>> = BTreeMap::new();
        let mut restless: BTreeSet<usize> = BTreeSet::new();
        let mut due: BTreeSet<usize> = within
            .iter()
            .flat_map(|at| &defining[*at])
            .copied()
            .collect();
        let mut round = 0;
        while !due.is_empty() {
            round += 1;
            let mut told: BTreeSet<usize> = BTreeSet::new();
            for index in std::mem::take(&mut due) {
                let (concept, definition) = definitions[index];
                let known = |need: &usize| !within.contains(need) || found.contains_key(need);
                if needs[index].iter().all(known) {
                    typed.insert(
                        index,
                        Arc::new(resolve::defined_type(definition, relations).bounded()),
                    );
                    told.insert(concept);
                }
            }
            let mut changed: BTreeMap<usize, Arc<Type>> = BTreeMap::new();
            for concept in told {
                // Each is bounded already, and what several are between
                // them is once all are told, in whatever order.
                let mut definitions = defining[concept].iter().filter_map(|at| typed.get(at));
                let between = definitions.next().map(|first| match definitions.next() {
                    None => first.clone(),
                    Some(second) => {
                        let both = super::claim::either(first, second);
                        let all =
                            definitions.fold(both, |all, next| super::claim::either(&all, next));
                        Arc::new(all.bounded())
                    }
                });
                if let Some(read) = between
                    && !restless.contains(&concept)
                    && found.get(&concept) != Some(&read)
                {
                    let read = match round > 2 * within.len() + 2 {
                        true => {
                            restless.insert(concept);
                            Arc::new(Type::Any)
                        }
                        false => read,
                    };
                    changed.insert(concept, read);
                }
            }
            for (concept, read) in &changed {
                relations.read_as_found(concepts[*concept], read);
            }
            due = within
                .iter()
                .flat_map(|at| &defining[*at])
                .filter(|index| needs[**index].iter().any(|need| changed.contains_key(need)))
                .copied()
                .collect();
            found.extend(changed);
        }
    }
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
    defined: &mut Vec<(usize, Concept, Arc<Defined>)>,
) -> Vec<(usize, Refusal)> {
    let mut refused = Vec::new();
    let mut inferred = Vec::new();
    // The head of the first definition of each concept that infers its
    // claim, and the record it gave.
    let mut heads: Vec<(String, Syntax, Type)> = Vec::new();
    let mut expanded: Vec<(usize, Expanded)> = Vec::new();
    for &at in deriving {
        match rules.expanded_all(&trees[at]) {
            Ok(Some(found)) => expanded.push((at, found)),
            Ok(None) => {}
            Err(refusal) => refused.push((at, refusal)),
        }
    }
    // A claim no rule of the form is named for is one of a relation of
    // the expansion's own, declared as written. Each is declared before
    // any concept infers a claim, so a concept over it reads as it says
    // wherever in the document it is written: a concept written before
    // the form that declares its claim does not infer a second claim of
    // that name.
    for (at, Expanded { cores, claims }) in &expanded {
        for claim in claims.iter().filter(|claim| {
            !cores
                .iter()
                .any(|core| owned(claims, core).as_ref() == Some(claim))
        }) {
            match Relations::own(claim) {
                Ok(declared) => match relations.supplants(&declared) {
                    Some(error) => refused.push((*at, (vec![Segment::Item(0)], error))),
                    None => relations.declare(declared),
                },
                Err((_, error)) => refused.push((*at, (vec![Segment::Item(0)], error))),
            }
        }
    }
    for (at, Expanded { cores, claims }) in &expanded {
        let (at, tree) = (*at, &trees[*at]);
        for core in cores {
            let declared = owned(claims, core);
            let own = declared.is_none();
            let concept = declare_concept(tree, core, declared, relations);
            if let Ok(found) = &concept {
                keep_derived(core, found.as_ref(), relations);
            }
            let kept = inferred.len();
            match concept {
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
            if let (Some(claim), Some(head)) = (inferred.get(kept), core.assert.first()) {
                let concept = (claim.name.clone(), claim.the.clone());
                let definition = Defined {
                    head: head.form.clone(),
                    when: core.when.iter().map(|member| member.form.clone()).collect(),
                    value: claim.value.clone(),
                };
                defined.push((at, concept, Arc::new(definition)));
            }
        }
    }
    relations.infer(inferred);
    refused
}

/// Keep in `relations` that the concept `core` defines derives into
/// its claim's attribute, `found` the claim it infers or `None` for one
/// a document declares, with the relations its body reads, each once in
/// the order read: a write of the attribute is refused, naming them
/// ([`Relations::derived_write`]).
fn keep_derived(core: &super::Core, found: Option<&Claim>, relations: &mut Relations) {
    if core.kind != super::core::Kind::Deduce {
        return;
    }
    let Some(name) = core.key("name").and_then(Syntax::as_label) else {
        return;
    };
    let attribute = match found {
        Some(claim) => claim.the.clone(),
        // A claim the document declares: the one whose record the
        // concept's fits, as `declare_concept` found it, of the claims of
        // its name, which may be several.
        None => {
            let when: Vec<_> = core
                .when
                .iter()
                .filter_map(|member| {
                    resolve::premise(member, relations, resolve::Unmarked::Within).ok()
                })
                .map(|(premise, _)| premise)
                .collect();
            let Some(head) = core.assert.first() else {
                return;
            };
            let members = members_of(name, &head.form, &when, &core.when, relations);
            match relations.concept_claim(name, &Type::Record(members)) {
                Some(claim) => claim.the.clone(),
                None => return,
            }
        }
    };
    let mut reads: Vec<String> = Vec::new();
    for member in &core.when {
        let Some((_, relation, _)) = super::fact_parts(&member.form) else {
            continue;
        };
        if let Some(read) = relation.as_label().map(|name| format!(":{name}"))
            && !reads.contains(&read)
        {
            reads.push(read);
        }
    }
    relations.derive(attribute, name.to_string(), reads);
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
        .filter_map(|member| resolve::premise(member, relations, resolve::Unmarked::Within).ok())
        .map(|(premise, _)| premise)
        .collect();
    let Some(head) = core.assert.first() else {
        return Ok(None);
    };
    let members = members_of(name, &head.form, &when, &core.when, relations);
    let read_as = resolve::members_read_as(&head.form, &core.when, relations);
    // A concept a claim of the document's declares keeps what that says.
    let infers = declared.is_some() || relations.declared(name).iter().all(|claim| claim.concept);
    if infers && let Some(error) = resolve::disjoint_member(&head.form, &core.when, relations) {
        return Err(error);
    }
    match declared {
        Some(claim) => Relations::concept(&claim, &members)
            .map(|mut claim| {
                claim.read_as = read_as;
                Some(claim)
            })
            .map_err(|(_, error)| error),
        // No claim declares its name: it infers its own.
        None if relations.declared(name).iter().all(|claim| claim.concept) => {
            let mut claim = Claim::inferred(
                name,
                Type::Record(members),
                match name.ends_with('*') {
                    true => Cardinality::Many,
                    false => Cardinality::One,
                },
            );
            claim.read_as = read_as;
            super::claim::validate_attribute(&claim.the)?;
            Ok(Some(claim))
        }
        None if !relations.has_concept(name, &Type::Record(members.clone())) => {
            Err(crate::Error::Refused(format!(
                "{tree} derives `:{name}`, and no claim of `:{name}` with its record is \
                 declared: declare a claim for it, `(claim (:{name} {}) \
                 :domain.name/{})`, or write the relation in full in its head, \
                 `:domain.name/{}`",
                Type::Record(members.clone()).form(),
                name.rsplit('/').next().unwrap_or(name),
                name.rsplit('/').next().unwrap_or(name)
            )))
        }
        None => Ok(None),
    }
}

/// The members of the record `head` concludes for the concept `name`
/// ([`resolve::concept_members`]). One that derives into a claim the
/// document declares, `(option any)` a member of it, is taken as well where
/// only its first read of that member says it may be missing, as it was
/// before reads of several types were met.
fn members_of(
    name: &str,
    head: &Syntax,
    when: &[super::Premise],
    written: &[super::Member],
    relations: &Relations,
) -> Vec<(String, super::claim::Field)> {
    let members = |missing| resolve::concept_members(head, when, written, relations, missing);
    let every = members(resolve::Missing::Every);
    if relations.declared(name).iter().all(|claim| claim.concept)
        || relations.has_concept(name, &Type::Record(every.clone()))
    {
        return every;
    }
    let first = members(resolve::Missing::First);
    // Only a claim of `any` was derived into so before.
    let taken = relations
        .concept_claim(name, &Type::Record(first.clone()))
        .is_some_and(|claim| match &claim.value {
            Type::Record(fields) => every.iter().zip(&first).all(|((name, one), (_, other))| {
                one.optional == other.optional
                    || fields
                        .iter()
                        .any(|(field, of)| field == name && of.kind == Type::Any)
            }),
            _ => true,
        });
    match taken {
        true => first,
        false => every,
    }
}

/// A concept's head as written, `(?p :x/pair {:a ?a :b ?b})`, and the
/// equalities of its body, `(?a = [:w ?b])`.
type Bindings = (Syntax, Vec<Syntax>);

/// The concepts `trees` define as a fact, `(concept (?p :x/pair {:a ?a
/// :b ?b}) …)`, by the relation each concludes, with what
/// [`inlined_bindings`] reads of each: its head and its body's
/// equalities, beside the tree that defines it.
fn concept_bindings(
    trees: &[Syntax],
    refused: impl Fn(usize) -> bool,
) -> BTreeMap<String, Vec<(usize, Bindings)>> {
    let mut defined: BTreeMap<String, Vec<(usize, Bindings)>> = BTreeMap::new();
    for (at, tree) in trees.iter().enumerate() {
        if refused(at) {
            continue;
        }
        let Some(operand) = tree.operand().filter(|_| tree.applies() == Some("concept")) else {
            continue;
        };
        let Some(head) = operand.items.first().filter(|head| is_fact(head)) else {
            continue;
        };
        let Some(relation) = super::fact_parts(head)
            .and_then(|(_, relation, _)| relation.as_label().map(str::to_string))
        else {
            continue;
        };
        let equalities: Vec<Syntax> = operand.items[1..]
            .iter()
            .filter(|premise| {
                matches!(super::formula_parts(premise), Some((_, "=", _)))
                    || matches!(premise, Syntax::Application(left, operand)
                        if matches!(&**left, Syntax::Tuple(_) | Syntax::Map(_))
                            && matches!(operand.items.as_slice(),
                                [Syntax::Reference(equal), Syntax::Variable(_)] if equal == "="))
            })
            .cloned()
            .collect();
        if !equalities.is_empty() {
            defined
                .entry(relation)
                .or_default()
                .push((at, (head.clone(), equalities)));
        }
    }
    defined
}

/// The equalities of each concept `defined` that `premise` reads, `(?p
/// :x/pair {:a ?h :b ?h})`, as the read binds them: each head member's
/// variable the variable or constant the read gives it, `(?h = [:w
/// ?h])`, and each other variable of the concept's body one of its own,
/// so a list the read would hold through the concept's bindings is told
/// as one its own premises would hold. A concept of several clauses
/// gives each clause's apart: a read matches through one of them.
fn inlined_bindings(
    premise: &Syntax,
    defined: &BTreeMap<String, Vec<Bindings>>,
) -> Vec<Vec<Syntax>> {
    let Some((Some(subject), relation, Syntax::Map(read))) = super::fact_parts(premise) else {
        return Vec::new();
    };
    let Some(concepts) = relation.as_label().and_then(|name| defined.get(name)) else {
        return Vec::new();
    };
    let mut inlined = Vec::new();
    for (clause, (head, equalities)) in concepts.iter().enumerate() {
        let Some((Some(Syntax::Variable(this)), _, Syntax::Map(members))) = super::fact_parts(head)
        else {
            continue;
        };
        let mut becomes: BTreeMap<String, Syntax> = BTreeMap::new();
        let mut held = Vec::new();
        for equality in equalities {
            equality.variables(&mut held);
        }
        for name in &held {
            becomes.insert(name.clone(), Syntax::Variable(format!("{name}'{clause}")));
        }
        if matches!(subject, Syntax::Variable(_) | Syntax::Constant(_)) {
            becomes.insert(this.clone(), subject.clone());
        }
        for (key, value) in members {
            let (Syntax::Variable(name), Some((_, given))) =
                (value, read.iter().find(|(other, _)| *other == key))
            else {
                continue;
            };
            if matches!(given, Syntax::Variable(_) | Syntax::Constant(_)) {
                becomes.insert(name.clone(), given.clone());
            }
        }
        inlined.push(
            equalities
                .iter()
                .map(|equality| crate::pattern::replaced(equality, &becomes))
                .collect(),
        );
    }
    inlined
}

/// The `:when` of a definition written as a map, as its terms,
/// `(deduce :when #{…} :assert #{…})`, or as a map its first item is,
/// `(deduce {:when #{…} :assert #{…}})`.
fn when_of(operand: &crate::syntax::Parameters) -> Option<&Syntax> {
    if let Some(when) = operand.terms.get("when") {
        return Some(when);
    }
    let Some(Syntax::Map(entries)) = operand.items.first() else {
        return None;
    };
    entries
        .iter()
        .find(|(key, _)| key.as_label() == Some("when"))
        .map(|(_, when)| when)
}

/// The refusal of `premises` that hold a list holding itself, read as
/// they are and through the bindings of each concept a premise reads
/// (`concepts`, [`inlined_bindings`]), each refusal saying the premise
/// it came through; `None` where nothing holds itself.
fn self_holding(premises: &[Syntax], concepts: &BTreeMap<String, Vec<Bindings>>) -> Option<Error> {
    if let Err(error) = super::closure::self_held(premises) {
        return Some(error);
    }
    for premise in premises {
        for inlined in inlined_bindings(premise, concepts) {
            let read = [premises.to_vec(), inlined].concat();
            if let Err(error) = super::closure::self_held(&read) {
                return Some(match error {
                    Error::Circular(name, path) => {
                        Error::Circular(name, [vec![premise.to_string()], path].concat())
                    }
                    Error::BoundTwice(name, first, second) => {
                        Error::BoundTwice(name, format!("{premise}, through {first}"), second)
                    }
                    other => other,
                });
            }
        }
    }
    None
}

/// Whether `tree` equates a list written out to a variable with the
/// list on the left, `([:h1 ?t] = ?h)`, outside what is quoted: what
/// [`equated_right`] rewrites, asked first so a tree with none, nearly
/// every one, is not copied.
fn equates_left(tree: &Syntax) -> bool {
    match tree {
        Syntax::Application(operator, operand) => {
            if matches!(tree.applies(), Some("syntax" | "quote")) {
                return false;
            }
            let left = matches!(
                (&**operator, operand.items.as_slice()),
                (Syntax::Tuple(_), [Syntax::Reference(equal), Syntax::Variable(_)]) if equal == "="
            );
            left || equates_left(operator)
                || operand
                    .items
                    .iter()
                    .chain(operand.terms.values())
                    .any(equates_left)
        }
        Syntax::Tuple(items) => items.iter().any(equates_left),
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| equates_left(key) || equates_left(value)),
        _ => false,
    }
}

/// `tree` with each list equated to a variable, `([:h1 ?t] = ?h)`, the
/// equality written the other way round, `(?h = [:h1 ?t])`. What is
/// quoted, or a template, is as written.
fn equated_right(tree: &Syntax) -> Syntax {
    match tree {
        Syntax::Application(operator, operand) => {
            if matches!(tree.applies(), Some("syntax" | "quote")) {
                return tree.clone();
            }
            if let (Syntax::Tuple(_), [Syntax::Reference(equal), variable @ Syntax::Variable(_)]) =
                (&**operator, operand.items.as_slice())
                && equal == "="
                && operand.terms.is_empty()
            {
                return super::apply_parts(variable.clone(), "=", (**operator).clone());
            }
            Syntax::Application(
                Box::new(equated_right(operator)),
                crate::syntax::Parameters {
                    items: operand.items.iter().map(equated_right).collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(name, term)| (name.clone(), equated_right(term)))
                        .collect(),
                },
            )
        }
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(equated_right).collect()),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (equated_right(key), equated_right(value)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Put `trees` through the phases, declaring into `relations`, and
/// keeping into `rules` the rules about syntax they write. A view whose
/// markup repeats, or places the markup of another such view, is read as
/// the view whose head holds its markup ([`super::view`]), and kept as a
/// shape.
pub(crate) fn read(trees: &[Syntax], relations: &mut Relations, rules: &mut Rules) -> Phased {
    let mut phased = Phased::default();
    relations.begin_document();
    // A form that names what the notation names itself is refused before
    // anything of it is declared or kept.
    let written = trees;
    let (trees, mut refused) = hold(written, Rule::is);
    let (defined, undefined) = define(&trees, rules);
    refused.extend(undefined);
    let (mut trees, held) = hold(&trees, |_| true);
    refused.extend(held);
    // A form not written on its own, a write with premises (R58) or a
    // bare fact, is refused as written, before a fold or a closure of its
    // premises says anything of them ([`super::core::unwritten`]).
    for (at, tree) in written.iter().enumerate() {
        if refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        if let Some(error) = super::core::unwritten(tree) {
            trees[at] = Syntax::Blank;
            refused.push((at, (Path::new(), error)));
        }
    }
    // A read folding in its term reads the relation a rule of its own
    // derives, declared here so what reads it is typed by it. It is
    // lifted before a spread is read, so `{_ (distinct ?b)}` among
    // premises is a fold and no spread; the claims the document declares
    // say what each relation folded holds.
    let mut folds: BTreeMap<usize, Vec<Syntax>> = BTreeMap::new();
    // The claim and the answer of each select's head fold, which is named
    // by what it folds once its premises are resolved
    // ([`super::fold::named`]).
    let mut heads: BTreeMap<usize, (Syntax, (String, String, String))> = BTreeMap::new();
    // What the claims say is read only where a form folds: a document
    // with no fold, nearly every one, copies nothing.
    let display = |word: &str| rules.builtin(word).is_some();
    let folding = trees
        .iter()
        .any(|tree| super::fold::reads_a_fold(tree, &display));
    let mut declared = match folding {
        true => relations.clone(),
        false => Relations::default(),
    };
    if folding {
        for tree in &trees {
            for claim in claims(tree, rules) {
                if let Ok(claim) = Claim::read(&claim) {
                    declared.declare(claim);
                }
            }
        }
    }
    // The relations the concepts this document defines give a claim: a
    // head fold over one is refused before the concept's claim is
    // declared. A claim an expansion holds beside its rules is declared
    // for the fold as it will be, and a concept over a claim declared
    // apart, so held, reads as the claim says.
    let concepts_defined: BTreeSet<String> = match folding {
        true => {
            let (named, held) = concepts_of(&trees, rules);
            for claim in held {
                declared.declare(claim);
            }
            named
                .into_iter()
                .filter(|name| declared.declared(name).iter().all(|claim| claim.concept))
                .collect()
        }
        false => BTreeSet::new(),
    };
    for (at, tree) in trees.iter_mut().enumerate() {
        if refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        match super::fold::lift(tree, at, &declared, &display, &concepts_defined) {
            Ok(Some(lifted)) => {
                let fold = lifted.answers.first().map(|(fold, _, _)| fold.clone());
                if lifted.transient
                    && let (Some(claim), Some(answer)) =
                        (lifted.claims.first(), lifted.answers.first())
                {
                    heads.insert(at, (claim.clone(), answer.clone()));
                }
                for (fold, domain, name) in lifted.answers {
                    relations.answer_fold(fold, domain, name);
                }
                for claim in &lifted.claims {
                    match (Claim::read(claim), &fold) {
                        (Ok(claim), Some(fold)) if lifted.transient => {
                            relations.declare_transient(claim, fold.clone())
                        }
                        (Ok(claim), _) => relations.declare(claim),
                        (Err(refusal), _) => refused.push((at, refusal)),
                    }
                }
                *tree = lifted.tree;
                if lifted.transient {
                    phased.laid.insert(at);
                }
                folds.insert(at, lifted.rules);
            }
            Ok(None) => {}
            Err(refusal) => refused.push((at, refusal)),
        }
    }
    // A list among a form's premises that would hold itself is refused
    // as a concept's closure refuses it, in a select, a `deduce`, an
    // `induce`, an effect and a display macro's view as much as in a
    // concept: none of them ever matches
    // (`crate::phase::closure::self_held`). A read of a concept this
    // document defines is read with the bindings of its body
    // ([`inlined_bindings`]), so a list it would hold through the
    // concept's own is refused too, and so is a read of a concept an
    // earlier document defined, through the bindings that document kept
    // ([`Relations::bindings`]): the refusal is the reading document's,
    // and what defined the concept stands. A rule about syntax is a
    // template.
    let own = concept_bindings(&trees, |at| refused.iter().any(|(held, _)| *held == at));
    let mut concepts = relations.bindings().clone();
    for (relation, clauses) in &own {
        let kept = concepts.entry(relation.clone()).or_default();
        for (_, clause) in clauses {
            if !kept.contains(clause) {
                kept.push(clause.clone());
            }
        }
    }
    for (at, tree) in trees.iter().enumerate() {
        if Rule::is(tree) || refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        let Some(operand) = tree.operand() else {
            continue;
        };
        let premises: Vec<Syntax> = match tree.applies() {
            Some("select") => operand.items.clone(),
            Some("concept" | "deduce" | "induce" | "assert" | "retract")
                if operand.items.first().is_some_and(is_fact) =>
            {
                operand.items.get(1..).unwrap_or_default().to_vec()
            }
            // An effect's head is a premise, and so is each part of its
            // body but its attributes and its writes, `(assert …)` and
            // `(retract …)`.
            Some(EFFECT) if operand.items.first().is_some_and(is_fact) => {
                let Some((head, mut rest)) = operand.items.split_first() else {
                    continue;
                };
                while let [key, _, after @ ..] = rest
                    && key.as_label().is_some()
                {
                    rest = after;
                }
                std::iter::once(head.clone())
                    .chain(
                        rest.iter()
                            .filter(|part| !matches!(part.applies(), Some("assert" | "retract")))
                            .cloned(),
                    )
                    .collect()
            }
            // The map form, `(deduce {:when #{…} :assert #{…}})`: the
            // members of its `:when`.
            Some("concept" | "deduce" | "induce") => match when_of(operand) {
                Some(Syntax::Map(members)) => {
                    members.iter().map(|(_, member)| member.clone()).collect()
                }
                _ => continue,
            },
            Some(word) if display(word) => operand.items.get(1..).unwrap_or_default().to_vec(),
            _ => continue,
        };
        // What an effect or an `induce` reads is not closed, so a constant
        // tied to a variable of another type is refused here.
        let mistyped = || match tree.applies() {
            Some("effect" | "induce") => super::closure::mistyped(&premises).err(),
            _ => None,
        };
        if let Some(error) = self_holding(&premises, &concepts).or_else(mistyped) {
            refused.push((at, (Vec::new(), error)));
        }
    }
    // What the concepts it defines bind is kept for the documents after
    // it, where a read of them is checked through it.
    for (relation, clauses) in
        concept_bindings(&trees, |at| refused.iter().any(|(held, _)| *held == at))
    {
        for (at, clause) in clauses {
            relations.keep_bindings(at, relation.clone(), clause);
        }
    }
    // A list equated to a variable, `([:h1 ?t] = ?h)`, is read as the
    // equality written the other way round, `(?h = [:h1 ?t])`, which is
    // what every later phase reads.
    for (at, tree) in trees.iter_mut().enumerate() {
        if !Rule::is(tree) && !refused.iter().any(|(held, _)| *held == at) && equates_left(tree) {
            *tree = equated_right(tree);
        }
    }
    // And so is one among the premises a select's head fold laid, which
    // holds them as the select's author wrote them.
    for laid in folds.values_mut() {
        for rule in laid.iter_mut() {
            if equates_left(rule) {
                *rule = equated_right(rule);
            }
        }
    }
    // Each spread of rows a definition's value holds is read as the
    // repeat its shape reads (`crate::view::shape::spread`). A rule
    // about syntax is a template.
    let mut claimed: Option<Relations> = None;
    for (at, tree) in trees.iter_mut().enumerate() {
        let defines =
            matches!(tree.applies(), Some("concept" | "deduce" | "induce")) && !Rule::is(tree);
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
        if agreed_head && matches!(tree.applies(), Some("concept" | "deduce")) {
            // A number written out tied to a variable read as two number
            // types is refused before the closure makes it the constant
            // of every read (`super::resolve::tied_across_number_types`).
            let body = tree
                .operand()
                .map(|operand| operand.items[1..].to_vec())
                .unwrap_or_default();
            let known = claimed.get_or_insert_with(|| {
                let mut known = relations.clone();
                for tree in written {
                    for claim in claims(tree, rules) {
                        if let Ok(claim) = Claim::read(&claim) {
                            known.declare(claim);
                        }
                    }
                }
                known
            });
            if let Some((tie, error)) = super::resolve::tied_across_number_types(&body, known) {
                let path = body
                    .iter()
                    .position(|premise| *premise == tie)
                    .map(|at| vec![Segment::Item(at + 1)])
                    .unwrap_or_default();
                refused.push((at, (path, error)));
                continue;
            }
            // A read of no declared type whose variable a number is tied
            // to is read through the type the other reads give it, before
            // the closure makes the number its value (#1071).
            let lensed = super::resolve::hole_lenses(&body, known);
            if lensed != body
                && let Syntax::Application(_, operand) = tree
            {
                operand.items.truncate(1);
                operand.items.extend(lensed);
            }
            // One whose equalities are all it holds, `(?layer = :memory)`
            // beside an `unless`, keeps them: they are what must hold.
            let holds = |tree: &Syntax| {
                tree.operand().is_some_and(|operand| {
                    operand.items[1..]
                        .iter()
                        .any(|premise| premise.applies() != Some("unless"))
                })
            };
            let closing = match tree.applies() {
                Some("deduce") => super::closure::closed_deduce,
                _ => super::closure::closed_definition,
            };
            match closing(tree) {
                Ok(closed) if holds(&closed) || !holds(tree) => *tree = closed,
                Ok(_) => {}
                Err(error) => refused.push((at, (Vec::new(), error))),
            }
        }
    }
    // A form a display macro expands has its markup and handlers checked
    // by the macro ([`super::Macro`]).
    let mut kept = Vec::new();
    let mut primitives = Vec::new();
    // A rule about syntax is a template, spelled as a primitive `deduce`
    // is: what its template writes is checked where a form uses it.
    let primitive = |tree: &Syntax| {
        tree.applies() == Some("deduce")
            && !Rule::is(tree)
            && tree.operand().is_some_and(|operand| {
                operand.items.is_empty() || matches!(operand.items.first(), Some(Syntax::Map(_)))
            })
    };
    for (at, tree) in trees.iter_mut().enumerate() {
        if refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        // A rule about syntax is a template: what it matches is not read,
        // and what it writes is checked where a form uses it.
        let template = Rule::is(tree);
        let traced = traced(tree, rules);
        if let Some(refusal) = traced.refused.clone() {
            refused.push((at, refusal));
            continue;
        }
        if !traced.macroed.is_empty() {
            kept.push(at);
        }
        if primitive(tree) {
            // A primitive `deduce` is the core form a view expands to:
            // the events in the markup of its head are checked below.
            primitives.push(at);
        } else if !template {
            // A handler is held only in the markup of a display macro,
            // and every other form the tree stands for is checked for
            // one, a form a rule about syntax writes beside a view too.
            if let Some(error) = stray(&traced, rules) {
                refused.push((at, (Vec::new(), error)));
            }
        }
    }
    phased.claims.extend(defined);
    for (at, refusal) in refused {
        phased.refuse(at, &written[at], refusal);
    }
    for (at, refusal) in declare_with(&trees, relations, rules, &mut phased.declared) {
        phased.refuse(at, &written[at], refusal);
    }
    phased
        .claims
        .extend(phased.declared.iter().map(|(at, _)| *at));
    // What each display macro checks once the claims are declared: the
    // commands its handlers post.
    for at in kept {
        if phased.refused.contains_key(&at) {
            continue;
        }
        let tree = &trees[at];
        let macros = traced(tree, rules).macroed;
        // A refusal is said at the written part: in the form the macro
        // took where it is written as it took it, or at the refused part
        // where a rule about syntax passed it through as written.
        let checked = macros.iter().try_for_each(|(expander, site, path)| {
            expander
                .check(site, relations)
                .map_err(|(inside, error)| match path {
                    Some(path) => ([path.as_slice(), &inside].concat(), error),
                    None => (
                        node_at(site, &inside)
                            .and_then(|part| placed(tree, part))
                            .unwrap_or_default(),
                        error,
                    ),
                })
        });
        if let Err(refusal) = checked {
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
        // `(retract rule:…)`, a stored rule's entity alone: the rule
        // stored under it is retracted where the document is applied.
        // The spelling is provisional (L15).
        if tree.applies() == Some("retract")
            && let Some(operand) = tree.operand()
            && operand.terms.is_empty()
            && let [entity @ Syntax::Constant(dialog_corpus::Value::Entity(_))] =
                operand.items.as_slice()
        {
            phased.primitive.insert(
                at,
                vec![super::apply(crate::compile::UNRULED, vec![entity.clone()])],
            );
            continue;
        }
        // `(retract (effect :todo/toggle! :name :app.todo/flip))`: the
        // effects stored on the trigger under the name are revoked where
        // the document is applied, the trigger resolved here.
        if tree.applies() == Some("retract")
            && let Some(operand) = tree.operand()
            && operand.terms.is_empty()
            && let [effect] = operand.items.as_slice()
            && effect.applies() == Some(EFFECT)
        {
            match revoked(effect, relations) {
                Ok(revoke) => {
                    phased.primitive.insert(at, vec![revoke]);
                }
                Err((inside, error)) => {
                    let mut path = vec![Segment::Item(0)];
                    path.extend(inside);
                    phased.refuse(at, tree, (path, error));
                }
            }
            continue;
        }
        // A select is lowered first, so a fault in its premises is refused
        // as the select's, in its words, before the rule a fold of it lays
        // over the same premises is resolved.
        let mut asked = match ask::lower(tree, relations) {
            Ok(asked) => asked,
            Err(refusal) => {
                phased.refuse(at, tree, refusal);
                continue;
            }
        };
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
                    let mut laid: Vec<Syntax> = resolved.into_iter().flatten().collect();
                    if let Some((mut claim, (fold, domain, name))) = heads.remove(&at) {
                        let the = format!("{domain}/{name}");
                        let named = super::fold::named(
                            &fold,
                            &the,
                            &mut claim,
                            &mut laid,
                            asked.as_mut(),
                            relations,
                        )
                        .map_err(|error| (Path::new(), error))
                        .and_then(|named| Ok((named, Claim::read(&claim)?)));
                        match named {
                            Ok((named, claim)) => {
                                relations.declare_transient(claim, named.clone());
                                relations.answer_fold(named, domain, name);
                            }
                            Err(refusal) => {
                                phased.refuse(at, tree, refusal);
                                continue;
                            }
                        }
                    }
                    phased.folds.insert(at, laid);
                }
                Err(refusal) => {
                    phased.refuse(at, tree, refusal);
                    continue;
                }
            }
        }
        if let Some(lowered) = asked {
            phased.primitive.insert(at, vec![lowered]);
            continue;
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
            Ok(resolved) if resolved.is_empty() => {
                phased.refuse(at, tree, (Path::new(), Error::Unknown(tree.to_string())));
            }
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

/// The word of an effect: `(effect head :name … premise… (assert …))`
/// defines one (`prelude.clj`), and `(retract (effect trigger :name …))`
/// revokes the effects stored on a trigger under a name.
pub(crate) const EFFECT: &str = "effect";

/// The primitive form of `(retract (effect :todo/toggle! :name
/// :app.todo/flip))`, `effect` its operand: the revoke of every effect
/// stored firing on the trigger whose body calls it the name, or, of
/// `:name _`, of every effect on the trigger
/// ([`Step::Revoke`](crate::Step::Revoke)). The trigger is written as an
/// effect's head writes it and resolved through the claims of `relations`
/// to the attribute an effect is stored firing on; one written in full,
/// a dotted domain and a name, no claim declares as a short name is that
/// attribute. A trigger no claim declares is refused as a read of it is,
/// [`Relations::undeclared`]; one of several claims keeping their facts
/// under several attributes is refused, [`Error::Ambiguous`], as which is
/// meant is not said: a revoke resolves the trigger by its name alone,
/// where an effect's head is told among claims of one name by its value,
/// so such a trigger is revoked by the attribute written in full.
fn revoked(effect: &Syntax, relations: &Relations) -> Result<Syntax, Refusal> {
    let shape = "an effect is revoked by its trigger and its name, `(retract (effect \
                 :todo/toggle! :name :app.todo/flip))`, or every effect on a trigger by `:name _`";
    let operand = effect.operand().filter(|operand| operand.terms.is_empty());
    let Some([trigger, key, name]) = operand.map(|operand| operand.items.as_slice()) else {
        return Err((
            Vec::new(),
            Error::Refused(format!("{effect} revokes no effect: {shape}")),
        ));
    };
    if key.as_label() != Some("name") {
        return Err((
            vec![Segment::Item(1)],
            Error::Refused(format!("{effect} revokes no effect: {shape}")),
        ));
    }
    let Some(written) = trigger.as_label() else {
        return Err((
            vec![Segment::Item(0)],
            Error::Refused(format!("{trigger} is no trigger: {shape}")),
        ));
    };
    let claims = relations.claims(written);
    let mut attributes: Vec<&str> = Vec::new();
    for claim in claims {
        if !attributes.contains(&claim.the.as_str()) {
            attributes.push(&claim.the);
        }
    }
    let attribute = match attributes.as_slice() {
        [one] => one.to_string(),
        [] if super::claim::attribute_shape(written) => written.to_string(),
        [] => return Err((vec![Segment::Item(0)], relations.undeclared(written))),
        several => {
            return Err((
                vec![Segment::Item(0)],
                Error::Ambiguous(
                    trigger.to_string(),
                    several
                        .iter()
                        .map(|attribute| format!(":{attribute}"))
                        .collect(),
                ),
            ));
        }
    };
    let name = match name {
        Syntax::Blank => Syntax::Blank,
        named => match named.as_label() {
            Some(label) if label.parse::<dialog_query::attribute::Relation>().is_ok() => {
                super::keyword(label)
            }
            _ => {
                return Err((
                    vec![Segment::Item(2)],
                    Error::Unnamed("name".into(), named.to_string()),
                ));
            }
        },
    };
    Ok(super::apply(
        crate::compile::REVOKED,
        vec![super::keyword(&attribute), name],
    ))
}
