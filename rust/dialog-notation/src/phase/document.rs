//! A document's forms through the phases, for the analyzer: what each
//! form in the agreed spelling is after them, a primitive form or what
//! is asked, and what it declares.
//!
//! Claims are read first, then what queries and concepts declare, so
//! the order a document writes its forms in does not matter, and each
//! stays declared for the documents after it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::Error;
use crate::diagnostic::Diagnostic;
use crate::syntax::{ASK, Named, QUERY, Syntax, WHILE};
#[cfg(feature = "repository")]
use crate::syntax_rules::is_marked;
use crate::view::shape::ShapeError;
use crate::written::{Path, Segment};

use super::claim::{
    Cardinality, Claim, Concept, Defined, Derivation, Relations, Type, misnamed, misspelled,
    overlaps,
};
use super::expand::{Expanded, Walk, Words, placed, several};
use super::resolve::Judged;
use super::{Core, Refusal, Refusals, ask, is_fact, node_at, resolve};

mod walks;

use walks::{Expands, Walks};

/// What the phases made of a document.
#[derive(Debug, Default)]
pub(crate) struct Phased {
    /// The primitive forms each tree in the agreed spelling came to, by
    /// the tree: what is compiled.
    pub primitive: BTreeMap<usize, Vec<Syntax>>,
    /// The trees that declare and give no rule: claims.
    pub claims: BTreeSet<usize>,
    /// Author-declared claims, paired with the index of the pre-expansion form.
    pub declared: Vec<(usize, Claim)>,
    /// The trees refused here, each with its refusals.
    pub refused: BTreeMap<usize, Vec<Diagnostic>>,
    /// The primitive forms of the rules each tree's folding reads derive
    /// by ([`super::fold`]): compiled before the tree's own, and laid
    /// over a select's read alone.
    pub folds: BTreeMap<usize, Vec<Syntax>>,
    /// The trees whose [`folds`](Self::folds) are a select's head fold's,
    /// laid over that select alone and never stored: a repeat of the
    /// select is a repeat of them.
    pub laid: BTreeSet<usize>,
    /// What to say of each tree that does not refuse it.
    pub warned: BTreeMap<usize, Vec<String>>,
    /// The core forms each tree came to, in its author's names and types:
    /// what a warning of a rule kept is judged by again.
    pub cores: BTreeMap<usize, Vec<Arc<super::Core>>>,
}

impl Phased {
    fn refuse(&mut self, at: usize, tree: &Syntax, (inside, error): Refusal) {
        let form = node_at(tree, &inside)
            .cloned()
            .unwrap_or_else(|| tree.clone());
        let mut path = vec![Segment::Item(at)];
        path.extend(inside);
        let said = Diagnostic::refused(Some(form), path, error);
        let refused = self.refused.entry(at).or_default();
        if !refused.contains(&said) {
            refused.push(said);
        }
    }

    /// Refuse the form at `at`, `written` as its author wrote it, for
    /// each of `refusals`, whose ways are into `read`, what it was read
    /// as ([`way_as_written`]). A part of it already refused, or one a
    /// part of which is, is not refused again.
    fn refuse_each(&mut self, at: usize, written: &Syntax, read: &Syntax, refusals: Refusals) {
        let said: Vec<Path> = self
            .refused
            .get(&at)
            .into_iter()
            .flatten()
            .map(|refused| refused.path.get(1..).unwrap_or_default().to_vec())
            .collect();
        for (inside, error) in refusals {
            let place = way_as_written(written, read, inside);
            let again = said.iter().any(|said| {
                !said.is_empty() && (place.starts_with(said) || said.starts_with(&place))
            });
            if !again {
                self.refuse(at, written, (place, error));
            }
        }
    }
}

/// The way into `written`, a form as its author wrote it, to the part
/// `inside` is the way to in `read`, what the form was read as: a fold
/// lifted out of its premises, an equality closed. The outermost part
/// around it that is written as it is read says where; where none is, it
/// is the whole form.
fn way_as_written(written: &Syntax, read: &Syntax, inside: Path) -> Path {
    let part = node_at(read, &inside);
    if part.is_some() && node_at(written, &inside) == part {
        return inside;
    }
    (1..=inside.len())
        .find_map(|length| {
            let (outer, inner) = inside.split_at(length);
            let mut way = placed(written, node_at(read, outer)?)?;
            way.extend(inner.iter().cloned());
            Some(way)
        })
        .unwrap_or_default()
}

/// Each rule a form stands for, of what it `expands` to, resolved by
/// `resolve`, beside the core forms they are of, or what each is refused for.
fn resolved(
    expands: &Expands,
    resolve: impl Fn(&Core) -> Result<resolve::Resolved, Refusals>,
) -> Result<(Vec<resolve::Resolved>, Vec<Core>), Refusals> {
    let cores: Vec<Core> = match expands {
        Ok(Some(expanded)) => (expanded.cores.iter()).map(Core::unnamed).collect(),
        Ok(None) => Vec::new(),
        Err(refusal) => return Err(refusal.clone().into()),
    };
    let mut resolved = Vec::new();
    let mut refused = Vec::new();
    for core in &cores {
        match resolve(core) {
            Ok(rule) => resolved.push(rule),
            Err(refusals) => refused.extend(refusals),
        }
    }
    Refusals::gathered(refused)?;
    Ok((resolved, cores))
}

/// The name `part` writes, a keyword or a word.
fn label(part: &Syntax) -> Option<&str> {
    match part {
        Syntax::Reference(name) => Some(name),
        other => other.as_label(),
    }
}

/// Whether `name` is one the notation writes itself, which no document
/// may claim, write or read: a name under its namespace, `dialog.n…`, or a
/// relation it derives, `dialog.n.c.<hash>/is`.
fn notation_names(name: &str) -> bool {
    let name = name.strip_suffix(':').unwrap_or(name);
    matches!(crate::syntax::named(name), Named::Reserved | Named::Derived)
        || super::fold::is_short(name)
}

/// The first part of `tree` that names what the notation names itself
/// ([`notation_names`]), the way to it and the name as written; or a
/// variable the notation makes, `?x[0]`, which the reader never reads.
pub(crate) fn reserved(tree: &Syntax) -> Option<(Path, String)> {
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

/// The relation a rule about syntax reads the form it is about by.
const FORM: &str = "syntax-form";

/// Whether a fact of `tree`, a rule, reads a form as a rule about syntax
/// does, outside a backtick and a quote.
fn reads_form(tree: &Syntax) -> bool {
    if matches!(tree.applies(), Some("quasiquote" | "quote")) {
        return false;
    }
    match tree {
        Syntax::Application(_, operand) => {
            operand.items.first().and_then(Syntax::as_label) == Some(FORM)
                || operand
                    .items
                    .iter()
                    .chain(operand.terms.values())
                    .any(reads_form)
        }
        Syntax::Map(entries) => entries.iter().any(|(_, value)| reads_form(value)),
        _ => false,
    }
}

/// What is said of `tree`, a rule about syntax that reached the phases.
/// The rule engine evaluates it, over a branch, before a form comes here
/// (`syntax_rules`). What checks forms with no branch, `syntax-analyze`,
/// cannot expand by it, and one that a form expands to is not in force for
/// its own document yet. Both are said, rather than that the relations it
/// names are undeclared.
fn about_syntax(tree: &Syntax) -> Error {
    Error::Unsupported(format!(
        "{tree} is a rule about syntax, and nothing evaluates it here: a check that reads a \
         branch evaluates one its document writes, and not one that a form of it expands to"
    ))
}

/// `trees` with each one that names what the notation names itself put out
/// of the way, a blank in its place so the others keep theirs, and each of those refused as [`crate::Error::Reserved`]:
/// a document may not claim, write or read a name the notation writes
/// itself, so nothing of it is declared or kept.
fn hold(trees: &[Syntax]) -> (Vec<Syntax>, Vec<(usize, Refusal)>) {
    let mut kept = trees.to_vec();
    let mut refused = Vec::new();
    for (at, tree) in trees.iter().enumerate() {
        if let Some((path, name)) = reserved(tree) {
            kept[at] = Syntax::Blank;
            refused.push((at, (path, crate::Error::Reserved(name))));
        }
    }
    (kept, refused)
}

/// Declare into `relations` what `trees` declare: each claim, and the
/// claim a view infers for its page. Claims first, so a form may come before
/// what it uses. What is refused is given back, by the tree. The forms
/// are expanded by Dialog's own words, and by no rule about syntax.
///
/// The built-in macros are `view/html` alone ([`Words::new`]): a macro a
/// host registers with [`Analyzer::with_macro`](crate::Analyzer::with_macro) is not known
/// here, and no macro's [`check`](super::Macro::check) is asked, so a
/// handler's command is not checked. What the analyzer declares and
/// refuses is [`crate::check`]'s.
pub fn declare(trees: &[Syntax], relations: &mut Relations) -> Vec<(usize, Refusal)> {
    let words = Words::new();
    let (trees, mut refused) = hold(trees);
    relations.begin_declaration();
    refused.extend(declare_with(
        &trees,
        relations,
        &Walks::of(&words),
        &mut Vec::new(),
    ));
    refused
}

/// What the concepts `trees` define come to, before they are declared
/// ([`infer`], [`declare_concept`]): the relations each a rule of a
/// tree's expansion is named for, `(assert …)` written, a rule about
/// syntax's or `view/html`'s, or a `deduce` with a `:name`; and each
/// claim such a tree's expansion holds beside its rules, declared
/// as written (`Relations::own`), as `infer` declares it: only a tree
/// that derives, as `infer` reads only those. A claim beside an `assert`
/// or a `deduce` with no `:name` is declared by no phase.
fn concepts_of(trees: &[Syntax], walks: &Walks) -> (BTreeSet<String>, Vec<Claim>) {
    let mut named: BTreeSet<String> = BTreeSet::new();
    let mut held: Vec<Claim> = Vec::new();
    for (at, tree) in trees.iter().enumerate() {
        if !derives(at, tree, walks) {
            continue;
        }
        let expands = walks.expanded(at, tree);
        let Ok(Some(Expanded { cores, claims })) = &*expands else {
            continue;
        };
        for claim in claims {
            if let Ok(claim) = Relations::own(claim) {
                held.push(claim);
            }
        }
        named.extend((cores.iter().flat_map(Core::each)).filter_map(|core| {
            let name = core.key("name").and_then(Syntax::as_label);
            name.map(str::to_string)
        }));
    }
    (named, held)
}

/// Whether `tree` expands, by `words`, through the word of a concept:
/// what declares the claim it derives into, or is refused for having
/// none. A display macro's view is one, once it is expanded.
fn derives(at: usize, tree: &Syntax, walks: &Walks) -> bool {
    // The steps up to a refusal, bounded as any expansion is.
    walks
        .walked(at, tree)
        .steps
        .iter()
        .any(|step| step.rule == super::expand::word::conclude::STEP)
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

/// What a tree is on its way through `words`, form by form.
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

/// The relations the views of `tree` are of, by the name each is written
/// by: a rule a macro writes beside a view is none.
fn viewed(at: usize, tree: &Syntax, walks: &Walks) -> BTreeSet<String> {
    let views = traced(at, tree, walks).macroed;
    let heads = views.iter().filter_map(|(_, view, _)| {
        let head = view.operand()?.items.first()?;
        super::fact_parts(head)?.1.as_label().map(String::from)
    });
    heads.collect()
}

/// `tree` traced through `words` ([`Traced`]): which forms a built-in
/// macro took, whether one refused, and, for each form it stood for at
/// its last step, whether a macro made it. A step at one
/// of `(all form…)` makes what it gives of that one; a step at the whole
/// form makes what it gives of the whole.
fn traced<'r>(at: usize, tree: &Syntax, walks: &Walks<'r>) -> Traced<'r> {
    let words = walks.words;
    let walk = walks.walked(at, tree);
    let Walk {
        steps,
        refused,
        by_macro,
        ..
    } = &*walk;
    let mut macroed = Vec::new();
    let mut before = tree.clone();
    let mut made = vec![Made::default(); forms_of(tree).len()];
    for step in steps {
        if step.builtin
            && let Some(expander) = words.builtin(&step.rule)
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
        // A step inside a form leaves the forms the tree stands for as
        // many as they were: a way past the form, or past one of several.
        let top = usize::from(several(&before).is_some());
        if step.path.len() > top {
            if step.builtin {
                match step.path.first() {
                    Some(Segment::Item(at)) if top == 1 && *at < made.len() => {
                        made[*at] = stamp(made[*at]);
                    }
                    _ => made = made.iter().copied().map(stamp).collect(),
                }
            }
            before = step.form.clone();
            continue;
        }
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
        refused: refused.clone().filter(|_| *by_macro),
        forms,
    }
}

/// The first handler a form `traced` stood for holds where no built-in
/// macro made the form, a display's markup it checked: a handler a
/// concept, a rule or a select computes, or a rule about syntax writes
/// beside a display macro's form ([`super::expand::stray_handler`]). A
/// form of a macro's word left unexpanded, as a refusal of another form
/// stopped the walk, is the macro's.
fn stray(traced: &Traced, words: &Words) -> Option<crate::Error> {
    traced
        .forms
        .iter()
        .filter(|(form, made)| {
            !made.by_macro
                && !form
                    .applies()
                    .is_some_and(|word| words.builtin(word).is_some())
        })
        .find_map(|(form, _)| super::expand::stray_handler(form))
}

/// The claims a declaration expands to. A concept also expands to a rule,
/// so its inferred relation is handled separately by `infer`.
fn claims(at: usize, tree: &Syntax, walks: &Walks) -> Vec<Syntax> {
    if tree.applies() == Some("concept") {
        return vec![tree.clone()];
    }
    let walk = walks.walked(at, tree);
    let Some(last) = walk.steps.last().filter(|_| walk.refused.is_none()) else {
        return Vec::new();
    };
    let forms = forms_of(&last.form);
    if forms.iter().all(|form| form.applies() == Some("concept")) {
        forms
    } else {
        Vec::new()
    }
}

/// The entity of the claim `tree` takes back, `(uninstall concept:…)`, where it does.
pub(crate) fn retracted_claim(tree: &Syntax) -> Option<String> {
    let retracts = matches!(tree.applies(), Some(UNINSTALL | crate::compile::UNRULED));
    let [Syntax::Constant(dialog_corpus::Value::Entity(of))] =
        tree.operand().filter(|_| retracts)?.items.as_slice()
    else {
        return None;
    };
    crate::claimed::is_claim(of).then(|| of.to_string())
}

/// [`declare`], expanding by `words`.
fn declare_with(
    trees: &[Syntax],
    relations: &mut Relations,
    walks: &Walks,
    declared: &mut Vec<(usize, Claim)>,
) -> Vec<(usize, Refusal)> {
    let mut refused = Vec::new();
    let mut read = Vec::new();
    for (at, tree) in trees.iter().enumerate() {
        for tree in claims(at, tree, walks) {
            match Claim::read(&tree) {
                Ok(claim) => read.push((at, claim)),
                Err(refusal) => refused.push((at, refusal)),
            }
        }
    }
    // A claim the document takes back as well, wherever, gives way to one it
    // could not stand beside: a document may keep every line it ever had.
    let retracted: BTreeSet<String> = trees.iter().filter_map(retracted_claim).collect();
    let goes = |claim: &Claim| retracted.contains(&claim.refers());
    let gives_way = |(_, claim): &(usize, Claim)| {
        goes(claim)
            && read.iter().any(|(_, beside)| {
                super::claim::bare(&beside.name) == super::claim::bare(&claim.name)
                    && overlaps(&beside.value, &claim.value)
                    && !goes(beside)
            })
    };
    let (gone, read): (Vec<_>, Vec<_>) = read.iter().cloned().partition(gives_way);
    // Each claim is held against every other the document has of its name, and
    // refused alike wherever it stands. A name two of them leave open means
    // neither.
    let mut named: BTreeMap<String, Vec<Claim>> = BTreeMap::new();
    for (_, claim) in &read {
        relations.claim_here(&claim.name);
        relations.succeed(claim, &retracted);
        let of = named
            .entry(super::claim::bare(&claim.name).to_string())
            .or_default();
        of.push(claim.clone());
    }
    let mut conflicts = BTreeSet::new();
    for (at, claim) in &read {
        let beside = &named[super::claim::bare(&claim.name)];
        if let Some(error) = relations.conflicting(claim, beside, &retracted) {
            conflicts.insert(*at);
            refused.push((*at, (Vec::new(), error)));
        }
    }
    for claims in named.values() {
        relations.leave_open(claims);
    }
    for (at, claim) in read {
        if !conflicts.contains(&at) {
            declared.push((at, claim.clone()));
            relations.declare(claim);
        }
    }
    // The name means none of them, and the form is a declaration still.
    declared.extend(gone);
    declared.sort_by_key(|(at, _)| *at);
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
        .filter(|at| derives(*at, &trees[*at], walks))
        .collect();
    let mut said = Vec::new();
    let mut defined = Vec::new();
    for _ in 0..=deriving.len() + 1 {
        let before = relations.clone();
        relations.begin_pass();
        defined.clear();
        said = infer(trees, &deriving, relations, walks, &mut defined);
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

/// Find what a read of each concept binds, for the warning on a write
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
    walks: &Walks,
    defined: &mut Vec<(usize, Concept, Arc<Defined>)>,
) -> Vec<(usize, Refusal)> {
    let mut refused = Vec::new();
    let mut inferred = Vec::new();
    let expands = deriving
        .iter()
        .map(|at| (*at, walks.expanded(*at, &trees[*at])));
    let expands: Vec<_> = expands.collect();
    let mut expanded: Vec<(usize, &Expanded)> = Vec::new();
    for (at, expands) in &expands {
        match &**expands {
            Ok(Some(found)) => expanded.push((*at, found)),
            Ok(None) => {}
            Err(refusal) => refused.push((*at, refusal.clone())),
        }
    }
    // A claim beside the rules of a form is one of a relation of
    // the expansion's own, declared as written. Each is declared before
    // any concept infers a claim, so a concept over it reads as it says
    // wherever in the document it is written: a concept written before
    // the form that declares its claim does not infer a second claim of
    // that name.
    let retracted: BTreeSet<String> = trees.iter().filter_map(retracted_claim).collect();
    for (at, Expanded { claims, .. }) in &expanded {
        for claim in claims {
            match Relations::own(claim) {
                Ok(declared) => {
                    relations.succeed(&declared, &retracted);
                    match relations.conflicting(&declared, &[], &retracted) {
                        Some(error) => refused.push((*at, (vec![Segment::Item(0)], error))),
                        None => relations.declare(declared),
                    }
                }
                Err((_, error)) => refused.push((*at, (vec![Segment::Item(0)], error))),
            }
        }
    }
    for (at, Expanded { cores, .. }) in &expanded {
        let (at, tree) = (*at, &trees[*at]);
        let viewed = viewed(at, tree, walks);
        for core in cores.iter().flat_map(Core::each) {
            let core = &*core;
            let name = core.key("name").and_then(Syntax::as_label);
            let view = name.is_some_and(|name| viewed.contains(name));
            let concept = declare_concept(tree, core, view, relations);
            if let Ok(found) = &concept {
                keep_derived(at, core, found.as_ref(), view, relations);
            }
            let kept = inferred.len();
            match concept {
                Ok(Some(claim)) => inferred.push(claim),
                Ok(None) => {}
                Err(error) => refused.push((at, (vec![Segment::Item(0)], error))),
            }
            if let (Some(claim), Some(head)) = (inferred.get(kept), core.assert.first()) {
                let concept = (claim.name.clone(), claim.the.clone());
                let definition = Defined {
                    head: super::concluded(&head.form),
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

/// Keep in `relations` that the concept `core`, of the tree `at`, derives into
/// its claim's attribute, `found` the claim it infers or `None` for one
/// a document declares, with the relations its body reads, each once in
/// the order read: a write of the attribute is refused, naming them
/// ([`Relations::derived_write`]).
///
/// Where a claim gives the relation a place for facts, the concept adds a
/// derivation beside what is written there, as a `deduce` does, and nothing
/// is kept: a write is accepted, and a read elects between the two (#1848).
/// What stays unwritten is a view's page, and a concept no claim is declared
/// for, whose attribute is made of its name.
fn keep_derived(
    at: usize,
    core: &Core,
    found: Option<&Claim>,
    view: bool,
    relations: &mut Relations,
) {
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
                .filter_map(|member| resolve::premise(member, relations).ok())
                .map(|(premise, _)| premise)
                .collect();
            let Some(head) = core.assert.first() else {
                return;
            };
            let value = resolve::concept_value(&head.form, &when, &core.when, relations);
            let concluded = super::fact_parts(&head.form).map(|(_, _, concluded)| concluded);
            let concluded = concluded.unwrap_or(Syntax::Blank);
            match relations.concept_claim(name, &value, &concluded) {
                Some(claim) => claim.the.clone(),
                None => return,
            }
        }
    };
    let made = |attribute: &str| {
        attribute
            .strip_prefix(super::claim::INFERRED)
            .is_some_and(|rest| rest.starts_with('.'))
    };
    if !view && !made(&attribute) {
        return;
    }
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
    let name = name.to_string();
    let derivation = Derivation {
        attribute,
        name,
        reads,
        view,
    };
    relations.derive_fresh(at, derivation);
}

/// Whether an expansion marked `name`: with no rule about syntax, none did.
#[cfg(not(feature = "repository"))]
fn is_marked(_: &str) -> bool {
    false
}

/// The claim the rule `core`, of the form `tree`, derives into, as
/// `relations` type its body. It derives into the claim a
/// document declares of its name, and is refused where none has its
/// record; where no claim declares its name it is refused
/// ([`Error::ClaimlessConcept`](crate::Error::ClaimlessConcept)), and a `view` infers a
/// claim of its own ([`Claim::inferred`]), its record typed by its body. One whose relation
/// is a `!` name is refused, as a `deduce` into it is
/// ([`Error::Concluded`](crate::Error::Concluded)).
fn declare_concept(
    tree: &Syntax,
    core: &Core,
    view: bool,
    relations: &Relations,
) -> Result<Option<Claim>, crate::Error> {
    let Some(name) = core.key("name").and_then(Syntax::as_label) else {
        return Ok(None);
    };
    if let Some(error) = relations.contested(name) {
        return Err(error);
    }
    let when: Vec<_> = core
        .when
        .iter()
        .filter_map(|member| resolve::premise(member, relations).ok())
        .map(|(premise, _)| premise)
        .collect();
    let Some(head) = core.assert.first() else {
        return Ok(None);
    };
    let concluded = super::concluded(&head.form);
    // A `!` name is the channel's, and a deduction is in no channel: taken,
    // the concept would stand where the claim's sends are written.
    if super::fact_parts(&concluded)
        .and_then(|(_, relation, _)| relation.as_label())
        .is_some_and(|name| name.trim_end_matches('*').ends_with('!'))
    {
        return Err(crate::Error::Concluded(head.form.to_string()));
    }
    if super::claim::dialogs(name) {
        return Err(crate::Error::DialogName(format!(":{name}")));
    }
    let members = resolve::concept_members(&concluded, &when, &core.when, relations);
    // A concept a claim of the document's declares keeps what that says.
    let claimed = !relations.declared(name).iter().all(|claim| claim.concept);
    // A name a claim declares was read there. One written in full is spelled
    // as its attribute is, and one an expansion marked as nobody writes it.
    if !claimed
        && !is_marked(name)
        && let Some(error) = misnamed(name)
    {
        return Err(error);
    }
    if !claimed && let Some(error) = resolve::disjoint_member(&concluded, &core.when, relations) {
        return Err(error);
    }
    // With no claim to declare them, the members of its record are declared
    // by its head.
    if !claimed
        && !view
        && let Some((_, error)) = misspelled(members.iter().map(|(member, _)| member))
    {
        return Err(error);
    }
    // What a concept with no claim says to the rules that read it is the
    // shape of its head: a type its body gives a variable, or a constant its
    // head concludes has, is its own, and one another definition has is none
    // of a reader's.
    let shape = |members: Vec<(String, super::claim::Field)>| match super::fact_parts(&concluded) {
        Some((_, _, Syntax::Map(_))) => Type::Record(
            members
                .into_iter()
                .map(|(name, mut field)| {
                    field.kind = Type::Any;
                    (name, field)
                })
                .collect(),
        ),
        _ => Type::Any,
    };
    match claimed {
        false if !view => {
            let value = resolve::concept_value(&concluded, &when, &core.when, relations);
            Err(crate::Error::ClaimlessConcept(
                tree.to_string(),
                name.to_string(),
                value.form().to_string(),
            ))
        }
        // No claim declares its name: a view infers its own.
        false => {
            let claim = Claim::inferred(
                name,
                shape(members),
                match name.ends_with('*') {
                    true => Cardinality::Many,
                    false => Cardinality::One,
                },
            );
            super::claim::validate_attribute(&claim.the)?;
            Ok(Some(claim))
        }
        true => {
            let value = resolve::concept_value(&concluded, &when, &core.when, relations);
            // What it gives is held to a claim that has its members, as any
            // write through it is, where its head is resolved.
            let members = |claim: &Claim| match (&claim.value, &value) {
                (Type::Record(declared), Type::Record(given)) => given
                    .iter()
                    .all(|(member, _)| declared.iter().any(|(name, _)| name == member)),
                _ => true,
            };
            if relations.declared(name).iter().any(members) {
                return Ok(None);
            }
            let claim = super::claim::to_declare(name, &value.form().to_string());
            Err(crate::Error::Refused(format!(
                "{tree} derives `:{name}`, and no concept of `:{name}` with its record is \
                 declared: declare a concept for it, `{claim}`"
            )))
        }
    }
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

/// The first `(?xs = (list ?x))` of the rule `tree`, or with a set of more
/// than a variable's values, refused: what is on the right of `=` is of the one match the condition is
/// asked of, and these are of many.
fn equals_many(tree: &Syntax) -> Option<Refusal> {
    use crate::primitive::{DISTINCT, LIST, list_in_place};
    let mut open = vec![(Path::new(), tree)];
    while let Some((path, node)) = open.pop() {
        if super::fold::names_a_gather(node).is_some() {
            continue;
        }
        if let Some((left, "=", right)) = super::formula_parts(node) {
            let why = [left, right].into_iter().find_map(|side| {
                let word = side.applies()?;
                match word {
                    LIST => Some(list_in_place(side)),
                    DISTINCT => Some(format!(
                        "{side} is not worked out beside `=`: write it where its value stands in \
                         the rule's head"
                    )),
                    _ => None,
                }
            });
            if let Some(why) = why {
                return Some((path, Error::Refused(why)));
            }
        }
        if matches!(
            node.applies(),
            Some(crate::primitive::QUASIQUOTE | crate::primitive::QUOTE)
        ) {
            continue;
        }
        let parts = super::expand::children(node).into_iter().rev();
        open.extend(parts.map(|(step, part)| {
            let mut path = path.clone();
            path.push(step);
            (path, part)
        }));
    }
    None
}

/// The first `(quote)` of `tree` with nothing in it, outside what is quoted,
/// refused: a quote holds one form. The driver of rules about syntax writes
/// one in the rules it lowers to, for the name a set keeps its members
/// under, which no document may say.
fn quotes_nothing(tree: &Syntax) -> Option<Refusal> {
    let mut open = vec![(Path::new(), tree)];
    while let Some((path, node)) = open.pop() {
        if let Syntax::Said(form, said) = node {
            for (at, relation) in said.iter().enumerate() {
                open.extend(relation.values.iter().enumerate().map(|(of, value)| {
                    let mut path = path.clone();
                    path.push(Segment::Said(at, of));
                    (path, value)
                }));
            }
            open.push((path, form));
            continue;
        }
        match node.applies() {
            Some(crate::primitive::QUOTE)
                if node.operand().is_some_and(|operand| {
                    operand.items.is_empty() && operand.terms.is_empty()
                }) =>
            {
                return Some((
                    path,
                    Error::Refused(format!(
                        "{node} quotes nothing: a quote holds one form, `'(todo ?t)`"
                    )),
                ));
            }
            Some(crate::primitive::QUASIQUOTE | crate::primitive::QUOTE) => continue,
            _ => {}
        }
        open.extend(
            super::expand::children(node)
                .into_iter()
                .rev()
                .map(|(step, part)| {
                    let mut path = path.clone();
                    path.push(step);
                    (path, part)
                }),
        );
    }
    None
}

/// Whether `tree` equates a list or a record written out to a variable with
/// it on the left, `([:h1 ?t] = ?h)`, outside what is quoted: what
/// [`equated_right`] rewrites, asked first so a tree with none, nearly
/// every one, is not copied.
fn equates_left(tree: &Syntax) -> bool {
    match tree {
        Syntax::Application(operator, operand) => {
            if matches!(tree.applies(), Some(crate::primitive::QUASIQUOTE | "quote")) {
                return false;
            }
            let left = matches!(
                (&**operator, operand.items.as_slice()),
                (left, [Syntax::Reference(equal), Syntax::Variable(_)])
                    if equal == "=" && super::is_composite(left)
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

/// `tree` with each list or record equated to a variable, `([:h1 ?t] = ?h)`,
/// the equality written the other way round, `(?h = [:h1 ?t])`. What is
/// quoted, or a template, is as written.
fn equated_right(tree: &Syntax) -> Syntax {
    match tree {
        Syntax::Application(operator, operand) => {
            if matches!(tree.applies(), Some(crate::primitive::QUASIQUOTE | "quote")) {
                return tree.clone();
            }
            if let (left, [Syntax::Reference(equal), variable @ Syntax::Variable(_)]) =
                (&**operator, operand.items.as_slice())
                && super::is_composite(left)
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

/// Whether `head`, the first part of a form, is what it concludes: a fact, or
/// the set of several.
fn concludes(head: &Syntax) -> bool {
    super::expand::is_shaped("fact", head)
}

/// Whether the first record of one entry after `...` in `tree` stands in a fact
/// a condition of it reads, and not in what the form concludes or shows.
fn keyed_read(tree: &Syntax, words: &Words) -> bool {
    let refused = |part: &Syntax| {
        let read = crate::view::shape::spread::written(part);
        matches!(read, Err(ShapeError::Keyed { .. }))
    };
    let head = match (tree.applies(), tree.operand()) {
        (Some("select"), Some(operand)) => operand.items.first(),
        _ => None,
    };
    let premises = premises_of(tree, &|word| words.builtin(word).is_some()).unwrap_or_default();
    !head.is_some_and(refused)
        && (premises.iter())
            .any(|premise| super::formula_parts(premise).is_none() && refused(premise))
}

/// The premises of the form `tree`: a select's items, its head among them, and
/// what a rule, an effect or a view reads. `None` of a form that reads nothing.
fn premises_of(tree: &Syntax, display: &dyn Fn(&str) -> bool) -> Option<Vec<Syntax>> {
    let operand = tree.operand()?;
    let premises: Vec<Syntax> = match tree.applies() {
        Some(ASK) => operand.items.clone(),
        Some(WHILE | "deduce" | "induce") if operand.items.first().is_some_and(concludes) => {
            operand.items.get(1..).unwrap_or_default().to_vec()
        }
        // An effect's head is a premise, and so is each part of its
        // body but its attributes and its writes, `(assert …)` and
        // `(retract …)`.
        Some(EFFECT) if operand.items.first().is_some_and(is_fact) => {
            let (head, mut rest) = operand.items.split_first()?;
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
        Some(WHILE | "deduce" | "induce") => match when_of(operand) {
            Some(Syntax::Map(members)) => {
                members.iter().map(|(_, member)| member.clone()).collect()
            }
            _ => return None,
        },
        Some(word) if display(word) => operand.items.get(1..).unwrap_or_default().to_vec(),
        _ => return None,
    };
    Some(premises)
}

/// `tree` with each of its premises read as [`super::unmarked`] has it, where
/// one is written otherwise.
fn unmarked(tree: &mut Syntax, display: &dyn Fn(&str) -> bool) {
    let word = tree.applies().map(str::to_string);
    let Syntax::Application(_, operand) = tree else {
        return;
    };
    let read = |premise: &mut Syntax| {
        if let Some(bare) = super::unmarked::premise(premise) {
            *premise = bare;
        }
    };
    let of_a_fact = operand.items.first().is_some_and(concludes);
    match word.as_deref() {
        Some("select") => operand.items.iter_mut().for_each(read),
        Some(WHILE | "deduce" | "induce") if of_a_fact => {
            operand.items.iter_mut().skip(1).for_each(read);
        }
        Some(EFFECT) if operand.items.first().is_some_and(is_fact) => {
            let writes = |part: &&mut Syntax| matches!(part.applies(), Some("assert" | "retract"));
            (operand.items.iter_mut())
                .filter(|part| !writes(part))
                .for_each(read);
        }
        Some(WHILE | "deduce" | "induce") => {
            let when = match operand.terms.contains_key("when") {
                true => operand.terms.get_mut("when"),
                false => match operand.items.first_mut() {
                    Some(Syntax::Map(entries)) => (entries.iter_mut())
                        .find(|(key, _)| key.as_label() == Some("when"))
                        .map(|(_, when)| when),
                    _ => None,
                },
            };
            // A rule written as it is stored is of primitive reads alone, and
            // a record in a formula beside them is all of it too.
            let primitive =
                |(_, premise): &(Syntax, Syntax)| super::unmarked::is_primitive(premise);
            if let Some(Syntax::Map(members)) = when
                && !members.iter().any(primitive)
            {
                members.iter_mut().for_each(|(_, premise)| read(premise));
            }
        }
        Some(word) if display(word) => operand.items.iter_mut().skip(1).for_each(read),
        _ => {}
    }
}

/// Put `trees` through the phases, declaring into `relations`, and
/// keeping into `rules` the rules about syntax they write. A view whose
/// markup repeats, or places the markup of another such view, is read as
/// the view whose head holds its markup ([`super::view`]), and kept as a
/// shape.
pub(crate) fn read(trees: &[Syntax], relations: &mut Relations, words: &Words) -> Phased {
    let mut phased = Phased::default();
    let walks = &Walks::of(words);
    relations.begin_document();
    // A form that names what the notation names itself is refused before
    // anything of it is declared or kept.
    let written = trees;
    let (mut trees, mut refused) = hold(written);
    // A form not written on its own, a write with premises (R58) or a
    // bare fact, is refused as written, before a fold or a closure of its
    // premises says anything of them ([`super::core::unwritten`]).
    for (at, tree) in written.iter().enumerate() {
        if refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        let about_syntax = || {
            let rule = matches!(tree.applies(), Some("deduce" | WHILE));
            (rule && reads_form(tree)).then(|| about_syntax(tree))
        };
        let list = crate::view::shape::spread::written(&trees[at]);
        if let Ok(Some(read)) = &list {
            trees[at] = read.clone();
        }
        // A fact a condition reads is told of what it can take.
        let list = list.map_err(|error| match error {
            ShapeError::Keyed { said, .. } if keyed_read(tree, words) => {
                ShapeError::KeyedRead(said)
            }
            error => error,
        });
        if let Some(error) = (list.err().map(Error::from))
            .or_else(|| super::core::unwritten(tree))
            .or_else(about_syntax)
            .or_else(|| super::answer::headless(tree))
        {
            trees[at] = Syntax::Blank;
            refused.push((at, (Path::new(), error)));
        } else if !words.is_lowered()
            && let Some(refusal) = quotes_nothing(tree).or_else(|| equals_many(tree))
        {
            trees[at] = Syntax::Blank;
            refused.push((at, refusal));
        }
    }
    // A rule asked once is read below, by itself, as what it reads is declared
    // by then.
    let queries: BTreeSet<usize> = (written.iter().enumerate())
        .filter(|(at, tree)| {
            tree.applies() == Some(QUERY) && !refused.iter().any(|(held, _)| held == at)
        })
        .map(|(at, _)| at)
        .collect();
    for at in &queries {
        trees[*at] = Syntax::Blank;
    }
    for tree in &mut trees {
        unmarked(tree, &|word| words.builtin(word).is_some());
        if let Some(named) = super::answer::of_any(tree) {
            *tree = named;
        }
        super::members::of(tree, &|word| words.builtin(word).is_some());
    }
    // A read folding in its term reads the relation a rule of its own
    // derives, declared here so what reads it is typed by it. It is
    // lifted before a spread is read, so `{_ (distinct ?b)}` among
    // premises is a fold and no spread; the claims the document declares
    // say what each relation folded holds.
    let mut folds: BTreeMap<usize, Vec<Syntax>> = BTreeMap::new();
    // The domain of what each select's head gathers, and the claims of it,
    // which are named by what they gather once the premises are resolved
    // ([`super::fold::named`]).
    let mut heads: BTreeMap<usize, (String, Vec<Syntax>)> = BTreeMap::new();
    // What the claims say is read only where a form folds: a document
    // with no fold, nearly every one, copies nothing.
    let display = |word: &str| words.builtin(word).is_some();
    let folding = trees.iter().any(|tree| {
        super::fold::reads_a_fold(tree, &display)
            || super::unranked::elects(tree)
            || tree.applies() == Some(ASK)
    });
    let mut declared = match folding {
        true => relations.clone(),
        false => Relations::default(),
    };
    if folding {
        for (at, tree) in trees.iter().enumerate() {
            for claim in claims(at, tree, walks) {
                if let Ok((claim, _)) = Claim::held(&claim) {
                    declared.declare(claim);
                }
            }
        }
    }
    // A claim an expansion holds beside its rules is declared for the fold
    // as it will be, and a concept over a claim declared apart, so held,
    // reads as the claim says.
    if folding {
        for claim in concepts_of(&trees, walks).1 {
            declared.declare(claim);
        }
    }
    // The least or the greatest of a listing's cases is refused as written,
    // before a fold or an election is made of it.
    for (at, tree) in trees.iter().enumerate() {
        if refused.iter().any(|(held, _)| *held == at) || !super::unranked::elects(tree) {
            continue;
        }
        let premises = premises_of(tree, &display).unwrap_or_default();
        refused.extend(
            super::unranked::unranked(tree, &premises, &declared).map(|refusal| (at, refusal)),
        );
    }
    for (at, tree) in trees.iter_mut().enumerate() {
        if refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        if let Some(refusal) =
            super::answer::check(tree, &declared).or_else(|| super::answer::unruled(tree))
        {
            refused.push((at, refusal));
            continue;
        }
        if let Some(said) = super::answer::saying(tree) {
            *tree = said;
        }
        let mut rules: Vec<Syntax> = Vec::new();
        match super::fold::lift(tree, &declared, &display) {
            Ok(Some(lifted)) => {
                for (fold, domain, name) in lifted.answers {
                    relations.answer_fold(fold, domain, name);
                }
                for (claim, rule) in lifted.claims.iter().zip(lifted.rules) {
                    if rules.contains(&rule) {
                        continue;
                    }
                    rules.push(rule);
                    match Claim::held(claim) {
                        Ok((claim, _)) => relations.declare(claim),
                        Err(refusal) => refused.push((at, refusal)),
                    }
                }
                *tree = lifted.tree;
            }
            Ok(None) => {}
            Err(refusal) => {
                refused.push((at, refusal));
                continue;
            }
        }
        // What a select's head gathers is worked out by rules of its own, over
        // what its premises are read as by now.
        let lifted = super::fold::laid_domain(at)
            .map_err(|error| (Path::new(), error))
            .and_then(|domain| {
                let lifted = super::answer::lift(tree, &domain, &super::fold::short(&domain))?;
                Ok(lifted.map(|lifted| (domain, lifted)))
            });
        match lifted {
            Ok(Some((domain, lifted))) => {
                for claim in &lifted.claims {
                    match Claim::held(claim) {
                        Ok((claim, _)) => relations.declare_transient(claim),
                        Err(refusal) => refused.push((at, refusal)),
                    }
                }
                *tree = lifted.tree;
                rules.extend(lifted.rules);
                phased.laid.insert(at);
                heads.insert(at, (domain, lifted.claims));
            }
            Ok(None) => {}
            Err(refusal) => {
                refused.push((at, refusal));
                continue;
            }
        }
        if !rules.is_empty() {
            folds.insert(at, rules);
        }
    }
    // A list among a form's premises that would hold itself is refused
    // as a concept's closure refuses it, in a select, a `deduce`, an
    // `induce`, an effect and a display macro's view as much as in a
    // concept: none of them ever matches
    // (`crate::phase::closure::self_held`). A read of a concept is not
    // looked into: facts, other clauses and a peer's rules answer its
    // relation beside the clause that holds itself (#1046). A rule about
    // syntax is a template.
    //
    // Equalities that cannot hold together are kept by themselves: what is
    // wrong with a premise beside them does not follow from them.
    let mut contradicted: Vec<(usize, Error)> = Vec::new();
    for (at, tree) in trees.iter().enumerate() {
        if refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        let Some(premises) = premises_of(tree, &display) else {
            continue;
        };
        // A form that is closed below, or as a select is lowered, is refused
        // there where its equalities cannot hold together. Any other, a
        // view's, is refused here.
        let of_a_fact = tree
            .operand()
            .and_then(|operand| operand.items.first())
            .is_some_and(concludes);
        let closed = match tree.applies() {
            Some(ASK | "deduce" | EFFECT) => true,
            Some(WHILE) => of_a_fact,
            Some("induce") => !of_a_fact,
            _ => false,
        };
        match super::closure::self_held(&premises) {
            Ok(()) if closed => {}
            Ok(()) => {
                if let Err(errors) = super::closure::contradicted(&premises) {
                    contradicted.extend(errors.into_iter().map(|error| (at, error)));
                }
            }
            Err(errors) => {
                refused.extend(errors.into_iter().map(|error| (at, (Vec::new(), error))));
            }
        }
    }
    // A list or a record equated to a variable, `([:h1 ?t] = ?h)`, is read as the
    // equality written the other way round, `(?h = [:h1 ?t])`, which is
    // what every later phase reads.
    for (at, tree) in trees.iter_mut().enumerate() {
        if !refused.iter().any(|(held, _)| *held == at) && equates_left(tree) {
            *tree = equated_right(tree);
        }
    }
    // And so is one among the premises of a rule a select's head gathers by,
    // which holds them as the select's author wrote them. It is closed as a
    // rule written so is, below.
    for (at, laid) in &mut folds {
        for rule in laid.iter_mut() {
            if equates_left(rule) {
                *rule = equated_right(rule);
            }
            if !heads.contains_key(at) {
                continue;
            }
            match crate::view::shape::spread::collapsed(rule) {
                Ok(read) => *rule = read,
                Err(error) => refused.push((*at, (Vec::new(), error.into()))),
            }
            // What cannot hold together is said of the select.
            if let Ok(closed) = super::closure::closed_core(rule) {
                *rule = closed;
            }
        }
    }
    // Each spread of rows a definition's value holds is read as the
    // repeat its shape reads (`crate::view::shape::spread`). A rule
    // about syntax is a template.
    let mut claimed: Option<Relations> = None;
    for (at, tree) in trees.iter_mut().enumerate() {
        if tree.applies() == Some(EFFECT)
            && !refused.iter().any(|(held, _)| *held == at)
            && tree
                .operand()
                .and_then(|operand| operand.items.first())
                .is_some_and(|first| first.operand().is_some())
        {
            match super::closure::closed_effect(tree) {
                Ok(closed) => *tree = closed,
                Err(errors) => {
                    contradicted.extend(errors.into_iter().map(|error| (at, error)));
                }
            }
            continue;
        }
        let defines = matches!(tree.applies(), Some(WHILE | "deduce" | "induce"));
        if !defines || refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        match crate::view::shape::spread::collapsed(tree) {
            Ok(read) => *tree = read,
            Err(error) => refused.push((at, (Vec::new(), error.into()))),
        }
        // A rule written as a map is closed over its `:when` as one with
        // its premises in a row is below.
        if matches!(tree.applies(), Some("deduce" | "induce"))
            && !refused.iter().any(|(held, _)| *held == at)
        {
            match super::closure::closed_core(tree) {
                Ok(closed) => *tree = closed,
                Err(errors) => {
                    contradicted.extend(errors.into_iter().map(|error| (at, error)));
                }
            }
        }
        // A head term a chain of the body's equalities ties to a constant
        // is that constant, `{:display ?d}` with `(?d = :tui)` is
        // `{:display :tui}`: every spelling is one rule, of one identity.
        let agreed_head = tree
            .operand()
            .and_then(|operand| operand.items.first())
            .is_some_and(concludes);
        if agreed_head && matches!(tree.applies(), Some(WHILE | "deduce")) {
            // A number written out tied to a variable read as two number
            // types is refused before the closure makes it the constant
            // of every read (`super::resolve::tied_across_number_types`).
            let body = tree
                .operand()
                .map(|operand| operand.items[1..].to_vec())
                .unwrap_or_default();
            let known = claimed.get_or_insert_with(|| {
                let mut known = relations.clone();
                for (at, tree) in written.iter().enumerate() {
                    for claim in claims(at, tree, walks) {
                        if let Ok((claim, _)) = Claim::held(&claim) {
                            known.declare(claim);
                        }
                    }
                }
                known
            });
            let ties = super::resolve::tied_across_number_types(&body, known);
            if !ties.is_empty() {
                for (tie, error) in ties {
                    let path = body
                        .iter()
                        .position(|premise| *premise == tie)
                        .map(|at| vec![Segment::Item(at + 1)])
                        .unwrap_or_default();
                    refused.push((at, (path, error)));
                }
                continue;
            }
            // One whose equalities are all it holds, `(?layer = :memory)`
            // beside an `unless`, keeps them: they are what must hold.
            let holds = |tree: &Syntax| {
                tree.operand().is_some_and(|operand| {
                    operand
                        .premises()
                        .iter()
                        .any(|premise| premise.applies() != Some("unless"))
                })
            };
            match super::closure::closed_definition(tree) {
                Ok(closed) if holds(&closed) || !holds(tree) => *tree = closed,
                Ok(_) => {}
                Err(errors) => {
                    contradicted.extend(errors.into_iter().map(|error| (at, error)));
                }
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
            && tree.operand().is_some_and(|operand| {
                operand.items.is_empty() || matches!(operand.items.first(), Some(Syntax::Map(_)))
            })
    };
    for (at, tree) in trees.iter_mut().enumerate() {
        if refused.iter().any(|(held, _)| *held == at) {
            continue;
        }
        let traced = traced(at, tree, walks);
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
        } else {
            // A handler is held only in the markup of a display macro,
            // and every other form the tree stands for is checked for
            // one, a form a rule about syntax writes beside a view too.
            if let Some(error) = stray(&traced, words) {
                refused.push((at, (Vec::new(), error)));
            }
        }
    }
    for (at, refusal) in refused {
        phased.refuse(at, &written[at], refusal);
    }
    for (at, refusal) in declare_with(&trees, relations, walks, &mut phased.declared) {
        phased.refuse(at, &written[at], refusal);
    }
    phased
        .claims
        .extend(phased.declared.iter().map(|(at, _)| *at));
    // What each display macro checks once the claims are declared: the
    // commands its handlers post; and the forms refused for them.
    // Those refused for either, whose premises are still read, each part
    // by itself.
    let mut apart: BTreeSet<usize> = BTreeSet::new();
    for at in kept {
        if phased.refused.contains_key(&at) {
            continue;
        }
        let tree = &trees[at];
        let macros = traced(at, tree, walks).macroed;
        // A refusal is said at the written part: in the form the macro
        // took where it is written as it took it, or at the refused part
        // where a rule about syntax passed it through as written.
        for (expander, site, path) in &macros {
            for (inside, error) in expander.refusals(site, relations) {
                let place = match path {
                    Some(path) => [path.as_slice(), &inside].concat(),
                    None => node_at(site, &inside)
                        .and_then(|part| placed(tree, part))
                        .unwrap_or_default(),
                };
                phased.refuse(at, &written[at], (place, error));
                apart.insert(at);
            }
        }
    }
    for at in primitives {
        if phased.refused.contains_key(&at) {
            continue;
        }
        for refusal in super::view::primitive_commands(&trees[at], relations) {
            phased.refuse(at, &written[at], refusal);
            apart.insert(at);
        }
    }
    for (at, error) in contradicted {
        if !phased.refused.contains_key(&at) {
            apart.insert(at);
        }
        phased.refuse(at, &written[at], (Path::new(), error));
    }
    for (at, tree) in trees.iter().enumerate() {
        // A form whose handlers are refused, or whose equalities cannot
        // hold together, is read on for what is wrong with its premises.
        if phased.claims.contains(&at)
            || queries.contains(&at)
            || (phased.refused.contains_key(&at) && !apart.contains(&at))
        {
            continue;
        }
        // A `retract` takes facts: one of a definition says how it is
        // uninstalled.
        if tree.applies() == Some("retract")
            && let Some(definition) = alone(tree)
            && (matches!(
                definition,
                Syntax::Constant(dialog_corpus::Value::Entity(_))
            ) || of_effect(definition))
        {
            let error = match definition.as_label() {
                Some(name) => crate::Error::ByName(name.to_string(), relations.rules_named(name)),
                None => crate::Error::Uninstalls(definition.to_string()),
            };
            phased.refuse(at, tree, (vec![Segment::Item(0)], error));
            continue;
        }
        // `(uninstall deduce:1:…)`, a definition's entity alone: what is stored
        // under it is taken out where the document is applied.
        if tree.applies() == Some(UNINSTALL)
            && let Some(entity @ Syntax::Constant(dialog_corpus::Value::Entity(_))) = alone(tree)
        {
            // A name, `(uninstall :k/w)`, is no rule's entity.
            if let Some(name) = entity.as_label() {
                let error = crate::Error::ByName(name.to_string(), relations.rules_named(name));
                phased.refuse(at, tree, (vec![Segment::Item(0)], error));
                continue;
            }
            phased.primitive.insert(
                at,
                vec![super::apply(crate::compile::UNRULED, vec![entity.clone()])],
            );
            continue;
        }
        if tree.applies() == Some(UNINSTALL) {
            let error = Error::Refused(format!(
                "{tree} names no definition: one is uninstalled by its entity, `(uninstall \
                 deduce:1:…)`"
            ));
            phased.refuse(at, tree, (Vec::new(), error));
            continue;
        }
        // A select is lowered first, so a fault in its premises is refused
        // as the select's, in its words, before the rule a fold of it lays
        // over the same premises is resolved.
        let mut refused = false;
        let judged = match apart.contains(&at) {
            true => Judged::Parts,
            false => Judged::Whole,
        };
        if judged == Judged::Whole {
            // Asked of the form as written: a closure puts one name for the
            // variables an equality ties.
            for refusal in super::blank::beside(&written[at]) {
                phased.refuse(at, &written[at], refusal);
            }
        }
        let mut asked = match ask::lower(tree, relations) {
            Ok(asked) => asked,
            Err(refusals) => {
                refused = true;
                phased.refuse_each(at, &written[at], tree, refusals);
                None
            }
        };
        // The rules its folding reads derive by, each its primitive form.
        if let Some(lifted) = folds.get(&at) {
            let mut laid: Vec<Syntax> = Vec::new();
            for rule in lifted {
                match resolved(&words.expanded_all(rule), |core| {
                    resolve::resolve_whole(core, relations, judged)
                }) {
                    Ok((resolved, _)) => {
                        laid.extend(resolved.iter().map(|resolved| resolved.primitive.form()));
                    }
                    Err(refusals) => {
                        refused = true;
                        phased.refuse_each(at, &written[at], rule, refusals);
                    }
                }
            }
            if !refused {
                for (read, stored) in super::fold::renamed_by_rule(&mut laid) {
                    relations.store_fold(read, stored);
                }
                if let Some((domain, claims)) = heads.remove(&at) {
                    for rule in &mut laid {
                        let read = std::mem::replace(rule, Syntax::Blank);
                        *rule = relations.fold_as_stored(read);
                    }
                    let named = super::fold::named(&domain, claims, &mut laid, asked.as_mut())
                        .map_err(|error| (Path::new(), error))
                        .and_then(|claims| {
                            let held = claims.iter().map(Claim::held);
                            held.collect::<Result<Vec<_>, _>>()
                        });
                    match named {
                        Ok(claims) => {
                            for (claim, _) in claims {
                                relations.declare_transient(claim);
                            }
                        }
                        Err(refusal) => {
                            phased.refuse(at, tree, refusal);
                            continue;
                        }
                    }
                }
                phased.folds.insert(at, laid);
            }
        }
        // What a select reads is read above, whether it is refused or not.
        if refused && tree.applies() == Some(ASK) {
            continue;
        }
        if let Some(lowered) = asked {
            phased
                .primitive
                .insert(at, vec![relations.fold_as_stored(lowered)]);
            continue;
        }
        // A form may stand for several rules, each its primitive form,
        // and each said to be the form's.
        match resolved(&walks.expanded(at, tree), |core| {
            resolve::resolve_written_whole(core, relations, judged)
        }) {
            Ok((resolved, _)) if resolved.is_empty() => {
                phased.refuse(at, tree, (Path::new(), Error::Unknown(tree.to_string())));
            }
            Ok((resolved, cores)) => {
                phased
                    .cores
                    .insert(at, cores.into_iter().map(Arc::new).collect());
                let warned = phased.warned.entry(at).or_default();
                for warning in resolved.iter().flat_map(|resolved| &resolved.warnings) {
                    if !warned.contains(warning) {
                        warned.push(warning.clone());
                    }
                }
                phased.primitive.insert(
                    at,
                    resolved
                        .iter()
                        .map(|resolved| relations.fold_as_stored(resolved.primitive.form()))
                        .collect(),
                );
            }
            Err(refusals) => phased.refuse_each(at, &written[at], tree, refusals),
        }
    }
    for at in queries {
        match super::query::lay(at, &written[at], relations, words) {
            Ok(laid) => {
                phased.primitive.insert(at, laid.asked);
                phased.folds.insert(at, laid.rules);
                phased.laid.insert(at);
                phased.warned.insert(at, laid.warned);
            }
            Err(refused) => {
                phased.refused.insert(at, refused);
            }
        }
    }
    phased
}

/// The word of an effect: `(rule head @name … premise… (assert …))`
/// defines one (`expand/word/effect.rs`).
pub(crate) const EFFECT: &str = "rule";

/// The word that takes a stored definition out of force, by its entity,
/// `(uninstall deduce:1:…)`. Where none is in force under it, the document is
/// refused where it is applied, whole.
pub(crate) const UNINSTALL: &str = "uninstall";

/// The one part `tree` is applied to, where it is applied to one.
fn alone(tree: &Syntax) -> Option<&Syntax> {
    match tree
        .operand()
        .filter(|operand| operand.terms.is_empty())?
        .items
        .as_slice()
    {
        [part] => Some(part),
        _ => None,
    }
}

/// Whether `tree` takes out a definition: an `uninstall`, or a `retract` of
/// an effect, which is refused as one.
pub(crate) fn of_definition(tree: &Syntax) -> bool {
    match tree.applies() {
        Some(UNINSTALL) => true,
        Some("retract") => alone(tree).is_some_and(of_effect),
        _ => false,
    }
}

/// Whether `form` is an effect, `(rule trigger @name …)`, with or without
/// what is said of it.
fn of_effect(form: &Syntax) -> bool {
    let form = match form {
        Syntax::Said(form, _) => form,
        form => form,
    };
    form.applies() == Some(EFFECT)
}
