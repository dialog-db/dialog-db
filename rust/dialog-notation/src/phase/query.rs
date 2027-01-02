//! A rule asked once and not kept, `(query (deduce FACT) premise…)`.
//!
//! ```clj
//! (query (deduce (?owner :owner/load (count ?todo)))
//!   (?todo :todo/owner ?owner))
//! ; (ada:1 :owner/load 3)
//! ```
//!
//! It is the rule it would be with `rule` in the place of `query`: it is read,
//! checked and refused as that, and shows what that concludes. It differs in
//! two things. Nothing of it is stored, and what it shows is what it concludes
//! alone, whatever else is stored or concluded under the name it concludes.
//!
//! So its fact goes into a relation of its own, laid over the one read that
//! asks for it ([`lay`]), which has the name that its author wrote while it is
//! read: what is said of it is said by that name. A name that is declared
//! keeps its type, and one that is not holds anything, since a query declares
//! nothing. A premise that reads the relation concluded reads what is there
//! without the query and what the query concludes, as the saved rule's would.

use crate::Error;
use crate::diagnostic::Diagnostic;
use crate::syntax::{ASK, EACH, Parameters, Syntax, WHILE};
use crate::written::{Path, Segment};

use super::claim::{Claim, Relations, Type, attribute_shape};
use super::{Refusal, Words, applied_layer, apply, fact_parts, fold, keyword};

/// What a query came to.
pub(super) struct Laid {
    /// The read of what its rule concludes.
    pub(super) asked: Vec<Syntax>,
    /// Its rule, and those of what its premises gather where it has none.
    pub(super) rules: Vec<Syntax>,
    /// What to say of it that does not refuse it.
    pub(super) warned: Vec<String>,
}

/// The facts that the query `tree` shows; `None` for a form that is none.
pub(crate) fn shown(tree: &Syntax) -> Option<Vec<&Syntax>> {
    if tree.applies() != Some(crate::syntax::QUERY) {
        return None;
    }
    let head = tree.operand()?.items.first()?;
    Some(crate::rule::conclusions(head))
}

/// The member of a row of a query of several facts that says which one it is,
/// and the one that holds its value.
pub(crate) const WHICH: &str = "at";
pub(crate) const HELD: &str = "is";

/// A relation that a query concludes.
struct Concluded {
    /// Its name as written, and with no star.
    written: String,
    bare: String,
    /// The claims of the one in its place, by its own name.
    claims: Vec<Syntax>,
    /// Whether those are of a collection, whose entries each have a key.
    keyed: bool,
    /// The facts of it, by their places among those the query shows.
    facts: Vec<usize>,
}

/// `(subject :name value)`, in the layer `:in layer` where there is one.
fn fact(subject: &Syntax, name: &str, value: Syntax, layer: Option<&Syntax>) -> Syntax {
    let placed = layer.map(|layer| [keyword("in"), layer.clone()]);
    let items = [keyword(name), value];
    Syntax::Application(
        Box::new(subject.clone()),
        Parameters {
            items: items
                .into_iter()
                .chain(placed.into_iter().flatten())
                .collect(),
            ..Parameters::default()
        },
    )
}

/// `(concept :name :the the :as kind)`.
fn concept(name: &str, the: &str, kind: &str) -> Syntax {
    let kind = Syntax::Reference(kind.into());
    let parts = [keyword(name), keyword("the"), keyword(the), keyword("as")];
    apply("concept", parts.into_iter().chain([kind]).collect())
}

/// The name `claim` gives, and the attribute it is of, in their places.
fn part_mut<'a>(claim: &'a mut Syntax, of: &str) -> Option<&'a mut Syntax> {
    let Syntax::Application(_, operand) = claim else {
        return None;
    };
    if of.is_empty() {
        return operand.items.first_mut();
    }
    let at = operand.items.iter();
    let at = at.clone().position(|item| item.as_label() == Some(of))?;
    operand.items.get_mut(at + 1)
}

/// The claims `relations` has of the name `bare`, with a star or with none.
fn declared<'a>(bare: &str, relations: &'a Relations) -> &'a [Claim] {
    match relations.declared(bare) {
        [] => relations.declared(&format!("{bare}*")),
        claims => claims,
    }
}

impl Concluded {
    /// The relation `written` of the domain `domain`, in which it is the one
    /// at `at`: of the type each claim of the name has, or of anything.
    fn of(written: &str, domain: &str, at: usize, relations: &Relations) -> Self {
        let bare = written.trim_end_matches('*').to_string();
        let known = declared(&bare, relations);
        let keyed = known
            .iter()
            .any(|claim| matches!(claim.value, Type::Keyed { .. }));
        let the = match keyed {
            true => format!("{domain}.is-{at}"),
            false => format!("{domain}/is-{at}"),
        };
        let claims = match known {
            [] => vec![concept(&bare, &the, "any")],
            known => (known.iter())
                .map(|claim| {
                    let mut spelled = claim.unstarred();
                    if let Some(held) = part_mut(&mut spelled, "the") {
                        *held = keyword(&the);
                    }
                    spelled
                })
                .collect(),
        };
        Concluded {
            written: written.to_string(),
            bare,
            claims,
            keyed,
            facts: Vec::new(),
        }
    }

    /// What reads each value of it: a variable, and of a collection an entry at
    /// any key. Neither is named as `subject` is.
    fn value(&self, subject: &Syntax) -> Syntax {
        let named = |name: &str| match *subject == Syntax::Variable(name.into()) {
            true => Syntax::Variable(format!("{name}-of")),
            false => Syntax::Variable(name.into()),
        };
        match self.keyed {
            true => Syntax::Map(vec![(named("key"), named("shown"))]),
            false => named("shown"),
        }
    }
}

/// Whether `value`, which a query concludes, holds a `_` where a value stands.
/// What a word of the head takes, `(count _)`, is the word's to refuse.
fn blank(value: &Syntax) -> bool {
    match value {
        Syntax::Blank => true,
        Syntax::Map(entries) if !crate::select::is_empty_set(value) => entries
            .iter()
            .any(|(key, value)| blank(key) || blank(value)),
        Syntax::Tuple(items) => items.iter().any(blank),
        _ => false,
    }
}

/// The relations that `facts` are of, each once.
fn concluded(
    facts: &[&Syntax],
    domain: &str,
    relations: &Relations,
) -> Result<Vec<Concluded>, Refusal> {
    let mut found: Vec<Concluded> = Vec::new();
    for (at, fact) in facts.iter().enumerate() {
        // What is no fact of an entity is refused as a rule's.
        let Some((Some(_), relation, _)) = fact_parts(fact) else {
            continue;
        };
        let Some(name) = relation.as_label() else {
            continue;
        };
        if attribute_shape(name) {
            let short = name.rsplit_once('.').map_or(name, |(_, short)| short);
            return Err((
                Path::new(),
                Error::Refused(format!(
                    "{fact} names what it concludes in full, and a query keeps nothing under an \
                     attribute: give it a short name, `:{short}`"
                )),
            ));
        }
        if let Some(value) = fact.operand().and_then(|operand| operand.items.get(1))
            && blank(value)
        {
            return Err((
                Path::new(),
                Error::Refused(format!(
                    "{fact} is what the query concludes, and `_` is no value: write a variable a \
                     condition binds, or leave it out"
                )),
            ));
        }
        let bare = name.trim_end_matches('*');
        let known = found.iter().position(|one| one.bare == bare);
        let known = known.unwrap_or_else(|| {
            found.push(Concluded::of(name, domain, found.len(), relations));
            found.len() - 1
        });
        found[known].facts.push(at);
    }
    Ok(found)
}

/// Whether a premise among `premises` names the relation `bare`, under an
/// `unless` or not, and whether it names a layer of it.
fn reads(premises: &[Syntax], bare: &str) -> (bool, bool) {
    let (mut named, mut layered) = (false, false);
    for premise in premises {
        if premise.applies() == Some("unless") {
            let inner = premise.operand().map_or(&[][..], |operand| &operand.items);
            let (one, other) = reads(inner, bare);
            (named, layered) = (named || one, layered || other);
        } else if super::is_fact(premise)
            && let Some(operand) = premise.operand()
        {
            let of = |item: &Syntax| {
                let label = item.as_label();
                label.is_some_and(|label| label.trim_end_matches('*') == bare)
            };
            if operand.items.iter().step_by(2).any(of) {
                named = true;
                layered |= applied_layer(premise).is_some();
            }
        }
    }
    (named, layered)
}

/// `tree`, a part of a rule, with each fact of the relation `from` as one of
/// the relation `to`.
fn renamed(tree: &Syntax, from: &str, to: &str) -> Syntax {
    super::answer::changed(tree, &mut |part| {
        let label = part.as_label()?;
        let star = label.strip_prefix(from)?;
        (star.is_empty() || star == "*").then(|| keyword(&format!("{to}{star}")))
    })
}

/// The rules that put what holds of the relation `one` outside the query, by
/// the name `outside`, into the one that the query concludes under that name,
/// so that a premise that reads it reads both, as it would once the rule was
/// saved. A stored value of a relation of one stands before what a rule
/// concludes, and so what it is of is left out of `rule`'s facts.
fn brought(one: &Concluded, outside: &str, layered: bool) -> Syntax {
    let star = match one.written.ends_with('*') {
        true => "*",
        false => "",
    };
    let subject = Syntax::Variable("of".into());
    let layer = layered.then(|| Syntax::Variable("layer".into()));
    let value = one.value(&subject);
    let put = fact(&subject, &one.written, value.clone(), layer.as_ref());
    let held = fact(&subject, &format!("{outside}{star}"), value, layer.as_ref());
    apply(WHILE, vec![put, held])
}

/// The forms a query is read as, and what each stands for.
struct Forms {
    /// The rule as written, over relations of its own.
    trees: Vec<Syntax>,
    /// How many of them are rules: the one after is the read.
    rules: usize,
    /// Claims for the rules alone, and claims they and the read go on by.
    aliases: Vec<Claim>,
    claims: Vec<Syntax>,
}

/// The premises of each rule that the query of `items` is: one, or one for each
/// form that a premise of it means ([`EACH`]).
fn bodies(items: &[Syntax]) -> Vec<&[Syntax]> {
    let premises = items.get(1..).unwrap_or_default();
    let each = premises.iter().map(|part| {
        let part = part.operand().filter(|_| part.applies() == Some(EACH))?;
        Some(part.items.as_slice())
    });
    match each.collect::<Option<Vec<_>>>() {
        Some(each) if !each.is_empty() => each,
        _ => vec![premises],
    }
}

/// The rule of `head` for each of `bodies`.
fn rules_of(head: &Syntax, bodies: &[&[Syntax]]) -> Vec<Syntax> {
    let rule = |premises: &&[Syntax]| {
        let parts = std::iter::once(head.clone()).chain(premises.iter().cloned());
        apply(WHILE, parts.collect())
    };
    bodies.iter().map(rule).collect()
}

/// The query of the facts `facts`, which are of `relations_of`, and of the
/// premises `bodies`.
fn forms(
    head: &Syntax,
    bodies: &[&[Syntax]],
    facts: &[&Syntax],
    mut of: Vec<Concluded>,
    domain: &str,
    relations: &Relations,
) -> Result<Forms, Refusal> {
    let mut rules = rules_of(head, bodies);
    let mut aliases = Vec::new();
    let mut claims = Vec::new();
    // What the query alone concludes, where a premise reads it beside what is
    // there without the query.
    let mut alone = (head.clone(), false);
    for (at, one) in of.iter_mut().enumerate() {
        let found = bodies.iter().map(|premises| reads(premises, &one.bare));
        let (reads, layered) = found.fold((false, false), |(one, other), (named, layered)| {
            (one || named, other || layered)
        });
        let known = declared(&one.bare, relations);
        if !reads || known.is_empty() {
            continue;
        }
        let (outside, own) = (format!("query/outside-{at}"), format!("query/alone-{at}"));
        aliases.extend(known.iter().map(|claim| claim.called_short(&outside)));
        let mut copies = Concluded::of(&one.written, &format!("{domain}-alone"), at, relations);
        for copy in &mut copies.claims {
            if let Some(name) = part_mut(copy, "") {
                *name = keyword(&own);
            }
        }
        claims.extend(copies.claims);
        rules.push(brought(one, &outside, layered));
        let star = one.written[one.bare.len()..].to_string();
        alone = (renamed(&alone.0, &one.bare, &own), true);
        one.bare = own.clone();
        one.written = format!("{own}{star}");
    }
    if alone.1 {
        rules.extend(rules_of(&alone.0, bodies));
    }
    let asked = match facts {
        [_] => {
            let shown = crate::rule::conclusions(&alone.0)[0].clone();
            let one = &of[0];
            let (subject, layer) = (fact_parts(&shown), applied_layer(&shown));
            let subject = subject.and_then(|(subject, ..)| subject.cloned());
            let subject = subject.unwrap_or(Syntax::Blank);
            fact(&subject, &one.written, one.value(&subject), layer)
        }
        // A row of its own for each fact, of a relation that holds them all.
        _ => {
            let all = "query/all";
            claims.push(concept(all, &format!("{domain}/all"), "any"));
            let subject = Syntax::Variable("of".into());
            for (at, one) in of.iter().enumerate() {
                let which =
                    crate::syntax::number(&at.to_string()).map_err(|error| (Path::new(), error))?;
                let value = one.value(&subject);
                let row = Syntax::Map(vec![
                    (keyword(WHICH), Syntax::Constant(which)),
                    (keyword(HELD), value.clone()),
                ]);
                let put = fact(&subject, &format!("{all}*"), row, None);
                let held = fact(&subject, &one.written, value, None);
                rules.push(apply(WHILE, vec![put, held]));
            }
            let value = Syntax::Variable("shown".into());
            fact(&subject, &format!("{all}*"), value, None)
        }
    };
    let count = rules.len();
    rules.push(apply(ASK, vec![asked]));
    Ok(Forms {
        trees: rules,
        rules: count,
        aliases,
        claims,
    })
}

/// Read the query `tree`, at `at` of its document, whose claims are
/// `relations`: its rule, over relations of its own, and the read of them.
pub(super) fn lay(
    at: usize,
    tree: &Syntax,
    relations: &mut Relations,
    words: &Words,
) -> Result<Laid, Vec<Diagnostic>> {
    let refused = |(way, error): Refusal| {
        let form = super::node_at(tree, &way).unwrap_or(tree).clone();
        let way = std::iter::once(Segment::Item(at)).chain(way).collect();
        vec![Diagnostic::refused(Some(form), way, error)]
    };
    let whole = |error: Error| refused((Path::new(), error));
    let items = tree.operand().map_or(&[][..], |operand| &operand.items);
    let Some((head, premises)) = items.split_first() else {
        return Err(whole(Error::Unknown(tree.to_string())));
    };
    let bodies = bodies(items);
    let facts = crate::rule::conclusions(head);
    // A formula whose code is the notation's is in no rule, so what it gives is
    // read from the premises.
    if bodies
        .iter()
        .any(|premises| super::ask::asks_supplied(premises))
    {
        if bodies.len() > 1 {
            return Err(whole(Error::Unsupported(format!(
                "{tree} asks a formula of the notation's own beside a premise that means either \
                 of several forms: write one of them in its place"
            ))));
        }
        return supplied(at, tree, &facts, premises, relations, words).map_err(|said| {
            said.unwrap_or_else(|| {
                whole(Error::Unsupported(format!(
                    "{tree} concludes several facts of what a formula of the notation's own \
                     gives: ask for each in a query of its own"
                )))
            })
        });
    }
    let domain = fold::queried_domain(at).map_err(whole)?;
    let of = concluded(&facts, &domain, relations).map_err(refused)?;
    if of.iter().map(|one| one.facts.len()).sum::<usize>() < facts.len() {
        // What is no fact of an entity is refused as a rule's is.
        let mut read =
            super::document::read(&rules_of(head, &bodies)[..1], &mut relations.clone(), words);
        let said = read.refused.remove(&0).map(|said| placed(said, at));
        return Err(said.unwrap_or_else(|| whole(Error::Unknown(tree.to_string()))));
    }
    let mut scoped = relations.clone();
    let mut claimed = Vec::new();
    for one in &of {
        scoped.set_aside(&one.bare);
        claimed.extend(one.claims.iter().cloned());
    }
    let forms = forms(head, &bodies, &facts, of, &domain, relations).map_err(refused)?;
    claimed.extend(forms.claims);
    for claim in &claimed {
        let (claim, _) = Claim::held(claim).map_err(refused)?;
        scoped.declare(claim);
    }
    for claim in forms.aliases {
        scoped.declare(claim);
    }
    let mut read = super::document::read(&forms.trees, &mut scoped, words);
    if let Some(said) = (0..bodies.len()).find_map(|rule| read.refused.remove(&rule)) {
        return Err(placed(said, at));
    }
    // The others are made of it, and nothing of them is the author's.
    if let Some(one) = read.refused.into_values().flatten().next() {
        let error = one.refusal.unwrap_or(Error::Unknown(tree.to_string()));
        return Err(whole(error));
    }
    let mut rules = Vec::new();
    for at in 0..forms.rules {
        let forms = read.primitive.remove(&at).unwrap_or_default();
        let folds = read.folds.remove(&at).unwrap_or_default();
        if words.is_lowered() || folds.is_empty() {
            rules.extend([folds, forms].concat());
            continue;
        }
        for form in &forms {
            rules.push(super::compile::with_folds(form, &folds).map_err(whole)?);
        }
    }
    let mut asked = read.primitive.remove(&forms.rules).unwrap_or_default();
    // By the relations' own names from here on, which two queries of one
    // document, or two that are followed at once, share where they are one.
    let short = fold::short(&domain);
    for (at, claim) in claimed.iter_mut().enumerate() {
        if let Some(name) = part_mut(claim, "") {
            *name = keyword(&format!("{short}/is-{at}"));
        }
    }
    let claimed = fold::named(&domain, claimed, &mut rules, asked.first_mut()).map_err(whole)?;
    for claim in claimed {
        let (claim, _) = Claim::held(&claim).map_err(refused)?;
        relations.declare_transient(claim);
    }
    Ok(Laid {
        asked,
        rules,
        warned: read.warned.remove(&0).unwrap_or_default(),
    })
}

/// `said`, of the one form of a text, as said of the form at `at`.
fn placed(said: Vec<Diagnostic>, at: usize) -> Vec<Diagnostic> {
    let here = |mut one: Diagnostic| {
        if let Some(first) = one.path.first_mut() {
            *first = Segment::Item(at);
        }
        one
    };
    said.into_iter().map(here).collect()
}

/// The query `tree` of the one fact among `facts`, whose `premises` ask a
/// formula whose code is the notation's: the subject and the value of it, of
/// each row of the premises. `None` in place of a refusal where there are
/// several facts.
fn supplied(
    at: usize,
    tree: &Syntax,
    facts: &[&Syntax],
    premises: &[Syntax],
    relations: &Relations,
    words: &Words,
) -> Result<Laid, Option<Vec<Diagnostic>>> {
    let [fact] = facts else {
        return Err(None);
    };
    let Some((Some(subject), _, value)) = fact_parts(fact) else {
        return Err(Some(placed(
            vec![Diagnostic::refused(
                Some((*fact).clone()),
                vec![Segment::Item(at)],
                Error::Unknown(tree.to_string()),
            )],
            at,
        )));
    };
    if let Some(error) = super::answer::check(&value, premises, relations) {
        let way = vec![Segment::Item(at)];
        let refused = Diagnostic::refused(Some((*fact).clone()), way, error);
        return Err(Some(vec![refused]));
    }
    let head = Syntax::Tuple(vec![subject.clone(), value]);
    let items = std::iter::once(head).chain(premises.iter().cloned());
    let trees = [apply(ASK, items.collect())];
    let mut read = super::document::read(&trees, &mut relations.clone(), words);
    if let Some(said) = read.refused.remove(&0) {
        return Err(Some(placed(said, at)));
    }
    Ok(Laid {
        asked: read.primitive.remove(&0).unwrap_or_default(),
        rules: read.folds.remove(&0).unwrap_or_default(),
        warned: read.warned.remove(&0).unwrap_or_default(),
    })
}
