//! Checking a document against a database: a name it uses and does not
//! claim is the claim the database holds by that name.
//!
//! [`check_on`] and [`check_forms_on`] are [`check`] and [`check_forms`]
//! with that added. Where a name is looked for:
//!
//! - The document's own claim comes first, and a name it claims is not
//!   asked for. For a document that claims every name it uses none is.
//! - Every other name is asked for, all of them together, whether or not
//!   the analyzer was told a claim of it by an earlier document: what a
//!   document means does not turn on which documents a session read before.
//! - One claim, or several a use can tell apart by type: used. Several it
//!   cannot: the use is refused with the claims to choose from
//!   ([`Error::Contested`](crate::Error::Contested)).
//!
//! What applying the document reads first, whatever the names come to, is
//! read beside the names: the index of the rules, and what the entities
//! it writes hold. What the name alone says to read next, every fact of a
//! relation or where a rule is stored, can wait one round trip more the
//! first time a replica uses the name (`tests/evaluation_trips.rs`).
//!
//! A relation the document names in the primitive form, `{:the :app.todo/title
//! …}`, has no short name to look up. What claims it is stored under the
//! relation too, and is asked for beside the names, whatever it is called
//! there: a write in that form is held to it as one in the relation's own name
//! is. It gives the document no name. A document with no primitive form asks
//! for none. What a rule about syntax writes in that form is known once it is
//! expanded, and is not looked up: it is held to what the document asked for
//! and the analyzer was told, and where that is nothing, a warning names it.
//!
//! The rules about syntax its operators lead to are read beside the names too.
//! What such a rule writes means what its author claims, which the rule says,
//! so it asks for nothing here. A name its author claims nowhere means what it
//! does in the document that uses the rule, and is looked up once the rule has
//! written it: one round trip more, for that alone.
//!
//! Only text checked anew looks a name up. What is compiled holds the
//! relation in full, so no stored rule, standing query or document already
//! applied changes with what the database comes to call a claim.
//!
//! What a peer wrote and cannot be used is set aside and said, and
//! everything else resolves as if it were not there
//! ([`Checked::set_aside`](crate::Checked::set_aside)).

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::time::Duration;

use dialog_common::time::sleep;
use dialog_corpus::tree::{CLAIM_VALUE, META_NAME};
use dialog_corpus::{Changes, Entity, Relation, Statement, Value};
use dialog_query::Cardinality;
use dialog_query::Term;
use dialog_query::attribute::query::DynamicAttributeQuery;
use dialog_query::attribute::query::all::AttributeQueryAll;
use dialog_query::error::EvaluationError;
use dialog_query::rule::source::maps_at;
use dialog_query::rule::statement::{derives_attr, error_attr, on_attr, on_entity, source_attr};
use dialog_repository::Transient;
use futures_util::future::{Either, join, join_all, join3, join4, select, try_join_all};

use crate::Error;
use crate::analyze::Analyzer;
use crate::check::Checked;
use crate::claimed::{self, Owed, SetAside, StoredClaim, Taken};
use crate::competing::settled;
use crate::compile::Step;
use crate::declare::Declaration;
use crate::diagnostic::Diagnostic;
use crate::live::Reader;
use crate::parse::parse_document;
use crate::phase::claim::{Claim, attribute_shape, bare, dialogs, overlaps};
use crate::phase::primitive::Definition;
use crate::phase::primitive::{Fact, The};
use crate::store::Read;
use crate::supplied::stored::{stored_form, tidy};
use crate::supplied::ungathered::ungathered;
use crate::syntax::Syntax;
use crate::syntax_rules::{StoredRules, check, check_forms, is_marked};
use crate::view::shape::is_view;
use crate::written::Segment;

/// [`check`] of `text` against `store`: a name it uses and does not claim
/// is what `store` holds under it. See the [module docs](self).
pub async fn check_on<'a, S, E>(
    analyzer: &Analyzer,
    store: &'a S,
    text: &str,
    env: &E,
) -> Result<Checked, Error>
where
    S: Read<E>,
    &'a S: Into<StoredRules<'a>>,
    E: Reader,
{
    against(analyzer, store, text, env, By::Whole).await
}

/// [`check_forms`] of `text` against `store`, as [`check_on`] is of
/// [`check`].
pub async fn check_forms_on<'a, S, E>(
    analyzer: &Analyzer,
    store: &'a S,
    text: &str,
    env: &E,
) -> Result<Checked, Error>
where
    S: Read<E>,
    &'a S: Into<StoredRules<'a>>,
    E: Reader,
{
    against(analyzer, store, text, env, By::Form).await
}

/// Whether a document is refused whole, or form by form.
#[derive(Clone, Copy)]
enum By {
    Whole,
    Form,
}

async fn against<'a, S, E>(
    analyzer: &Analyzer,
    store: &'a S,
    text: &str,
    env: &E,
    by: By,
) -> Result<Checked, Error>
where
    S: Read<E>,
    &'a S: Into<StoredRules<'a>>,
    E: Reader,
{
    let mut parsed = parse_document(text);
    crate::rule::take(&mut parsed);
    let trees = parsed.trees;
    let rules: StoredRules<'a> = store.into();
    let mut wanted = wanted(&trees);
    let relations = named(&trees);
    let looks = !(wanted.is_empty() && relations.is_empty());
    let (held, ..) = join3(
        held(
            wanted.keys().cloned().collect(),
            relations.keys().cloned().collect(),
            store,
            env,
        ),
        ahead(&trees, &wanted, &relations, store, env),
        async {
            // With no name to look up the check is the first to read.
            if looks {
                rules.begin(analyzer, &trees, env).await;
            }
        },
    )
    .await;
    let mut held = held?;
    let check = async |analyzer: &Analyzer| match by {
        By::Whole => check(analyzer, rules, text, env).await,
        By::Form => check_forms(analyzer, rules, text, env).await,
    };
    // What the database holds is given to a copy: the analyzer is told of
    // nothing by a check, and none of it is the document's to land.
    let mut supplied = None;
    let mut taken = supply(analyzer, &mut supplied, std::mem::take(&mut held.claims));
    if !held.of_relations.is_empty() {
        let supplied = supplied.get_or_insert_with(|| analyzer.clone());
        let claims = std::mem::take(&mut held.of_relations);
        supplied.relations_mut().supply_of_relations(claims);
    }
    let mut checked = check(supplied.as_ref().unwrap_or(analyzer)).await?;
    // A name a rule about syntax wrote and its author claims nowhere means
    // what it does in this document, which has not said the name itself: it is
    // known only now. One its author claims is marked, and not asked for.
    let mut more = self::wanted(&checked.made);
    let claimed = claimed_by(trees.iter().chain(&checked.made));
    more.retain(|name, _| !wanted.contains_key(name) && !claimed.contains(name));
    if !more.is_empty() {
        let late = self::held(more.keys().cloned().collect(), Vec::new(), store, env).await?;
        held.set_aside.extend(late.set_aside);
        if !late.claims.is_empty() {
            taken.extend(supply(analyzer, &mut supplied, late.claims));
            checked = check(supplied.as_ref().unwrap_or(analyzer)).await?;
        }
        // Which form of the text it came of is not known.
        wanted.extend(more.into_keys().map(|name| (name, None)));
    }
    // What such a rule writes of a relation in the primitive form is held to
    // the claims this document or the analyzer knows: to look the relation up
    // now would be one round trip more. One that none is known of is said.
    let known = supplied.as_ref().unwrap_or(analyzer).relations();
    let own: BTreeSet<&str> = checked
        .declarations()
        .iter()
        .filter_map(|declaration| match declaration {
            Declaration::Claim(claim) => Some(claim.claim.the.as_str()),
            _ => None,
        })
        .collect();
    let unasked: Vec<String> = written(&checked.made)
        .into_iter()
        .filter(|names| {
            !names.iter().any(|name| {
                relations.contains_key(name)
                    || own.contains(name.as_str())
                    || !known.kept_under(name).is_empty()
            })
        })
        .filter_map(|names| names.into_iter().next())
        .collect();
    for relation in unasked {
        let message = format!(
            "a rule about syntax writes `:{relation}` here in the primitive form, and no concept of \
             it is known, so the value is not checked: a concept the database holds of it is looked \
             up where the document declares `:{relation}` or names it in that form itself"
        );
        checked
            .diagnostics
            .push(Diagnostic::warned(None, Vec::new(), message));
    }
    if checked.diagnostics.iter().any(crate::meant::undeclared) {
        // All the names the database holds, read at once, and only now that
        // the document is refused: an accepted one waits for none of them.
        // Where they can't be read, the refusal stands as it is.
        // So it does where the network takes longer than a person should wait
        // for what only words a refusal.
        let every = pin!(every(store, env));
        let late = pin!(sleep(ASKED_WITHIN));
        if let Either::Left((Ok(every), _)) = select(every, late).await {
            let mut known = supplied.as_ref().unwrap_or(analyzer).relations().clone();
            for claim in trees.iter().filter_map(declared) {
                let name = bare(&claim.name).to_string();
                known.supply(&name, vec![claim]);
            }
            for (name, claims) in every {
                known.supply(&name, claims);
            }
            crate::meant::advise_names(&mut checked.diagnostics, &trees, &known, true);
        }
    }
    for aside in held.set_aside.iter().take(WARNED) {
        // Both read the forms after the reader's were taken out.
        let at = wanted.get(&aside.name).or(relations.get(&aside.name));
        let path = at
            .copied()
            .flatten()
            .map(Segment::Item)
            .into_iter()
            .collect();
        let mut warning = Diagnostic::warned(None, path, aside.to_string());
        warning.span = warning.place(&checked.written);
        checked.diagnostics.push(warning);
    }
    if let Some(more @ 1..) = held.set_aside.len().checked_sub(WARNED) {
        let message = format!(
            "{more} more names in the database that name no concept this document could use are set \
             aside"
        );
        checked
            .diagnostics
            .push(Diagnostic::warned(None, Vec::new(), message));
    }
    checked.taken = taken;
    checked.looked_up = !relations.is_empty();
    checked.set_aside = held.set_aside;
    Ok(checked)
}

/// Give `claims`, by their names, to `supplied`, a copy of `analyzer` made
/// where there is none; what it took of them.
fn supply(
    analyzer: &Analyzer,
    supplied: &mut Option<Analyzer>,
    claims: BTreeMap<String, Vec<Claim>>,
) -> Vec<Taken> {
    let mut taken = Vec::new();
    for (name, claims) in claims {
        let analyzer = supplied.get_or_insert_with(|| analyzer.clone());
        for claim in analyzer.relations_mut().supply(&name, claims) {
            if let Ok(stored) = StoredClaim::of(&claim) {
                taken.push(Taken {
                    name: claim.name.clone(),
                    this: stored.this,
                    claim: claim.line(),
                });
            }
        }
    }
    taken
}

/// The claim `tree` makes, where it is a `concept`.
fn declared(tree: &Syntax) -> Option<Claim> {
    match tree.applies() {
        Some("concept") => Some(Claim::marked(tree).ok()?.0),
        _ => None,
    }
}

/// The claims the primary of `store` holds, by the short names it holds them
/// under. What is no claim is left out.
async fn every<S: Read<E>, E: Reader>(
    store: &S,
    env: &E,
) -> Result<BTreeMap<String, Vec<Claim>>, EvaluationError> {
    let (Some(primary), Ok(relation)) = (primary(), CLAIM_VALUE.parse::<dialog_query::Relation>())
    else {
        return Ok(BTreeMap::new());
    };
    let query = AttributeQueryAll::new(
        Term::from(relation),
        Term::var("of"),
        Term::var("is"),
        Term::var("cause"),
    );
    let query = query.with_layer(Term::from(primary));
    let mut named: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for row in store.read(query, &[], env).await?.rows {
        let of = Syntax::Constant(Value::Entity(row.of));
        // A claim is stored on its relation too, which is no name of it.
        if let Some(name) = of.as_label().filter(|name| !attribute_shape(name)) {
            named.entry(name.to_string()).or_default().push(row.is);
        }
    }
    let claims = named.into_iter().map(|(name, values)| {
        let values = by_claim(values).into_iter();
        let claims = values.filter_map(|(this, value)| claimed::read(&name, &this, &value).ok());
        let claims = claims.collect();
        (name, claims)
    });
    Ok(claims.collect())
}

/// The one value of each claim among `values`, all stored under one name, in
/// the order of the claims' entities, whichever came first.
fn by_claim(values: Vec<Value>) -> BTreeMap<Entity, Value> {
    let mut each: BTreeMap<Entity, Vec<Value>> = BTreeMap::new();
    for value in values {
        if let Ok(this) = claimed::entity(&value) {
            each.entry(this).or_default().push(value);
        }
    }
    each.into_iter()
        .filter_map(|(this, values)| Some((this, claimed::settled(values)?)))
        .collect()
}

/// What a store holds under some names.
#[derive(Default)]
struct Held {
    claims: BTreeMap<String, Vec<Claim>>,
    /// Those found under a relation, each called by it.
    of_relations: Vec<Claim>,
    set_aside: Vec<SetAside>,
}

/// What the primary of `store` holds under each of `names` and each of
/// `relations`, all of them read together. Another layer's claims, a session's
/// among them, are not looked at: what a document means does not turn on which
/// session reads it.
async fn held<S: Read<E>, E: Reader>(
    names: Vec<String>,
    relations: Vec<String>,
    store: &S,
    env: &E,
) -> Result<Held, Error> {
    let Some(primary) = primary() else {
        return Ok(Held::default());
    };
    let names = names.iter().map(|name| (name, false));
    let all = names.chain(relations.iter().map(|relation| (relation, true)));
    let named = all.filter_map(|(name, relation)| {
        let query = values_of(name)?.with_layer(Term::from(primary.clone()));
        Some(async move {
            let rows = store.read(query, &[], env).await?.rows;
            let values: Vec<Value> = rows.into_iter().map(|row| row.is).collect();
            Ok::<_, EvaluationError>((name, relation, values))
        })
    });
    let mut held = Held::default();
    let named = try_join_all(named).await;
    for (name, relation, values) in named.map_err(|error| Error::Read(error.to_string()))? {
        let values = by_claim(values);
        for (this, value) in &values {
            let read = match relation {
                true => claimed::read_of(name, this, value),
                false => claimed::read(name, this, value),
            };
            match read {
                Ok(claim) if relation => held.of_relations.push(claim),
                Ok(claim) => held.claims.entry(name.clone()).or_default().push(claim),
                Err(why) => held.set_aside.push(SetAside {
                    name: name.clone(),
                    this: this.clone(),
                    why,
                }),
            }
        }
    }
    Ok(held)
}

/// How long a refusal waits for the names the database holds, to ask which of
/// them is meant.
const ASKED_WITHIN: Duration = Duration::from_millis(500);

/// How many of the names set aside are warned of one by one: a peer may
/// have written any number. [`Checked::set_aside`](crate::Checked::set_aside)
/// has them all.
const WARNED: usize = 8;

/// How many entities a document writes are read ahead. A document of more
/// waits for the rest as it is applied, one round trip together.
const AHEAD: usize = 64;

/// Read what applying `trees` reads whatever `wanted` comes to, so that it
/// is there once the names are: one entry of each index a write looks its
/// rules up in, and one fact of each entity the document writes or asks
/// about. Nothing is read of a document that wants no name and no relation.
///
/// What it answers is not used, a failure neither: whatever needs the same
/// blocks reads them again, and says what is wrong with them.
async fn ahead<S: Read<E>, E: Reader>(
    trees: &[Syntax],
    wanted: &BTreeMap<String, Option<usize>>,
    relations: &BTreeMap<String, Option<usize>>,
    store: &S,
    env: &E,
) {
    // The relation a name comes to is not known yet, so the entry asked for
    // is the name's own: it is by the entries that are there.
    let Some(on) = wanted
        .keys()
        .chain(relations.keys())
        .find_map(|name| on_entity(&name.parse().ok()?))
    else {
        return;
    };
    // What the document claims itself is asked for when it is applied
    // ([`standing`]).
    let claims = trees.iter().flat_map(|tree| {
        let form = match tree {
            Syntax::Said(form, _) => form,
            form => form,
        };
        let claim = (form.applies() == Some("concept")).then(|| Claim::read(form).ok());
        let stored = claim
            .flatten()
            .and_then(|claim| StoredClaim::of(&claim).ok());
        let places: Vec<Entity> = stored.iter().flat_map(|stored| stored.places()).collect();
        places.into_iter().filter_map(values_on)
    });
    let claims = join_all(claims.map(|query| async move {
        let _ = store.read(query, &[], env).await;
    }));
    join(warm([on], subjects(trees), store, env), claims).await;
}

/// The layer claims are stored in and looked up in.
fn primary() -> Option<Entity> {
    dialog_repository::MEMORY.parse().ok()
}

/// Every claim stored under the short name `name`.
fn values_of(name: &str) -> Option<AttributeQueryAll> {
    values_on(claimed::called(name)?)
}

/// Every claim stored on `of`, a short name or a relation.
fn values_on(of: Entity) -> Option<AttributeQueryAll> {
    Some(AttributeQueryAll::new(
        Term::from(CLAIM_VALUE.parse::<dialog_query::Relation>().ok()?),
        Term::from(of),
        Term::var("is"),
        Term::var("cause"),
    ))
}

/// Read the entries of the rules' indexes for each of `on`, and one fact of
/// each of `written`, all together: what a commit and an answer read first.
/// What it answers is dropped, as is a failure.
async fn warm<S: Read<E>, E: Reader>(
    on: impl IntoIterator<Item = Entity>,
    written: BTreeSet<Entity>,
    store: &S,
    env: &E,
) {
    let rules = on.into_iter().flat_map(|on| {
        [on_attr(), derives_attr()].map(|index| {
            AttributeQueryAll::new(
                Term::from(dialog_query::Relation::from(index)),
                Term::var("of"),
                Term::Constant(Value::Entity(on.clone())),
                Term::var("cause"),
            )
        })
    });
    let entities = written.into_iter().take(AHEAD).filter_map(|of| {
        Some(AttributeQueryAll::new(
            Term::from(META_NAME.parse::<dialog_query::Relation>().ok()?),
            Term::from(of),
            Term::var("is"),
            Term::var("cause"),
        ))
    });
    let reads = rules.into_iter().chain(entities);
    join_all(reads.map(|query| async move {
        let _ = store.read(query, &[], env).await;
    }))
    .await;
}

/// What `@description` and the comment above a form say of it.
pub(crate) const META_DESCRIPTION: &str = "dialog.meta/description";

/// What a document says of claims that the database holds already, so it is
/// not written again.
#[derive(Debug, Default)]
pub(crate) struct Standing {
    /// The claims, each by its entity and its short name.
    pub(crate) claims: BTreeSet<(Entity, String)>,
    /// What is said of a claim or a definition beside it: another name,
    /// `@name`, and a description.
    pub(crate) said: Vec<crate::Meta>,
    /// A warning for each claim of the document that a value written for one
    /// the database alone holds can be taken for, or the other way round.
    pub(crate) overlapping: Vec<Diagnostic>,
    /// What is stored of the claims with their cases in another order, or in
    /// none, which the document's takes the place of.
    pub(crate) reordered: Vec<dialog_query::Claim>,
    /// The definitions stored as the document writes them, each by its
    /// entity.
    pub(crate) definitions: BTreeSet<Entity>,
    /// What is to be said of a value it stores where a rule the database
    /// holds counts ([`crate::competing`]).
    pub(crate) competing: Vec<Diagnostic>,
}

/// The definitions `step` writes, each by its entity with the facts it is
/// stored as.
pub(crate) fn definitions(step: &Step) -> Vec<(Entity, Vec<(Relation, Value)>)> {
    let stored = |write: &dyn Fn(&mut Changes)| {
        let mut changes = Changes::new();
        write(&mut changes);
        let of = changes.iter().next()?.0.clone();
        let facts = changes.iter();
        let facts = facts.map(|(_, the, change)| (the.clone(), change.value().clone()));
        Some((of, facts.collect::<Vec<_>>()))
    };
    let one = match step {
        Step::Deduce(rule) => stored(&|changes| rule.rule.clone().assert(changes)),
        Step::Induce(rule) => stored(&|changes| rule.rule.clone().assert(changes)),
        Step::Syntax(rule) => stored(&|changes| rule.as_ref().clone().assert(changes)),
        Step::Transient(concept) => stored(&|changes| Transient(concept.clone()).assert(changes)),
        Step::Shaped(shaped) => {
            let rules = shaped.stored.iter();
            return rules
                .filter_map(|rule| stored(&|changes| rule.rule.clone().assert(changes)))
                .collect();
        }
        _ => None,
    };
    one.into_iter().collect()
}

/// What the author of the view `of`, which is stored, has to know where other
/// rules conclude its relation: a page draws the one stored last, and this one
/// is not stored again. `None` where it is alone, or `of` is no view.
async fn beside<S: Read<E>, E: Reader>(
    views: &BTreeMap<Entity, &str>,
    of: &Entity,
    store: &S,
    env: &E,
) -> Result<Option<String>, EvaluationError> {
    let Some(relation) = views.get(of) else {
        return Ok(None);
    };
    let Some(on) = relation.parse().ok().and_then(|the| on_entity(&the)) else {
        return Ok(None);
    };
    let deriving = AttributeQueryAll::new(
        Term::from(dialog_query::Relation::from(derives_attr())),
        Term::var("of"),
        Term::Constant(Value::Entity(on)),
        Term::var("cause"),
    );
    let rules = store.read(deriving, &[], env).await?.rows;
    let others: BTreeSet<&Entity> = (rules.iter().map(|fact| &fact.of))
        .filter(|rule| *rule != of && !views.contains_key(*rule))
        .collect();
    let retracts: Vec<String> = (others.iter())
        .map(|rule| format!("`(uninstall {rule})`"))
        .collect();
    Ok((!others.is_empty()).then(|| {
        format!(
            "and other rules conclude {relation}: the last stored that can be drawn is, and to \
             apply this one again does not make it the last. To keep it alone, {}",
            retracts.join(" and ")
        )
    }))
}

/// Why each of `definitions` that `store` does not have in force is not, and
/// what the author of a view has to know where other rules conclude its
/// relation. `views` are the relations of those that are views.
pub(crate) async fn not_in_force<S: Read<E>, E: Reader>(
    definitions: &BTreeSet<Entity>,
    views: &BTreeMap<Entity, &str>,
    store: &S,
    env: &E,
) -> Result<BTreeMap<Entity, String>, EvaluationError> {
    let said = definitions.iter().map(|of| async move {
        let errors = AttributeQueryAll::new(
            Term::from(dialog_query::Relation::from(error_attr())),
            Term::from(of.clone()),
            Term::var("is"),
            Term::var("cause"),
        );
        let (errors, others) =
            join(store.read(errors, &[], env), beside(views, of, store, env)).await;
        let error = errors?.rows.into_iter().find_map(|fact| match fact.is {
            Value::String(why) => Some(format!("and is not in force: {why}")),
            _ => None,
        });
        let others = others?;
        Ok::<_, EvaluationError>(error.or(others).map(|why| (of.clone(), why)))
    });
    let said = try_join_all(said).await?;
    Ok(said.into_iter().flatten().collect())
}

/// The views `checked` writes, by the entity of the rule each is stored as,
/// with the relation it is of.
pub(crate) fn views(checked: &Checked) -> BTreeMap<Entity, &str> {
    let views = checked.steps().iter().filter_map(|step| match step {
        Step::Shaped(shaped) if is_view(&shaped.value) => {
            Some((shaped.rule()?.this(), shaped.name.as_str()))
        }
        _ => None,
    });
    views.collect()
}

/// The definitions `checked` writes that the primary of `store` holds, whole
/// and as they would be written. One the document takes back is written
/// where it defines it again, and so is one that was uninstalled: the facts it
/// is found by are gone.
async fn defined<S: Read<E>, E: Reader>(
    checked: &Checked,
    retracted: &BTreeSet<Entity>,
    primary: &Entity,
    store: &S,
    env: &E,
) -> BTreeSet<Entity> {
    let written: BTreeMap<Entity, Vec<(Relation, Value)>> = (checked.steps().iter())
        .flat_map(definitions)
        .filter(|(of, _)| !retracted.contains(of))
        .collect();
    let held = written.into_iter().map(|(of, facts)| async move {
        let stored = AttributeQueryAll::new(
            Term::var("the"),
            Term::from(of.clone()),
            Term::var("is"),
            Term::var("cause"),
        )
        .with_layer(Term::from(primary.clone()));
        // One held where the read fails is written.
        let stored = store.read(stored, &[], env).await.ok()?.rows;
        let holds = facts.iter().all(|(the, is)| {
            let the = dialog_query::Relation::from(the.clone());
            stored
                .iter()
                .any(|fact| *fact.the() == the && fact.is == *is)
        });
        holds.then_some(of)
    });
    join_all(held).await.into_iter().flatten().collect()
}

/// The claims `checked` makes, and what it says of them, that the primary of
/// `store` holds, where a document writes them: a claim is named by what it
/// says, so one that is there need not be written again, and a document
/// that claims what is claimed already and only reads changes nothing.
///
/// They are asked for together, and beside them what applying the document
/// and answering its selects read first, so that asking makes no round trip
/// of its own (`tests/evaluation_trips.rs`). A document that writes and claims
/// nothing has those reads made too, whether its names were looked up or
/// known. One that only reads has them made here where a name or a relation of
/// it was looked up, so that the lookup is paid for, and as it is answered
/// where it was known ([`begun`]). A claim the document also retracts is not
/// asked for, nor is one held where the read fails: both are written.
pub(crate) async fn standing<S: Read<E>, E: Reader>(
    checked: &Checked,
    owed: &Owed,
    store: &S,
    env: &E,
) -> Standing {
    if only_reads(checked) && !looked_up(checked) {
        return Standing::default();
    }
    let retracted: BTreeSet<Entity> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Unrule(of) => Some(of.clone()),
            // One that a form of the document takes the place of.
            Step::Shaped(shaped) => Some(shaped.replaced.as_ref()?.this()),
            _ => None,
        })
        .collect();
    let claims: Vec<_> = checked
        .declarations()
        .iter()
        .filter_map(|declaration| match declaration {
            Declaration::Claim(claim) if !retracted.contains(&claim.stored.this) => Some(claim),
            _ => None,
        })
        .collect();
    let defines = checked.steps().iter().any(defines);
    let Some(primary) = primary() else {
        return Standing::default();
    };
    let primary = &primary;
    let gone = &retracted;
    let held = join_all(claims.iter().map(|claim| async move {
        let stored = &claim.stored;
        // What a session layer holds goes with the session.
        let places = join_all(stored.places().map(|of| async move {
            let named = claimed::called(&stored.name).as_ref() == Some(&of);
            let values = values_on(of)?.with_layer(Term::from(primary.clone()));
            let values = store.read(values, &[], env).await.ok()?.rows;
            let holds = values.iter().any(|fact| fact.is == stored.value);
            let others = match named {
                true => overlapping(claim, values.iter().map(|fact| fact.is.clone()), gone),
                false => Vec::new(),
            };
            Some((holds, others, otherwise(stored, values)))
        }));
        let places = places.await;
        // Where one of the two is missing, both are written.
        let holds = places.iter().all(|place| matches!(place, Some((true, ..))));
        let (mut others, mut reordered) = (Vec::new(), Vec::new());
        for (_, beside, again) in places.into_iter().flatten() {
            others.extend(beside);
            reordered.extend(again);
        }
        (
            holds.then(|| (stored.this.clone(), stored.name.clone())),
            others,
            reordered,
        )
    }));
    let definitions: BTreeSet<Entity> = (checked.steps().iter())
        .flat_map(definitions)
        .map(|(of, _)| of)
        .collect();
    let said: Vec<&crate::Meta> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Relate(said) => {
                let of = claimed::of_claim(said).or_else(|| definitions.get(&said.of).cloned())?;
                (!retracted.contains(&of)).then_some(said)
            }
            _ => None,
        })
        .collect();
    let all = &said;
    let said = join_all(said.iter().map(|&said| async move {
        // A claim is read by each of its names, and has one description: the
        // one that is read, and not each that is stored. One that lost to a
        // later one is written again.
        let one = said.the.as_str() == META_DESCRIPTION;
        let query = DynamicAttributeQuery::new(
            Term::from(dialog_query::Relation::from(said.the.clone())),
            Term::from(said.of.clone()),
            Term::var("is"),
            Term::var("cause"),
            Some(match one {
                true => Cardinality::One,
                false => Cardinality::Many,
            }),
        )
        .with_layer(Term::from(primary.clone()));
        let held = store.read(query, &[], env).await.ok()?.rows;
        held.iter()
            .any(|fact| match one {
                // Where the document says two of one claim, either stands:
                // to write the other would change them at each evaluation.
                true => all.iter().any(|other| {
                    (&other.the, &other.of, &other.is) == (&said.the, &said.of, &fact.is)
                }),
                false => fact.is == said.is,
            })
            .then(|| said.clone())
    }));
    let writes = checked.steps().iter().any(writes);
    // A write saves the claims owed with it.
    let saved = (owed.claims.iter())
        .filter(|_| writes || defines)
        .flat_map(StoredClaim::places);
    let places = |rule: Entity| [maps_at(&rule), rule];
    let written = checked
        .steps()
        .iter()
        .flat_map(|step| match step {
            Step::Assert(facts) | Step::Retract(facts) => vec![facts.this.clone()],
            // A rule is looked for where it is stored, and its map written where
            // the maps are.
            Step::Deduce(rule) => places(rule.this()).into(),
            Step::Induce(rule) => places(rule.this()).into(),
            Step::Shaped(shaped) => {
                let replaced = shaped.replaced.as_deref();
                let rules = shaped
                    .stored
                    .iter()
                    .map(|stored| &stored.rule)
                    .chain(replaced);
                rules.flat_map(|rule| places(rule.this())).collect()
            }
            _ => Vec::new(),
        })
        .chain(saved)
        .collect();
    let asked = scans(checked);
    // The rules of each relation the document claims or, where it claims
    // nothing, reads.
    let mut on: BTreeSet<Entity> = claims
        .iter()
        .take(AHEAD)
        .filter_map(|claim| on_entity(&claim.claim.the.parse().ok()?))
        .collect();
    if claims.is_empty() {
        on.extend(asked.iter().filter_map(|query| match query.the() {
            Term::Constant(Value::Symbol(the)) => on_entity(the),
            _ => None,
        }));
    }
    // And of each it writes: the commit looks for what watches them.
    let wrote = checked.steps().iter().filter_map(|step| match step {
        Step::Assert(facts) | Step::Retract(facts) | Step::Issue(facts) => Some(&facts.with),
        _ => None,
    });
    on.extend(
        wrote
            .flatten()
            .take(AHEAD)
            .filter_map(|fact| on_entity(&fact.the)),
    );
    let asked = join_all(asked.into_iter().map(|query| store.begin(query, env)));
    let ahead = join(warm(on, written, store, env), asked);
    // What a commit reads first whatever it writes, asked beside the rest: a
    // document that says nothing new does not wait for it.
    let commit = match writes || defines || !claims.is_empty() {
        true => store.begin_commit(env),
        false => Box::pin(async {}),
    };
    let defined = defined(checked, &retracted, primary, store, env);
    let competing = competing(checked, &retracted, store, env);
    let answered = pin!(join4(join(held, defined), said, ahead, competing));
    let ((held, definitions), said, competing) = match select(answered, commit).await {
        Either::Left(((held, said, _, competing), commit)) => {
            let stands = held
                .0
                .iter()
                .all(|(stands, _, again)| stands.is_some() && again.is_empty())
                && (checked.steps().iter().flat_map(self::definitions))
                    .all(|(of, _)| held.1.contains(&of))
                && said.iter().all(Option::is_some)
                && !writes;
            if !stands {
                commit.await;
            }
            (held, said, competing)
        }
        Either::Right(((), answered)) => {
            let (held, said, _, competing) = answered.await;
            (held, said, competing)
        }
    };
    let mut standing = Standing {
        said: said.into_iter().flatten().collect(),
        competing: competing
            .into_iter()
            // A rule that is stored already is no second one: nothing changes.
            .filter(|(rules, _)| !rules.iter().any(|rule| definitions.contains(rule)))
            .map(|(_, said)| said)
            .collect(),
        definitions,
        ..Standing::default()
    };
    for (claim, (stands, others, reordered)) in claims.iter().zip(held) {
        standing.claims.extend(stands);
        if standing.overlapping.len() < WARNED {
            standing.overlapping.extend(ranked_anew(claim, &reordered));
        }
        standing.reordered.extend(reordered);
        if !others.is_empty() && standing.overlapping.len() < WARNED {
            standing.overlapping.push(overlapped(claim, &others));
        }
    }
    standing
}

/// Those of `held`, what a place of `stored` holds, that are the same claim with
/// its cases in another order, or in none.
fn otherwise(stored: &StoredClaim, held: Vec<dialog_query::Claim>) -> Vec<dialog_query::Claim> {
    let again = |fact: &dialog_query::Claim| {
        fact.is != stored.value && claimed::entity(&fact.is).is_ok_and(|this| this == stored.this)
    };
    held.into_iter().filter(again).collect()
}

/// What `store` holds of `claims`, which earlier documents left unsaved, with
/// their cases in another order, or in none.
pub(crate) async fn reordered<S: Read<E>, E: Reader>(
    claims: &[StoredClaim],
    store: &S,
    env: &E,
) -> Vec<dialog_query::Claim> {
    let Some(primary) = primary() else {
        return Vec::new();
    };
    let primary = &primary;
    let places = claims.iter().flat_map(|stored| {
        let places = stored.places();
        places.map(move |of| async move {
            let values = values_on(of)?.with_layer(Term::from(primary.clone()));
            let values = store.read(values, &[], env).await.ok()?.rows;
            Some(otherwise(stored, values))
        })
    });
    let held = join_all(places).await;
    held.into_iter().flatten().flatten().collect()
}

/// The warning that `claim` ranks its cases otherwise than `reordered`, what the
/// database held of it, did.
fn ranked_anew(
    claim: &crate::DeclaredClaim,
    reordered: &[dialog_query::Claim],
) -> Option<Diagnostic> {
    let stored = &claim.stored;
    let before = (reordered.iter())
        .filter(|fact| claimed::unranked(&fact.is) != fact.is)
        .find_map(|fact| claimed::read(&stored.name, &stored.this, &fact.is).ok())?;
    let said = format!(
        "this text writes the cases of `:{}` in another order than this space had them, {} where \
         it had {}, and the order written here holds from now on. A rule keeps the order it was \
         applied with: apply again each that ranks by it, with `<`, `>`, `max`, `min` or a list \
         in its order",
        stored.name,
        claim.claim.value.form(),
        before.value.form(),
    );
    Some(Diagnostic::warned(
        None,
        vec![Segment::Item(claim.source.index)],
        said,
    ))
}

/// Those of `values`, what the database holds under the name of `claim`, that
/// are other claims a value of which can be taken for one of `claim`, or the
/// other way round, but for those `retracted`: in the order of their entities.
/// What is no claim is no other's.
fn overlapping(
    claim: &crate::DeclaredClaim,
    values: impl Iterator<Item = Value>,
    retracted: &BTreeSet<Entity>,
) -> Vec<Claim> {
    let stored = &claim.stored;
    let others: BTreeMap<Entity, Claim> = values
        .filter_map(|value| {
            let this = claimed::entity(&value).ok()?;
            let other = claimed::read(&stored.name, &this, &value).ok()?;
            Some((this, other))
        })
        .filter(|(this, _)| *this != stored.this && !retracted.contains(this))
        .filter(|(_, other)| overlaps(&other.value, &claim.claim.value))
        .collect();
    others.into_values().collect()
}

/// The warning that `claim` shares its name with `others`, which the database
/// holds and this document could not have been written beside. It is no
/// refusal: another replica may have claimed them since.
fn overlapped(claim: &crate::DeclaredClaim, others: &[Claim]) -> Diagnostic {
    let mut lines: Vec<String> = others.iter().map(Claim::line).collect();
    lines.push(claim.claim.line());
    lines.sort();
    let taking_back: Vec<String> = others.iter().map(Claim::taking_back).collect();
    let name = format!(":{}", claim.stored.name);
    let said = crate::overlapping(
        &name,
        &lines,
        &crate::TakingBack {
            before: taking_back,
            ..Default::default()
        },
    );
    Diagnostic::warned(None, vec![Segment::Item(claim.source.index)], said)
}

/// Whether `step` writes nothing but definitions, each written only where it is
/// not stored. One that takes the place of an earlier one retracts that too.
fn defines(step: &Step) -> bool {
    match step {
        Step::Deduce(_) | Step::Induce(_) | Step::Syntax(_) | Step::Transient(_) => true,
        Step::Shaped(shaped) => shaped.replaced.is_none(),
        _ => false,
    }
}

/// A warning on each value `checked` stores where a rule `store` holds counts
/// and the analyzer knows of none, another session's or a peer's, and on each
/// rule of it, given with what that is installed as, where `store` holds another
/// for the same name ([`crate::second`]). Which rules
/// give a relation is asked for ahead whatever is said here; what is read more
/// is their bodies, where there are any. Of a relation whose rules cannot be
/// read, and of a body that is no rule, nothing is said.
async fn competing<S: Read<E>, E: Reader>(
    checked: &Checked,
    retracted: &BTreeSet<Entity>,
    store: &S,
    env: &E,
) -> Vec<(Vec<Entity>, Diagnostic)> {
    let stored = checked.stored.iter().map(|it| it.the.as_str());
    let ruled = checked.ruled.iter().map(|it| it.the.as_str());
    let relations: BTreeSet<&str> = stored.chain(ruled).collect();
    let rules = join_all(relations.into_iter().take(AHEAD).map(|the| async move {
        let on = on_entity(&the.parse().ok()?)?;
        let derives = AttributeQueryAll::new(
            Term::from(dialog_query::Relation::from(derives_attr())),
            Term::var("of"),
            Term::Constant(Value::Entity(on)),
            Term::var("cause"),
        );
        let found = store.read(derives, &[], env).await.ok()?.rows;
        let rules: BTreeSet<Entity> = found.into_iter().map(|fact| fact.of).collect();
        let bodies = rules
            .into_iter()
            .filter(|rule| !retracted.contains(rule))
            .take(AHEAD)
            .map(|rule| async move {
                let source = AttributeQueryAll::new(
                    Term::from(dialog_query::Relation::from(source_attr())),
                    Term::from(rule.clone()),
                    Term::var("is"),
                    Term::var("cause"),
                );
                let bodies = store.read(source, &[], env).await.ok()?.rows;
                let mut shown = (bodies.iter())
                    .filter_map(|fact| stored_form(&rule, &fact.is).ok())
                    // What it counts stands in its head, as an author has it.
                    .map(|form| ungathered(&form).unwrap_or(form))
                    .filter_map(|form| Definition::read(&form).ok());
                shown.next().map(tidy).map(|it| (rule.clone(), settled(it)))
            });
        Some((the, join_all(bodies).await))
    }));
    let rules: BTreeMap<&str, Vec<_>> = rules
        .await
        .into_iter()
        .flatten()
        .map(|(the, rules)| (the, rules.into_iter().flatten().collect()))
        .collect();
    let stored = checked.stored.iter().filter_map(|stored| {
        let mut rules = rules.get(stored.the.as_str())?.iter();
        rules.find_map(|(_, rule)| crate::competing::beside(stored, rule, checked))
    });
    let stored = stored.map(|said| (Vec::new(), said));
    let ruled = checked.ruled.iter().filter_map(|ruled| {
        let rules = rules.get(ruled.the.as_str())?;
        let said = crate::second::beside(ruled, rules, checked)?;
        Some((ruled.rules.clone(), said))
    });
    stored.chain(ruled).collect()
}

/// What the selects of `checked` read of the facts stored: what each asks
/// for itself, and then what the rules it is known to go through ask for.
fn scans(checked: &Checked) -> Vec<AttributeQueryAll> {
    let asked = || {
        checked.steps().iter().filter_map(|step| match step {
            Step::Query(query) => Some(query),
            _ => None,
        })
    };
    let own = asked().flat_map(|query| query.scans());
    let through = asked().flat_map(|query| query.scans_through());
    own.chain(through).take(AHEAD).collect()
}

/// Where the store holds the rules that build what the selects of `checked`
/// read, those this program knows: the entries of the relations each
/// concludes and reads, and its body.
fn rules_known(checked: &Checked) -> Vec<AttributeQueryAll> {
    let known = checked.steps().iter().filter_map(|step| match step {
        Step::Query(query) => Some(&**query),
        _ => None,
    });
    let known = known.flat_map(|query| {
        let entries = query.looked_up().filter_map(|the| {
            Some(AttributeQueryAll::new(
                Term::from(dialog_query::Relation::from(derives_attr())),
                Term::var("of"),
                Term::Constant(Value::Entity(on_entity(&the)?)),
                Term::var("cause"),
            ))
        });
        let bodies = query.known.iter().map(|rule| {
            AttributeQueryAll::new(
                Term::from(dialog_query::Relation::from(source_attr())),
                Term::from(rule.this()),
                Term::var("is"),
                Term::var("cause"),
            )
        });
        entries.chain(bodies).collect::<Vec<_>>()
    });
    known.take(AHEAD).collect()
}

/// Whether a name or a relation `checked` uses was looked up.
fn looked_up(checked: &Checked) -> bool {
    checked.looked_up || !checked.taken.is_empty()
}

/// Whether `checked` claims nothing and writes nothing.
fn only_reads(checked: &Checked) -> bool {
    let asks = |step: &Step| matches!(step, Step::Query(_) | Step::Subscribed(_));
    let claims = |declared: &Declaration| matches!(declared, Declaration::Claim(_));
    checked.steps().iter().all(asks) && !checked.declarations().iter().any(claims)
}

/// `answers`, the answers of `checked` as they are read from `store`, and, for
/// a document that only reads and whose names were known, beside them the facts
/// its selects read first ([`standing`] asks for those of any other). A
/// select reads the rules of a relation before its facts, and would wait for
/// one after the other. It waits for nothing here: what a rule derives may
/// have no fact stored, and is answered meanwhile.
pub(crate) async fn begun<S: Read<E>, E: Reader, T>(
    checked: &Checked,
    store: &S,
    env: &E,
    answers: impl Future<Output = T>,
) -> T {
    let asked = match only_reads(checked) && !looked_up(checked) {
        true => scans(checked),
        false => Vec::new(),
    };
    // The rules a list or a record it reads is built by are looked up one
    // after the other, each by what the last one reads.
    let known = match asked.is_empty() {
        true => Vec::new(),
        false => rules_known(checked),
    };
    let ahead = join_all(
        asked
            .into_iter()
            .chain(known)
            .map(|query| store.begin(query, env)),
    );
    match select(pin!(answers), ahead).await {
        Either::Left((answered, _)) => answered,
        Either::Right((_, answers)) => answers.await,
    }
}

/// Whether `step` writes whatever the store holds: what is said of a claim
/// or a definition, and a definition, are written only where they do not stand.
fn writes(step: &Step) -> bool {
    !defines(step) && !matches!(step, Step::Query(_) | Step::Subscribed(_) | Step::Relate(_))
}

/// The entities `trees` write or ask for facts of by their own name, each
/// once.
fn subjects(trees: &[Syntax]) -> BTreeSet<Entity> {
    let mut found = BTreeSet::new();
    let mut open: Vec<&Syntax> = trees
        .iter()
        .filter(|tree| matches!(tree.applies(), Some("assert" | "retract" | "select")))
        .collect();
    while let Some(part) = open.pop() {
        if let Syntax::Application(operator, operand) = part {
            // `(x:1 :todo/title "milk")`: the subject is what is applied.
            let subjects = [Some(&**operator), operand.items.first()];
            for subject in subjects.into_iter().flatten() {
                if let Syntax::Constant(Value::Entity(of)) = subject
                    && subject.as_label().is_none()
                {
                    found.insert(of.clone());
                }
            }
            open.extend(&operand.items);
        }
    }
    found
}

/// The short names `trees` use as relations and do not claim, each with the
/// first form that uses it: with no star and no `!`, as a claim's name is
/// stored. A name Dialog keeps for itself is none, nor is one the author of a
/// rule about syntax claims, which is marked.
fn wanted(trees: &[Syntax]) -> BTreeMap<String, Option<usize>> {
    let mut found: BTreeMap<String, Option<usize>> = BTreeMap::new();
    for (at, tree) in trees.iter().enumerate() {
        let mut open = vec![tree];
        while let Some(part) = open.pop() {
            let mut used = |name: &str| {
                let name = bare(name);
                if !(name.is_empty() || attribute_shape(name) || dialogs(name) || is_marked(name)) {
                    found.entry(name.to_string()).or_insert(Some(at));
                }
            };
            match part {
                Syntax::Application(operator, operand) => {
                    let items = operand.items.as_slice();
                    if let Some(name) = operator.as_label() {
                        used(name);
                        // `(:note/page :page/path "/notes")` is a fact of a
                        // keyword, where `(:todo/add! {…})` sends a command.
                        let names = items.iter().step_by(2).filter_map(Syntax::as_label);
                        names.filter(|name| name.contains('/')).for_each(&mut used);
                    } else if let Syntax::Reference(_) = &**operator {
                        // A word given a relation by its name, `(retract
                        // (rule :todo/toggle! …))`.
                        let names = items.iter().filter_map(Syntax::as_label);
                        names.filter(|name| name.contains('/')).for_each(&mut used);
                    }
                    // `(?t :todo/title ?x :todo/done ?d :in :session)`: a
                    // relation stands before each value.
                    if !matches!(&**operator, Syntax::Reference(_)) {
                        for name in items.iter().step_by(2).filter_map(Syntax::as_label) {
                            if name != "in" && operator.as_label().is_none() {
                                used(name);
                            }
                        }
                    }
                    open.push(operator);
                    open.extend(items);
                    open.extend(operand.terms.values());
                }
                Syntax::Map(entries) => {
                    for (key, value) in entries {
                        // What a send's entity is derived from names its
                        // relation as a value.
                        if crate::phase::member(key) == Some("relation")
                            && let Some(name) = value.as_label()
                        {
                            used(name);
                        }
                        open.push(key);
                        open.push(value);
                    }
                }
                Syntax::Tuple(items) => open.extend(items),
                Syntax::Said(form, said) => {
                    for said in said.iter().filter(|said| said.key.contains('/')) {
                        used(&said.key);
                    }
                    open.push(form);
                    open.extend(said.iter().flat_map(|said| &said.values));
                }
                _ => {}
            }
        }
    }
    let claimed = claimed_by(trees);
    found.retain(|name, _| !claimed.contains(name));
    found
}

/// The relations `trees` write or read in the primitive form, and the domain
/// of the collection each may be an entry of, each with the first form that
/// does.
fn named(trees: &[Syntax]) -> BTreeMap<String, Option<usize>> {
    let mut found = BTreeMap::new();
    for (at, tree) in trees.iter().enumerate() {
        let mut open = vec![tree];
        while let Some(part) = open.pop() {
            for name in relations_of(part) {
                found.entry(name).or_insert(Some(at));
            }
            match part {
                Syntax::Application(operator, operand) => {
                    open.push(operator);
                    open.extend(&operand.items);
                    open.extend(operand.terms.values());
                }
                Syntax::Map(entries) => {
                    open.extend(entries.iter().flat_map(|(key, value)| [key, value]));
                }
                Syntax::Tuple(items) => open.extend(items),
                Syntax::Said(form, said) => {
                    open.push(form);
                    open.extend(said.iter().flat_map(|said| &said.values));
                }
                _ => {}
            }
        }
    }
    found
}

/// The relation `fact` names where it is a fact in the primitive form, and the
/// domain of the collection it may be an entry of: what a claim of it is
/// stored under. None of what Dialog keeps for itself, which no claim types.
fn relations_of(fact: &Syntax) -> Vec<String> {
    let Ok(Some(fact)) = Fact::read(fact) else {
        return Vec::new();
    };
    let (relation, domain) = match fact.the {
        The::Attribute(attribute) => {
            let domain = attribute.split_once('/').map(|(domain, _)| domain.into());
            (Some(attribute), domain)
        }
        The::Entry { domain, key, .. } => {
            let relation = match key {
                Syntax::Constant(Value::String(name)) => Some(format!("{domain}/{name}")),
                _ => None,
            };
            (relation, Some(domain))
        }
        The::Variable(_) => (None, None),
    };
    relation
        .into_iter()
        .chain(domain)
        .filter(|name| !name.starts_with("dialog."))
        .collect()
}

/// What each fact that `trees` assert in the primitive form names, as
/// [`relations_of`] says it, each once: in an `assert`, and among what a
/// definition asserts.
fn written(trees: &[Syntax]) -> BTreeSet<Vec<String>> {
    let mut found = BTreeSet::new();
    let mut open: Vec<&Syntax> = trees.iter().collect();
    while let Some(part) = open.pop() {
        match part {
            Syntax::Application(operator, operand) => {
                if part.applies() == Some("assert") {
                    // Its first part is what it asserts, and what follows is
                    // what that holds of.
                    found.extend(operand.items.first().map(relations_of));
                }
                open.push(operator);
                open.extend(&operand.items);
                open.extend(operand.terms.values());
            }
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    if crate::phase::member(key) == Some("assert") {
                        let facts = match value {
                            Syntax::Application(_, operand) if relations_of(value).is_empty() => {
                                operand.items.as_slice()
                            }
                            Syntax::Tuple(facts) => facts,
                            fact => std::slice::from_ref(fact),
                        };
                        found.extend(facts.iter().map(relations_of));
                    }
                    open.push(value);
                }
            }
            Syntax::Tuple(items) => open.extend(items),
            Syntax::Said(form, _) => open.push(form),
            _ => {}
        }
    }
    found.remove(&Vec::new());
    found
}

/// The short names `trees` claim, with no star and no `!`.
fn claimed_by<'a>(trees: impl IntoIterator<Item = &'a Syntax>) -> BTreeSet<String> {
    let claims = trees.into_iter().filter_map(|tree| {
        let form = match tree {
            Syntax::Said(form, _) => form,
            form => form,
        };
        let claims = form.applies() == Some("concept");
        let name = claims.then(|| crate::phase::claim::claimed(form))??;
        Some(bare(name).to_string())
    });
    claims.collect()
}
