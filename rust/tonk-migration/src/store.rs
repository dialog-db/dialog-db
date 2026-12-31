//! What a branch that 0.5 wrote holds, read into a [`Space`].
//!
//! Read are the domains tonk keeps its definitions under, each in one scan,
//! and of a person's own data what names a definition by its address.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::{Entity, Fact, Relation, Selector, Symbol, Value};
use dialog_notation::live::Reader;
use dialog_query::attribute::query::DynamicAttributeQuery;
use dialog_query::{Cardinality, Term};
use dialog_repository::{Branch, moved_to};
use futures_util::future::try_join_all;
use futures_util::{StreamExt as _, TryStreamExt as _, stream};
use serde::Deserialize;
use sha2::{Digest as _, Sha256};

use crate::migrate::DOMAIN;
use crate::names::{HOME, address_now, hashed};
use crate::text::{Latest, Place, ROUTED, place};
use crate::{Cell, Rule, Space};

/// Every domain a definition of 0.5 has a fact in.
pub(crate) const DOMAINS: [&str; 14] = [
    "db.name",
    "db.meta",
    "db.concept.with",
    "db.concept.optional",
    "db.attribute",
    "dialog.concept",
    "dialog.rule",
    "xyz.tonk.event",
    "xyz.tonk.event.where",
    "xyz.tonk.view",
    "xyz.tonk.view.style",
    "xyz.tonk.view.font",
    "xyz.tonk.notebook.block",
    "xyz.tonk.route",
];

/// The domains whose facts define or record: Dialog's, tonk's definitions, and
/// this migration's own.
const DEFINING: [&str; 5] = ["db", "dialog", "xyz.tonk.event", "xyz.tonk.view", DOMAIN];

/// What a rule that runs is found by, a deduction and an effect. One that is
/// uninstalled has its body still.
pub(crate) const INDEXES: [&str; 2] = ["derives", "on"];

/// What a rule's body is stored as, beside [`INDEXES`].
pub(crate) const SOURCE: &str = "source";

/// How many reads of [`naming`] wait at once.
pub(crate) const READS: usize = 32;

/// What tonk's own library stored on 0.5, of each release from v0.6.16 to
/// v0.9.5.
#[derive(Debug, Default, Deserialize)]
struct Library {
    /// The addresses of its concepts, attributes, events, rules and cells.
    definitions: BTreeSet<String>,
    /// The address Dialog's own migration gives each of those rules.
    moved: BTreeSet<String>,
    /// Each facet of its views, by the concept's address: the start of the
    /// SHA-256 of its text, in hex.
    views: BTreeMap<String, BTreeMap<String, Vec<String>>>,
    /// The paths of its routes.
    routes: BTreeSet<String>,
}

impl Library {
    fn of_0_5() -> Self {
        serde_json::from_str(include_str!("library-0.5.json")).unwrap_or_default()
    }

    /// Whether the rule at `address` is one of its own that Dialog's own
    /// migration has moved.
    fn running(&self, address: &str) -> bool {
        self.moved.contains(address)
    }

    /// Whether Dialog's own migration makes one of its rules of `body`, in
    /// whatever words an earlier release said it: left to Dialog, it would run
    /// beside the new library.
    fn became(&self, body: &Value) -> bool {
        let (Value::Record(bytes) | Value::Bytes(bytes)) = body else {
            return false;
        };
        moved_to(bytes).is_some_and(|now| self.running(&now.to_string()))
    }

    fn wrote(&self, concept: &str, facet: &str, text: &str) -> bool {
        let held = self.views.get(concept).and_then(|view| view.get(facet));
        let sum = Sha256::digest(text.as_bytes());
        let sum: String = sum[..16].iter().map(|byte| format!("{byte:02x}")).collect();
        held.is_some_and(|held| held.contains(&sum))
    }
}

/// The rules of tonk's library of 0.5 that run on `branch`: Dialog's own
/// migration has moved them and nothing has withdrawn them.
pub(crate) async fn library_runs<E: Reader>(branch: &Branch, env: &E) -> Result<bool, ReadError> {
    let library = Library::of_0_5();
    let read = INDEXES.map(async |name| -> Result<Vec<Fact>, ReadError> {
        let rules = Selector::new().the(format!("dialog.rule/{name}").parse()?);
        let rules = branch.claims().select(rules).to_owned().perform(env);
        Ok(rules.await?.try_collect().await?)
    });
    let rules = try_join_all(read).await?;
    let mut rules = rules.iter().flatten();
    Ok(rules.any(|rule| library.running(&rule.of.to_string())))
}

/// Whether the rule at `of` is one that 0.5 wrote, or that Dialog's own
/// migration made of one. One whose body is gone is neither.
pub(crate) async fn is_of_0_5<E: Reader>(
    branch: &Branch,
    of: Entity,
    env: &E,
) -> Result<bool, ReadError> {
    let the = format!("dialog.rule/{SOURCE}").parse()?;
    let bodies = Selector::new().the(the).of(of);
    let bodies = branch.claims().select(bodies).to_owned().perform(env);
    let bodies: Vec<Fact> = bodies.await?.try_collect().await?;
    let mut bodies = bodies.iter().map(|body| &body.is);
    // A rule of the library that Dialog moved is none the notation wrote.
    Ok(bodies.any(|body| {
        let notation = decoded(body).is_ok_and(|source| is_notation(&source));
        !(is_later(body) && notation)
    }))
}

/// The rules that conclude the relation `the` on `branch`.
pub(crate) async fn deriving<E: Reader>(
    branch: &Branch,
    the: &str,
    env: &E,
) -> Result<Vec<Entity>, ReadError> {
    let rules = Selector::new().the("dialog.rule/derives".parse()?);
    let rules = branch.claims().select(rules).to_owned().perform(env);
    let rules: Vec<Fact> = rules.await?.try_collect().await?;
    let the = Value::Entity(format!("on:{the}").parse()?);
    let rules = rules.into_iter().filter(|rule| rule.is == the);
    Ok(rules.map(|rule| rule.of).collect())
}

/// Whether `fact` is of what defines a thing: a run reads those of the library
/// too, to convert what a person has.
pub(crate) fn defining(fact: &Fact) -> bool {
    let domain = fact.the.domain().to_string();
    DEFINING.into_iter().any(|of| {
        let rest = domain.strip_prefix(of);
        rest.is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
    })
}

/// Whether `branch` holds a definition of tonk's as 0.5 stored it. A view or a
/// route names a concept of one.
pub(crate) async fn defines<E: Reader>(branch: &Branch, env: &E) -> Result<bool, ReadError> {
    let attributes = facts(branch, "db.attribute", env).await?;
    Ok(!attributes.is_empty() || !facts(branch, "db.concept.with", env).await?.is_empty())
}

/// What reading a space fails with: the store did not answer.
pub type ReadError = Box<dyn std::error::Error + Send + Sync>;

/// The facts of `domain`.
pub(crate) async fn facts<E: Reader>(
    branch: &Branch,
    domain: &str,
    env: &E,
) -> Result<Vec<Fact>, ReadError> {
    let domain: Symbol = domain.parse()?;
    let facts = Selector::new().with_domain(&domain);
    let facts = branch.claims().select(facts).to_owned().perform(env);
    Ok(facts.await?.try_collect().await?)
}

/// The facts of the relation `the`.
pub(crate) async fn valued<E: Reader>(
    branch: &Branch,
    the: &str,
    env: &E,
) -> Result<Vec<Fact>, ReadError> {
    let facts = Selector::new().the(the.parse()?);
    let facts = branch.claims().select(facts).to_owned().perform(env);
    Ok(facts.await?.try_collect().await?)
}

/// Whether `fact` says which page the space opens on. It is stored as the
/// name of a definition is, and read as any fact that names one.
pub(crate) fn opens(fact: &Fact) -> bool {
    fact.the.to_string() == "db.name/referent"
        && fact.of.to_string().strip_prefix("id:") == Some(HOME)
}

/// Whether `fact` names a definition where only one can be named: the page a
/// space opens on, or the page of a route.
pub(crate) fn names_the_one(fact: &Fact) -> bool {
    opens(fact) || fact.the.to_string() == ROUTED
}

/// The entity of a definition's `address` in 0.5, and the one of its name
/// `now`. A name, `:xyz.pets/feed`, is stored as the entity `xyz.pets/feed:`.
/// One that is none, a peer's, names nothing.
pub(crate) fn renamed(address: &str, now: &str) -> Option<(Entity, Entity)> {
    let now = format!("{}:", now.trim_start_matches(':'));
    Some((address.parse().ok()?, now.parse().ok()?))
}

/// The facts that name a definition of `space` by its address in 0.5, each
/// with what it says in 0.6: those with the address as their value, and those
/// said of it beside its definition, the words that say a command. One that
/// names what has no name in 0.6 says what it did.
pub(crate) async fn naming<E: Reader>(
    branch: &Branch,
    space: &Space,
    latest: &BTreeMap<Place, Latest>,
    env: &E,
) -> Result<Vec<(Fact, Fact)>, ReadError> {
    let moved = crate::moved(space);
    let moved_to: BTreeMap<Entity, Entity> = moved
        .iter()
        .filter_map(|(address, now)| renamed(address, now))
        .collect();
    let own = space.concepts.keys();
    let own = own.filter(|address| !space.library.contains(*address));
    let mut named: BTreeSet<Entity> = own.filter_map(|address| address.parse().ok()).collect();
    named.extend(moved_to.keys().cloned());
    let reads = named.iter().flat_map(|address| {
        let said = hashed(&address.to_string());
        let said = said.then(|| Selector::new().of(address.clone()));
        let named = Selector::new().is(Value::Entity(address.clone()));
        [Some(named), said].into_iter().flatten()
    });
    // Collected, or the whole migration would be no `Send` future.
    let reads: Vec<_> = reads.collect();
    let read = async |facts| -> Result<Vec<Fact>, ReadError> {
        let facts = branch.claims().select(facts).to_owned().perform(env);
        Ok(facts.await?.try_collect().await?)
    };
    let found: Vec<Vec<Fact>> = stream::iter(reads.into_iter().map(read))
        .buffered(READS)
        .try_collect()
        .await?;
    let mut said = Vec::new();
    for was in found.into_iter().flatten() {
        // What defines a thing stands under its address still.
        if defining(&was) && !opens(&was) {
            continue;
        }
        let mut now = was.clone();
        // Where two devices gave the space a page each, it opens on one.
        if names_the_one(&was)
            && let Some(latest) = latest.get(&place(&was))
        {
            now.is = latest.is.clone();
        }
        if hashed(&was.of.to_string())
            && let Some(of) = moved_to.get(&was.of)
        {
            now.of = of.clone();
        }
        if let Value::Entity(is) = &now.is
            && let Some(is) = moved_to.get(is)
        {
            now.is = Value::Entity(is.clone());
        }
        // One that names a definition and is said of one is found twice.
        if !said.iter().any(|(held, _)| *held == was) {
            said.push((was, now));
        }
    }
    Ok(said)
}

/// What a read of `the` of `of` as one value gives.
pub(crate) async fn last<E: Reader>(
    branch: &Branch,
    the: &Relation,
    of: &Entity,
    env: &E,
) -> Result<Option<Fact>, ReadError> {
    let query = DynamicAttributeQuery::new(
        Term::from(dialog_query::Relation::from(the.clone())),
        Term::from(of.clone()),
        Term::var("is"),
        Term::var("cause"),
        Some(Cardinality::One),
    );
    let session = branch.query();
    let rows = session.select(query).perform(env);
    let rows: Vec<_> = rows.try_collect().await?;
    Ok(rows.into_iter().next().map(|row| Fact {
        the: the.clone(),
        of: of.clone(),
        is: row.is,
    }))
}

/// What `branch` holds that the notation says, with tonk's own library told
/// from what a person wrote.
pub async fn space<E: Reader>(branch: &Branch, env: &E) -> Result<Space, ReadError> {
    let read = DOMAINS.iter().map(|domain| facts(branch, domain, env));
    let mut held: BTreeMap<(Relation, Entity), Vec<Fact>> = BTreeMap::new();
    for fact in try_join_all(read).await?.into_iter().flatten() {
        let cell = held.entry((fact.the.clone(), fact.of.clone())).or_default();
        cell.push(fact);
    }
    // Each is read as one value. Where two devices wrote one apart, the cell
    // holds both.
    let settled = held.into_iter().map(|((the, of), mut facts)| async move {
        // A rule's index names many, and none of it is read here.
        if facts.len() == 1 || the.domain().to_string().as_str() == "dialog.rule" {
            return Ok(facts.pop());
        }
        last(branch, &the, &of, env).await
    });
    let settled = try_join_all(settled).await?;
    let mut space = gathered(settled.into_iter().flatten());
    // What an earlier run found a name to mean stands.
    for Fact { the, of, is } in facts(branch, DOMAIN, env).await? {
        if let ("named", Value::String(name)) = (the.name().to_string().as_str(), is) {
            space.names.insert(name, of.to_string());
        }
    }
    Ok(space)
}

fn gathered(facts: impl Iterator<Item = Fact>) -> Space {
    let library = Library::of_0_5();
    let mut space = Space::default();
    let mut said: BTreeMap<String, String> = BTreeMap::new();
    let mut concepts = BTreeSet::new();
    let mut commands = BTreeSet::new();
    let mut fields: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    let mut optional: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut found: BTreeSet<String> = BTreeSet::new();
    let mut same: BTreeSet<String> = BTreeSet::new();
    for Fact { the, of, is } in facts {
        let of = of.to_string();
        let name = the.name().to_string();
        match (the.domain().to_string().as_str(), name.as_str(), is) {
            ("db.name", "referent", Value::Entity(is)) => {
                let of = of.strip_prefix("id:").unwrap_or(&of);
                space.names.insert(of.to_string(), is.to_string());
            }
            ("db.meta", "concept", _) => {
                concepts.insert(of);
            }
            ("db.meta", "description", Value::String(is)) => {
                said.insert(of, is);
            }
            ("dialog.concept", "transient", Value::Boolean(true)) => {
                commands.insert(of);
            }
            ("db.concept.with", _, Value::Entity(is)) => {
                fields.entry(of).or_default().insert(name, is.to_string());
            }
            ("db.concept.optional", ..) => optional.entry(of).or_default().push(name),
            ("db.attribute", _, is) => {
                let attribute = space.attributes.entry(of.clone()).or_default();
                match (name.as_str(), is) {
                    ("id", is) => attribute.id = plain(&is),
                    ("as", is) => attribute.kind = plain(&is),
                    ("pick", is) => attribute.pick = plain(&is),
                    // 0.5 wrote it as the text of a JSON array.
                    ("among", is) => match listed(&is) {
                        Some(among) => attribute.among = among,
                        _ => {
                            let found = "the values of `db.attribute/among`".into();
                            space.unreadable.insert(of, found);
                        }
                    },
                    _ => {}
                }
            }
            ("xyz.tonk.event", _, is) => {
                let event = space.events.entry(of).or_default();
                match (name.as_str(), is) {
                    ("type", Value::String(is)) => event.kind = is,
                    ("prevent-default", is) => event.prevent_default = is == Value::Boolean(true),
                    ("stop-propagation", is) => event.stop_propagation = is == Value::Boolean(true),
                    _ => {}
                }
            }
            ("xyz.tonk.event.where", _, is) => {
                let event = space.events.entry(of).or_default();
                event.sources.insert(name, plain(&is));
            }
            ("dialog.rule", name, _) if INDEXES.contains(&name) => {
                found.insert(of);
            }
            ("dialog.rule", "source", is) => {
                // Dialog moved it, or it is a rule of 0.6's own.
                let later = is_later(&is);
                match decoded(&is) {
                    Ok(source) => {
                        if later && !library.running(&of) && is_notation(&source) {
                            continue;
                        }
                        if later {
                            space.running.insert(of.clone());
                        } else if library.became(&is) {
                            same.insert(of.clone());
                        }
                        let rule = Rule {
                            source,
                            description: None,
                        };
                        space.rules.insert(of, rule);
                    }
                    // It holds what no rule of 0.5 does.
                    Err(_) if later => {}
                    Err(found) => {
                        space.unreadable.insert(of, found);
                    }
                }
            }
            ("xyz.tonk.view", facet, Value::String(is)) => {
                if !library.wrote(&of, facet, &is) {
                    let view = space.views.entry(of).or_default();
                    view.facets.insert(name, is);
                }
            }
            ("xyz.tonk.view", "bindings" | "embeds", is) => {
                let view = space.views.entry(of.clone()).or_default();
                let held = match name.as_str() {
                    "bindings" => &mut view.bindings,
                    _ => &mut view.embeds,
                };
                match decoded(&is) {
                    Ok(is) => *held = Some(is),
                    Err(found) => {
                        space.unreadable.insert(of, found);
                    }
                }
            }
            ("xyz.tonk.view.style", _, Value::String(is)) => {
                let view = space.views.entry(of).or_default();
                view.styles.insert(name, is);
            }
            ("xyz.tonk.view.font", _, is) => {
                let view = space.views.entry(of).or_default();
                let is = decoded(&is).unwrap_or_else(|_| plain(&is).into());
                view.fonts.insert(name, is);
            }
            ("xyz.tonk.notebook.block", "source", Value::String(source))
                if source.contains("dialog") =>
            {
                space.cells.insert(of, Cell { source });
            }
            ("xyz.tonk.route", "path", Value::String(is)) => {
                space.routes.entry(of).or_default().path = is;
            }
            ("xyz.tonk.route", "concept", Value::Entity(is)) => {
                space.routes.entry(of).or_default().page = is.to_string();
            }
            _ => {}
        }
    }
    let ended = space.running.difference(&found).cloned();
    for rule in ended.collect::<Vec<_>>() {
        space.running.remove(&rule);
        space.rules.remove(&rule);
    }
    for of in concepts {
        let mut concept = crate::Concept {
            command: commands.contains(&of),
            fields: fields.remove(&of).unwrap_or_default(),
            optional: optional.remove(&of).unwrap_or_default(),
            description: None,
        };
        concept.optional.sort();
        space.concepts.insert(of, concept);
    }
    // A view of which nothing but the library's own is there.
    space.views.retain(|_, view| !view.facets.is_empty());
    for (of, text) in said {
        if let Some(concept) = space.concepts.get_mut(&of) {
            concept.description = Some(text);
        } else if let Some(attribute) = space.attributes.get_mut(&of) {
            attribute.description = Some(text);
        } else if let Some(rule) = space.rules.get_mut(&of) {
            rule.description = Some(text);
        }
    }
    let running = space.running.iter();
    let own: BTreeSet<String> = running
        .filter(|rule| library.running(rule))
        .cloned()
        .collect();
    // One that lacks a half opened no page.
    let routes = &mut space.routes;
    routes.retain(|_, route| !route.path.is_empty() && !route.page.is_empty());
    for route in routes.values_mut() {
        // It names its page by one that a person has too, or by its name of
        // 0.6 after an earlier run.
        let of_the_library = library.definitions.contains(&route.page)
            || route.page.starts_with("tonk:")
            || route.page.starts_with("xyz.tonk");
        route.library = of_the_library && library.routes.contains(&route.path);
    }
    space.library = library.definitions;
    space.library.extend(own);
    space.library.extend(same);
    // Dialog's own migration points the name of a concept that a rule
    // concludes at the address it has now, where no field of it is.
    let now: BTreeMap<String, String> = space
        .concepts
        .keys()
        .filter_map(|address| Some((address_now(&space, address)?, address.clone())))
        .collect();
    for address in space.names.values_mut() {
        if let Some(held) = now.get(address) {
            address.clone_from(held);
        }
    }
    space
}

/// A value as tonk's text writes it.
fn plain(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Symbol(symbol) => symbol.to_string(),
        Value::Entity(entity) => entity.to_string(),
        value => serde_json::to_value(value)
            .map(|value| match value {
                serde_json::Value::String(text) => text,
                value => value.to_string(),
            })
            .unwrap_or_default(),
    }
}

/// Whether a rule's body says a format that no 0.5 wrote.
fn is_later(body: &Value) -> bool {
    /// The latest format of a rule's body that 0.5 has.
    const LATEST: u64 = 3;
    #[derive(Deserialize)]
    struct Stamp {
        format: u64,
    }
    let (Value::Record(bytes) | Value::Bytes(bytes)) = body else {
        return false;
    };
    serde_ipld_dagcbor::from_slice::<Stamp>(bytes).is_ok_and(|stamp| stamp.format > LATEST)
}

/// Whether the notation wrote a rule and no 0.5 did, whose premises are all
/// concepts and formulas: it reads a relation by itself, `{"the": {"symbol:":
/// …}}`. One that this migration wrote before is none to convert.
fn is_notation(source: &serde_json::Value) -> bool {
    let rule = &source["rule"];
    let premises = ["when", "unless"].map(|part| rule[part].as_array());
    let mut premises = premises.into_iter().flatten().flatten();
    premises.any(|premise| premise["assert"]["the"]["symbol:"].is_string())
}

/// The values an attribute lists.
fn listed(value: &Value) -> Option<Vec<String>> {
    match value {
        Value::String(text) => serde_json::from_str(text).ok(),
        value => serde_json::from_value(decoded(value).ok()?).ok(),
    }
}

/// A record or bytes, which 0.5 writes as DAG-CBOR.
fn decoded(value: &Value) -> Result<serde_json::Value, String> {
    match value {
        Value::Record(bytes) | Value::Bytes(bytes) => {
            serde_ipld_dagcbor::from_slice(bytes).map_err(|error| error.to_string())
        }
        Value::Composite(held) => serde_json::to_value(held).map_err(|error| error.to_string()),
        value => Ok(plain(value).into()),
    }
}
