//! Paging: a window of 50 rows over one list, as a renderer keeps it. These
//! tests count the rows that a window reads from the store, at its first read
//! and when it moves by one row, for three shapes of list and two kinds of
//! bounds, at 512 and at 10,000 rows. They pin what a window reads today: the
//! work that narrows a window changes these numbers, and each change shows
//! here.
//!
//! The shapes of a list:
//!
//! - A field: each message holds its position, and the window compares it.
//! - A derived list: a rule concludes an item, a list and a key, from each
//!   message, as `list/item` does in the paged-views spike, and the window
//!   reads the items of its list.
//! - A keyed collection: the list holds an entry for each message, keyed by
//!   its position, and the window compares the key.
//! - An induced collection: the keyed collection, with each entry written by
//!   an inductive rule from a message that names its list and its key, as a
//!   `list/item` whose key is a labelled head field.
//! - The keyed collection read by an attribute premise of its entries,
//!   `(?list :log {?key ?this})` in notation, where the others read it as a
//!   field of a concept.
//!
//! The bounds of a window are constants of its rule, or facts of a window
//! entity that its rule joins. Only bounds held as facts move without a new
//! query, by a commit that writes the window.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::{Context as _, Result};
use dialog_corpus::{Entity, Statement as _, Value};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::attribute::AttributeStatement;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    Cardinality, ConceptConclusion, ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule,
    Parameters, Term,
};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use serde_json::{Value as Json, json};

use crate::helpers::{connect, test_repo};
use crate::{
    Branch, Delta, Download, LayerDeclaration, LayerType, RepositoryExt as _, SiteAddress,
    Subscription, session_layer,
};

type Operator = Peer<VolatileSpace, Session>;

/// The rows that a window shows.
const WIDTH: u64 = 50;

/// The messages that one commit writes, to keep each commit small.
const BATCH: u64 = 2_000;

/// The shape of the list that a window reads.
#[derive(Clone, Copy, Debug)]
enum Shape {
    /// Each message holds its position.
    Field,
    /// A rule concludes an item of a list from each message.
    Derived,
    /// The list holds an entry for each message, keyed by its position.
    Keyed,
    /// An inductive rule writes the entry of each message into its list,
    /// keyed by the key the message holds.
    Induced,
    /// The keyed collection, read by an attribute premise of its entries
    /// rather than a concept premise with the collection as a field.
    Entries,
}

/// Where the bounds of a window come from.
#[derive(Clone, Copy, Debug)]
enum Held {
    /// Constants of the window's rule.
    Constant,
    /// Constants of the window's rule, which names no list: it reads the
    /// window of every list, and the branch holds one.
    ConstantAnyList,
    /// Facts of a window entity, which the window's rule joins.
    Fact,
    /// Facts of each window entity of the list, which the window's rule
    /// joins with the window free: each window answers its own rows.
    FactEachWindow,
    /// Facts of each window entity of the list, which the window's rule
    /// joins with the window free and the list named, as a page's view names
    /// its channel: the windows are read first, one row each, and each row
    /// ranges the list's scan by its own bounds.
    FactEachWindowOfList,
}

/// How a window's rule spells its body: the order it lists its premises
/// in, and the names of its local variables. A rule is its canonical
/// spelling, which neither changes, so neither may change what a window
/// answers or reads, nor the rule's identity.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Order {
    /// The bounds' facts, the list, the body, then the comparisons.
    Written,
    /// The written order reversed: the comparisons first, the bounds' facts
    /// last.
    Reversed,
    /// The written order rotated by one: what followed the first premise
    /// first, and the first premise last.
    Rotated,
    /// The written order, with every local variable renamed.
    Renamed,
    /// The written order reversed, with every local variable renamed.
    ReversedRenamed,
}

/// Each spelling of a window's rule other than as written.
const RESPELLED: [Order; 4] = [
    Order::Reversed,
    Order::Rotated,
    Order::Renamed,
    Order::ReversedRenamed,
];

/// The local variables of a window's rule, each with the name a renamed
/// rule gives it, in the reverse of their alphabetical order, so that a
/// tie broken by name would show. The others, `this`, `key` and `body`,
/// are the head's fields.
const RENAMED: [(&str, &str); 4] = [
    ("list", "z4"),
    ("lower", "a3"),
    ("upper", "a2"),
    ("window", "a1"),
];

impl Order {
    /// `premises` spelled this way.
    fn apply(self, premises: &mut [Json]) {
        match self {
            Order::Written | Order::Renamed => {}
            Order::Reversed | Order::ReversedRenamed => premises.reverse(),
            Order::Rotated => premises.rotate_left(1),
        }
        if let Order::Renamed | Order::ReversedRenamed = self {
            for premise in premises.iter_mut() {
                rename(premise);
            }
        }
    }
}

/// `json` with each local variable it names renamed as [`RENAMED`] says.
fn rename(json: &mut Json) {
    match json {
        Json::Object(object) => {
            if let Some(Json::Object(variable)) = object.get_mut("?")
                && let Some(Json::String(name)) = variable.get_mut("name")
                && let Some((_, to)) = RENAMED.iter().find(|(from, _)| from == name)
            {
                *name = to.to_string();
                return;
            }
            for value in object.values_mut() {
                rename(value);
            }
        }
        Json::Array(values) => values.iter_mut().for_each(rename),
        _ => {}
    }
}

/// What a window answered and read.
#[derive(Debug, PartialEq)]
struct Read {
    /// The positions that its first read answered, sorted.
    answered: Vec<u64>,
    /// The rows that its first read took from the store.
    first: usize,
    /// For bounds held as facts: the positions that a move by one row took
    /// away and brought, and the rows that the move took from the store.
    moved: Option<(Vec<u64>, Vec<u64>, usize)>,
}

/// The namespace of the list that each window writes, unless a test names
/// another. Each window opens a repository of its own, so one name serves
/// them all. The name is fixed because the plan of a window's rule can
/// depend on it (see the field tests), so a name that changed from run to
/// run would change the rows a window reads.
const MODEL: &str = "test.paging.list";

/// A variable named `name`.
fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The key of the entry of `position` in a keyed collection. Its padding
/// orders the keys as the positions.
fn entry_key(position: u64) -> String {
    format!("n{position:05}")
}

/// A fact of one value under cardinality one.
fn fact(the: String, of: &Entity, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: the.parse()?,
        of: of.clone(),
        is,
        cardinality: Some(Cardinality::One),
    })
}

/// One list of `size` messages of `shape`, under the namespace `model`.
struct List {
    shape: Shape,
    model: String,
    size: u64,
    order: Order,
}

impl List {
    /// The kind of the key that a window compares.
    fn kind(&self) -> &'static str {
        match self.shape {
            Shape::Field | Shape::Derived => "natural:",
            Shape::Keyed | Shape::Induced | Shape::Entries => "text:",
        }
    }

    /// The key of `position`, as a fact of the window holds it.
    fn key(&self, position: u64) -> Value {
        match self.shape {
            Shape::Field | Shape::Derived => Value::UnsignedInt(u128::from(position)),
            Shape::Keyed | Shape::Induced | Shape::Entries => Value::String(entry_key(position)),
        }
    }

    /// The key of `position`, as a constant of a rule.
    fn constant(&self, position: u64) -> Json {
        match self.shape {
            Shape::Field | Shape::Derived => json!(position),
            Shape::Keyed | Shape::Induced | Shape::Entries => json!(entry_key(position)),
        }
    }

    /// The entity of the list.
    fn entity() -> Result<Entity> {
        Ok("list:0".parse()?)
    }

    /// The entity of the window.
    fn window() -> Result<Entity> {
        Ok("window:0".parse()?)
    }

    /// The domain of the entries of a keyed or an induced collection.
    fn entries(&self) -> String {
        match self.shape {
            Shape::Induced => format!("{}.item", self.model),
            _ => format!("{}.log", self.model),
        }
    }

    /// The inductive rule that writes the entry of each message of an
    /// induced collection: the list is the head's entity and the message's
    /// key is the entry's key.
    fn induction(&self) -> Result<InductiveRule> {
        let model = &self.model;
        Ok(serde_json::from_value(json!({
            "description": "A message joins its list under its key",
            "assert!": { "with": { "item": {
                "the": { "domain": self.entries(), "keyed": "dictionary" },
                "cardinality": "many",
                "as": "entity:"
            }}},
            "when": [{
                "assert": { "with": {
                    "list": { "the": format!("{model}/list"), "as": "entity:" },
                    "key": { "the": format!("{model}/key"), "as": "text:" }
                }},
                "where": {
                    "this": variable("item"),
                    "list": variable("this"),
                    "key": variable("item/key")
                }
            }]
        }))?)
    }

    /// Writes each message of the list, and its entry when the list is a
    /// keyed collection. For an induced collection it first installs the
    /// rule that writes the entries, so each commit of messages writes them.
    async fn write(&self, branch: &Branch, operator: &Operator) -> Result<()> {
        let model = &self.model;
        let list = Self::entity()?;
        if let Shape::Induced = self.shape {
            branch
                .transaction()
                .assert(self.induction()?)
                .commit()
                .publish()
                .perform(operator)
                .await?;
        }
        for start in (0..self.size).step_by(BATCH as usize) {
            let mut transaction = branch.transaction();
            for position in start..self.size.min(start + BATCH) {
                let this: Entity = format!("message:{position}").parse()?;
                transaction = transaction.assert(fact(
                    format!("{model}/body"),
                    &this,
                    Value::String(format!("message {position}")),
                )?);
                transaction = match self.shape {
                    Shape::Field => {
                        transaction.assert(fact(format!("{model}/at"), &this, self.key(position))?)
                    }
                    Shape::Derived => transaction
                        .assert(fact(format!("{model}/at"), &this, self.key(position))?)
                        .assert(fact(
                            format!("{model}/list"),
                            &this,
                            Value::Entity(list.clone()),
                        )?),
                    Shape::Induced => transaction
                        .assert(fact(
                            format!("{model}/list"),
                            &this,
                            Value::Entity(list.clone()),
                        )?)
                        .assert(fact(format!("{model}/key"), &this, self.key(position))?),
                    Shape::Keyed | Shape::Entries => transaction.assert(AttributeStatement {
                        the: format!("{}/{}", self.entries(), entry_key(position)).parse()?,
                        of: list.clone(),
                        is: Value::Entity(this),
                        cardinality: Some(Cardinality::Many),
                    }),
                };
            }
            transaction.commit().publish().perform(operator).await?;
        }
        Ok(())
    }

    /// Writes the bounds of the window as facts of the window entity.
    async fn bound(
        &self,
        branch: &Branch,
        operator: &Operator,
        lower: u64,
        upper: u64,
    ) -> Result<()> {
        self.bound_at(branch, operator, &Self::window()?, lower, upper)
            .await
    }

    /// Writes the bounds of `window` as its facts.
    async fn bound_at(
        &self,
        branch: &Branch,
        operator: &Operator,
        window: &Entity,
        lower: u64,
        upper: u64,
    ) -> Result<()> {
        let model = &self.model;
        let window = window.clone();
        branch
            .transaction()
            .assert(fact(
                format!("{model}.window/list"),
                &window,
                Value::Entity(Self::entity()?),
            )?)
            .assert(fact(
                format!("{model}.window/lower"),
                &window,
                self.key(lower),
            )?)
            .assert(fact(
                format!("{model}.window/upper"),
                &window,
                self.key(upper),
            )?)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok(())
    }

    /// The rules that the window needs: for a derived list, the rule that
    /// concludes its items, and in each case the rule of the window.
    fn rules(&self, held: Held, lower: u64, upper: u64) -> Result<Vec<DeductiveRule>> {
        let model = &self.model;
        let kind = self.kind();
        let mut rules = Vec::new();
        let (mut when, list, lower, upper) = match held {
            Held::Constant => (
                vec![],
                json!({ "entity:": Self::entity()?.to_string() }),
                self.constant(lower),
                self.constant(upper),
            ),
            Held::ConstantAnyList => (
                vec![],
                variable("list"),
                self.constant(lower),
                self.constant(upper),
            ),
            Held::Fact | Held::FactEachWindow | Held::FactEachWindowOfList => (
                vec![json!({
                    "assert": { "with": {
                        "list": { "the": format!("{model}.window/list"), "as": "entity:" },
                        "lower": { "the": format!("{model}.window/lower"), "as": kind },
                        "upper": { "the": format!("{model}.window/upper"), "as": kind }
                    }},
                    "where": {
                        "this": match held {
                            Held::FactEachWindow | Held::FactEachWindowOfList => variable("window"),
                            _ => json!({ "entity:": Self::window()?.to_string() }),
                        },
                        "list": match held {
                            Held::FactEachWindowOfList => json!({ "entity:": Self::entity()?.to_string() }),
                            _ => variable("list"),
                        },
                        "lower": variable("lower"),
                        "upper": variable("upper")
                    }
                })],
                match held {
                    Held::FactEachWindowOfList => json!({ "entity:": Self::entity()?.to_string() }),
                    _ => variable("list"),
                },
                variable("lower"),
                variable("upper"),
            ),
        };
        match self.shape {
            Shape::Field => when.push(json!({
                "assert": { "with": {
                    "key": { "the": format!("{model}/at"), "as": kind }
                }},
                "where": { "this": variable("this"), "key": variable("key") }
            })),
            Shape::Derived => {
                let item = json!({ "with": {
                    "list": { "the": format!("{model}.item/list"), "as": "entity:" },
                    "key": { "the": format!("{model}.item/key"), "as": kind }
                }});
                let derive: DeductiveRuleDescriptor = serde_json::from_value(json!({
                    "deduce": item,
                    "when": [{
                        "assert": { "with": {
                            "list": { "the": format!("{model}/list"), "as": "entity:" },
                            "key": { "the": format!("{model}/at"), "as": kind }
                        }},
                        "where": {
                            "this": variable("this"),
                            "list": variable("list"),
                            "key": variable("key")
                        }
                    }]
                }))?;
                rules.push(derive.compile()?);
                when.push(json!({
                    "assert": item,
                    "where": { "this": variable("this"), "list": list, "key": variable("key") }
                }));
            }
            Shape::Keyed | Shape::Induced => when.push(json!({
                "assert": { "with": { "log": {
                    "the": { "domain": self.entries(), "keyed": "dictionary" },
                    "as": "entity:",
                    "pick": "all"
                }}},
                "where": {
                    "this": list,
                    "log": { "the": variable("key"), "is": variable("this") }
                }
            })),
            Shape::Entries => when.push(json!({
                "assert": {
                    "the": { "domain": self.entries(), "keyed": "dictionary" },
                    "cardinality": "many"
                },
                "where": { "of": list, "is": variable("this"), "key": variable("key") }
            })),
        }
        when.push(json!({
            "assert": { "with": {
                "body": { "the": format!("{model}/body"), "as": "text:" }
            }},
            "where": { "this": variable("this"), "body": variable("body") }
        }));
        when.push(json!({ "assert": ">=", "where": { "of": variable("key"), "with": lower } }));
        when.push(json!({ "assert": "<", "where": { "of": variable("key"), "with": upper } }));
        self.order.apply(&mut when);
        let window: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": self.head(),
            "when": when
        }))?;
        rules.push(window.compile()?);
        Ok(rules)
    }

    /// The concept that the window's rule concludes.
    fn head(&self) -> Json {
        json!({ "with": {
            "key": { "the": format!("{}.page/key", self.model), "as": self.kind() },
            "body": { "the": format!("{}.page/body", self.model), "as": "text:" }
        }})
    }

    /// The query of the window's head.
    fn query(&self) -> Result<ConceptQuery> {
        let predicate: ConceptDescriptor = serde_json::from_value(self.head())?;
        let mut terms = Parameters::new();
        for name in ["this", "key", "body"] {
            terms.insert(name.into(), Term::var(name));
        }
        Ok(ConceptQuery { predicate, terms })
    }
}

/// The positions of the messages of `rows`, sorted.
fn positions(rows: &[ConceptConclusion]) -> Result<Vec<u64>> {
    let mut positions = rows
        .iter()
        .map(|row| {
            let entity = row.entity().to_string();
            let position = entity
                .strip_prefix("message:")
                .ok_or_else(|| anyhow::anyhow!("{entity} is no message"))?;
            Ok(position.parse::<u64>()?)
        })
        .collect::<Result<Vec<_>>>()?;
    positions.sort_unstable();
    Ok(positions)
}

/// The rows that `subscription` read so far.
fn rows_read(subscription: &Subscription<ConceptQuery>) -> Result<usize> {
    subscription
        .rows_read()
        .ok_or_else(|| anyhow::anyhow!("a counting subscription counts"))
}

/// A poll of `subscription` that answers.
async fn polled(
    subscription: &mut Subscription<ConceptQuery>,
    operator: &Operator,
) -> Result<Delta<ConceptConclusion>> {
    subscription
        .poll(operator)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the poll answers"))
}

/// A window of `WIDTH` rows from the middle of a list of `size` messages of
/// `shape`, with bounds `held`: what its first read answers and reads, and,
/// for bounds held as facts, what a move by one row changes and reads.
async fn window(model: &str, shape: Shape, held: Held, size: u64) -> Result<Read> {
    window_in(model, shape, held, size, Order::Written).await
}

/// [`window`], with the window's rule listing its premises in `order`.
async fn window_in(model: &str, shape: Shape, held: Held, size: u64, order: Order) -> Result<Read> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let list = List {
        shape,
        model: model.to_string(),
        size,
        order,
    };
    list.write(&branch, &operator).await?;
    let lower = size / 2;
    let upper = lower + WIDTH;
    if let Held::Fact = held {
        list.bound(&branch, &operator, lower, upper).await?;
    }
    let mut transaction = branch.transaction();
    for rule in list.rules(held, lower, upper)? {
        transaction = transaction.assert(&rule);
    }
    transaction.commit().publish().perform(&operator).await?;
    let mut subscription = branch.subscribe(list.query()?).counting();
    let first = polled(&mut subscription, &operator).await?;
    let answered = positions(&first.asserted)?;
    let first = rows_read(&subscription)?;
    let moved = match held {
        Held::Constant
        | Held::ConstantAnyList
        | Held::FactEachWindow
        | Held::FactEachWindowOfList => None,
        Held::Fact => {
            list.bound(&branch, &operator, lower + 1, upper + 1).await?;
            let delta = polled(&mut subscription, &operator).await?;
            Some((
                positions(&delta.retracted)?,
                positions(&delta.asserted)?,
                rows_read(&subscription)? - first,
            ))
        }
    };
    Ok(Read {
        answered,
        first,
        moved,
    })
}

/// Checks the rows of a window of `shape` at each size and each kind of
/// bounds, and that it reads what `reads` pins: for each namespace and size,
/// the rows of a first read under constant bounds, under bounds held as
/// facts, and of a move of the bounds held as facts by one row.
async fn pin(shape: Shape, reads: &[(&str, u64, usize, usize, usize)]) -> Result<()> {
    for &(model, size, constant, held, move_read) in reads {
        let lower = size / 2;
        let expected: Vec<u64> = (lower..lower + WIDTH).collect();
        let read = window(model, shape, Held::Constant, size).await?;
        assert_eq!(read.answered, expected, "{shape:?} constant at {size}");
        let at_constant = read.first;
        let read = window(model, shape, Held::Fact, size).await?;
        assert_eq!(read.answered, expected, "{shape:?} fact at {size}");
        let (left, came, moved) = read
            .moved
            .ok_or_else(|| anyhow::anyhow!("a window held as facts moves"))?;
        assert_eq!(left, vec![lower], "{shape:?} at {size}: the row that left");
        assert_eq!(
            came,
            vec![lower + WIDTH],
            "{shape:?} at {size}: the row that came"
        );
        assert_eq!(
            (at_constant, read.first, moved),
            (constant, held, move_read),
            "{shape:?} at {size}: rows read by a constant window, a window of facts, and its move"
        );
    }
    Ok(())
}

/// A window over a field of each message. The key's scan takes the constant range, the
/// comparisons keep the window, and the body is read for those rows only.
/// Bounds held as facts read the whole list, and the first move reads it
/// twice: it changes a cell that every row is derived through, tries the
/// join that finds those rows for as many rows as the whole evaluation
/// read, and evaluates whole. The moves after it evaluate whole at once
/// ([`it_moves_a_window_for_the_rows_of_one_fresh_read`]).
#[dialog_common::test]
async fn it_pins_the_rows_a_window_reads_over_a_field() -> Result<()> {
    pin(
        Shape::Field,
        &[
            ("test.paging.l1", 512, 150, 565, 1_132),
            ("test.paging.l1", 10_000, 150, 10_053, 20_108),
        ],
    )
    .await
}

/// The window of the field test, under namespaces whose rule's canonical
/// spelling lists the body's concept first. The key's concept, narrowed by
/// the comparisons, estimates below the body's, so it is planned first
/// whatever the order, and the window reads 150 rows here too. Before, the
/// two estimated the same, the tie went to the premise listed first, and
/// these namespaces read the whole list: 1,024 rows at 512, 20,000 at 10,000.
#[dialog_common::test]
async fn it_pins_the_rows_a_window_reads_over_a_field_listed_body_first() -> Result<()> {
    pin(
        Shape::Field,
        &[
            ("test.paging.l7", 512, 150, 565, 1_132),
            (MODEL, 10_000, 150, 10_053, 20_108),
        ],
    )
    .await
}

/// A window over the items that a rule derives from each message. A derived
/// field has no scan to take a range, so the rule's body reads every message
/// each time. It reads the same under two namespaces, so a change to how the
/// planner orders its premises that costs rows shows here.
#[dialog_common::test]
async fn it_pins_the_rows_a_window_reads_over_a_derived_list() -> Result<()> {
    pin(
        Shape::Derived,
        &[
            (MODEL, 512, 1_586, 1_589, 3_180),
            (MODEL, 10_000, 30_050, 30_053, 60_108),
            ("test.paging.l7", 512, 1_586, 1_589, 3_180),
            ("test.paging.l7", 10_000, 30_050, 30_053, 60_108),
        ],
    )
    .await
}

/// A window over the entries of a keyed collection. A comparison of the key
/// with a constant ranges over the entries of one list, so the constant
/// window reads the same at both sizes. Bounds held as facts range the scan
/// by the values the window's facts bind, row by row, so they read the same
/// at both sizes too: the window's facts and its range. Before, they read
/// every entry of the list: 1,130 rows of 512 and 20,106 of 10,000, and a
/// move by one row 2,767 and 40,719. A move reads what a first read does.
#[dialog_common::test]
async fn it_pins_the_rows_a_window_reads_over_a_keyed_collection() -> Result<()> {
    pin(
        Shape::Keyed,
        &[(MODEL, 512, 200, 206, 208), (MODEL, 10_000, 200, 206, 208)],
    )
    .await
}

/// A window with constant bounds over the entries of a keyed collection
/// reads a window's worth: as many rows over 10,000 entries as over 512.
/// The entries of one list sit side by side in the entity index in key
/// order, so a comparison of the key with a constant ranges over them.
/// It reads the same under two namespaces, and with the list named or free.
/// With the list free, the log's entries and each message's body are both
/// concepts that nothing binds, and the collection is planned first because
/// its key's range makes it the cheaper scan, not because the rule lists it
/// first: the rule's canonical spelling lists the body first under every
/// namespace tried.
///
/// It reads four rows for each row of the window: the rule's body runs
/// twice, once for each field of the head (the key and the body), and each
/// run reads the window's entries and the body of each message. The message
/// is the value of its entry, so a run with the message bound cannot narrow
/// the scan of the log, and the second field runs the body free again. Over
/// a field the message is the entity of each read, and the second field
/// costs a lookup (three a row, 150). Running the body once for a head that
/// names the key is sapling's 88f67a75a, beside 4bb71eb16 for a head that
/// follows from its entity; neither is on main.
#[dialog_common::test]
async fn it_reads_a_window_s_worth_of_a_keyed_collection_under_constant_bounds() -> Result<()> {
    for model in [MODEL, "test.paging.l7"] {
        for held in [Held::Constant, Held::ConstantAnyList] {
            let small = window(model, Shape::Keyed, held, 512).await?;
            let large = window(model, Shape::Keyed, held, 10_000).await?;
            assert_eq!(
                (small.first, large.first),
                (4 * WIDTH as usize, 4 * WIDTH as usize),
                "rows read by a constant window of {WIDTH} under {model}, {held:?}, over 512 and over 10,000"
            );
        }
    }
    Ok(())
}

/// A window of constant bounds over entries that an attribute premise reads
/// gives its own rows, at 512 entries and at 10,000 alike: the bounds narrow
/// the scan of the entries whether they are constants or facts.
#[dialog_common::test]
async fn it_reads_a_window_s_worth_of_entries_under_constant_bounds() -> Result<()> {
    for held in [Held::Constant, Held::ConstantAnyList] {
        let small = window(MODEL, Shape::Entries, held, 512).await?;
        let large = window(MODEL, Shape::Entries, held, 10_000).await?;
        assert_eq!(
            (small.first, large.first),
            (4 * WIDTH as usize, 4 * WIDTH as usize),
            "rows read by a constant window of {WIDTH}, {held:?}, over 512 and over 10,000"
        );
    }
    Ok(())
}

/// A window over the entries of a collection that an inductive rule writes,
/// one for each message, keyed by the key the message holds. The entries are
/// stored, so the window reads them as it reads a collection the app writes:
/// a constant window reads its range, and bounds held as facts the range
/// that the facts bind.
#[dialog_common::test]
async fn it_pins_the_rows_a_window_reads_over_an_induced_collection() -> Result<()> {
    pin(
        Shape::Induced,
        &[(MODEL, 512, 200, 206, 208), (MODEL, 10_000, 200, 206, 208)],
    )
    .await
}

/// A window's lower bound written with no sign compares with a signed key
/// row by row: the rows below it filter out, and a stored number that the
/// literal's own type cannot hold, such as -1047 against a natural 3, is
/// read and compared, not refused.
#[dialog_common::test]
async fn it_filters_a_signed_key_by_a_bound_of_no_sign() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let model = "test.paging.signed";
    let mut transaction = branch.transaction();
    for (name, key) in [("low", -1047i64), ("one", 1), ("five", 5), ("nine", 9)] {
        let this: Entity = format!("id:{name}").parse()?;
        transaction = transaction.assert(fact(
            format!("{model}/key"),
            &this,
            Value::SignedInt(i128::from(key)),
        )?);
    }
    transaction.commit().publish().perform(&operator).await?;
    for (at, (kind, bound, expected)) in [
        ("integer:", json!(3), vec!["id:five", "id:nine"]),
        ("integer:", json!(-3), vec!["id:five", "id:nine", "id:one"]),
        ("float:", json!(3), vec!["id:five", "id:nine"]),
    ]
    .into_iter()
    .enumerate()
    {
        let head = format!("test.paging.signed.h{at}");
        let descriptor = |the: String| json!({ "with": { "key": { "the": the, "as": kind } } });
        let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": descriptor(format!("{head}/key")),
            "when": [
                {
                    "assert": descriptor(format!("{model}/key")),
                    "where": { "this": variable("this"), "key": variable("key") }
                },
                { "assert": ">=", "where": { "of": variable("key"), "with": bound } }
            ]
        }))?;
        let mut transaction = branch.transaction();
        transaction = transaction.assert(&rule.compile()?);
        transaction.commit().publish().perform(&operator).await?;
        let predicate: ConceptDescriptor =
            serde_json::from_value(descriptor(format!("{head}/key")))?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("key".into(), Term::var("key"));
        let mut subscription = branch
            .subscribe(ConceptQuery { predicate, terms })
            .counting();
        let rows = polled(&mut subscription, &operator).await?;
        let mut found: Vec<String> = rows
            .asserted
            .iter()
            .map(|row| row.entity().to_string())
            .collect();
        found.sort();
        assert_eq!(found, expected, "{kind} >= {bound}");
    }
    Ok(())
}

/// The rows of a window held as facts over a list of `size` messages of
/// `shape` as it moves: its first read, a move by one row, a move to the
/// window after it, a move back, and a move to the head of the list. Each
/// step's answer is checked: the rows that came and the rows that left.
async fn walk(shape: Shape, size: u64) -> Result<Vec<usize>> {
    walk_in(shape, size, Order::Written).await
}

/// [`walk`], with the window's rule listing its premises in `order`.
async fn walk_in(shape: Shape, size: u64, order: Order) -> Result<Vec<usize>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let list = List {
        shape,
        model: MODEL.to_string(),
        size,
        order,
    };
    list.write(&branch, &operator).await?;
    let start = size / 2;
    list.bound(&branch, &operator, start, start + WIDTH).await?;
    let mut transaction = branch.transaction();
    for rule in list.rules(Held::Fact, start, start + WIDTH)? {
        transaction = transaction.assert(&rule);
    }
    transaction.commit().publish().perform(&operator).await?;
    let mut subscription = branch.subscribe(list.query()?).counting();
    let delta = polled(&mut subscription, &operator).await?;
    assert_eq!(
        positions(&delta.asserted)?,
        (start..start + WIDTH).collect::<Vec<_>>(),
        "{shape:?} at {size}: the first read"
    );
    let mut seen = rows_read(&subscription)?;
    let mut reads = vec![seen];
    let mut shown = start;
    for lower in [start + 1, start + 1 + WIDTH, start + 1, 0] {
        list.bound(&branch, &operator, lower, lower + WIDTH).await?;
        let delta = polled(&mut subscription, &operator).await?;
        let before: Vec<u64> = (shown..shown + WIDTH).collect();
        let after: Vec<u64> = (lower..lower + WIDTH).collect();
        let came: Vec<u64> = after
            .iter()
            .copied()
            .filter(|p| !before.contains(p))
            .collect();
        let left: Vec<u64> = before
            .iter()
            .copied()
            .filter(|p| !after.contains(p))
            .collect();
        assert_eq!(
            positions(&delta.asserted)?,
            came,
            "{shape:?} at {size}: rows that came at {lower}"
        );
        assert_eq!(
            positions(&delta.retracted)?,
            left,
            "{shape:?} at {size}: rows that left at {lower}"
        );
        let now = rows_read(&subscription)?;
        reads.push(now - seen);
        seen = now;
        shown = lower;
    }
    Ok(reads)
}

/// A window held as facts over a keyed collection reads the same rows over
/// 10,000 entries as over 512, when it opens and at every move: by one row,
/// to the next window, back, and to the head. Each move answers the rows
/// that came and left, and no others. The rows of a move are pinned, so a
/// change that costs rows shows here; criterion 5 of milestone 3 asks only
/// that they do not grow with the list.
#[dialog_common::test]
async fn it_reads_a_window_s_worth_of_a_collection_as_a_window_held_as_facts_moves() -> Result<()> {
    for shape in [Shape::Keyed, Shape::Induced] {
        let small = walk(shape, 512).await?;
        let large = walk(shape, 10_000).await?;
        assert_eq!(small, large, "{shape:?}: rows read at 512 and at 10,000");
        assert_eq!(small, vec![206, 208, 208, 208, 208], "{shape:?}: rows read");
    }
    Ok(())
}

/// Two windows of one list of 10,000 entries, at 100 and at 9,000, each
/// held as facts of its own window entity, read by one rule with the
/// windows free and the list as `held` says: what the subscription answers
/// first, and the rows it read. The list is a keyed collection, read as
/// `shape` says.
async fn two_windows(shape: Shape, held: Held) -> Result<(Vec<u64>, usize)> {
    two_windows_in(shape, held, Order::Written).await
}

/// [`two_windows`], with the window's rule listing its premises in `order`.
async fn two_windows_in(shape: Shape, held: Held, order: Order) -> Result<(Vec<u64>, usize)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let list = List {
        shape,
        model: MODEL.to_string(),
        size: 10_000,
        order,
    };
    list.write(&branch, &operator).await?;
    list.bound_at(&branch, &operator, &"window:1".parse()?, 100, 100 + WIDTH)
        .await?;
    list.bound_at(
        &branch,
        &operator,
        &"window:2".parse()?,
        9_000,
        9_000 + WIDTH,
    )
    .await?;
    let mut transaction = branch.transaction();
    for rule in list.rules(held, 0, 0)? {
        transaction = transaction.assert(&rule);
    }
    transaction.commit().publish().perform(&operator).await?;
    let mut subscription = branch.subscribe(list.query()?).counting();
    let delta = polled(&mut subscription, &operator).await?;
    Ok((positions(&delta.asserted)?, rows_read(&subscription)?))
}

/// Two windows of one list, read by one rule with the windows free and the
/// list named, as a page's view names its channel. The windows are read
/// first, one row each, and each row ranges the list's scan by its own
/// bounds: each window answers its own rows, and the two read two windows'
/// worth of the 10,000 entries. A scan ranged by the first row's bounds for
/// every row would answer the first window's rows twice and lose the
/// second's. Before, the list was read first, and the two read 200,000 rows.
#[dialog_common::test]
async fn it_reads_each_window_by_its_own_bounds() -> Result<()> {
    let expected: Vec<u64> = (100..100 + WIDTH).chain(9_000..9_000 + WIDTH).collect();
    let (answered, read) = two_windows(Shape::Keyed, Held::FactEachWindowOfList).await?;
    assert_eq!(answered, expected);
    assert_eq!(read, 416, "two windows of {WIDTH} over 10,000 entries");
    Ok(())
}

/// The two windows with nothing named, neither window nor list. The windows
/// are read first all the same: a premise that binds a bound of the list's
/// key range is planned before a read of every member, which costs the
/// same, so each window answers its own rows and the two read two windows'
/// worth. Before, every message's body was read first, 200,000 rows.
#[dialog_common::test]
async fn it_reads_each_window_by_its_own_bounds_with_nothing_named() -> Result<()> {
    let expected: Vec<u64> = (100..100 + WIDTH).chain(9_000..9_000 + WIDTH).collect();
    let (answered, read) = two_windows(Shape::Keyed, Held::FactEachWindow).await?;
    assert_eq!(answered, expected);
    assert_eq!(
        read, 412,
        "two windows of {WIDTH}, nothing named, over 10,000 entries"
    );
    Ok(())
}

/// A window held as facts over a keyed collection that its rule reads by an
/// attribute premise of the entries, as the notation writes
/// `(?list :log {?key ?this})`, reads the same rows over 10,000 entries as
/// over 512, when it opens and at every move, as the concept premise does
/// (see the test above): the scan of the entries takes, for each row, the
/// key range of the bounds that row binds. Before, it read every entry of
/// the list at every step.
#[dialog_common::test]
async fn it_reads_a_window_s_worth_of_entries_read_by_an_attribute_premise() -> Result<()> {
    let small = walk(Shape::Entries, 512).await?;
    let large = walk(Shape::Entries, 10_000).await?;
    assert_eq!(small, large, "rows read at 512 and at 10,000");
    assert_eq!(small, vec![206, 208, 208, 208, 208], "rows read");
    Ok(())
}

/// The two windows over the entries read by an attribute premise: each row
/// of the windows ranges the scan of the entries by its own bounds, so each
/// window answers its own rows and the two read two windows' worth. A scan
/// ranged by the first row's bounds for every row would answer the first
/// window's rows twice and lose the second's. They read what the concept
/// premise reads (see the tests above): 416 rows with the list named, 412
/// with nothing named.
#[dialog_common::test]
async fn it_reads_each_window_of_entries_by_its_own_bounds() -> Result<()> {
    let expected: Vec<u64> = (100..100 + WIDTH).chain(9_000..9_000 + WIDTH).collect();
    for (held, rows) in [
        (Held::FactEachWindowOfList, 416),
        (Held::FactEachWindow, 412),
    ] {
        let (answered, read) = two_windows(Shape::Entries, held).await?;
        assert_eq!(answered, expected, "{held:?}");
        assert_eq!(
            read, rows,
            "two windows of {WIDTH} over 10,000 entries, {held:?}"
        );
    }
    Ok(())
}

/// A window whose facts hold bounds of another type than the keys, numbers
/// against keys of text, gives the scan no range: the rule reads its bounds
/// as text, so a window of numbers binds none, and the window answers
/// nothing, as it did before the scan took its range from facts. So does
/// the window that reads the collection by an attribute premise of its
/// entries.
#[dialog_common::test]
async fn it_answers_nothing_for_a_window_whose_bounds_are_not_keys() -> Result<()> {
    for shape in [Shape::Keyed, Shape::Entries] {
        assert_eq!(
            not_keys(shape).await?,
            0,
            "a window of number bounds over text keys answers nothing, {shape:?}"
        );
    }
    Ok(())
}

/// The rows a window of `shape` answers whose facts hold numbers for
/// bounds over keys of text.
async fn not_keys(shape: Shape) -> Result<usize> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let keyed = List {
        shape,
        model: MODEL.to_string(),
        size: 512,
        order: Order::Written,
    };
    keyed.write(&branch, &operator).await?;
    // The bounds as numbers, as a window over a field writes them.
    let numbers = List {
        shape: Shape::Field,
        model: MODEL.to_string(),
        size: 512,
        order: Order::Written,
    };
    numbers.bound(&branch, &operator, 100, 100 + WIDTH).await?;
    let mut transaction = branch.transaction();
    for rule in keyed.rules(Held::Fact, 0, 0)? {
        transaction = transaction.assert(&rule);
    }
    transaction.commit().publish().perform(&operator).await?;
    let mut subscription = branch.subscribe(keyed.query()?).counting();
    let rows = subscription
        .poll(&operator)
        .await?
        .map(|delta| delta.asserted.len())
        .unwrap_or(0);
    Ok(rows)
}

/// The shapes of list a window reads.
const SHAPES: [Shape; 5] = [
    Shape::Field,
    Shape::Derived,
    Shape::Keyed,
    Shape::Induced,
    Shape::Entries,
];

/// A window answers the same rows, and reads the same rows from the store,
/// however its rule spells its body: its premises reversed, with the
/// comparisons before the facts that bind their bounds, or rotated, and its
/// local variables renamed. The
/// planner orders the premises as it estimates them, so the bounded read of
/// a keyed collection, which takes its range from the variables a premise
/// planned before it binds, is found from the plan, not from the order
/// written. Each shape of list, under constant bounds, constant bounds over
/// any list, and bounds held as facts, at its first read and at a move by
/// one row.
#[dialog_common::test]
async fn it_reads_a_window_alike_whatever_order_its_rule_lists_its_premises_in() -> Result<()> {
    for shape in SHAPES {
        for held in [Held::Constant, Held::ConstantAnyList, Held::Fact] {
            let written = window_in(MODEL, shape, held, 512, Order::Written).await?;
            let lower = 512 / 2;
            assert_eq!(
                written.answered,
                (lower..lower + WIDTH).collect::<Vec<_>>(),
                "{shape:?}, {held:?}: the window as written"
            );
            for order in RESPELLED {
                let read = window_in(MODEL, shape, held, 512, order).await?;
                assert_eq!(
                    read, written,
                    "{shape:?}, {held:?}: rows answered and read, {order:?} against as written"
                );
            }
        }
    }
    Ok(())
}

/// A window held as facts over a keyed collection, read by a concept or by
/// an attribute premise of its entries, reads the same rows at every move
/// whatever order its rule lists its premises in and whatever it names its
/// local variables, as it does as written:
/// a window's worth, the same over 10,000 entries as over 512 (see
/// `it_reads_a_window_s_worth_of_a_collection_as_a_window_held_as_facts_moves`).
#[dialog_common::test]
async fn it_moves_a_window_alike_whatever_order_its_rule_lists_its_premises_in() -> Result<()> {
    for shape in [Shape::Keyed, Shape::Induced, Shape::Entries] {
        let written = walk_in(shape, 10_000, Order::Written).await?;
        assert_eq!(
            written,
            vec![206, 208, 208, 208, 208],
            "{shape:?}: rows read as written"
        );
        for order in RESPELLED {
            assert_eq!(
                walk_in(shape, 10_000, order).await?,
                written,
                "{shape:?}: rows read, {order:?} against as written"
            );
        }
    }
    Ok(())
}

/// Two windows held as facts, each ranging the scan by its own bounds,
/// answer and read the same whatever order their rule lists its premises
/// in and whatever it names its local variables, with the list named and
/// with nothing named.
#[dialog_common::test]
async fn it_reads_each_window_by_its_own_bounds_whatever_order_its_rule_lists_its_premises_in()
-> Result<()> {
    for shape in [Shape::Keyed, Shape::Entries] {
        for held in [Held::FactEachWindowOfList, Held::FactEachWindow] {
            let written = two_windows_in(shape, held, Order::Written).await?;
            for order in RESPELLED {
                assert_eq!(
                    two_windows_in(shape, held, order).await?,
                    written,
                    "{shape:?}, {held:?}: rows answered and read, {order:?} against as written"
                );
            }
        }
    }
    Ok(())
}

/// A window's rule has one identity however it spells its body: its
/// premises in any order, its local variables under any names. Its
/// identity is the hash of its canonical spelling, which a window's reads
/// are a function of.
#[dialog_common::test]
fn it_identifies_a_window_s_rule_alike_however_it_is_spelled() -> Result<()> {
    for shape in SHAPES {
        for held in [
            Held::Constant,
            Held::ConstantAnyList,
            Held::Fact,
            Held::FactEachWindow,
            Held::FactEachWindowOfList,
        ] {
            let identities = |order: Order| -> Result<Vec<Option<Entity>>> {
                let list = List {
                    shape,
                    model: MODEL.to_string(),
                    size: 512,
                    order,
                };
                Ok(list
                    .rules(held, 256, 256 + WIDTH)?
                    .iter()
                    .map(DeductiveRule::compiled_identity)
                    .collect())
            };
            let written = identities(Order::Written)?;
            assert!(
                written.iter().all(Option::is_some),
                "{shape:?}, {held:?}: a compiled rule has an identity"
            );
            for order in RESPELLED {
                assert_eq!(
                    identities(order)?,
                    written,
                    "{shape:?}, {held:?}: the identity, {order:?} against as written"
                );
            }
        }
    }
    Ok(())
}

/// What a list holds beside the messages of its window, in
/// [`it_answers_a_moved_window_as_a_fresh_read_does`].
#[derive(Clone, Copy, Debug, PartialEq)]
enum Beside {
    Nothing,
    /// Rows of the window's own concept, written as facts: more of them
    /// than the window shows, and none touched by a move.
    Stored,
}

/// The entity, key and body of each of `rows`, as text, sorted: to compare
/// two answers.
fn said(rows: &[ConceptConclusion]) -> Vec<String> {
    let mut rows = listed(rows);
    rows.sort();
    rows
}

/// What [`said`] says of each of `rows`, in the order they are in.
fn listed(rows: &[ConceptConclusion]) -> Vec<String> {
    rows.iter()
        .map(|row| {
            let field = |name: &str| row.source().value_of(name).cloned();
            format!("{} {:?} {:?}", row.entity(), field("key"), field("body"))
        })
        .collect()
}

/// Moves a window over a list, posting a message and changing one in the
/// window between the moves. After each step the kept rows are the ones a
/// fresh read gives. Returns, for each move, the rows it read and the rows
/// the fresh read of the same window read.
async fn moves(shape: Shape, held: Held, beside: Beside) -> Result<Vec<(usize, usize)>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut list = List {
        shape,
        model: MODEL.to_string(),
        size: 400,
        order: Order::Written,
    };
    list.write(&branch, &operator).await?;
    list.bound(&branch, &operator, 100, 100 + WIDTH).await?;
    let mut transaction = branch.transaction();
    for rule in list.rules(held, 0, 0)? {
        transaction = transaction.assert(&rule);
    }
    if beside == Beside::Stored {
        for n in 0..3 * WIDTH {
            let this: Entity = format!("message:{}", 10_000 + n).parse()?;
            let model = &list.model;
            transaction = transaction
                .assert(fact(
                    format!("{model}.page/key"),
                    &this,
                    list.key(10_000 + n),
                )?)
                .assert(fact(
                    format!("{model}.page/body"),
                    &this,
                    Value::String("stored".into()),
                )?);
        }
    }
    transaction.commit().publish().perform(&operator).await?;
    let mut kept = branch.subscribe(list.query()?).counting();
    polled(&mut kept, &operator).await?;
    let mut reads = Vec::new();
    for (step, lower) in [105, 110, 300, 0, 5, 350].into_iter().enumerate() {
        let before = rows_read(&kept)?;
        list.bound(&branch, &operator, lower, lower + WIDTH).await?;
        polled(&mut kept, &operator).await?;
        let moved = rows_read(&kept)? - before;
        let mut fresh = branch.subscribe(list.query()?).counting();
        polled(&mut fresh, &operator).await?;
        assert_eq!(
            said(kept.results()),
            said(fresh.results()),
            "{shape:?} {held:?} at {lower}"
        );
        reads.push((moved, rows_read(&fresh)?));

        // One more message, and another body for one in the window.
        let post = List {
            shape,
            model: list.model.clone(),
            size: list.size + 1,
            order: Order::Written,
        };
        post.write(&branch, &operator).await?;
        list.size += 1;
        let changed: Entity = format!("message:{}", lower + 3).parse()?;
        branch
            .transaction()
            .assert(fact(
                format!("{}/body", list.model),
                &changed,
                Value::String(format!("changed at {step}")),
            )?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        kept.poll(&operator).await?;
        let mut fresh = branch.subscribe(list.query()?);
        polled(&mut fresh, &operator).await?;
        assert_eq!(
            said(kept.results()),
            said(fresh.results()),
            "{shape:?} {held:?} after a post"
        );
    }
    Ok(reads)
}

/// A window held as facts of a named entity moves by one evaluation of its
/// query: every row is derived through the window's cells, so a change to
/// one asks the query again, and reads what a fresh read reads (and the few
/// facts that the changed cells hold), from the second move on. The answers are a fresh read's after
/// each move, with messages posted and changed in between.
#[dialog_common::test]
async fn it_moves_a_window_for_the_rows_of_one_fresh_read() -> Result<()> {
    for shape in [Shape::Field, Shape::Derived, Shape::Keyed, Shape::Entries] {
        let reads = moves(shape, Held::Fact, Beside::Nothing).await?;
        // Where the evaluation reads the whole list, the first move tries
        // the join for as many rows. Where it reads the window alone, no
        // join can read less, and none is tried.
        let tried = match shape {
            Shape::Field | Shape::Derived => 2,
            _ => 1,
        };
        for (at, (moved, fresh)) in reads.into_iter().enumerate() {
            let times = if at == 0 { tried } else { 1 };
            assert!(
                moved <= times * fresh + 16,
                "{shape:?}: move {at} read {moved} rows, a fresh read {fresh}"
            );
        }
    }
    Ok(())
}

/// Kept rows come in a fresh read's order after each move, also where a row
/// was maintained since the last one. In between, a row that a change made
/// again comes after the rows it did not touch, which keep their order.
#[dialog_common::test]
async fn it_keeps_a_fresh_read_s_order_after_each_move() -> Result<()> {
    for shape in [Shape::Field, Shape::Derived, Shape::Keyed, Shape::Entries] {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let list = List {
            shape,
            model: MODEL.to_string(),
            size: 200,
            order: Order::Written,
        };
        list.write(&branch, &operator).await?;
        list.bound(&branch, &operator, 40, 60).await?;
        let mut transaction = branch.transaction();
        for rule in list.rules(Held::Fact, 0, 0)? {
            transaction = transaction.assert(&rule);
        }
        transaction.commit().publish().perform(&operator).await?;
        let mut kept = branch.subscribe(list.query()?);
        polled(&mut kept, &operator).await?;
        for lower in [45, 120, 118, 0] {
            list.bound(&branch, &operator, lower, lower + 20).await?;
            polled(&mut kept, &operator).await?;
            let mut fresh = branch.subscribe(list.query()?);
            polled(&mut fresh, &operator).await?;
            assert_eq!(
                listed(kept.results()),
                listed(fresh.results()),
                "{shape:?} moved to {lower}"
            );

            let changed: Entity = format!("message:{}", lower + 7).parse()?;
            let body = format!("changed at {lower}");
            branch
                .transaction()
                .assert(fact(
                    format!("{MODEL}/body"),
                    &changed,
                    Value::String(body.clone()),
                )?)
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            polled(&mut kept, &operator).await?;
            let mut fresh = branch.subscribe(list.query()?);
            polled(&mut fresh, &operator).await?;
            let (now, mut expected): (Vec<_>, Vec<_>) = listed(fresh.results())
                .into_iter()
                .partition(|row| row.contains(&body));
            assert_eq!(now.len(), 1, "{shape:?}: one row holds the change");
            expected.extend(now);
            assert_eq!(
                listed(kept.results()),
                expected,
                "{shape:?} changed at {lower}"
            );
        }
    }
    Ok(())
}

/// The same window, where its concept also holds stored rows of its own: a
/// move leaves those be, and the answers are a fresh read's all the same.
#[dialog_common::test]
async fn it_moves_a_window_whose_concept_has_stored_rows() -> Result<()> {
    moves(Shape::Keyed, Held::Fact, Beside::Stored).await?;
    Ok(())
}

/// A window whose entity the rule leaves free: other windows' rows are none
/// of what a move touches, so which rows are is found by a join on each side
/// of the change, as before. The answers are a fresh read's.
#[dialog_common::test]
async fn it_moves_a_window_no_rule_names() -> Result<()> {
    for shape in [Shape::Keyed, Shape::Entries] {
        moves(shape, Held::FactEachWindow, Beside::Nothing).await?;
    }
    Ok(())
}

/// A small seeded generator, so a random walk replays exactly.
struct Xorshift(u64);

impl Xorshift {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

/// A random walk of a window over a keyed list of a stack: moves near and
/// far, messages posted, bodies changed and retracted, entries retracted,
/// and a bound of the window retracted, each written into one of `layers`
/// (`None` is the primary). Some cells come to hold a value in more than
/// one layer, so a write may change nothing that is read. After each step
/// the kept rows are a fresh read's.
async fn wander(seed: u64, layers: &[Option<Entity>]) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let list = List {
        shape: Shape::Keyed,
        model: MODEL.to_string(),
        size: 120,
        order: Order::Written,
    };
    list.write(&branch, &operator).await?;
    list.bound(&branch, &operator, 20, 40).await?;
    let mut transaction = branch.transaction();
    for rule in list.rules(Held::Fact, 0, 0)? {
        transaction = transaction.assert(&rule);
    }
    for layer in layers.iter().flatten() {
        if *layer != session_layer() {
            transaction =
                transaction.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
        }
    }
    transaction.commit().publish().perform(&operator).await?;
    branch.refresh(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;
    let mut kept = stack.subscription(list.query()?);
    kept.poll(&operator).await?;

    let mut random = Xorshift(seed);
    let mut posted = list.size;
    let mut seen = BTreeSet::new();
    let mut lower = 20;
    for step in 0..60 {
        let model = &list.model;
        let window = List::window()?;
        let bound =
            |side: &str, at: u64| fact(format!("{model}.window/{side}"), &window, list.key(at));
        let entry = |at: u64| -> Result<AttributeStatement> {
            Ok(AttributeStatement {
                the: format!("{}/{}", list.entries(), entry_key(at)).parse()?,
                of: List::entity()?,
                is: Value::Entity(format!("message:{at}").parse()?),
                cardinality: Some(Cardinality::Many),
            })
        };
        let body = |at: u64, is: String| {
            let this: Entity = format!("message:{at}").parse()?;
            fact(format!("{model}/body"), &this, Value::String(is))
        };
        let shown = lower + random.below(20);
        let (what, asserted, retracted) = match random.below(8) {
            0 | 1 => {
                lower += random.below(9);
                (
                    "near",
                    vec![bound("lower", lower)?, bound("upper", lower + 20)?],
                    vec![],
                )
            }
            2 => {
                lower = random.below(posted);
                (
                    "far",
                    vec![bound("lower", lower)?, bound("upper", lower + 20)?],
                    vec![],
                )
            }
            3 => {
                posted += 1;
                let body = body(posted - 1, format!("post {step}"))?;
                ("post", vec![entry(posted - 1)?, body], vec![])
            }
            4 => ("edit", vec![body(shown, format!("edit {step}"))?], vec![]),
            5 => (
                "no body",
                vec![],
                vec![body(shown, format!("message {shown}"))?],
            ),
            6 => ("no entry", vec![], vec![entry(shown)?]),
            _ => ("no bound", vec![], vec![bound("upper", lower + 20)?]),
        };
        let layer = layers[random.below(layers.len() as u64) as usize].clone();
        let mut transaction = stack.transaction();
        for statement in asserted {
            transaction = match layer.clone() {
                Some(layer) => transaction.assert(statement.at(layer)),
                None => transaction.assert(statement),
            };
        }
        for statement in retracted {
            transaction = match layer.clone() {
                Some(layer) => transaction.retract(statement.at(layer)),
                None => transaction.retract(statement),
            };
        }
        transaction.commit().publish().perform(&operator).await?;
        branch.refresh(&operator).await?;
        kept.poll(&operator).await?;
        let mut fresh = stack.subscription(list.query()?);
        fresh.poll(&operator).await?;
        assert_eq!(
            said(kept.results()),
            said(fresh.results()),
            "seed {seed}, step {step}: {what} in {layer:?}"
        );
        seen.insert((what, !fresh.results().is_empty()));
    }
    assert!(
        seen.iter().filter(|(_, rows)| *rows).count() >= 5,
        "seed {seed}: the walk shows rows through most kinds of step: {seen:?}"
    );
    Ok(())
}

/// See [`wander`]: over the primary alone.
#[dialog_common::test]
async fn it_answers_as_a_fresh_read_through_a_random_walk() -> Result<()> {
    for seed in [0x9e37_79b9, 0x7f4a_7c15, 0x51ab_c0de] {
        wander(seed, &[None]).await?;
    }
    Ok(())
}

/// See [`wander`]: over the primary, a durable layer and `session:`.
#[dialog_common::test]
async fn it_answers_as_a_fresh_read_through_a_random_walk_over_three_layers() -> Result<()> {
    let layers = [None, Some("memory:notes".parse()?), Some(session_layer())];
    for seed in [0x9e37_79b9, 0x7f4a_7c15, 0x51ab_c0de] {
        wander(seed, &layers).await?;
    }
    Ok(())
}

/// The branch of a peer that writes, and one of another that pulls from it
/// what it reads, by way of a remote.
struct Peers {
    writer: (Branch, Operator),
    reader: (Branch, Operator),
}

impl Peers {
    /// Two peers of one repository, the reader with nothing pulled yet.
    async fn meet(seed: u64) -> Result<Self> {
        let keys = Seed::new(seed);
        let (author, profile) = test_session_with_peer().await;
        let repo = profile
            .space(unique_name("list"))
            .create()
            .with_credential(keys.signer("space").await?)
            .perform(&author)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("paging"));
        let site = FileSystem::open(&location).await?;
        repo.did()
            .credential()
            .key("self")
            .save(Credential::Signer(repo.credential().clone()))
            .perform(&site)
            .await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repo.did(), &author).await?;
        let served = remote.branch("main").open().perform(&author).await?;
        let written = repo.branch("main").open().perform(&author).await?;
        written.set_upstream(served).perform(&author).await?;

        let (session, reader) = test_session_with_peer().await;
        let grant = repo
            .access()
            .claim(&repo)
            .delegate(reader.did())
            .perform(&author)
            .await?;
        reader.access().save(grant).perform(&session).await?;
        let replica = reader
            .space(unique_name("replica"))
            .create()
            .with_credential(keys.signer("replica").await?)
            .perform(&session)
            .await?;
        let origin = connect("origin", address, repo.did(), &session).await?;
        let tracked = origin.branch("main").open().perform(&session).await?;
        let read = replica.branch("main").open().perform(&session).await?;
        read.set_upstream(tracked).perform(&session).await?;
        Ok(Self {
            writer: (written, author),
            reader: (read, session),
        })
    }

    /// Hand the reader all that the writer committed.
    async fn sync(&self) -> Result<()> {
        let ((written, author), (read, session)) = (&self.writer, &self.reader);
        written.push().perform(author).await?.context("pushed")?;
        read.pull(Download::MinimalRanges).perform(session).await?;
        read.refresh(session).await?;
        Ok(())
    }
}

/// A random walk of a window as [`wander`]'s, where another peer writes each
/// step and the live query's replica pulls it. A pull brings one commit or
/// several. The peer moves the window near and far and back to where it was,
/// posts, changes and retracts bodies and entries inside the window, outside
/// it and where the window was before, and moves the window in one commit
/// with a change of a row it left, of one it comes to, or with a post. After
/// each poll the kept rows are a fresh read's.
///
/// They are compared as a set, and in order only where the window moved: a
/// row that a change made again comes after those it did not touch, until the
/// next move ([`it_keeps_a_fresh_read_s_order_after_each_move`]).
///
/// A change of every row is answered by the join, by the whole evaluation
/// after the join was stopped, and by the whole evaluation after it was
/// stopped itself. That the join answers after the whole evaluation was
/// stopped is not reached: on this list it reads more than twice as much.
/// The turns are tested by their numbers alone, in `subscription/pace.rs`
/// (`it_reads_a_few_times_the_cheaper_way_at_most`).
async fn follow(seed: u64, layers: &[Option<Entity>]) -> Result<()> {
    const WIDE: u64 = 12;
    let peers = Peers::meet(seed).await?;
    let (written, author) = &peers.writer;
    let (read, session) = &peers.reader;
    let list = List {
        shape: Shape::Keyed,
        model: MODEL.to_string(),
        size: 120,
        order: Order::Written,
    };
    list.write(written, author).await?;
    list.bound(written, author, 20, 20 + WIDE).await?;
    let mut transaction = written.transaction();
    for rule in list.rules(Held::Fact, 0, 0)? {
        transaction = transaction.assert(&rule);
    }
    for layer in layers.iter().flatten() {
        transaction = transaction.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
    }
    transaction.commit().publish().perform(author).await?;
    peers.sync().await?;
    let writes = written.stack().perform(author).await?;
    let reads = read.stack().perform(session).await?;
    let mut kept = reads.subscription(list.query()?);
    kept.poll(session).await?;
    assert_eq!(kept.results().len(), WIDE as usize, "the first window");

    let mut random = Xorshift(seed);
    let (mut posted, mut lower, mut before) = (list.size, 20, 60);
    let mut seen = BTreeSet::new();
    let mut brought = Vec::new();
    let mut polled = lower;
    let mut ways = BTreeSet::new();
    for step in 0..80 {
        let model = &list.model;
        let window = List::window()?;
        let bounds = |at: u64| -> Result<Vec<AttributeStatement>> {
            [("lower", at), ("upper", at + WIDE)]
                .into_iter()
                .map(|(side, at)| fact(format!("{model}.window/{side}"), &window, list.key(at)))
                .collect()
        };
        let entry = |at: u64| -> Result<AttributeStatement> {
            Ok(AttributeStatement {
                the: format!("{}/{}", list.entries(), entry_key(at)).parse()?,
                of: List::entity()?,
                is: Value::Entity(format!("message:{at}").parse()?),
                cardinality: Some(Cardinality::Many),
            })
        };
        let body = |at: u64, is: String| {
            let this: Entity = format!("message:{at}").parse()?;
            fact(format!("{model}/body"), &this, Value::String(is))
        };
        // A row of the window, of the one before it, or any.
        let place = |random: &mut Xorshift, lower: u64, before: u64| {
            let within = random.below(WIDE);
            match random.below(3) {
                0 => lower + within,
                1 => before + within,
                _ => random.below(posted),
            }
        };
        let near = lower + random.below(9);
        let far = random.below(posted);
        let row = place(&mut random, lower, before);
        let mut moved = None;
        let mut asserted = Vec::new();
        let mut retracted = Vec::new();
        let what = match random.below(10) {
            0 => {
                moved = Some(near);
                "near"
            }
            1 => {
                moved = Some(far);
                "far"
            }
            2 => {
                moved = Some(before);
                "back"
            }
            3 => {
                asserted.push(entry(posted)?);
                asserted.push(body(posted, format!("post {step}"))?);
                posted += 1;
                "post"
            }
            4 => {
                asserted.push(body(row, format!("edit {step}"))?);
                "edit"
            }
            5 => {
                retracted.push(body(row, format!("message {row}"))?);
                "no body"
            }
            6 => {
                retracted.push(entry(row)?);
                "no entry"
            }
            7 => {
                moved = Some(before);
                let left = lower + random.below(WIDE);
                asserted.push(body(left, format!("left {step}"))?);
                "back, and an edit where it was"
            }
            8 => {
                moved = Some(near);
                let shown = near + random.below(WIDE);
                asserted.push(body(shown, format!("shown {step}"))?);
                retracted.push(entry(near + random.below(WIDE))?);
                "near, with an edit and an entry gone"
            }
            _ => {
                moved = Some((posted + 1).saturating_sub(WIDE));
                asserted.push(entry(posted)?);
                asserted.push(body(posted, format!("post {step}"))?);
                posted += 1;
                "to the end, with a post"
            }
        };
        if let Some(to) = moved {
            asserted.extend(bounds(to)?);
            before = lower;
            lower = to;
        }
        brought.push(what);
        let layer = layers[random.below(layers.len() as u64) as usize].clone();
        let mut transaction = writes.transaction();
        for statement in asserted {
            transaction = match layer.clone() {
                Some(layer) => transaction.assert(statement.at(layer)),
                None => transaction.assert(statement),
            };
        }
        for statement in retracted {
            transaction = match layer.clone() {
                Some(layer) => transaction.retract(statement.at(layer)),
                None => transaction.retract(statement),
            };
        }
        transaction.commit().publish().perform(author).await?;
        // Now and then the next pull brings this step with the one after it.
        if random.below(4) == 0 {
            continue;
        }
        peers.sync().await?;
        // How a change of every row is answered decides what is read, never
        // the rows: each way is made to go first, and to give way.
        let (maintained, evaluated) = (kept.maintenances(), kept.recomputes());
        let first = match random.below(4) {
            0 => "the cheaper",
            1 => {
                kept.answer_first(false, usize::MAX);
                "the join"
            }
            2 => {
                kept.answer_first(false, 0);
                "the join, stopped"
            }
            _ => {
                kept.answer_first(true, 0);
                "the whole, stopped"
            }
        };
        kept.poll(session).await?;
        let mut fresh = reads.subscription(list.query()?);
        fresh.poll(session).await?;
        assert_eq!(
            said(kept.results()),
            said(fresh.results()),
            "seed {seed}, step {step}: {brought:?}, the last in {layer:?}"
        );
        if polled != lower {
            if kept.maintenances() > maintained {
                ways.insert((first, "the join"));
            }
            if kept.recomputes() > evaluated {
                ways.insert((first, "the whole"));
            }
            assert_eq!(
                listed(kept.results()),
                listed(fresh.results()),
                "seed {seed}, step {step}: the order after {brought:?}"
            );
        }
        polled = lower;
        for what in brought.drain(..) {
            seen.insert((what, !fresh.results().is_empty()));
        }
    }
    for way in [
        ("the join", "the join"),
        ("the join, stopped", "the whole"),
        ("the whole, stopped", "the whole"),
    ] {
        assert!(ways.contains(&way), "seed {seed}: {way:?} of {ways:?}");
    }
    let shown = seen.iter().filter(|(_, rows)| *rows).count();
    assert!(
        shown >= 9,
        "seed {seed}: most kinds of step show rows: {seen:?}"
    );
    Ok(())
}

/// See [`follow`]: over the primary alone.
#[dialog_common::test]
async fn it_answers_as_a_fresh_read_after_each_pull_of_a_peer_s_moves_and_edits() -> Result<()> {
    for seed in [0x9e37_79b9, 0x7f4a_7c15, 0x51ab_c0de] {
        follow(seed, &[None]).await?;
    }
    Ok(())
}

/// See [`follow`]: the peer writes into the primary and a durable layer.
#[dialog_common::test]
async fn it_answers_as_a_fresh_read_after_each_pull_over_two_layers() -> Result<()> {
    let layers = [None, Some("memory:notes".parse()?)];
    for seed in [0x9e37_79b9, 0x7f4a_7c15, 0x51ab_c0de] {
        follow(seed, &layers).await?;
    }
    Ok(())
}

/// A long scroll does not make its later moves dearer: the two hundredth
/// move reads the rows the tenth read. What a subscription watches is
/// gathered afresh by each evaluation of its query, so the ranges of the
/// windows it left are not watched any more.
#[dialog_common::test]
async fn it_reads_no_more_late_in_a_long_scroll() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let list = List {
        shape: Shape::Keyed,
        model: MODEL.to_string(),
        size: 1_200,
        order: Order::Written,
    };
    list.write(&branch, &operator).await?;
    list.bound(&branch, &operator, 0, WIDTH).await?;
    let mut transaction = branch.transaction();
    for rule in list.rules(Held::Fact, 0, 0)? {
        transaction = transaction.assert(&rule);
    }
    transaction.commit().publish().perform(&operator).await?;
    let mut kept = branch.subscribe(list.query()?).counting();
    polled(&mut kept, &operator).await?;
    let mut reads = Vec::new();
    for step in 1..=200 {
        let before = rows_read(&kept)?;
        let lower = step * 5;
        list.bound(&branch, &operator, lower, lower + WIDTH).await?;
        let delta = polled(&mut kept, &operator).await?;
        assert_eq!(delta.asserted.len(), 5, "rows that came at {lower}");
        reads.push(rows_read(&kept)? - before);
    }
    assert_eq!(reads[9], reads[199], "{reads:?}");

    // A message of a window left long ago is watched no more.
    let left: Entity = "message:3".parse()?;
    let body = fact(format!("{MODEL}/body"), &left, Value::String("late".into()))?;
    branch
        .transaction()
        .assert(body)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let before = rows_read(&kept)?;
    assert!(kept.poll(&operator).await?.is_none());
    assert_eq!(rows_read(&kept)?, before, "the edit is out of the window");
    Ok(())
}
