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
//!
//! The bounds of a window are constants of its rule, or facts of a window
//! entity that its rule joins. Only bounds held as facts move without a new
//! query, by a commit that writes the window.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, Session};
use dialog_query::attribute::AttributeStatement;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    Cardinality, ConceptConclusion, ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule,
    Parameters, Term,
};
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Value as Json, json};

use crate::helpers::test_repo;
use crate::{Branch, Delta, Subscription};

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
}

/// What a window answered and read.
#[derive(Debug)]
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
}

impl List {
    /// The kind of the key that a window compares.
    fn kind(&self) -> &'static str {
        match self.shape {
            Shape::Field | Shape::Derived => "natural:",
            Shape::Keyed | Shape::Induced => "text:",
        }
    }

    /// The key of `position`, as a fact of the window holds it.
    fn key(&self, position: u64) -> Value {
        match self.shape {
            Shape::Field | Shape::Derived => Value::UnsignedInt(u128::from(position)),
            Shape::Keyed | Shape::Induced => Value::String(entry_key(position)),
        }
    }

    /// The key of `position`, as a constant of a rule.
    fn constant(&self, position: u64) -> Json {
        match self.shape {
            Shape::Field | Shape::Derived => json!(position),
            Shape::Keyed | Shape::Induced => json!(entry_key(position)),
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
                    Shape::Keyed => transaction.assert(AttributeStatement {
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
        let model = &self.model;
        let window = Self::window()?;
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
            Held::Fact => (
                vec![json!({
                    "assert": { "with": {
                        "list": { "the": format!("{model}.window/list"), "as": "entity:" },
                        "lower": { "the": format!("{model}.window/lower"), "as": kind },
                        "upper": { "the": format!("{model}.window/upper"), "as": kind }
                    }},
                    "where": {
                        "this": { "entity:": Self::window()?.to_string() },
                        "list": variable("list"),
                        "lower": variable("lower"),
                        "upper": variable("upper")
                    }
                })],
                variable("list"),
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
        }
        when.push(json!({
            "assert": { "with": {
                "body": { "the": format!("{model}/body"), "as": "text:" }
            }},
            "where": { "this": variable("this"), "body": variable("body") }
        }));
        when.push(json!({ "assert": ">=", "where": { "of": variable("key"), "with": lower } }));
        when.push(json!({ "assert": "<", "where": { "of": variable("key"), "with": upper } }));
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
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let list = List {
        shape,
        model: model.to_string(),
        size,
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
        Held::Constant | Held::ConstantAnyList => None,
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
/// Bounds held as facts read the whole list, and a move about four times it:
/// the delta-join that the move starts reads the rest of the rule on each
/// side of the change, with no range.
#[dialog_common::test]
async fn it_pins_the_rows_a_window_reads_over_a_field() -> Result<()> {
    pin(
        Shape::Field,
        &[
            ("test.paging.l1", 512, 150, 565, 2_517),
            ("test.paging.l1", 10_000, 150, 10_053, 40_469),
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
            ("test.paging.l7", 512, 150, 565, 2_517),
            (MODEL, 10_000, 150, 10_053, 40_469),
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
            (MODEL, 512, 1_586, 1_589, 6_664),
            (MODEL, 10_000, 30_050, 30_053, 120_520),
            ("test.paging.l7", 512, 1_586, 1_589, 6_664),
            ("test.paging.l7", 10_000, 30_050, 30_053, 120_520),
        ],
    )
    .await
}

/// A window over the entries of a keyed collection. A comparison of the key
/// with a constant ranges over the entries of one list, so the constant
/// window reads the same at both sizes. Bounds held as facts take no range,
/// so they read every entry of the list.
#[dialog_common::test]
async fn it_pins_the_rows_a_window_reads_over_a_keyed_collection() -> Result<()> {
    pin(
        Shape::Keyed,
        &[
            (MODEL, 512, 200, 1_130, 2_767),
            (MODEL, 10_000, 200, 20_106, 40_719),
        ],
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

/// A window over the entries of a collection that an inductive rule writes,
/// one for each message, keyed by the key the message holds. The entries are
/// stored, so the window reads them as it reads a collection the app writes:
/// a constant window reads its range, and bounds held as facts every entry.
#[dialog_common::test]
async fn it_pins_the_rows_a_window_reads_over_an_induced_collection() -> Result<()> {
    pin(
        Shape::Induced,
        &[
            (MODEL, 512, 200, 1_130, 2_767),
            (MODEL, 10_000, 200, 20_106, 40_719),
        ],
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

/// SPIKE (m3-window): the rows a window of `WIDTH` held as facts reads over
/// a keyed collection of `size` entries, at its first read, at a move by one
/// row, at a move to the adjacent window, and at a move back. Prints a line
/// per size for the record; asserts only that each read answers its window.
async fn spike_walk(shape: Shape, size: u64) -> Result<Vec<(String, usize, usize, usize)>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let list = List {
        shape,
        model: MODEL.to_string(),
        size,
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
    let mut out = Vec::new();
    let delta = polled(&mut subscription, &operator).await?;
    assert_eq!(
        positions(&delta.asserted)?,
        (start..start + WIDTH).collect::<Vec<_>>()
    );
    let mut seen = rows_read(&subscription)?;
    out.push(("open".to_string(), seen, delta.asserted.len(), 0));
    let moves = [
        ("shift +1", start + 1),
        ("adjacent +50", start + 1 + WIDTH),
        ("reverse -50", start + 1),
        ("jump to head", 0),
    ];
    for (name, lower) in moves {
        list.bound(&branch, &operator, lower, lower + WIDTH).await?;
        let delta = polled(&mut subscription, &operator).await?;
        let now = rows_read(&subscription)?;
        out.push((
            name.to_string(),
            now - seen,
            delta.asserted.len(),
            delta.retracted.len(),
        ));
        seen = now;
    }
    Ok(out)
}

#[dialog_common::test]
async fn spike_m3_window_walk() -> Result<()> {
    for shape in [Shape::Keyed, Shape::Induced] {
        for size in [512, 10_000] {
            for (step, rows, came, left) in spike_walk(shape, size).await? {
                println!(
                    "SPIKE {shape:?} size={size} step={step:<13} rows_read={rows:>7} asserted={came:>3} retracted={left:>3}"
                );
            }
        }
    }
    Ok(())
}
