//! A branch 0.5.0 wrote is migrated once: the application replaces its rules
//! or leaves them, the rules run once over what 0.5.0 had not run them over,
//! and the head moves once. What a person wrote stands.
//!
//! The stores are replicas 0.5.0 itself wrote (`transaction/fixtures/README.md`).
//! Native only: each is a directory of the native filesystem provider. In the
//! browser a peer is kept in IndexedDB and OPFS, which no fixture is of. The
//! code that migrates is the same there, and `rule_field_identity_tests` runs it
//! over a rule stored in an earlier release's form.

use anyhow::Result;
use dialog_capability::identity::Fields;
use dialog_corpus::{
    Cardinality, Changes, Composite, Entity, Fact, FactView, Instruction, Selector, Update as _,
    Value,
};
use dialog_credentials::Credential;
use dialog_peer::{Peer, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::canonical::Label;
use dialog_query::rule::statement::{RuleFact, index_attrs};
use dialog_query::{
    Any, AttributeDescriptor, ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule,
    Parameters, Term,
};
use dialog_storage::provider::storage::NativeSpace;
use futures_util::future::{Either, select};
use futures_util::{StreamExt as _, TryStreamExt as _, stream};
use ipld_core::ipld::Ipld;
use serde_json::{Value as Json, json};
use tokio::sync::mpsc::unbounded_channel;

use crate::helpers::arrive;
use crate::rules::source_attr;
use crate::{
    Branch, CommitError, Download, Entry, Migrated, Migration, PublishError, PushError,
    ReplicateError, Replicated, Repository, RepositoryExt as _, Revision, RuleError,
};
use std::collections::{BTreeMap, BTreeSet};
use std::slice::from_ref;

mod replica;
use replica::{Replica, SPACE};

mod chained;
mod joined;
mod left;
mod passed_on;
mod unrun;

pub(super) const DEVICES: &[u8] = include_bytes!("transaction/fixtures/v0.5.0-devices.json.zst");
const LAYERED: &[u8] = include_bytes!("transaction/fixtures/v0.5.0-layered.json.zst");
const COUNTED: &[u8] = include_bytes!("transaction/fixtures/v0.5.0-counted.json.zst");
const RETURNED: &[u8] = include_bytes!("transaction/fixtures/v0.5.0-returned.json.zst");
const REPLACED: &[u8] = include_bytes!("transaction/fixtures/v0.5.1-replaced.json.zst");

/// A replica 0.5.0 wrote, open here.
pub(super) struct Store {
    repo: Repository<Credential>,
    pub(super) session: Peer<NativeSpace, Session>,
    _replica: Replica,
}

impl Store {
    pub(super) async fn open(packed: &[u8]) -> Result<Self> {
        let replica = Replica::open(packed).await?;
        let session = replica.session.clone();
        let repo = replica.peer.space(SPACE).open().perform(&session).await?;
        Ok(Self {
            repo,
            session,
            _replica: replica,
        })
    }

    pub(super) async fn branch(&self, name: &str) -> Result<Branch> {
        Ok(self.repo.branch(name).open().perform(&self.session).await?)
    }

    async fn values(&self, branch: &Branch, the: &str, of: &str) -> Result<Vec<Value>> {
        let of = Selector::new().of(of.parse()?).the(the.parse()?);
        let facts = branch.claims().select(of).to_owned().perform(&self.session);
        let facts: Vec<Fact> = facts.await?.try_collect().await?;
        Ok(facts.into_iter().map(|fact| fact.is).collect())
    }

    /// The body each rule `branch` stores is stored as.
    pub(super) async fn bodies(&self, branch: &Branch) -> Result<BTreeMap<Entity, Vec<u8>>> {
        let bodies = Selector::new().the(source_attr());
        let bodies = branch.claims().select(bodies).perform(&self.session);
        let bodies: Vec<FactView> = bodies.await?.try_collect().await?;
        let mut held = BTreeMap::new();
        for body in bodies {
            let body = body.to_owned()?;
            if let Value::Bytes(bytes) = body.is {
                held.insert(body.of, bytes.to_vec());
            }
        }
        Ok(held)
    }

    /// Why `branch` does not read each rule it lists as one it does not.
    pub(super) async fn invalid(&self, branch: &Branch) -> Result<Vec<(Entity, String)>> {
        let why = json!({ "the": "dialog.rule/invalid", "as": "text:" });
        let predicate = serde_json::from_value(json!({ "with": { "why": why } }))?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::<Any>::var("this"));
        terms.insert("why".into(), Term::var("why"));
        let rows = branch.select(ConceptQuery { predicate, terms });
        let rows = rows.perform(&self.session).try_vec().await?;
        rows.iter()
            .map(|row| Ok((row.get::<Entity>("this")?, row.get::<String>("why")?)))
            .collect()
    }

    /// What a read of the reference as one value gives.
    async fn read_one(&self, branch: &Branch, the: &str, of: &str) -> Result<Vec<Value>> {
        let out = json!({ "the": the, "as": "entity:", "cardinality": "one" });
        let predicate = serde_json::from_value(json!({ "with": { "out": out } }))?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::<Any>::constant(of.parse::<Entity>()?));
        terms.insert("out".into(), Term::var("out"));
        let rows = branch.select(ConceptQuery { predicate, terms });
        let rows = rows.perform(&self.session).try_vec().await?;
        rows.iter()
            .map(|row| Ok(Value::Entity(row.get::<Entity>("out")?)))
            .collect()
    }

    /// Asserts what `branch` holds of each cell.
    async fn holds(
        &self,
        branch: &Branch,
        cells: &[(&str, &str, &[&str])],
        when: &str,
    ) -> Result<()> {
        for (the, of, is) in cells {
            let is: Vec<Value> = is.iter().map(|is| text(is)).collect();
            let held = self.values(branch, the, of).await?;
            assert_eq!(held, is, "{the} of {of}, {when}");
        }
        Ok(())
    }

    /// Lands `facts` as a peer's data arrives.
    async fn land(
        &self,
        branch: &Branch,
        facts: &[(&str, &str, Value, Cardinality)],
    ) -> Result<()> {
        let mut changes = Changes::new();
        for (the, of, is, held) in facts {
            changes.associate(the.parse()?, of.parse()?, is.clone(), *held);
        }
        arrive(branch, &self.session, changes).await?;
        branch.refresh(&self.session).await?;
        Ok(())
    }

    /// Writes one text, as a person would.
    async fn writes(
        &self,
        branch: &Branch,
        the: &str,
        of: &str,
        is: &str,
    ) -> Result<(), CommitError> {
        let mut changes = Changes::new();
        let (the, of) = (the.parse()?, of.parse()?);
        changes.associate(the, of, text(is), Cardinality::One);
        let written = branch.transaction().assert(changes).commit().publish();
        written.perform(&self.session).await?;
        branch.refresh(&self.session).await?;
        Ok(())
    }

    /// Why each match the rules of `branch` set aside was.
    fn left(&self, branch: &Branch) -> Result<Vec<String>> {
        let said = Selector::new().the("dialog.rule/set-aside".parse()?);
        let said = branch.overlay().scan(&said).into_iter();
        let said = said.filter_map(|fact| match fact.is {
            Value::String(said) => Some(said),
            _ => None,
        });
        Ok(said.collect())
    }

    async fn migrate(&self, branch: &Branch) -> Result<Migrated> {
        let migrated = branch.migrate().perform(&self.session).await?;
        branch.refresh(&self.session).await?;
        Ok(migrated)
    }

    async fn pull(&self, branch: &Branch, from: &Branch) -> Result<()> {
        let pull = branch.pull(Download::MinimalRanges).from(from);
        pull.perform(&self.session).await?;
        branch.refresh(&self.session).await?;
        Ok(())
    }

    /// The migration an application makes: every rule of its old library goes,
    /// and `library` comes.
    async fn replace(&self, branch: &Branch, library: Vec<InductiveRule>) -> Result<Migrated> {
        let begun = branch.migration().perform(&self.session).await?;
        let Migration { batch, rules, .. } = begun.expect("the branch has a head");
        let mut transaction = batch.transaction();
        for rule in rules {
            transaction = transaction.retract(rule);
        }
        let batch = transaction.commit().perform(&self.session).await?;
        let mut transaction = batch.transaction();
        for rule in library {
            transaction = transaction.assert(rule);
        }
        let batch = transaction.commit().perform(&self.session).await?;
        let migrated = batch.migrate().perform(&self.session).await?;
        branch.refresh(&self.session).await?;
        Ok(migrated)
    }

    /// What the rule `of` is indexed by, which an uninstall takes.
    async fn indexes(&self, branch: &Branch, of: &Entity) -> Result<Vec<RuleFact>> {
        let facts = branch.claims().select(Selector::new().of(of.clone()));
        let facts = facts.to_owned().perform(&self.session).await?;
        let facts: Vec<Fact> = facts.try_collect().await?;
        let indexes = index_attrs();
        Ok(facts
            .into_iter()
            .filter(|fact| indexes.contains(&fact.the))
            .map(|Fact { the, of, is }| RuleFact { the, of, is })
            .collect())
    }

    /// What each rule `branch` stores is found by.
    async fn found(&self, branch: &Branch) -> Result<BTreeMap<Entity, Vec<String>>> {
        let mut found = BTreeMap::new();
        for rule in self.stored(branch).await? {
            let facts = self.indexes(branch, &rule).await?.into_iter();
            let mut facts: Vec<String> = facts
                .map(|fact| format!("{} {:?}", fact.the, fact.is))
                .collect();
            facts.sort();
            found.insert(rule, facts);
        }
        Ok(found)
    }

    /// The rules `branch` stores, by entity.
    async fn stored(&self, branch: &Branch) -> Result<Vec<Entity>> {
        let bodies = branch.claims().select(Selector::new().the(source_attr()));
        let bodies = bodies.to_owned().perform(&self.session).await?;
        let bodies: Vec<Fact> = bodies.try_collect().await?;
        let mut rules: Vec<Entity> = bodies.into_iter().map(|fact| fact.of).collect();
        rules.sort();
        rules.dedup();
        Ok(rules)
    }

    /// Why a read of `predicate` leaves out the rules it does.
    async fn missed(
        &self,
        branch: &Branch,
        predicate: ConceptDescriptor,
    ) -> Result<Vec<RuleError>> {
        let mut terms = Parameters::new();
        for name in ["this", "out"] {
            terms.insert(name.to_string(), Term::var(name));
        }
        let rows = branch.select(ConceptQuery { predicate, terms });
        let answered = rows.perform(&self.session);
        let report = answered.report().clone();
        answered.try_vec().await?;
        let entries = report.entries().into_iter();
        let missed = entries.filter_map(|entry| match entry {
            Entry::RuleSkipped { reason, .. } => Some(reason),
            _ => None,
        });
        Ok(missed.collect())
    }

    /// What `predicate` answers, sorted.
    async fn answers(
        &self,
        branch: &Branch,
        predicate: ConceptDescriptor,
    ) -> Result<Vec<(String, String)>> {
        let mut terms = Parameters::new();
        for name in ["this", "out"] {
            terms.insert(name.to_string(), Term::var(name));
        }
        let rows = branch.select(ConceptQuery { predicate, terms });
        let rows = rows.perform(&self.session).try_vec().await?;
        let mut said = Vec::new();
        for row in rows {
            let of: Entity = row.get("this")?;
            said.push((of.to_string(), row.get::<String>("out")?));
        }
        said.sort();
        Ok(said)
    }

    /// What `app.user/alias`, which a rule derives, answers.
    async fn aliases(&self, branch: &Branch) -> Result<usize> {
        let mut terms = Parameters::new();
        for name in ["this", "out"] {
            terms.insert(name.to_string(), Term::var(name));
        }
        let predicate = alias()?;
        let rows = branch.select(ConceptQuery { predicate, terms });
        Ok(rows.perform(&self.session).try_vec().await?.len())
    }
}

fn entity(is: &str) -> Value {
    Value::Entity(is.parse().expect("an entity"))
}

fn text(is: &str) -> Value {
    Value::String(is.into())
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The concept 0.5.0's `alias` rule concludes, as this release names it.
fn alias() -> Result<ConceptDescriptor> {
    let alias = json!({ "with": { "out": { "the": "app.user/alias", "as": "text:" } } });
    Ok(serde_json::from_value(alias)?)
}

/// The relation the rule derives that came with a device on 0.5.0 still.
fn seen(count: &str) -> Result<ConceptDescriptor> {
    counted("app.see/name", count)
}

/// `the`, read as `one` value or `many`, as 0.5.0 declared each relation.
fn counted(the: &str, count: &str) -> Result<ConceptDescriptor> {
    let field = json!({ "the": the, "as": "text:", "cardinality": count });
    Ok(serde_json::from_value(json!({ "with": { "out": field } }))?)
}

/// An effect that writes `writes` of whoever is named, its premise one fact, as
/// notation says it and as 0.5.0 could not store it. One that holds the
/// relation is left as it is, which also ends each match the effect acts on.
fn library() -> Result<Vec<InductiveRule>> {
    let rule = |writes: &str| -> Result<InductiveRule> {
        let rule: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": { "out": { "the": writes, "as": "text:" } } },
            "when": [{
                "assert": { "the": { "symbol:": "app.user/name" }, "cardinality": "one" },
                "where": { "of": var("this"), "is": var("out") }
            }],
            "unless": [{
                "assert": { "with": { "held": { "the": writes, "as": "text:" } } },
                "where": { "this": var("this") }
            }]
        }))?;
        Ok(rule.labeled(Label {
            trigger: Some("app.user/name".into()),
        })?)
    };
    Ok(vec![rule("app.out/label")?, rule("app.out/later")?])
}

/// What `main` of [`DEVICES`] holds once it is migrated: Ann was named, the
/// rules of 0.5.0 ran, and a person edited what they wrote. Bob came by a pull
/// 0.5.0 ran no rule over.
const KEPT: [(&str, &str, &[&str]); 4] = [
    ("app.out/label", "user:ann", &["Edited"]),
    ("app.out/later", "user:ann", &["Kept"]),
    ("app.out/label", "user:bob", &["Bob"]),
    ("app.out/later", "user:bob", &["Bob"]),
];

/// The rules an application writes anew take the place of those 0.5.0 stored:
/// they fire for the name no rule had run over, and for no other.
#[dialog_common::test]
async fn it_keeps_what_a_person_wrote_where_an_application_replaces_its_rules() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let head = main.revision().expect("a head");
    let library = library()?;
    let mut expected: Vec<Entity> = library.iter().map(InductiveRule::this).collect();
    expected.sort();

    let migrated = store.replace(&main, library).await?;
    assert_ne!(main.revision(), Some(head), "the head moved");
    assert_eq!(main.revision(), migrated.revision);
    assert_eq!(migrated.rules.reinstalled, vec![], "nothing was left");
    assert_eq!(store.stored(&main).await?, expected);
    store.holds(&main, &KEPT, "migrated").await?;

    store
        .writes(&main, "app.out/label", "user:bob", "Changed")
        .await?;
    store
        .writes(&main, "app.user/name", "user:cat", "Cat")
        .await?;
    store.holds(&main, &KEPT[..2], "after a commit").await?;
    let after: [(&str, &str, &[&str]); 2] = [
        ("app.out/label", "user:bob", &["Changed"]),
        ("app.out/label", "user:cat", &["Cat"]),
    ];
    store.holds(&main, &after, "after a commit").await
}

/// Rules an application does not withdraw are a person's own: converted, they
/// answer and fire as they did, and once for the name no rule had run over.
#[dialog_common::test]
async fn it_converts_the_rules_no_application_replaces() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    assert_eq!(store.aliases(&main).await?, 0, "inert until migrated");

    let migrated = store.migrate(&main).await?;
    assert_eq!(migrated.rules.reinstalled.len(), 5, "{migrated:?}");
    let mut now: Vec<Entity> = migrated
        .rules
        .reinstalled
        .iter()
        .map(|(_, to)| to.clone())
        .collect();
    now.sort();
    assert_eq!(store.stored(&main).await?, now);
    store.holds(&main, &KEPT, "migrated").await?;
    let mut nick: [(&str, &str, &[&str]); 1] = [("app.user/nick", "user:bob", &["Bobby"])];
    store
        .holds(&main, &nick, "the rule that withdraws takes back nothing")
        .await?;
    assert_eq!(store.aliases(&main).await?, 2, "what derives answers");

    store
        .writes(&main, "app.out/label", "user:bob", "Changed")
        .await?;
    let bob: [(&str, &str, &[&str]); 1] = [("app.out/label", "user:bob", &["Changed"])];
    store.holds(&main, &bob, "it ran once").await?;
    store.holds(&main, &nick, "it ran once").await?;
    store.holds(&main, &KEPT[..2], "after a commit").await?;

    // From then on they are as any rule: a fact written fires them.
    store
        .writes(&main, "app.user/name", "user:bob", "Rob")
        .await?;
    let bob: [(&str, &str, &[&str]); 1] = [("app.out/label", "user:bob", &["Rob"])];
    store.holds(&main, &bob, "named again").await?;
    // The rule that withdraws asks for a name, whichever it is: Bob had one, so
    // a new one lets nothing more hold. A nick written now does.
    store.holds(&main, &nick, "named again").await?;
    store
        .writes(&main, "app.user/nick", "user:bob", "Bobs")
        .await?;
    nick[0].2 = &[];
    store.holds(&main, &nick, "a nick after").await
}

/// A rule the migration converted is withdrawn as any rule is: it writes for
/// nobody named after, and the rules beside it go on. What it wrote stays.
#[dialog_common::test]
async fn it_withdraws_a_rule_it_converted() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    store.migrate(&main).await?;
    let mut labels = Vec::new();
    for body in store.bodies(&main).await?.values() {
        if let Ok(rule) = InductiveRule::decode(body)
            && typed(body)?.iter().any(|(the, _)| the == "app.out/label")
        {
            labels.push(rule);
        }
    }
    let [labels] = labels.as_slice() else {
        anyhow::bail!("one rule writes the label: {labels:?}");
    };
    let withdrawn = main.transaction().retract(labels.clone()).commit();
    withdrawn.publish().perform(&store.session).await?;
    main.refresh(&store.session).await?;
    store
        .writes(&main, "app.user/name", "user:cat", "Cat")
        .await?;
    let cat: [(&str, &str, &[&str]); 2] = [
        ("app.out/label", "user:cat", &[]),
        ("app.out/later", "user:cat", &["Cat"]),
    ];
    store.holds(&main, &cat, "withdrawn").await?;
    store.holds(&main, &KEPT, "withdrawn").await
}

/// Each relation the body `bytes` names, in its head and its premises at any
/// depth, with the type it is read or written as.
fn typed(bytes: &[u8]) -> Result<BTreeSet<(String, String)>> {
    fn gather(node: &Ipld, into: &mut BTreeSet<(String, String)>) {
        match node {
            Ipld::Map(map) => {
                let the = match map.get("the") {
                    Some(Ipld::List(relations)) => relations.first(),
                    the => the,
                };
                if let (Some(Ipld::String(the)), Some(kind)) = (the, map.get("as")) {
                    into.insert((the.clone(), format!("{kind:?}")));
                }
                map.values().for_each(|part| gather(part, into));
            }
            Ipld::List(parts) => parts.iter().for_each(|part| gather(part, into)),
            _ => {}
        }
    }
    let mut found = BTreeSet::new();
    gather(&serde_ipld_dagcbor::from_slice(bytes)?, &mut found);
    Ok(found)
}

/// A converted rule reads and writes each relation as the type it did: one that
/// lost the type of a read would let values of another through.
#[dialog_common::test]
async fn it_keeps_the_type_of_each_relation_a_rule_names() -> Result<()> {
    for packed in [DEVICES, COUNTED, RETURNED] {
        let store = Store::open(packed).await?;
        let main = store.branch("main").await?;
        let before = store.bodies(&main).await?;
        let migrated = store.migrate(&main).await?;
        let after = store.bodies(&main).await?;
        assert!(!migrated.rules.reinstalled.is_empty());
        for (from, to) in &migrated.rules.reinstalled {
            let was = typed(&before[from])?;
            assert!(!was.is_empty(), "{from} names a type");
            assert_eq!(typed(&after[to])?, was, "{from} to {to}");
        }
    }
    Ok(())
}

/// A rule uninstalled in the migration is not converted: it goes with its body,
/// which would be read as a rule to convert. One uninstalled after it keeps its
/// body, and a migration that runs again installs it no more than a read does.
#[dialog_common::test]
async fn it_installs_no_rule_that_was_uninstalled() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let begun = main.migration().perform(&store.session).await?;
    let Migration { batch, rules, .. } = begun.expect("the branch has a head");
    let taken = rules.first().expect("a rule").entity().clone();
    let indexes = store.indexes(&main, &taken).await?;
    assert!(!indexes.is_empty(), "0.5.0 indexed it");
    let mut transaction = batch.transaction();
    for fact in indexes {
        transaction = transaction.retract(fact);
    }
    let batch = transaction.commit().perform(&store.session).await?;
    let migrated = batch.migrate().perform(&store.session).await?.rules;
    main.refresh(&store.session).await?;
    assert_eq!(migrated.reinstalled.len(), rules.len() - 1);
    assert!(migrated.reinstalled.iter().all(|(from, _)| *from != taken));
    let mut now: Vec<Entity> = migrated.reinstalled.into_iter().map(|(_, to)| to).collect();
    now.sort();
    assert_eq!(store.stored(&main).await?, now, "its body went too");

    let gone = &now[0];
    let mut transaction = main.transaction();
    for fact in store.indexes(&main, gone).await? {
        transaction = transaction.retract(fact);
    }
    let written = transaction.commit().publish();
    written.perform(&store.session).await?;
    main.refresh(&store.session).await?;
    let again = store.migrate(&main).await?.rules;
    assert!(again.reinstalled.is_empty() && again.rewritten.is_empty());
    assert_eq!(store.stored(&main).await?, now, "its body stays");
    assert!(store.indexes(&main, gone).await?.is_empty());
    Ok(())
}

/// A view a person wrote over a concept a rule of 0.5.0 concludes names the
/// concept as this release does.
#[dialog_common::test]
async fn it_carries_a_persons_reference_to_a_concept() -> Result<()> {
    for by_the_application in [false, true] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        let before = store.values(&main, "view/over", "id:view").await?;
        let now = Value::Entity(alias()?.this());
        let [Value::Entity(was)] = &before[..] else {
            panic!("one concept: {before:?}");
        };
        assert_ne!(
            before.as_slice(),
            from_ref(&now),
            "0.5.0 named it another way"
        );

        if by_the_application {
            // It takes the rule away, so only the application can say what
            // the concept is called now.
            let begun = main.migration().perform(&store.session).await?;
            let Migration { batch, rules, .. } = begun.expect("a head");
            let mut transaction = batch.transaction();
            for rule in rules {
                transaction = transaction.retract(rule);
            }
            let batch = transaction.commit().perform(&store.session).await?;
            let batch = batch.rename(was.clone(), alias()?.this());
            batch.migrate().perform(&store.session).await?;
            main.refresh(&store.session).await?;
        } else {
            store.migrate(&main).await?;
        }
        let after = store.values(&main, "view/over", "id:view").await?;
        assert_eq!(
            after,
            [now],
            "said by the application: {by_the_application}"
        );
    }
    Ok(())
}

/// Until it is migrated a replica of 0.5.0 reads and pulls, and saves nothing.
#[dialog_common::test]
async fn it_refuses_a_commit_until_the_migration() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let head = main.revision();
    assert!(main.needs_migration(&store.session).await?);
    let refused = store
        .writes(&main, "app.user/name", "user:cat", "Cat")
        .await;
    assert!(
        matches!(refused, Err(CommitError::NeedsMigration(_))),
        "{refused:?}"
    );
    let stack = main.stack().perform(&store.session).await?;
    let mut changes = Changes::new();
    let (the, of) = ("app.user/name".parse()?, "user:cat".parse()?);
    changes.associate(the, of, text("Cat"), Cardinality::One);
    let written = stack.transaction().assert(changes).commit().publish();
    let refused = written.perform(&store.session).await;
    assert!(
        matches!(refused, Err(CommitError::NeedsMigration(_))),
        "through a stack: {refused:?}"
    );
    main.refresh(&store.session).await?;
    assert_eq!(main.revision(), head, "nothing is written");

    let other = store.branch("other").await?;
    store.pull(&main, &other).await?;
    let pulled: [(&str, &str, &[&str]); 1] = [("plain/note", "id:two", &["third"])];
    store.holds(&main, &pulled, "pulled").await?;
    assert!(
        main.needs_migration(&store.session).await?,
        "a pull is no migration"
    );
    store.migrate(&main).await?;
    assert!(!main.needs_migration(&store.session).await?);
    store
        .writes(&main, "app.user/name", "user:cat", "Cat")
        .await?;
    store.holds(&main, &KEPT, "after the pull").await
}

/// The process may end at any point: before the head moves nothing has
/// happened, and after it nothing runs again, whether or not the mark moved.
#[dialog_common::test]
async fn it_ends_the_same_wherever_the_process_ends() -> Result<()> {
    for ends in ["before the head moves", "before the mark moves", "after"] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        let head = main.revision();
        let cell = main.induction_cell();
        cell.resolve().perform(&store.session).await?;
        let mark = cell.content().expect("0.5.0 ran its rules");
        if ends == "before the head moves" {
            let begun = main.migration().perform(&store.session).await?;
            let batch = begun.expect("a head").batch;
            let mut changes = Changes::new();
            changes.associate(
                "a/b".parse()?,
                "id:lost".parse()?,
                text("lost"),
                Cardinality::One,
            );
            let staged = batch.transaction().assert(changes).commit();
            drop(staged.perform(&store.session).await?);
            main.refresh(&store.session).await?;
            assert_eq!(main.revision(), head, "{ends}");
            assert!(main.needs_migration(&store.session).await?, "{ends}");
        }
        store.migrate(&main).await?;
        if ends == "before the mark moves" {
            cell.resolve().perform(&store.session).await?;
            cell.publish(mark).perform(&store.session).await?;
        }
        // The replica as another process opens it.
        let main = store.branch("main").await?;
        assert!(!main.needs_migration(&store.session).await?, "{ends}");
        store
            .writes(&main, "app.out/label", "user:bob", "Changed")
            .await?;
        store.writes(&main, "plain/note", "id:one", "after").await?;
        store.holds(&main, &KEPT[..2], ends).await?;
        let bob: [(&str, &str, &[&str]); 1] = [("app.out/label", "user:bob", &["Changed"])];
        store.holds(&main, &bob, ends).await?;
        let head = main.revision();
        let again = store.migrate(&main).await?;
        assert!(again.is_empty(), "{ends}: {again:?}");
        assert_eq!(
            main.revision(),
            head,
            "{ends}: a second call writes nothing"
        );
    }
    Ok(())
}

/// Two devices that each hold the rules on 0.5.0 end with every rule found as
/// on a device that moved alone, by what it is triggered by and by what it
/// writes: whichever moves first, whether the other pulls the moved space before
/// it moves, whether the application replaces the rules, also those that came
/// moved already, and whichever syncs first. Each effect then runs on both, once
/// for what is written there.
#[dialog_common::test]
async fn it_leaves_every_rule_found_on_two_devices() -> Result<()> {
    let mut wrong = Vec::new();
    for replaces in [false, true] {
        let moves = async |store: &Store, branch: &Branch| match replaces {
            true => store.replace(branch, library()?).await,
            false => store.migrate(branch).await,
        };
        let control = Store::open(DEVICES).await?;
        let alone = control.branch("main").await?;
        moves(&control, &alone).await?;
        let alone = control.found(&alone).await?;
        assert!(alone.values().all(|facts| facts.len() > 1), "{alone:?}");
        for (first, second) in [("main", "other"), ("other", "main")] {
            for (pulls_first, second_syncs_first) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                let when = format!(
                    "{first} first, replaces {replaces}, pulls first {pulls_first}, \
                     the second syncs first {second_syncs_first}"
                );
                let store = Store::open(DEVICES).await?;
                let first = store.branch(first).await?;
                let second = store.branch(second).await?;
                moves(&store, &first).await?;
                if pulls_first {
                    store.pull(&second, &first).await?;
                }
                moves(&store, &second).await?;
                let turns = match second_syncs_first {
                    true => [(&second, &first), (&first, &second)],
                    false => [(&first, &second), (&second, &first)],
                };
                for (branch, from) in turns {
                    store.pull(branch, from).await?;
                }
                for (at, (branch, from)) in turns.into_iter().enumerate() {
                    for (name, device) in [("this", branch), ("that", from)] {
                        let found = store.found(device).await?;
                        if found != alone {
                            wrong.push(format!("{when}, {at} {name}: {found:?}"));
                        }
                    }
                    let of = format!("user:new{at}");
                    store.writes(branch, "app.user/name", &of, "New").await?;
                    let ran: [(&str, &str, &[&str]); 1] = [("app.out/label", &of, &["New"])];
                    store.holds(branch, &ran, &when).await?;
                    store.writes(branch, "app.out/label", &of, "Edited").await?;
                    store.writes(branch, "plain/note", "id:n", &of).await?;
                    let once: [(&str, &str, &[&str]); 1] = [("app.out/label", &of, &["Edited"])];
                    store.holds(branch, &once, &when).await?;
                    store.pull(from, branch).await?;
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Two devices migrate, or one migrates and the other pulls that first: both
/// end with one tree, and what a person wrote stands on both.
#[dialog_common::test]
async fn it_agrees_on_two_devices() -> Result<()> {
    for pulls_first in [false, true] {
        for replaces in [false, true] {
            let when = format!("pulls first: {pulls_first}, replaces: {replaces}");
            let store = Store::open(DEVICES).await?;
            let main = store.branch("main").await?;
            let other = store.branch("other").await?;
            for (at, branch) in [&main, &other].into_iter().enumerate() {
                if at == 1 && pulls_first {
                    store.pull(branch, &main).await?;
                    assert!(branch.needs_migration(&store.session).await?, "{when}");
                }
                match replaces {
                    true => store.replace(branch, library()?).await?,
                    false => store.migrate(branch).await?,
                };
                assert!(!branch.needs_migration(&store.session).await?, "{when}");
            }
            store.pull(&other, &main).await?;
            store
                .writes(&other, "plain/note", "id:three", "synced")
                .await?;
            store.pull(&main, &other).await?;
            let trees = [&main, &other].map(|branch| branch.revision().expect("a head").tree);
            assert_eq!(trees[0], trees[1], "{when}");
            store
                .writes(&main, "plain/note", "id:three", "after")
                .await?;
            store.holds(&main, &KEPT, &when).await?;
            store.holds(&other, &KEPT, &when).await?;
        }
    }
    Ok(())
}

/// A device still on 0.5.0 pushes after this one migrated and before it pushed:
/// what it brings is migrated by the same step, over what came since, and a
/// rule that waits for it is named by the read that misses it.
#[dialog_common::test]
async fn it_migrates_again_what_an_older_device_pushes() -> Result<()> {
    for replaces in [false, true] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        match replaces {
            true => store.replace(&main, library()?).await?,
            false => store.migrate(&main).await?,
        };
        store
            .writes(&main, "app.out/label", "user:bob", "Changed")
            .await?;

        // On 0.5.0 still, its library was changed there, one rule for another
        // and one more, and it names Dan and Eve.
        let late = store.branch("late").await?;
        store.pull(&main, &late).await?;
        let head = main.revision();
        assert!(main.needs_migration(&store.session).await?);
        let refused = store.writes(&main, "a/b", "id:one", "c").await;
        assert!(
            matches!(refused, Err(CommitError::NeedsMigration(_))),
            "{refused:?}"
        );
        main.refresh(&store.session).await?;
        assert_eq!(main.revision(), head, "nothing is written");
        // The replica as another process opens it.
        let main = store.branch("main").await?;
        assert!(main.needs_migration(&store.session).await?);
        let missed = store.missed(&main, seen("one")?).await?;
        let waits = |reason: &RuleError| matches!(reason, RuleError::Older { .. });
        assert!(missed.iter().any(waits), "a read says so: {missed:?}");

        match replaces {
            true => store.replace(&main, library()?).await?,
            false => store.migrate(&main).await?,
        };
        assert!(!main.needs_migration(&store.session).await?);
        assert_eq!(store.missed(&main, seen("one")?).await?, vec![]);
        // Eve came by a pull no rule had run over there either.
        let label: [(&str, &str, &[&str]); 4] = [
            ("app.out/label", "user:ann", &["Edited"]),
            ("app.out/label", "user:bob", &["Changed"]),
            ("app.out/label", "user:dan", &["Dan"]),
            ("app.out/label", "user:eve", &["Eve"]),
        ];
        store.holds(&main, &label, "migrated again").await?;
        let noted: &[&str] = if replaces { &[] } else { &["Eve"] };
        let noted: [(&str, &str, &[&str]); 1] = [("app.out/noted", "user:eve", noted)];
        store
            .holds(&main, &noted, "the rule that came with it")
            .await?;
        let again = store.migrate(&main).await?;
        assert!(again.is_empty(), "{again:?}");
    }
    Ok(())
}

/// Dialog's own records are written before the migration too, as a delegation
/// is where it is retained. The head is then one of this release, over rules
/// that wait, and the branch still says so: where the rules ran on the earlier
/// release and where they never did.
#[dialog_common::test]
async fn it_waits_for_the_migration_under_a_commit_of_its_own_records() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    for name in ["main", "new"] {
        let branch = store.branch(name).await?;
        if name == "new" {
            store.pull(&branch, &store.branch("other").await?).await?;
        }
        let record = Fact {
            the: "dialog.test/record".parse()?,
            of: "id:record".parse()?,
            is: Value::String("kept".into()),
        };
        let record = [Instruction::Assert(record, Cardinality::One)];
        let commit = branch.commit(stream::iter(record)).machinery();
        commit.perform(&store.session).await?;
        let again = store.branch(name).await?;
        for branch in [&branch, &again] {
            assert!(branch.needs_migration(&store.session).await?, "{name}");
            let refused = store.writes(branch, "a/b", "id:one", "c").await;
            assert!(
                matches!(refused, Err(CommitError::NeedsMigration(_))),
                "{name}: {refused:?}"
            );
        }
        let migrated = store.migrate(&again).await?;
        assert_eq!(migrated.rules.reinstalled.len(), 5, "{name}: {migrated:?}");
        assert!(!again.needs_migration(&store.session).await?, "{name}");
    }
    Ok(())
}

/// A live query says which rules wait for the migration, and says when none
/// does any more: also where the rules that moved add no row to it.
#[dialog_common::test]
async fn it_tells_a_live_query_when_its_rules_no_longer_wait() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let stack = main.stack().perform(&store.session).await?;
    let read = |of: &str| -> Result<ConceptQuery> {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::<Any>::constant(of.parse::<Entity>()?));
        terms.insert("out".into(), Term::var("out"));
        let predicate = alias()?;
        Ok(ConceptQuery { predicate, terms })
    };
    let mut ann = stack.subscribe(read("user:ann")?);
    let mut nobody = stack.subscribe(read("user:nobody")?);
    stack.settle(&store.session).await?;
    let waits = |missed: &Entry| {
        matches!(
            missed,
            Entry::RuleSkipped {
                reason: RuleError::Older { .. },
                ..
            }
        )
    };
    for reader in [&mut ann, &mut nobody] {
        let first = reader.poll();
        assert!(matches!(first.as_slice(), [first] if first.is_empty()));
        assert!(reader.report().iter().any(waits), "{:?}", reader.report());
    }

    store.migrate(&main).await?;
    stack.schedule_poll();
    assert_eq!(stack.settle(&store.session).await?, 2);
    for (reader, rows) in [(&mut ann, 1), (&mut nobody, 0)] {
        let told = reader.poll();
        let [told] = told.as_slice() else {
            panic!("told once: {}", told.len());
        };
        assert_eq!((told.asserted.len(), told.retracted.len()), (rows, 0));
        assert!(!reader.report().iter().any(waits), "{:?}", reader.report());
    }

    // Nothing moved since, so nothing is told.
    stack.schedule_poll();
    assert_eq!(stack.settle(&store.session).await?, 0);
    Ok(())
}

/// 0.5.0 said of a relation how many values it has, and a rule read, derived
/// and wrote it as it said. A converted rule goes on doing so: each relation
/// answers what 0.5.0 answered, a value that is one of several included.
#[dialog_common::test]
async fn it_reads_one_value_or_every_one_as_the_rule_did() -> Result<()> {
    let store = Store::open(COUNTED).await?;
    let main = store.branch("main").await?;
    let migrated = store.migrate(&main).await?;
    assert_eq!(migrated.rules.reinstalled.len(), 5, "{migrated:?}");

    let every: &[(&str, &str)] = &[
        ("user:ann", "amber"),
        ("user:ann", "blue"),
        ("user:ann", "red"),
        ("user:bob", "gold"),
        ("user:bob", "green"),
    ];
    let last: &[(&str, &str)] = &[("user:ann", "amber"), ("user:bob", "green")];
    let names: &[(&str, &str)] = &[("user:ann", "Anna"), ("user:bob", "Bob")];
    // What 0.5.0 answered on this branch, and for `out/`, which it had not
    // written for what the last pull brought, what its rules read.
    let answered = [
        ("app.user/tag", "many", every),
        ("app.user/tag", "one", last),
        ("app.see/tag", "many", every),
        ("app.see/last", "one", last),
        ("app.out/tag", "many", every),
        ("app.out/last", "one", last),
        ("app.user/name", "one", names),
        ("app.see/name", "one", names),
    ];
    for (the, count, expected) in answered {
        let rows = store.answers(&main, counted(the, count)?).await?;
        let rows: Vec<(&str, &str)> = rows.iter().map(|(of, is)| (&**of, &**is)).collect();
        assert_eq!(rows, expected, "{the} as {count}");
    }

    // And for what is written from now on.
    for tag in ["old", "new"] {
        let mut tags = Changes::new();
        let (the, of) = ("app.user/tag".parse()?, "user:cat".parse()?);
        tags.associate(the, of, text(tag), Cardinality::Many);
        let written = main.transaction().assert(tags).commit();
        written.publish().perform(&store.session).await?;
        main.refresh(&store.session).await?;
    }
    for (the, count, expected) in [
        ("app.out/tag", "many", &["new", "old"][..]),
        ("app.see/tag", "many", &["new", "old"]),
        ("app.out/last", "one", &["new"]),
        ("app.see/last", "one", &["new"]),
    ] {
        let rows = store.answers(&main, counted(the, count)?).await?;
        let cat = rows.iter().filter(|(of, _)| of == "user:cat");
        let cat: Vec<&str> = cat.map(|(_, is)| &**is).collect();
        assert_eq!(cat, expected, "{the} as {count}");
    }
    Ok(())
}

/// A push is refused until the migration, as a commit is, so a head of this
/// release that reaches a peer holds no rule that waits.
#[dialog_common::test]
async fn it_refuses_a_push_until_the_migration() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let shared = store.branch("shared").await?;
    let refused = main.push().to(&shared).perform(&store.session).await;
    assert!(
        matches!(refused, Err(PushError::NeedsMigration { .. })),
        "{refused:?}"
    );
    shared.refresh(&store.session).await?;
    assert_eq!(shared.revision(), None, "nothing is pushed");

    Ok(())
}

/// Replication of a branch, or of a stack over it, goes on pulling until the
/// migration, says once that a push waits for it, and pushes after it.
#[dialog_common::test]
async fn it_replicates_once_migrated_and_says_so_once() -> Result<()> {
    for stacked in [false, true] {
        replicates_once_migrated(stacked).await?;
    }
    Ok(())
}

async fn replicates_once_migrated(stacked: bool) -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    // It holds nothing `main` has not pulled, so there is only a push to do.
    let shared = store.branch("third").await?;
    let held = shared.revision();
    main.set_upstream(&shared).perform(&store.session).await?;
    let (tick, ticks) = unbounded_channel::<()>();
    // A tick is asked for once the step of the one before is taken.
    let (ask, mut asked) = unbounded_channel::<()>();
    let ticks = stream::unfold((ticks, ask), |(mut ticks, ask)| async move {
        ask.send(()).ok()?;
        ticks.recv().await.map(|tick| (tick, (ticks, ask)))
    });
    let stack = main.stack().perform(&store.session).await?;
    let mut done = match stacked {
        false => {
            let every = main.replicate(Download::MinimalRanges).every(ticks);
            every.perform(&store.session).boxed_local()
        }
        true => {
            let every = stack.replicate(Download::MinimalRanges).every(ticks);
            every.perform(&store.session).boxed_local()
        }
    };
    for _ in 0..3 {
        tick.send(())?;
    }
    let told = done.next().await;
    assert!(
        matches!(
            told,
            Some(Err(ReplicateError::Push(PushError::NeedsMigration { .. })))
        ),
        "{told:?}"
    );
    // Nothing more is told, however often the host ticks.
    let taken = async {
        for _ in 0..4 {
            asked.recv().await;
        }
    };
    if let Either::Left((said, _)) = select(done.next(), Box::pin(taken)).await {
        panic!("{said:?}");
    }
    shared.refresh(&store.session).await?;
    assert_eq!(shared.revision(), held, "nothing is pushed");
    store.migrate(&main).await?;
    tick.send(())?;
    let pushed = done.next().await;
    assert!(
        matches!(&pushed, Some(Ok(Replicated::Pushed(head))) if Some(head) == main.revision().as_ref()),
        "{pushed:?}"
    );
    shared.refresh(&store.session).await?;
    assert_eq!(shared.revision(), main.revision());

    // What a device on 0.5.0 wrote since makes it wait again, and is told again.
    store.pull(&main, &store.branch("late").await?).await?;
    tick.send(())?;
    let told = done.next().await;
    // A stack has the pull to record in a commit of its own, which waits first.
    let waits = match &told {
        Some(Err(ReplicateError::Push(PushError::NeedsMigration { .. }))) => true,
        Some(Err(ReplicateError::Commit(CommitError::NeedsMigration(_)))) => stacked,
        _ => false,
    };
    assert!(waits, "stacked: {stacked}: {told:?}");
    Ok(())
}

/// A peer may write a head of this release with rules of an earlier one in it
/// all the same. It brings no migration back: they wait, a read says so, and a
/// commit goes on. A migration called by hand converts them, once.
#[dialog_common::test]
async fn it_commits_beside_older_rules_in_a_head_of_this_release() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let old = store.branch("main").await?;
    let mut rules = Changes::new();
    for of in store.stored(&old).await? {
        let facts = old.claims().select(Selector::new().of(of));
        let facts = facts.to_owned().perform(&store.session).await?;
        let facts: Vec<Fact> = facts.try_collect().await?;
        for fact in facts {
            rules.associate(fact.the, fact.of, fact.is, Cardinality::Many);
        }
    }
    let peer = store.branch("peer").await?;
    arrive(&peer, &store.session, rules).await?;
    peer.refresh(&store.session).await?;

    let mine = store.branch("mine").await?;
    store
        .writes(&mine, "app.user/name", "user:ann", "Ann")
        .await?;
    for _ in 0..2 {
        store.pull(&mine, &peer).await?;
        assert!(!mine.needs_migration(&store.session).await?);
        store
            .writes(&mine, "app.user/name", "user:cat", "Cat")
            .await?;
    }
    let waits = |reason: &RuleError| matches!(reason, RuleError::Older { .. });
    let missed = store.missed(&mine, alias()?).await?;
    assert!(missed.iter().any(waits), "a read says so: {missed:?}");
    let cat: [(&str, &str, &[&str]); 1] = [("app.out/label", "user:cat", &[])];
    store.holds(&mine, &cat, "the rules wait").await?;

    let migrated = store.migrate(&mine).await?;
    assert_eq!(migrated.rules.reinstalled.len(), 5, "{migrated:?}");
    assert_eq!(store.missed(&mine, alias()?).await?, vec![]);
    store
        .writes(&mine, "app.user/name", "user:eve", "Eve")
        .await?;
    let eve: [(&str, &str, &[&str]); 1] = [("app.out/label", "user:eve", &["Eve"])];
    store.holds(&mine, &eve, "converted, they fire").await?;
    let again = store.migrate(&mine).await?;
    assert!(again.is_empty(), "{again:?}");
    Ok(())
}

/// A device that joins a migrated space has nothing to migrate.
#[dialog_common::test]
async fn it_asks_no_migration_of_a_device_that_joins_after() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    store.replace(&main, library()?).await?;
    let joined = store.branch("joined").await?;
    store.pull(&joined, &main).await?;
    assert!(!joined.needs_migration(&store.session).await?);
    store
        .writes(&joined, "app.user/name", "user:cat", "Cat")
        .await?;
    let cat: [(&str, &str, &[&str]); 1] = [("app.out/label", "user:cat", &["Cat"])];
    store.holds(&joined, &cat, "joined").await
}

/// Rules 0.5.0 stored in a durable layer are reported by the layer and what
/// each concludes, and stay there. No live query is told to look at the layer.
#[dialog_common::test]
async fn it_reports_the_rules_of_a_layer() -> Result<()> {
    let store = Store::open(LAYERED).await?;
    let main = store.branch("main").await?;
    let migrated = store.migrate(&main).await?;
    let [notes] = &migrated.layers[..] else {
        panic!("one layer: {:?}", migrated.layers);
    };
    assert_eq!(notes.layer, "memory:notes".parse::<Entity>()?);
    let rules = notes.rules.clone().expect("the layer reads");
    let mut concludes: Vec<String> = rules
        .iter()
        .flat_map(|rule| rule.concludes().iter().map(ToString::to_string))
        .collect();
    concludes.sort();
    assert_eq!(concludes, ["app.out/label", "app.user/alias"]);
    // It wrote no rule there, so nothing says that one changed.
    let said = |the: &'static str| store.values(&main, the, "memory:notes");
    assert_eq!(said("dialog.branch/revision").await?.len(), 1);
    assert_eq!(said("dialog.branch/rules").await?, []);

    store
        .writes(&main, "app.user/name", "user:cat", "Cat")
        .await?;
    let later: [(&str, &str, &[&str]); 1] = [("app.out/later", "user:cat", &["Cat"])];
    store
        .holds(&main, &later, "the branch's own rule was converted")
        .await
}

/// A rule of a person's own that derives is read by what it was, whichever
/// release wrote it.
#[dialog_common::test]
async fn it_answers_a_derived_relation_as_a_rule_installed_here_does() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    store.migrate(&main).await?;
    let rows = store.aliases(&main).await?;
    let same: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": { "out": { "the": "app.user/alias", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "name": { "the": "app.user/name", "as": "text:" } } },
            "where": { "this": var("this"), "name": var("out") }
        }]
    }))?;
    let stored = store.stored(&main).await?;
    assert!(stored.contains(&same.this()), "the rule itself: {stored:?}");
    let install = main.transaction().assert(same).commit().publish();
    install.perform(&store.session).await?;
    main.refresh(&store.session).await?;
    assert_eq!(
        store.stored(&main).await?,
        stored,
        "installed again, it is held"
    );
    assert_eq!(store.aliases(&main).await?, rows);
    store.holds(&main, &KEPT, "installed again").await
}

/// A replica on whose head 0.5.0 never ran a rule merges a migrated head. The
/// rules 0.5.0 stored wait in it still, so it is refused a commit until it
/// migrates, and then every rule fires.
#[dialog_common::test]
async fn it_migrates_what_a_migrated_head_was_merged_into() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let late = store.branch("late").await?;
    let new = store.branch("new").await?;
    let head = late.revision().expect("a head");
    new.reset(head).perform(&store.session).await?;
    new.refresh(&store.session).await?;
    assert!(new.needs_migration(&store.session).await?);
    store.migrate(&main).await?;
    store.pull(&new, &main).await?;
    assert_ne!(new.revision(), main.revision(), "it merged");
    assert!(new.needs_migration(&store.session).await?);
    let missed = store.missed(&new, seen("one")?).await?;
    assert!(
        matches!(missed.as_slice(), [RuleError::Older { .. }]),
        "{missed:?}"
    );
    let mut changes = Changes::new();
    let (the, of) = ("app.user/name".parse()?, "user:cat".parse()?);
    changes.associate(the, of, text("Cat"), Cardinality::One);
    let refused = new.transaction().assert(changes).commit().publish();
    let refused = refused.perform(&store.session).await;
    assert!(
        matches!(refused, Err(CommitError::NeedsMigration(_))),
        "{refused:?}"
    );

    store.migrate(&new).await?;
    assert!(!new.needs_migration(&store.session).await?);
    assert!(store.missed(&new, seen("one")?).await?.is_empty());
    store
        .writes(&new, "app.user/name", "user:cat", "Cat")
        .await?;
    let cat = [("app.out/noted", "user:cat", ["Cat"].as_slice())];
    store.holds(&new, &cat, "once migrated").await
}

/// A cell declared to hold many values held one 0.5.0 ran its rules over, and one came since.
/// The migration carries the first to its new name, and a rule fires for the
/// second alone, as it does where nothing in the cell is carried.
#[dialog_common::test]
async fn it_fires_for_what_came_beside_a_name_it_carries() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let was = store.values(&main, "view/over", "id:view").await?;
    let came = entity("late:one");
    let late = ("view/over", "id:view", came.clone(), Cardinality::Many);
    store.land(&main, &[late]).await?;
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "out": {
            "the": "app.saw/over", "as": "entity:", "cardinality": "many"
        } } },
        "when": [{
            "assert": { "the": { "symbol:": "view/over" }, "cardinality": "many" },
            "where": { "of": var("this"), "is": var("out") }
        }],
        "unless": [{
            "assert": { "the": { "symbol:": "app.saw/over" }, "cardinality": "many" },
            "where": { "of": var("this"), "is": { "?": {} } }
        }]
    }))?;
    let rule = rule.labeled(Label {
        trigger: Some("view/over".into()),
    })?;
    let begun = main.migration().perform(&store.session).await?;
    let batch = begun.expect("the branch has a head").batch;
    let many: AttributeDescriptor = serde_json::from_value(json!({
        "the": "view/over", "as": "entity:", "cardinality": "many"
    }))?;
    let installed = batch.transaction().assert(rule).declare(&many)?.commit();
    let batch = installed.perform(&store.session).await?;
    batch.migrate().perform(&store.session).await?;
    main.refresh(&store.session).await?;
    let held = store.values(&main, "view/over", "id:view").await?;
    assert!(held.contains(&came), "{held:?}");
    assert!(!held.contains(&was[0]), "it is carried: {held:?}");
    let saw = store.values(&main, "app.saw/over", "id:view").await?;
    assert_eq!(saw, [came]);
    Ok(())
}

/// A page's parameter is an application's to write, though its name begins with
/// `dialog.`: one that names a concept is carried as a view's reference is.
#[dialog_common::test]
async fn it_carries_the_name_a_page_parameter_holds() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let was = store.values(&main, "view/over", "id:view").await?;
    let parameter = "dialog.site.param/over";
    let held = (parameter, "id:view", was[0].clone(), Cardinality::One);
    store.land(&main, &[held]).await?;
    store.migrate(&main).await?;
    let carried = store.values(&main, "view/over", "id:view").await?;
    assert_ne!(carried, was);
    assert_eq!(store.values(&main, parameter, "id:view").await?, carried);
    Ok(())
}

/// A device that pulls before it migrates brings back no rule another device
/// withdrew, and its migration writes over no edit that came with the pull: a
/// reference that an edit stands over is left as it is.
#[dialog_common::test]
async fn it_keeps_what_came_with_the_pull_before_it() -> Result<()> {
    // The device that joined another later: with writes of its own, or none.
    for more in [0, 4] {
        let store = Store::open(DEVICES).await?;
        let (main, other) = (store.branch("main").await?, store.branch("other").await?);
        for at in 0..more {
            let note = format!("id:m{at}");
            let one = Cardinality::One;
            store
                .land(&other, &[("plain/note", &note, text("m"), one)])
                .await?;
        }
        store.replace(&main, library()?).await?;
        let mut edit = Changes::new();
        let (the, of) = ("view/over".parse()?, "id:view".parse()?);
        edit.associate(the, of, entity("mine:after"), Cardinality::One);
        let edit = main.transaction().assert(edit).commit().publish();
        edit.perform(&store.session).await?;
        main.refresh(&store.session).await?;
        let rules = store.stored(&main).await?;

        store.pull(&other, &main).await?;
        store.migrate(&other).await?;
        store.pull(&main, &other).await?;
        for branch in [&main, &other] {
            assert_eq!(
                store.stored(branch).await?,
                rules,
                "{more}: no rule is back"
            );
            let read = store.read_one(branch, "view/over", "id:view").await?;
            assert_eq!(read, [entity("mine:after")], "{more}: the edit stands");
        }
    }
    Ok(())
}

/// An edit another device made on 0.5.0, beside the reference a migration
/// carries, stands on both once they pull before they migrate.
#[dialog_common::test]
async fn it_carries_no_reference_over_an_edit_that_came() -> Result<()> {
    for edits in [1, 3] {
        let store = Store::open(DEVICES).await?;
        let (main, other) = (store.branch("main").await?, store.branch("other").await?);
        store.pull(&other, &main).await?;
        for at in 0..edits {
            let mine = entity(&format!("mine:{at}"));
            let one = Cardinality::One;
            store
                .land(&other, &[("view/over", "id:view", mine, one)])
                .await?;
        }
        let mine = [entity(&format!("mine:{}", edits - 1))];
        store.migrate(&other).await?;
        store.pull(&main, &other).await?;
        store.migrate(&main).await?;
        store.pull(&other, &main).await?;
        for branch in [&main, &other] {
            let read = store.read_one(branch, "view/over", "id:view").await?;
            assert_eq!(read, mine, "{edits} edits");
        }
    }
    Ok(())
}

/// 0.5.0 copies a head without its format field. One that says a migration is
/// due still says so to the replica that takes it, which migrates and saves.
#[dialog_common::test]
async fn it_waits_under_a_head_an_older_release_copied() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let (main, other) = (store.branch("main").await?, store.branch("other").await?);
    store
        .land(
            &other,
            &[("plain/note", "id:o", text("o"), Cardinality::One)],
        )
        .await?;
    store.pull(&other, &main).await?;
    let head = other.revision().expect("a head");
    let stripped = Revision {
        format: Fields::default(),
        ..head.clone()
    };
    assert_ne!(stripped, head, "a field was left out");
    assert!(stripped.verify().is_err(), "the signature covers it");
    assert!(head.format.await_migration(), "{head:?}");

    let copy = store.branch("copy").await?;
    copy.reset(stripped).perform(&store.session).await?;
    let taker = store.branch("taker").await?;
    store.pull(&taker, &copy).await?;
    assert_eq!(taker.revision(), Some(head));
    let refused = store.writes(&taker, "plain/note", "id:x", "y").await;
    assert!(
        matches!(&refused, Err(CommitError::NeedsMigration(_))),
        "{refused:?}"
    );
    store.migrate(&taker).await?;
    store.holds(&taker, &KEPT[..2], "migrated").await?;
    store
        .writes(&taker, "plain/note", "id:x", "y")
        .await
        .map_err(Into::into)
}

/// 0.5.0 opened a replica again that this release had migrated and written a
/// rule, a list and a map into, and added a rule and a name. It is told not to
/// be, but its head says nothing of what is in it. The next migration converts
/// the one rule that came, leaves all else as it is, and the replica saves and
/// syncs.
///
/// 0.5.0 cannot read the rules of this release and marks what it commits as run
/// over by all, so they do not fire for the name it wrote.
#[dialog_common::test]
async fn it_migrates_what_was_added_by_the_release_before_to_a_migrated_store() -> Result<()> {
    let store = Store::open(RETURNED).await?;
    let main = store.branch("main").await?;
    assert!(main.needs_migration(&store.session).await?);
    let head = main.revision();
    let refused = store.writes(&main, "a/b", "id:one", "c").await;
    assert!(
        matches!(refused, Err(CommitError::NeedsMigration(_))),
        "{refused:?}"
    );
    main.refresh(&store.session).await?;
    assert_eq!(main.revision(), head, "nothing is written");

    let list = Composite::list([text("a"), text("b")])?;
    let map = Composite::map([(text("k"), text("v"))])?;
    let kept = [("app.kept/list", list), ("app.kept/map", map)];
    let stored = store.stored(&main).await?;
    let migrated = store.migrate(&main).await?;
    let [(older, newer)] = &migrated.rules.reinstalled[..] else {
        panic!("one rule came: {:?}", migrated.rules);
    };
    let mut expected: Vec<Entity> = stored.into_iter().filter(|rule| rule != older).collect();
    expected.push(newer.clone());
    expected.sort();
    assert_eq!(store.stored(&main).await?, expected, "the others are left");
    assert!(migrated.rules.rewritten.is_empty(), "{:?}", migrated.rules);
    for (the, is) in kept {
        let held = store.values(&main, the, "id:one").await?;
        assert_eq!(held, [Value::Composite(is)], "{the}");
    }
    let cells: [(&str, &str, &[&str]); 6] = [
        ("app.out/label", "user:ann", &["Ann"]),
        ("app.out/label", "user:bob", &[]),
        ("app.out/later", "user:ann", &["Ann"]),
        ("app.out/later", "user:bob", &[]),
        ("app.out/noted", "user:ann", &["Ann"]),
        ("app.out/noted", "user:bob", &["Bob"]),
    ];
    store.holds(&main, &cells, "migrated again").await?;
    let again = store.migrate(&main).await?;
    assert!(again.is_empty(), "{again:?}");

    // Every rule fires for what is saved now, and it reaches another branch.
    store
        .writes(&main, "app.user/name", "user:cat", "Cat")
        .await?;
    let shared = store.branch("shared").await?;
    main.push().to(&shared).perform(&store.session).await?;
    let joined = store.branch("joined").await?;
    store.pull(&joined, &shared).await?;
    let cells = ["label", "later", "noted"].map(|name| format!("app.out/{name}"));
    let cells = cells
        .each_ref()
        .map(|the| (&the[..], "user:cat", &["Cat"][..]));
    store.holds(&joined, &cells, "synced").await?;
    assert!(!joined.needs_migration(&store.session).await?);
    Ok(())
}

/// A rule fires in the migration for a name 0.5.0 had pulled and run no rule
/// over. It undoes nothing that was done after that name: neither an edit that
/// came from a device which migrated first, nor what the application writes in
/// the migration itself. A rule of 0.5.0's own is held to it by the migration,
/// and one the application writes says so in an `unless`.
#[dialog_common::test]
async fn it_undoes_nothing_done_after_what_it_fires_for() -> Result<()> {
    let edited: [(&str, &str, &[&str]); 2] = [
        ("app.out/label", "user:bob", &["Changed"]),
        ("app.out/later", "user:bob", &["Bob"]),
    ];
    for replaces in [false, true] {
        let when = format!("replaces: {replaces}");
        let store = Store::open(DEVICES).await?;
        let (main, other) = (store.branch("main").await?, store.branch("other").await?);
        store.pull(&other, &main).await?;
        match replaces {
            true => store.replace(&other, library()?).await?,
            false => store.migrate(&other).await?,
        };
        store
            .writes(&other, "app.out/label", "user:bob", "Changed")
            .await?;
        // One device after the other migrates, each with what the last left.
        let mut from = other.clone();
        for name in ["main", "fourth"] {
            let next = store.branch(name).await?;
            store.pull(&next, &from).await?;
            match replaces {
                true => store.replace(&next, library()?).await?,
                false => store.migrate(&next).await?,
            };
            store
                .holds(&next, &edited, &format!("{name}, {when}"))
                .await?;
            from = next;
        }
        for branch in [&main, &other] {
            branch.refresh(&store.session).await?;
            store.pull(branch, &from).await?;
            store.holds(branch, &edited, &when).await?;
            store.writes(branch, "plain/note", "id:x", "y").await?;
            store.holds(branch, &edited, &when).await?;
        }
    }

    // On a device still on 0.5.0 the rule wrote the label and a person changed
    // it, so the edit comes with no rule of this release. `third` holds no rule
    // at all until the migration brings one.
    for name in ["main", "third"] {
        let store = Store::open(DEVICES).await?;
        let branch = store.branch(name).await?;
        for (the, is) in [
            ("app.user/name", "Fay"),
            ("app.out/label", "Fay"),
            ("app.out/label", "Changed"),
        ] {
            let one = Cardinality::One;
            store
                .land(&branch, &[(the, "user:fay", text(is), one)])
                .await?;
        }
        store.replace(&branch, library()?).await?;
        let edited: [(&str, &str, &[&str]); 2] = [
            ("app.out/label", "user:fay", &["Changed"]),
            ("app.out/later", "user:fay", &["Fay"]),
        ];
        store.holds(&branch, &edited, name).await?;
    }

    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let begun = main.migration().perform(&store.session).await?;
    let Migration { batch, rules, .. } = begun.expect("the branch has a head");
    let mut wrote = Changes::new();
    let (the, of) = ("app.out/label".parse()?, "user:bob".parse()?);
    wrote.associate(the, of, text("Changed"), Cardinality::One);
    let written = batch.transaction().assert(wrote).commit();
    let batch = written.perform(&store.session).await?;
    let mut transaction = batch.transaction();
    for rule in rules {
        transaction = transaction.retract(rule);
    }
    for rule in library()? {
        transaction = transaction.assert(rule);
    }
    let batch = transaction.commit().perform(&store.session).await?;
    batch.migrate().perform(&store.session).await?;
    main.refresh(&store.session).await?;
    store.holds(&main, &edited, "written in it").await
}

/// A match of a rule of 0.5.0's that the migration leaves is reported, with the
/// cell that holds a value, and comes back in no commit. The fact and the edit
/// came in one pull, which is where 0.5.0 itself writes over the edit. A fact
/// written later fires the rule.
#[dialog_common::test]
async fn it_leaves_and_reports_what_it_would_undo() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let one = Cardinality::One;
    store
        .land(&main, &[("app.out/label", "user:bob", text("Edited"), one)])
        .await?;
    let migrated = store.migrate(&main).await?;
    let mut bob: [(&str, &str, &[&str]); 2] = [
        ("app.out/label", "user:bob", &["Edited"]),
        ("app.out/later", "user:bob", &["Bob"]),
    ];
    store.holds(&main, &bob, "migrated").await?;
    let mut said = store.left(&main)?;
    said.sort();
    let mut told: Vec<String> = Vec::new();
    for aside in &migrated.set_aside {
        assert!(!aside.installed, "the application brought none: {aside:?}");
        told.push(aside.reason.clone());
    }
    told.sort();
    assert_eq!(told, said, "the application is told what the branch says");
    let of_label = |said: &&String| said.contains("app.out/label of user:bob");
    assert_eq!(said.iter().filter(of_label).count(), 1, "{said:?}");
    let of_later = |said: &&String| said.contains("app.out/later");
    assert_eq!(said.iter().filter(of_later).count(), 0, "{said:?}");

    for at in ["one", "two"] {
        store.writes(&main, "plain/note", "id:x", at).await?;
        store.holds(&main, &bob, at).await?;
    }
    store
        .writes(&main, "app.user/name", "user:bob", "Rob")
        .await?;
    bob[0].2 = &["Rob"];
    bob[1].2 = &["Rob"];
    store.holds(&main, &bob, "named again").await
}

/// An effect the application installs in the migration with nothing that ends
/// it does not stop the migration: what it wrote for the name that had arrived
/// is left out, as in every commit after, and the application is told that the
/// effect is its own. One with an `unless` is not named.
#[dialog_common::test]
async fn it_tells_an_application_which_of_its_effects_has_no_end() -> Result<()> {
    let endless: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "out": { "the": "app.out/endless", "as": "text:" } } },
        "when": [{
            "assert": { "the": { "symbol:": "app.user/name" }, "cardinality": "one" },
            "where": { "of": var("this"), "is": var("out") }
        }]
    }))?;
    let endless = endless.labeled(Label {
        trigger: Some("app.user/name".into()),
    })?;
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    // One rule of 0.5.0's stays, and leaves an edit alone.
    let one = Cardinality::One;
    store
        .land(&main, &[("app.out/label", "user:bob", text("Edited"), one)])
        .await?;
    let begun = main.migration().perform(&store.session).await?;
    let mut transaction = begun.expect("the branch has a head").batch.transaction();
    for rule in library()?.into_iter().chain([endless.clone()]) {
        transaction = transaction.assert(rule);
    }
    let batch = transaction.commit().perform(&store.session).await?;
    let migrated = batch.migrate().perform(&store.session).await?;
    main.refresh(&store.session).await?;

    let aside = &migrated.set_aside;
    let own: Vec<_> = aside.iter().filter(|aside| aside.installed).collect();
    assert_eq!(own.len(), 1, "{aside:?}");
    assert_eq!(own[0].rule, endless.this());
    assert!(own[0].reason.contains("has no end"), "{own:?}");
    assert!(aside[0].installed, "its own first: {aside:?}");
    assert!(aside.len() > 1, "the edit was left: {aside:?}");

    let mut cells: [(&str, &str, &[&str]); 2] = [
        ("app.out/endless", "user:bob", &[]),
        ("app.out/later", "user:bob", &["Bob"]),
    ];
    store.holds(&main, &cells, "migrated").await?;
    store
        .writes(&main, "app.user/name", "user:cat", "Cat")
        .await?;
    cells[0].1 = "user:cat";
    cells[1] = ("app.out/later", "user:cat", &["Cat"]);
    store.holds(&main, &cells, "a later commit").await?;
    let said = store.left(&main)?;
    assert!(
        said.iter().any(|said| said.contains("has no end")),
        "{said:?}"
    );
    Ok(())
}

/// An effect of 0.5.0's that reads what a rule derives writes for the name no
/// rule had run over, Bob's, and for no other: Ann's echo stays as a person
/// left it, edited or taken back. 0.5.0 wrote it again at any commit. A cell
/// that holds nothing hides nothing from the migration, so what keeps it empty
/// is that the match held before what arrived.
#[dialog_common::test]
async fn it_writes_by_an_effect_over_a_derived_relation_for_what_came_alone() -> Result<()> {
    for (takes_back, ann) in [(false, &["Mine"][..]), (true, &[])] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        if takes_back {
            let mut takes = Changes::new();
            let (the, of) = ("app.out/echo".parse()?, "user:ann".parse()?);
            takes.dissociate(the, of, text("Mine"));
            arrive(&main, &store.session, takes).await?;
            main.refresh(&store.session).await?;
        }
        store.migrate(&main).await?;
        let echoes = [
            ("app.out/echo", "user:ann", ann),
            ("app.out/echo", "user:bob", &["Bob"]),
        ];
        store
            .holds(
                &main,
                &echoes,
                &format!("migrated, taken back: {takes_back}"),
            )
            .await?;
        store.writes(&main, "plain/note", "id:x", "y").await?;
        store
            .holds(&main, &echoes, &format!("after, taken back: {takes_back}"))
            .await?;
    }
    Ok(())
}

/// A rule with no trigger that goes on matching what it wrote is refused where
/// its author installs it, and stops no migration: neither one 0.5.0 stored,
/// nor one the application writes in the migration. The space takes commits
/// after, one that asserts the rule again among them.
#[dialog_common::test]
async fn it_migrates_a_rule_a_commit_would_refuse_for_having_no_end() -> Result<()> {
    let endless = |the: &str| -> Result<InductiveRule> {
        Ok(serde_json::from_value(json!({
            "assert!": { "with": { "out": { "the": the, "as": "text:" } } },
            "when": [{
                "assert": { "the": { "symbol:": "app.user/name" }, "cardinality": "one" },
                "where": { "of": var("this"), "is": var("out") }
            }]
        }))?)
    };
    let brought = endless("app.out/endless")?;
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let begun = main.migration().perform(&store.session).await?;
    let Migration { batch, rules, .. } = begun.expect("the branch has a head");
    assert!(!rules.is_empty(), "0.5.0 stored rules, which stay");
    let installs = batch.transaction().assert(brought.clone()).commit();
    let batch = installs.perform(&store.session).await?;
    batch.migrate().perform(&store.session).await?;
    main.refresh(&store.session).await?;
    assert!(!main.needs_migration(&store.session).await?);
    let bob: [(&str, &str, &[&str]); 2] = [
        ("app.out/later", "user:bob", &["Bob"]),
        ("app.out/endless", "user:bob", &["Bob"]),
    ];
    store.holds(&main, &bob, "migrated").await?;

    let fresh = endless("app.out/fresh")?;
    let refused = main.transaction().assert(fresh.clone()).commit().publish();
    let refused = refused.perform(&store.session).await;
    assert!(
        matches!(&refused, Err(CommitError::EffectHolds { effect, .. }) if *effect == fresh.this()),
        "{refused:?}"
    );
    let none: [(&str, &str, &[&str]); 1] = [("app.out/fresh", "user:bob", &[])];
    store.holds(&main, &none, "refused").await?;

    let again = main.transaction().assert(brought).commit().publish();
    again.perform(&store.session).await?;
    store
        .writes(&main, "app.user/name", "user:cat", "Cat")
        .await?;
    let cat: [(&str, &str, &[&str]); 2] = [
        ("app.out/later", "user:cat", &["Cat"]),
        ("app.out/endless", "user:cat", &["Cat"]),
    ];
    store.holds(&main, &cat, "after").await
}

/// An effect that ran on 0.5.0 runs for that on no device again, whichever
/// migrates first and whether the other pulls that before it migrates itself:
/// what a person took back since stays away, which no value in its place hides.
/// Each reads one stored relation.
#[dialog_common::test]
async fn it_runs_nothing_again_on_a_device_that_syncs() -> Result<()> {
    let ann: [(&str, &str, &[&str]); 2] = [
        ("app.out/label", "user:ann", &[]),
        ("app.out/later", "user:ann", &[]),
    ];
    let held = [("label", "Edited"), ("later", "Kept")];
    for (first, second) in [("main", "other"), ("other", "main")] {
        for pulls_first in [false, true] {
            let when = format!("{first} first, the other pulls before: {pulls_first}");
            let store = Store::open(DEVICES).await?;
            let first = store.branch(first).await?;
            let second = store.branch(second).await?;
            for branch in [&first, &second] {
                let mut takes = Changes::new();
                for (the, is) in held {
                    let the = format!("app.out/{the}").parse()?;
                    takes.dissociate(the, "user:ann".parse()?, text(is));
                }
                arrive(branch, &store.session, takes).await?;
                branch.refresh(&store.session).await?;
                store.holds(branch, &ann, &when).await?;
            }
            store.migrate(&first).await?;
            if pulls_first {
                store.pull(&second, &first).await?;
            }
            assert!(second.needs_migration(&store.session).await?, "{when}");
            store.migrate(&second).await?;
            for turn in ["synced", "after"] {
                store.pull(&second, &first).await?;
                store.writes(&second, "plain/note", "id:s", turn).await?;
                store.pull(&first, &second).await?;
                store.writes(&first, "plain/note", "id:f", turn).await?;
                store.holds(&first, &ann, &when).await?;
                store.holds(&second, &ann, &when).await?;
            }
        }
    }
    Ok(())
}

/// What a person takes back after the first device migrated is written again by
/// a rule of 0.5.0's on a device that migrates later: a cell that holds nothing
/// does not say that it held something. 0.5.0 does the same after a pull. It is
/// as it is, and not as it should be: dialog-db/dialog-db#2295.
#[dialog_common::test]
async fn it_writes_again_what_was_taken_back_on_another_device() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let (main, other) = (store.branch("main").await?, store.branch("other").await?);
    store.pull(&other, &main).await?;
    store.migrate(&other).await?;
    let mut takes = Changes::new();
    let (the, of) = ("app.out/label".parse()?, "user:bob".parse()?);
    takes.dissociate(the, of, text("Bob"));
    let taken = other.transaction().assert(takes).commit().publish();
    taken.perform(&store.session).await?;
    other.refresh(&store.session).await?;
    let mut bob: [(&str, &str, &[&str]); 1] = [("app.out/label", "user:bob", &[])];
    store.holds(&other, &bob, "taken back").await?;

    store.pull(&main, &other).await?;
    store.holds(&main, &bob, "pulled").await?;
    store.migrate(&main).await?;
    bob[0].2 = &["Bob"];
    store.holds(&main, &bob, "the second device migrated").await
}

/// A match that writes several facts is left whole where one of them would
/// replace a value or take one back, so what a rule moves is never in both
/// places. Where every one only adds, all are written. A rule of 0.5.0 writes
/// or retracts, so one that does both is installed in the migration, with no
/// trigger as those are.
#[dialog_common::test]
async fn it_leaves_a_match_whole() -> Result<()> {
    let writes = |the: &str| {
        json!({
            "attribute": { "the": the, "as": "text:", "cardinality": "one" },
            "of": var("this"),
            "is": var("out")
        })
    };
    let named = json!([{
        "assert": { "the": { "symbol:": "app.user/name" }, "cardinality": "one" },
        "where": { "of": var("this"), "is": var("out") }
    }]);
    let both: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": {
            "out": { "the": "app.both/one", "as": "text:" },
            "two": { "the": "app.both/two", "as": "text:" }
        } },
        "when": [{
            "assert": { "with": {
                "name": { "the": "app.user/name", "as": "text:" }
            } },
            "where": { "this": var("this"), "name": var("out") }
        }, { "assert": "==", "where": { "this": var("two"), "is": var("out") } }]
    }))?;
    let moves: InductiveRule = serde_json::from_value(json!({
        "induce": {
            "assert": [writes("app.moved/name")],
            "retract": [writes("app.user/name")]
        },
        "when": named
    }))?;
    for occupied in [false, true] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        if occupied {
            let one = Cardinality::One;
            store
                .land(&main, &[("app.both/one", "user:bob", text("mine"), one)])
                .await?;
        }
        store
            .replace(&main, vec![both.clone(), moves.clone()])
            .await?;
        let (one, two): (&[&str], &[&str]) = match occupied {
            true => (&["mine"], &[]),
            false => (&["Bob"], &["Bob"]),
        };
        let cells = [
            ("app.both/one", "user:bob", one),
            ("app.both/two", "user:bob", two),
            ("app.moved/name", "user:bob", &[]),
            ("app.user/name", "user:bob", &["Bob"]),
        ];
        store
            .holds(&main, &cells, &format!("occupied: {occupied}"))
            .await?;
    }
    Ok(())
}

/// A branch that was deleted and made again before it is migrated agrees with
/// the one it was made beside, on the origin of its name, as 0.5.0 makes it
/// again, and on one of its own (#2402).
#[dialog_common::test]
async fn it_agrees_with_a_branch_made_again() -> Result<()> {
    use dialog_capability::Subject;
    use dialog_effects::MethodExt as _;
    use dialog_effects::branch::prelude::*;
    for own in [false, true] {
        for replaces in [false, true] {
            let when = format!("an origin of its own: {own}, replaces: {replaces}");
            let store = Store::open(DEVICES).await?;
            let main = store.branch("main").await?;
            let other = store.branch("other").await?;
            let head = other.revision().expect("a head");
            let subject = Subject::from(other.of().clone());
            if own {
                let delete = subject.clone().voider().branches().branch("other");
                delete
                    .delete(Some(head.clone()))
                    .perform(&store.session)
                    .await?;
            } else {
                let cells = store.repo.branch("other");
                for cell in [cells.revision(), cells.induction()] {
                    cell.resolve().perform(&store.session).await?;
                    cell.retract().perform(&store.session).await?;
                }
            }
            let make = subject.writer().branches().branch("other").create();
            make.revision(head.clone()).perform(&store.session).await?;
            let other = store.branch("other").await?;
            assert_eq!(other.own_line().entity().is_some(), own, "{when}");
            assert!(other.needs_migration(&store.session).await?, "{when}");
            for branch in [&main, &other] {
                match replaces {
                    true => store.replace(branch, library()?).await?,
                    false => store.migrate(branch).await?,
                };
                assert!(!branch.needs_migration(&store.session).await?, "{when}");
            }
            let migrated = other.revision().expect("a head");
            assert_eq!(migrated.origin() == head.origin(), !own, "{when}");
            store.pull(&other, &main).await?;
            store
                .writes(&other, "plain/note", "id:three", "synced")
                .await?;
            store.pull(&main, &other).await?;
            let trees = [&main, &other].map(|branch| branch.revision().expect("a head").tree);
            assert_eq!(trees[0], trees[1], "{when}");
            store
                .writes(&main, "plain/note", "id:three", "after")
                .await?;
            store.holds(&main, &KEPT, &when).await?;
            store.holds(&other, &KEPT, &when).await?;
        }
    }
    Ok(())
}

/// A migration begun before the branch was deleted and made again at the head
/// it began from is refused: what it made is on a line that may be used up, and
/// the head says nothing of it (#2402). Begun again, it lands on the new one.
#[dialog_common::test]
async fn it_refuses_a_migration_that_slept_through_a_delete() -> Result<()> {
    use dialog_capability::Subject;
    use dialog_effects::MethodExt as _;
    use dialog_effects::branch::prelude::*;
    let store = Store::open(DEVICES).await?;
    let slept = store.branch("other").await?;
    let head = slept.revision().expect("a head");
    let begun = slept.migration().perform(&store.session).await?;
    let begun = begun.expect("a branch to migrate");

    let subject = Subject::from(slept.of().clone());
    let delete = subject.clone().voider().branches().branch("other");
    let delete = delete.delete(Some(head.clone()));
    delete.perform(&store.session).await?;
    let make = subject.writer().branches().branch("other").create();
    make.revision(head.clone()).perform(&store.session).await?;

    let refused = begun.batch.migrate().perform(&store.session).await;
    assert!(
        matches!(
            refused,
            Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
        ),
        "{refused:?}"
    );
    let made = store.branch("other").await?;
    assert_eq!(made.revision(), Some(head.clone()), "nothing is written");
    assert!(made.needs_migration(&store.session).await?);

    slept.migrate().perform(&store.session).await?;
    made.refresh(&store.session).await?;
    let migrated = made.revision().expect("a head");
    assert_ne!(migrated.origin(), head.origin());
    assert!(!made.needs_migration(&store.session).await?);
    Ok(())
}
