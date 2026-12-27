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
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, Instruction, Selector, Update as _, Value,
};
use dialog_credentials::Credential;
use dialog_peer::{Peer, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::canonical::Label;
use dialog_query::{
    Any, ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule, Parameters, Term,
};
use dialog_storage::provider::storage::NativeSpace;
use futures_util::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream};
use serde_json::{Value as Json, json};
use tokio::sync::mpsc::unbounded_channel;

use crate::helpers::arrive;
use crate::rules::source_attr;
use crate::{
    Branch, CommitError, Download, Entry, Migrated, Migration, PushError, ReplicateError,
    Replicated, Repository, RepositoryExt as _, RuleError,
};
use std::slice::from_ref;

#[path = "transaction/fixtures/replica.rs"]
mod replica;
use replica::{Replica, SPACE};

const DEVICES: &[u8] = include_bytes!("transaction/fixtures/v0.5.0-devices.json.zst");
const LAYERED: &[u8] = include_bytes!("transaction/fixtures/v0.5.0-layered.json.zst");
const COUNTED: &[u8] = include_bytes!("transaction/fixtures/v0.5.0-counted.json.zst");

/// A replica 0.5.0 wrote, open here.
struct Store {
    repo: Repository<Credential>,
    session: Peer<NativeSpace, Session>,
    _replica: Replica,
}

impl Store {
    async fn open(packed: &[u8]) -> Result<Self> {
        let replica = Replica::open(packed).await?;
        let session = replica.session.clone();
        let repo = replica.peer.space(SPACE).open().perform(&session).await?;
        Ok(Self {
            repo,
            session,
            _replica: replica,
        })
    }

    async fn branch(&self, name: &str) -> Result<Branch> {
        Ok(self.repo.branch(name).open().perform(&self.session).await?)
    }

    async fn values(&self, branch: &Branch, the: &str, of: &str) -> Result<Vec<Value>> {
        let of = Selector::new().of(of.parse()?).the(the.parse()?);
        let facts = branch.claims().select(of).to_owned().perform(&self.session);
        let facts: Vec<Fact> = facts.await?.try_collect().await?;
        Ok(facts.into_iter().map(|fact| fact.is).collect())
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
/// notation says it and as 0.5.0 could not store it.
fn library() -> Result<Vec<InductiveRule>> {
    let rule = |writes: &str| -> Result<InductiveRule> {
        let rule: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": { "out": { "the": writes, "as": "text:" } } },
            "when": [{
                "assert": { "the": { "symbol:": "app.user/name" }, "cardinality": "one" },
                "where": { "of": var("this"), "is": var("out") }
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
    let nick: [(&str, &str, &[&str]); 1] = [("app.user/nick", "user:bob", &[])];
    store
        .holds(&main, &nick, "the rule that withdraws ran over Bob")
        .await?;
    assert_eq!(store.aliases(&main).await?, 2, "what derives answers");

    store
        .writes(&main, "app.out/label", "user:bob", "Changed")
        .await?;
    let bob: [(&str, &str, &[&str]); 1] = [("app.out/label", "user:bob", &["Changed"])];
    store.holds(&main, &bob, "it ran once").await?;
    store.holds(&main, &KEPT[..2], "after a commit").await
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
/// release that reaches a peer holds no rule that waits. Replication goes on
/// pulling, says it once, and pushes after the migration.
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

    // It holds nothing `main` has not pulled, so there is only a push to do.
    let shared = store.branch("third").await?;
    let held = shared.revision();
    main.set_upstream(&shared).perform(&store.session).await?;
    let (tick, ticks) = unbounded_channel::<()>();
    let ticks = stream::unfold(ticks, |mut ticks| async move {
        ticks.recv().await.map(|tick| (tick, ticks))
    });
    let every = main.replicate(Download::MinimalRanges).every(ticks);
    let mut done = Box::pin(every.perform(&store.session));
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
    assert!(done.next().now_or_never().is_none());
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
/// each concludes, and stay there.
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

impl Store {
    /// Another process over the same directory.
    async fn again(self) -> Result<Self> {
        let Store {
            repo,
            session,
            _replica,
        } = self;
        drop((repo, session));
        let replica = _replica.again().await?;
        let session = replica.session.clone();
        let repo = replica.peer.space(SPACE).open().perform(&session).await?;
        Ok(Self {
            repo,
            session,
            _replica: replica,
        })
    }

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

    /// Deletes every file that holds `part`.
    fn lose(&self, part: &[u8]) -> usize {
        fn walk(at: &std::path::Path, part: &[u8], gone: &mut usize) {
            for entry in std::fs::read_dir(at).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, part, gone);
                    continue;
                }
                let held = std::fs::read(&path).unwrap();
                if held.len() >= part.len() && held.windows(part.len()).any(|w| w == part) {
                    std::fs::remove_file(&path).unwrap();
                    *gone += 1;
                }
            }
        }
        let mut gone = 0;
        walk(self._replica._root.path(), part, &mut gone);
        gone
    }
}

fn entity(is: &str) -> Value {
    Value::Entity(is.parse().unwrap())
}

/// Z1: a person's edit on another device, of a cell a migration rewrites.
#[dialog_common::test]
async fn zz_edit_beside_carry() -> Result<()> {
    for (edits, moves_edit_first) in [(1, false), (3, false), (1, true), (3, true)] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        let other = store.branch("other").await?;
        store.pull(&other, &main).await?;
        store.pull(&main, &other).await?;
        for at in 0..edits {
            store
                .land(
                    &other,
                    &[(
                        "view/over",
                        "id:view",
                        entity(&format!("mine:{at}")),
                        Cardinality::One,
                    )],
                )
                .await?;
        }
        println!(
            "Z1 other before: {:?}",
            store.values(&other, "view/over", "id:view").await?
        );
        let order = if moves_edit_first {
            [&other, &main]
        } else {
            [&main, &other]
        };
        for branch in order {
            store.migrate(branch).await?;
        }
        store.pull(&main, &other).await?;
        store.pull(&other, &main).await?;
        println!(
            "Z1 edits {edits} edit first {moves_edit_first}: main {:?} other {:?} trees equal {}",
            store.values(&main, "view/over", "id:view").await?,
            store.values(&other, "view/over", "id:view").await?,
            main.revision().unwrap().tree == other.revision().unwrap().tree
        );
        println!(
            "Z1 read as one: main {:?} other {:?}",
            store.picks(&main, "view/over", "id:view").await?,
            store.picks(&other, "view/over", "id:view").await?
        );
        println!(
            "Z1 main {:?} other {:?}",
            main.revision().unwrap().edition,
            other.revision().unwrap().edition
        );
    }
    Ok(())
}

/// Z2: a stored body held nowhere.
#[dialog_common::test]
async fn zz_body_gone() -> Result<()> {
    for (what, migrated_first) in [
        ("body", false),
        ("name", false),
        ("text", false),
        ("body", true),
        ("none", false),
    ] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        if migrated_first {
            store.migrate(&main).await?;
        }
        let part = b"held-nowhere-".repeat(1000);
        let gone = String::from_utf8(part.clone())?;
        let source = source_attr().to_string();
        let one: (&str, &str, Value, Cardinality) = match what {
            "body" => (
                &source,
                "rule:gone",
                Value::Bytes(part.clone().into()),
                Cardinality::Many,
            ),
            "name" => (
                "dialog.rule/name",
                "rule:gone",
                Value::String(gone.into()),
                Cardinality::Many,
            ),
            "text" => (
                "plain/note",
                "id:gone",
                Value::String(gone.into()),
                Cardinality::One,
            ),
            _ => ("plain/note", "id:gone", text("small"), Cardinality::One),
        };
        let mut facts = vec![one];
        if what == "name" {
            facts.push((
                &source,
                "rule:gone",
                Value::Bytes(b"no rule".to_vec().into()),
                Cardinality::Many,
            ));
        }
        store.land(&main, &facts).await?;
        drop(main);
        let lost = if what == "none" {
            0
        } else {
            store.lose(&part[..200])
        };
        let store = store.again().await?;
        let main = store.branch("main").await?;
        println!(
            "Z2 {what} migrated first {migrated_first}: files lost {lost} needs {:?}",
            main.needs_migration(&store.session).await
        );
        let moved = store.migrate(&main).await;
        println!(
            "Z2 {what} migrate: {:?}",
            moved.map(|m| (m.rules.reinstalled.len(), m.rules.undecodable))
        );
        let wrote = store
            .writes(&main, "app.user/name", "user:cat", "Cat")
            .await;
        println!(
            "Z2 {what} commit: {wrote:?}; label {:?}",
            store.values(&main, "app.out/label", "user:cat").await
        );
        println!("Z2 {what} alias rows: {:?}", store.aliases(&main).await);
    }
    Ok(())
}

/// Z3: a cell of many values, one met and one new, that the migration writes.
#[dialog_common::test]
async fn zz_old_value_beside_new() -> Result<()> {
    for renames in [false, true] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        let was = store.values(&main, "view/over", "id:view").await?;
        store
            .land(
                &main,
                &[(
                    "view/over",
                    "id:view",
                    entity("late:one"),
                    Cardinality::Many,
                )],
            )
            .await?;
        let rule: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": { "out": { "the": "app.saw/over", "as": "entity:", "cardinality": "many" } } },
            "when": [{ "assert": { "the": { "symbol:": "view/over" }, "cardinality": "many" }, "where": { "of": var("this"), "is": var("out") } }]
        }))?;
        let rule = rule.labeled(Label {
            trigger: Some("view/over".into()),
        })?;
        let begun = main.migration().perform(&store.session).await?.unwrap();
        let mut batch = begun.batch;
        if !renames {
            // Withdrawn, so that no concept is carried.
            let mut transaction = batch.transaction();
            for rule in begun.rules {
                transaction = transaction.retract(rule);
            }
            batch = transaction.commit().perform(&store.session).await?;
        }
        let batch = batch
            .transaction()
            .assert(rule)
            .commit()
            .perform(&store.session)
            .await?;
        batch.migrate().perform(&store.session).await?;
        main.refresh(&store.session).await?;
        println!(
            "Z3 carried {renames}: was {was:?} now {:?}; the rule wrote {:?}",
            store.values(&main, "view/over", "id:view").await?,
            store.values(&main, "app.saw/over", "id:view").await?
        );
    }
    Ok(())
}

/// Z4: the process ends at any poll.
#[dialog_common::test]
async fn zz_ends_at_any_poll() -> Result<()> {
    use std::future::Future as _;
    use std::task::Poll;
    let step: usize = std::env::var("ZSTEP")
        .ok()
        .map_or(7, |s| s.parse().unwrap());
    for late in [false, true] {
        for replaces in [false, true] {
            let (mut at, mut ends, mut ran) = (0usize, false, 0);
            let mut seen = std::collections::BTreeMap::<String, usize>::new();
            while !ends {
                let store = Store::open(DEVICES).await?;
                let main = store.branch("main").await?;
                if late {
                    if replaces {
                        store.replace(&main, library()?).await?;
                    } else {
                        store.migrate(&main).await?;
                    }
                    store
                        .writes(&main, "app.out/label", "user:bob", "Bob2")
                        .await?;
                    store.pull(&main, &store.branch("late").await?).await?;
                }
                {
                    let mut run = Box::pin(async {
                        if replaces {
                            store.replace(&main, library()?).await
                        } else {
                            store.migrate(&main).await
                        }
                    });
                    let mut polls = 0;
                    ends = futures_util::future::poll_fn(|cx| match run.as_mut().poll(cx) {
                        Poll::Ready(done) => {
                            done.unwrap();
                            Poll::Ready(true)
                        }
                        Poll::Pending => {
                            polls += 1;
                            if polls > at {
                                Poll::Ready(false)
                            } else {
                                Poll::Pending
                            }
                        }
                    })
                    .await;
                }
                drop(main);
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                let store = store.again().await?;
                let main = store.branch("main").await?;
                let needs = main.needs_migration(&store.session).await?;
                if !needs {
                    store
                        .writes(&main, "app.out/label", "user:bob", "Later")
                        .await?;
                }
                if replaces {
                    store.replace(&main, library()?).await?;
                } else {
                    store.migrate(&main).await?;
                }
                store
                    .writes(&main, "app.user/name", "user:cat", "Cat")
                    .await?;
                let mut said = vec![
                    format!("needs {needs}"),
                    format!("rules {}", store.stored(&main).await?.len()),
                ];
                for (the, of) in [
                    ("app.out/label", "user:ann"),
                    ("app.out/later", "user:ann"),
                    ("app.out/label", "user:bob"),
                    ("app.out/later", "user:bob"),
                    ("app.out/label", "user:eve"),
                    ("app.out/label", "user:cat"),
                ] {
                    said.push(format!("{of} {:?}", store.values(&main, the, of).await?));
                }
                *seen.entry(said.join(", ")).or_default() += 1;
                at += step;
                ran += 1;
            }
            println!("Z4 late {late} replaces {replaces}: {ran} ends, up to poll {at}");
            for (said, times) in seen {
                println!("Z4   {times} x {said}");
            }
        }
    }
    Ok(())
}

/// Z5: a replica that never ran rules, whose head 0.5.0 wrote, merges a migrated head.
#[dialog_common::test]
async fn zz_never_ran() -> Result<()> {
    for migrates_late in [false, true] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        let late = store.branch("late").await?;
        let new = store.branch("new").await?;
        new.reset(late.revision().unwrap())
            .perform(&store.session)
            .await?;
        new.refresh(&store.session).await?;
        println!(
            "Z5 needs before: {}",
            new.needs_migration(&store.session).await?
        );
        store.migrate(&main).await?;
        store.writes(&main, "plain/note", "id:six", "after").await?;
        store.pull(&new, &main).await?;
        println!(
            "Z5 needs after pulling a migrated head: {}; missed {:?}",
            new.needs_migration(&store.session).await?,
            store.missed(&new, seen("one")?).await?
        );
        if migrates_late {
            store.migrate(&new).await?;
        }
        let wrote = store.writes(&new, "app.user/name", "user:cat", "Cat").await;
        println!(
            "Z5 called {migrates_late}: commit {wrote:?} noted {:?} label {:?} push-refused {:?}",
            store.values(&new, "app.out/noted", "user:cat").await?,
            store.values(&new, "app.out/label", "user:cat").await?,
            new.rules_await_migration(&new.revision().unwrap(), &store.session)
                .await?
        );
    }
    Ok(())
}

/// Z6: a page's parameter that names a concept.
#[dialog_common::test]
async fn zz_page_parameter() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let was = store.values(&main, "view/over", "id:view").await?;
    store
        .land(
            &main,
            &[(
                "dialog.site.param/over",
                "id:view",
                was[0].clone(),
                Cardinality::One,
            )],
        )
        .await?;
    store.migrate(&main).await?;
    println!(
        "Z6 view {:?} parameter {:?}",
        store.values(&main, "view/over", "id:view").await?,
        store
            .values(&main, "dialog.site.param/over", "id:view")
            .await?
    );
    Ok(())
}

impl Store {
    /// The one value a read of a single value gives.
    async fn picks(&self, branch: &Branch, the: &str, of: &str) -> Result<Vec<Entity>> {
        let predicate: ConceptDescriptor = serde_json::from_value(
            json!({ "with": { "out": { "the": the, "as": "entity:", "cardinality": "one" } } }),
        )?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::<Any>::constant(of.parse::<Entity>()?));
        terms.insert("out".into(), Term::var("out"));
        let rows = branch
            .select(ConceptQuery { predicate, terms })
            .perform(&self.session)
            .try_vec()
            .await?;
        rows.iter()
            .map(|row| Ok(row.get::<Entity>("out")?))
            .collect()
    }
}

/// Z7: a body held nowhere, met before the mark, on a branch that is migrated again.
#[dialog_common::test]
async fn zz_body_gone_before() -> Result<()> {
    for pulls in [false, true] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        store.migrate(&main).await?;
        let part = b"held-nowhere-".repeat(1000);
        let source = source_attr().to_string();
        store
            .land(
                &main,
                &[(
                    &source,
                    "rule:gone",
                    Value::Bytes(part.clone().into()),
                    Cardinality::Many,
                )],
            )
            .await?;
        store.writes(&main, "plain/note", "id:one", "after").await?;
        drop(main);
        let lost = store.lose(&part[..200]);
        let store = store.again().await?;
        let main = store.branch("main").await?;
        if pulls {
            store.pull(&main, &store.branch("late").await?).await?;
        }
        println!(
            "\nZ7 pulls {pulls} lost {lost} needs {:?} migrate {:?}",
            main.needs_migration(&store.session).await,
            store.migrate(&main).await.map(|m| m.rules.undecodable)
        );
        println!(
            "Z7 commit {:?}",
            store
                .writes(&main, "app.user/name", "user:cat", "Cat")
                .await
        );
    }
    Ok(())
}

use crate::SiteAddress;
use crate::helpers::{Counting, Order, connect};
use anyhow::Context as _;
use dialog_corpus::Statement as _;
use dialog_credentials::SignerCredential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::PeerSpace;
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

struct Served<S: PeerSpace> {
    operator: Peer<S, Session>,
    repository: Repository<SignerCredential>,
    address: SiteAddress,
    upstream: Branch,
}

impl<S: PeerSpace> Served<S> {
    async fn new((operator, profile): (Peer<S, Session>, Peer<S>)) -> Result<Self> {
        let repository = profile
            .space(unique_name("zz-migrate"))
            .create()
            .perform(&operator)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("zz-migrate"));
        let site = FileSystem::open(&location).await?;
        repository
            .did()
            .credential()
            .key("self")
            .save(Credential::Signer(repository.credential().clone()))
            .perform(&site)
            .await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
        let upstream = repository.branch("main").open().perform(&operator).await?;
        let served = remote.branch("main").open().perform(&operator).await?;
        upstream.set_upstream(served).perform(&operator).await?;
        Ok(Self {
            operator,
            repository,
            address,
            upstream,
        })
    }

    /// A replica of `peer`'s that adopted the head and holds nothing of it.
    async fn replica(&self, session: &Peer<S, Session>, peer: &Peer<S>) -> Result<Branch> {
        let access = self
            .repository
            .access()
            .claim(&self.repository)
            .delegate(peer.did())
            .perform(&self.operator)
            .await?;
        peer.access().save(access).perform(session).await?;
        let replica = peer
            .space(unique_name("replica"))
            .open()
            .perform(session)
            .await?;
        let of = self.repository.did();
        let origin = connect("origin", self.address.clone(), of, session).await?;
        let branch = replica.branch("main").open().perform(session).await?;
        let tracked = origin.branch("main").open().perform(session).await?;
        branch.set_upstream(tracked).perform(session).await?;
        let pull = branch.pull(Download::MinimalRanges).perform(session);
        pull.await?.context("the replica adopts the head")?;
        Ok(branch)
    }
}

/// Z8: the trips of a migration on a replica that holds a part.
#[dialog_common::test]
async fn zz_trips() -> Result<()> {
    let most: usize = std::env::var("ZRULES")
        .ok()
        .map_or(100, |v| v.parse().unwrap());
    for rules in [5usize, 20, 100, 300, 1000] {
        if rules > most {
            break;
        }
        let served = Served::new(test_session_with_peer().await).await?;
        let (upstream, operator) = (&served.upstream, &served.operator);
        for from in (0..rules).step_by(100) {
            let mut changes = Changes::new();
            for at in from..rules.min(from + 100) {
                let rule: InductiveRule = serde_json::from_value(json!({
                    "assert!": { "with": { "out": { "the": format!("app.out/x{at}"), "as": "text:" } } },
                    "when": [{ "assert": { "the": { "symbol:": format!("app.in/y{at}") }, "cardinality": "one" }, "where": { "of": var("this"), "is": var("out") } }]
                }))?;
                let mut written = Changes::new();
                rule.assert(&mut written);
                let of: Entity = Entity::from_blob(
                    dialog_common::Blake3Hash::hash(format!("old rule {at}").as_bytes()).as_bytes(),
                )?;
                for one in written.into_instructions() {
                    let fact = one.fact().clone();
                    changes.associate(fact.the, of.clone(), fact.is, Cardinality::Many);
                }
            }
            arrive(upstream, operator, changes).await?;
            upstream.refresh(operator).await?;
        }
        for batch in 0..4 {
            let mut changes = Changes::new();
            for at in 0..1000 {
                changes.associate(
                    "plain/note".parse()?,
                    format!("id:n{batch}x{at}").parse()?,
                    text(&format!("note {at}")),
                    Cardinality::One,
                );
            }
            arrive(upstream, operator, changes).await?;
            upstream.refresh(operator).await?;
        }
        upstream.push().perform(operator).await?.context("push")?;
        for what in ["read", "ask, then read", "migrate"] {
            let (session, peer) = test_session_with_peer().await;
            let branch = served.replica(&session, &peer).await?;
            let env = Counting::new(session);
            let read = async |env: &_| -> Result<usize> {
                let facts: Vec<Fact> = branch
                    .claims()
                    .select(
                        Selector::new()
                            .of("id:n1x7".parse()?)
                            .the("plain/note".parse()?),
                    )
                    .to_owned()
                    .perform(env)
                    .await?
                    .try_collect()
                    .await?;
                Ok(facts.len())
            };
            let ((said, moved), rounds) = env
                .rounds(Order::Together, async {
                    Ok::<_, anyhow::Error>(match what {
                        "read" => (read(&env).await?, 0),
                        "ask, then read" => {
                            let needs = branch.needs_migration(&env).await?;
                            assert!(!needs);
                            (read(&env).await?, 0)
                        }
                        _ => {
                            let moved = branch.migrate().perform(&env).await?;
                            (0, moved.rules.reinstalled.len())
                        }
                    })
                })
                .await
                .pipe_ok()?;
            println!(
                "\nZ8 {rules} rules, {what}: {} trips, {} blocks, most at once {}, found {said}, moved {moved}",
                rounds.len(),
                rounds.iter().sum::<usize>(),
                rounds.iter().max().unwrap_or(&0)
            );
        }
    }
    Ok(())
}

trait PipeOk<T, R> {
    fn pipe_ok(self) -> Result<(T, R)>;
}
impl<T, R> PipeOk<T, R> for (Result<T>, R) {
    fn pipe_ok(self) -> Result<(T, R)> {
        Ok((self.0?, self.1))
    }
}

/// Z9: random devices.
#[dialog_common::test]
async fn zz_devices() -> Result<()> {
    let runs: u64 = std::env::var("RUNS")
        .ok()
        .map_or(40, |v| v.parse().unwrap());
    let first: u64 = std::env::var("FIRST")
        .ok()
        .map_or(0, |v| v.parse().unwrap());
    let old = std::env::var("CONTROL").is_err();
    let (mut lost, mut apart, mut unfired) = (0, 0, 0);
    for seed in first..first + runs {
        let mut state = seed.wrapping_mul(0x9E3779B97F4A7C15) ^ 0xD1B54A32D192ED03;
        let mut roll = |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) % n
        };
        let store = Store::open(DEVICES).await?;
        let names = ["main", "other", "late"];
        let mut devices = Vec::new();
        for name in names {
            devices.push(store.branch(name).await?);
        }
        let replaces = roll(2) == 0;
        let mut log = vec![format!("seed {seed} replaces {replaces}")];
        let (mut moved, mut landed) = ([false; 3], [false; 3]);
        // Who may edit a label: the device that named them.
        let mut owned: Vec<(usize, String, String)> = vec![(0, "user:ann".into(), "Edited".into())];
        let mut waiting: Vec<String> = Vec::new();
        // Which devices hold a name and ran their rules since.
        let mut ran: std::collections::BTreeMap<String, [bool; 3]> = Default::default();
        ran.insert("user:ann".into(), [true; 3]);
        let count = if replaces { 3 } else { 2u64 };
        if !old {
            for at in 0..3 {
                if replaces {
                    store.replace(&devices[at], library()?).await?;
                } else {
                    store.migrate(&devices[at]).await?;
                }
                moved[at] = true;
            }
        }
        let steps = 10 + roll(30);
        for step in 0..steps {
            let at = roll(count) as usize;
            let branch = &devices[at];
            match roll(8) {
                0 if old || moved[at] => {
                    if replaces {
                        store.replace(branch, library()?).await?;
                    } else {
                        store.migrate(branch).await?;
                    }
                    moved[at] = true;
                    log.push(format!("{step} {} migrates", names[at]));
                }
                1 | 2 => {
                    let from = (at + 1 + roll(count - 1) as usize) % count as usize;
                    if landed[from] && branch_needs(&store, &devices[from]).await? {
                        continue;
                    }
                    store.pull(branch, &devices[from]).await?;
                    log.push(format!("{step} {} pulls {}", names[at], names[from]));
                }
                3 => {
                    let who = format!("user:n{step}");
                    if branch.needs_migration(&store.session).await? {
                        store
                            .land(
                                branch,
                                &[("app.user/name", &who, text("Named"), Cardinality::One)],
                            )
                            .await?;
                        landed[at] = true;
                        waiting.push(who.clone());
                        log.push(format!("{step} {} lands {who}", names[at]));
                    } else {
                        store.writes(branch, "app.user/name", &who, "Named").await?;
                        owned.push((at, who.clone(), "Named".into()));
                        log.push(format!("{step} {} names {who}", names[at]));
                    }
                }
                4 => {
                    if branch.needs_migration(&store.session).await? {
                        continue;
                    }
                    store
                        .writes(branch, "plain/note", &format!("id:s{step}"), "x")
                        .await?;
                    log.push(format!("{step} {} notes", names[at]));
                }
                _ => {
                    let mine: Vec<usize> = (0..owned.len())
                        .filter(|i| {
                            owned[*i].0 == at
                                && ran
                                    .get(&owned[*i].1)
                                    .is_some_and(|ran| ran[..count as usize].iter().all(|ran| *ran))
                        })
                        .collect();
                    if mine.is_empty() {
                        continue;
                    }
                    let one = mine[roll(mine.len() as u64) as usize];
                    let who = owned[one].1.clone();
                    let is = format!("edit {step}");
                    if branch.needs_migration(&store.session).await? {
                        store
                            .land(
                                branch,
                                &[("app.out/label", &who, text(&is), Cardinality::One)],
                            )
                            .await?;
                        landed[at] = true;
                    } else {
                        store.writes(branch, "app.out/label", &who, &is).await?;
                    }
                    log.push(format!("{step} {} edits {who}: {is}", names[at]));
                    owned[one].2 = is;
                }
            }
            if !branch.needs_migration(&store.session).await?
                && log
                    .last()
                    .is_some_and(|l| l.starts_with(&format!("{step} ")) && !l.contains("pulls"))
            {
                for (_, who, _) in &owned {
                    if !store.values(branch, "app.user/name", who).await?.is_empty() {
                        ran.entry(who.clone()).or_default()[at] = true;
                    }
                }
            }
        }
        for at in 0..3 {
            if old {
                if replaces {
                    store.replace(&devices[at], library()?).await?;
                } else {
                    store.migrate(&devices[at]).await?;
                }
            }
        }
        for _ in 0..3 {
            for at in 0..count as usize {
                for from in 0..count as usize {
                    if at != from {
                        store.pull(&devices[at], &devices[from]).await?;
                        if devices[at].needs_migration(&store.session).await? {
                            log.push(format!("end: {} needs again", names[at]));
                            if replaces {
                                store.replace(&devices[at], library()?).await?;
                            } else {
                                store.migrate(&devices[at]).await?;
                            }
                        }
                    }
                }
            }
        }
        for at in 0..3 {
            store
                .writes(&devices[at], "plain/note", &format!("id:end{at}"), "end")
                .await?;
        }
        for _ in 0..3 {
            for at in 0..count as usize {
                for from in 0..count as usize {
                    if at != from {
                        store.pull(&devices[at], &devices[from]).await?;
                    }
                }
            }
        }
        let trees: Vec<_> = devices.iter().map(|b| b.revision().unwrap().tree).collect();
        let mut wrong = Vec::new();
        if trees[0] != trees[1] || (count == 3 && trees[1] != trees[2]) {
            apart += 1;
            wrong.push("trees differ".to_string());
        }
        for at in 0..count as usize {
            for (_, who, is) in &owned {
                let held = store.values(&devices[at], "app.out/label", who).await?;
                if held != [text(is)] {
                    wrong.push(format!("{}: {who} {held:?}, not {is}", names[at]));
                }
            }
            for who in waiting
                .iter()
                .map(String::as_str)
                .chain(["user:bob"])
                .chain(if count == 3 {
                    vec!["user:eve", "user:dan"]
                } else {
                    vec![]
                })
            {
                if store
                    .values(&devices[at], "app.out/label", who)
                    .await?
                    .is_empty()
                {
                    unfired += 1;
                    wrong.push(format!("{}: {who} no label", names[at]));
                }
            }
        }
        if wrong.iter().any(|w| w.contains("not ")) {
            lost += 1;
        }
        if !wrong.is_empty() {
            println!("\nZ9 {}\nZ9   -> {}", log.join("; "), wrong.join("; "));
        }
    }
    println!("\nZ9 old {old}: {runs} runs, {lost} lost an edit, {apart} apart, {unfired} unfired");
    Ok(())
}

async fn branch_needs(store: &Store, branch: &Branch) -> Result<bool> {
    Ok(branch.needs_migration(&store.session).await?)
}

/// Z10: a rule withdrawn on one device, converted on another.
#[dialog_common::test]
async fn zz_withdrawn_rule() -> Result<()> {
    for (order, pulls_first) in [
        ("main first", false),
        ("late first", false),
        ("main first", true),
    ] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        let late = store.branch("late").await?;
        println!("\nZ10 {order}, late pulls before it migrates: {pulls_first}");
        println!(
            "Z10 on late before: rules {} label ann {:?}",
            store.stored(&late).await?.len(),
            store.values(&late, "app.out/label", "user:ann").await?
        );
        let first = if order == "main first" {
            [&main, &late]
        } else {
            [&late, &main]
        };
        for (at, branch) in first.into_iter().enumerate() {
            if at == 1 && pulls_first {
                store.pull(branch, first[0]).await?;
            }
            let moved = store.migrate(branch).await?;
            println!(
                "Z10 migrated: {} rules, now {:?}",
                moved.rules.reinstalled.len(),
                store.stored(branch).await?.len()
            );
        }
        store.pull(&late, &main).await?;
        println!(
            "Z10 late pulled: needs {} rules {} ann {:?}",
            late.needs_migration(&store.session).await?,
            store.stored(&late).await?.len(),
            store.values(&late, "app.out/label", "user:ann").await?
        );
        store.writes(&late, "plain/note", "id:q", "q").await?;
        println!(
            "Z10 late after an unrelated commit: ann label {:?} later {:?}",
            store.values(&late, "app.out/label", "user:ann").await?,
            store.values(&late, "app.out/later", "user:ann").await?
        );
        store
            .writes(&late, "app.user/name", "user:cat", "Cat")
            .await?;
        println!(
            "Z10 late: cat label {:?}",
            store.values(&late, "app.out/label", "user:cat").await?
        );
        store.pull(&main, &late).await?;
        println!(
            "Z10 main: ann label {:?}",
            store.values(&main, "app.out/label", "user:ann").await?
        );
    }
    Ok(())
}

/// Z11: an edit after one device migrated; the other migrates later, having written more.
#[dialog_common::test]
async fn zz_edit_after_move() -> Result<()> {
    for more in [0, 4] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        let other = store.branch("other").await?;
        for at in 0..more {
            store
                .land(
                    &other,
                    &[(
                        "plain/note",
                        &format!("id:m{at}"),
                        text("m"),
                        Cardinality::One,
                    )],
                )
                .await?;
        }
        store.migrate(&main).await?;
        let mut changes = Changes::new();
        changes.associate(
            "view/over".parse()?,
            "id:view".parse()?,
            entity("mine:after"),
            Cardinality::One,
        );
        main.transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(&store.session)
            .await?;
        main.refresh(&store.session).await?;
        println!(
            "\nZ11 {more}: main {:?} {:?}",
            main.revision().unwrap().edition,
            store.picks(&main, "view/over", "id:view").await?
        );
        store.migrate(&other).await?;
        store.pull(&other, &main).await?;
        store.pull(&main, &other).await?;
        println!(
            "Z11 {more}: other's writes {more}: main {:?} other {:?} held {:?}",
            store.picks(&main, "view/over", "id:view").await?,
            store.picks(&other, "view/over", "id:view").await?,
            store.values(&main, "view/over", "id:view").await?
        );
    }
    Ok(())
}
