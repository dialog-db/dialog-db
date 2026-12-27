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
use dialog_capability::Subject;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, Instruction, Selector, Update as _, Value,
};
use dialog_credentials::Credential;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{test_grant, test_state, test_system};
use dialog_peer::{OpenCredential, Peer, Session};
use dialog_query::query::Output as _;
use dialog_query::{
    ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule, Parameters, Term,
};
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_varsig::Principal as _;
use futures_util::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream};
use ruzstd::decoding::StreamingDecoder;
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::path::Path;
use std::{fs, io};
use tempfile::TempDir;
use tokio::sync::mpsc::unbounded_channel;

use crate::helpers::arrive;
use crate::rules::source_attr;
use crate::{
    Branch, CommitError, Download, Entry, Migrated, Migration, PushError, ReplicateError,
    Replicated, Repository, RepositoryExt as _, RuleError, StoredRule,
};

const DEVICES: &[u8] = include_bytes!("transaction/fixtures/v0.5.0-devices.json.zst");
const LAYERED: &[u8] = include_bytes!("transaction/fixtures/v0.5.0-layered.json.zst");
const COUNTED: &[u8] = include_bytes!("transaction/fixtures/v0.5.0-counted.json.zst");

/// A replica 0.5.0 wrote, open here.
struct Store {
    repo: Repository<Credential>,
    session: Peer<NativeSpace, Session>,
    _root: TempDir,
}

impl Store {
    async fn open(packed: &[u8]) -> Result<Self> {
        let root = tempfile::tempdir()?;
        unpack(packed, root.path())?;
        let base = Directory::At(root.path().to_string_lossy().into_owned());
        let credential = OpenCredential::open("peer")
            .at(base.clone())
            .perform(&CredentialStore::<NativeSpace>::default())
            .await?;
        let peer = Peer::new(credential.clone())
            .at(Location::new(base.clone(), "peer"))
            .with(Storage::<NativeSpace>::default().owned_by(test_system().await.did()))
            .space(test_state(&credential.did()))
            .grant(test_grant().await)
            .base(base)
            .await?;
        let session = peer
            .session(b"test")
            .space(peer.state())
            .allow(Subject::any())
            .await?;
        let repo = peer.space("moved").open().perform(&session).await?;
        Ok(Self {
            repo,
            session,
            _root: root,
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

    /// What `user/alias`, which a rule derives, answers.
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

fn unpack(packed: &[u8], root: &Path) -> Result<()> {
    let mut unpacked = Vec::new();
    io::copy(&mut StreamingDecoder::new(packed)?, &mut unpacked)?;
    let files: BTreeMap<String, String> = serde_json::from_slice(&unpacked)?;
    for (path, held) in files {
        let bytes: Vec<u8> = (0..held.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&held[at..at + 2], 16))
            .collect::<Result<_, _>>()?;
        // Its peer recorded the replica in the directory it was written in. By
        // a name it has no record of, it is looked for here.
        let path = match path.strip_prefix("replica/") {
            Some(path) => root.join("moved").join(path),
            None => root.join(path),
        };
        fs::create_dir_all(path.parent().expect("a file is in a directory"))?;
        fs::write(path, bytes)?;
    }
    Ok(())
}

fn text(is: &str) -> Value {
    Value::String(is.into())
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The concept 0.5.0's `alias` rule concludes, as this release names it.
fn alias() -> Result<ConceptDescriptor> {
    let alias = json!({ "with": { "out": { "the": "user/alias", "as": "text:" } } });
    Ok(serde_json::from_value(alias)?)
}

/// The relation the rule derives that came with a device on 0.5.0 still.
fn seen(count: &str) -> Result<ConceptDescriptor> {
    counted("see/name", count)
}

/// `the`, read as `one` value or `many`, as 0.5.0 declared each relation.
fn counted(the: &str, count: &str) -> Result<ConceptDescriptor> {
    let field = json!({ "the": the, "as": "text:", "cardinality": count });
    Ok(serde_json::from_value(json!({ "with": { "out": field } }))?)
}

/// `writes` of whoever has `reads`, its premise one fact, as notation says it
/// and as 0.5.0 could not store it.
fn library() -> Result<Vec<InductiveRule>> {
    let rule = |writes: &str| -> Result<InductiveRule> {
        Ok(serde_json::from_value(json!({
            "assert!": { "with": { "out": { "the": writes, "as": "text:" } } },
            "when": [{
                "assert": { "the": { "symbol:": "user/name" }, "as": "text:" },
                "where": { "of": var("this"), "is": var("out") }
            }]
        }))?)
    };
    Ok(vec![rule("out/label")?, rule("out/later")?])
}

/// What `main` of [`DEVICES`] holds once it is migrated: Ann was named, the
/// rules of 0.5.0 ran, and a person edited what they wrote. Bob came by a pull
/// 0.5.0 ran no rule over.
const KEPT: [(&str, &str, &[&str]); 4] = [
    ("out/label", "user:ann", &["Edited"]),
    ("out/later", "user:ann", &["Kept"]),
    ("out/label", "user:bob", &["Bob"]),
    ("out/later", "user:bob", &["Bob"]),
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
        .writes(&main, "out/label", "user:bob", "Changed")
        .await?;
    store.writes(&main, "user/name", "user:cat", "Cat").await?;
    store.holds(&main, &KEPT[..2], "after a commit").await?;
    let after: [(&str, &str, &[&str]); 2] = [
        ("out/label", "user:bob", &["Changed"]),
        ("out/label", "user:cat", &["Cat"]),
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
    let nick: [(&str, &str, &[&str]); 1] = [("user/nick", "user:bob", &[])];
    store
        .holds(&main, &nick, "the rule that withdraws ran over Bob")
        .await?;
    assert_eq!(store.aliases(&main).await?, 2, "what derives answers");

    store
        .writes(&main, "out/label", "user:bob", "Changed")
        .await?;
    let bob: [(&str, &str, &[&str]); 1] = [("out/label", "user:bob", &["Changed"])];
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
        assert_ne!(before, [now.clone()], "0.5.0 named it another way");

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
    let refused = store.writes(&main, "user/name", "user:cat", "Cat").await;
    assert!(
        matches!(refused, Err(CommitError::NeedsMigration(_))),
        "{refused:?}"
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
    store.writes(&main, "user/name", "user:cat", "Cat").await?;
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
            .writes(&main, "out/label", "user:bob", "Changed")
            .await?;
        store.writes(&main, "plain/note", "id:one", "after").await?;
        store.holds(&main, &KEPT[..2], ends).await?;
        let bob: [(&str, &str, &[&str]); 1] = [("out/label", "user:bob", &["Changed"])];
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
            .writes(&main, "out/label", "user:bob", "Changed")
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
            ("out/label", "user:ann", &["Edited"]),
            ("out/label", "user:bob", &["Changed"]),
            ("out/label", "user:dan", &["Dan"]),
            ("out/label", "user:eve", &["Eve"]),
        ];
        store.holds(&main, &label, "migrated again").await?;
        let noted: &[&str] = if replaces { &[] } else { &["Eve"] };
        let noted: [(&str, &str, &[&str]); 1] = [("out/noted", "user:eve", noted)];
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
        terms.insert("this".into(), Term::from(Value::Entity(of.parse()?)));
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
    let names: &[(&str, &str)] = &[("user:ann", "Ann"), ("user:bob", "Bob")];
    // What 0.5.0 answered on this branch, and for `out/`, which it had not
    // written for what the last pull brought, what its rules read.
    let answered = [
        ("user/tag", "many", every),
        ("user/tag", "one", last),
        ("see/tag", "many", every),
        ("see/last", "one", last),
        ("out/tag", "many", every),
        ("out/last", "one", last),
        ("user/name", "one", names),
        ("see/name", "one", names),
    ];
    for (the, count, expected) in answered {
        let rows = store.answers(&main, counted(the, count)?).await?;
        let rows: Vec<(&str, &str)> = rows.iter().map(|(of, is)| (&**of, &**is)).collect();
        assert_eq!(rows, expected, "{the} as {count}");
    }

    // And for what is written from now on.
    for tag in ["old", "new"] {
        let mut tags = Changes::new();
        let (the, of) = ("user/tag".parse()?, "user:cat".parse()?);
        tags.associate(the, of, text(tag), Cardinality::Many);
        let written = main.transaction().assert(tags).commit();
        written.publish().perform(&store.session).await?;
        main.refresh(&store.session).await?;
    }
    for (the, count, expected) in [
        ("out/tag", "many", &["new", "old"][..]),
        ("see/tag", "many", &["new", "old"]),
        ("out/last", "one", &["new"]),
        ("see/last", "one", &["new"]),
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
    store.writes(&mine, "user/name", "user:ann", "Ann").await?;
    for _ in 0..2 {
        store.pull(&mine, &peer).await?;
        assert!(!mine.needs_migration(&store.session).await?);
        store.writes(&mine, "user/name", "user:cat", "Cat").await?;
    }
    let waits = |reason: &RuleError| matches!(reason, RuleError::Older { .. });
    let missed = store.missed(&mine, alias()?).await?;
    assert!(missed.iter().any(waits), "a read says so: {missed:?}");
    let cat: [(&str, &str, &[&str]); 1] = [("out/label", "user:cat", &[])];
    store.holds(&mine, &cat, "the rules wait").await?;

    let migrated = store.migrate(&mine).await?;
    assert_eq!(migrated.rules.reinstalled.len(), 5, "{migrated:?}");
    assert_eq!(store.missed(&mine, alias()?).await?, vec![]);
    store.writes(&mine, "user/name", "user:eve", "Eve").await?;
    let eve: [(&str, &str, &[&str]); 1] = [("out/label", "user:eve", &["Eve"])];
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
        .writes(&joined, "user/name", "user:cat", "Cat")
        .await?;
    let cat: [(&str, &str, &[&str]); 1] = [("out/label", "user:cat", &["Cat"])];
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
        .flat_map(|rule| rule.concludes.iter().map(ToString::to_string))
        .collect();
    concludes.sort();
    assert_eq!(concludes, ["out/label", "user/alias"]);

    store.writes(&main, "user/name", "user:cat", "Cat").await?;
    let later: [(&str, &str, &[&str]); 1] = [("out/later", "user:cat", &["Cat"])];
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
        "deduce": { "with": { "out": { "the": "user/alias", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "name": { "the": "user/name", "as": "text:" } } },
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
