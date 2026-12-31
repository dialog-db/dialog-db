//! A branch migrated and pushed as one step: it goes forward once an upstream
//! took the migration, and is as it was where none did.
//!
//! The devices are replicas 0.5.0 wrote, so those tests are native only: each
//! is a directory of the native filesystem provider. In a browser the same step
//! is covered by [`it_goes_forward_with_its_upstream_or_not_at_all`], over a
//! branch laid out as the release before the last did.
#![cfg(feature = "helpers")]
#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::{AttributeStatement, Cardinality};
use dialog_repository::{CommitError, Download, PushError, SyncError};

#[cfg(not(target_arch = "wasm32"))]
#[path = "../src/repository/branch/migrate_once_tests/replica.rs"]
mod replica;

const QUERIED: Download = Download::QueriedRanges;

/// Two branches of one space, both laid out as an earlier release did, sync with
/// a third. The one whose push is refused is as it was, and migrates after.
#[dialog_common::test]
async fn it_goes_forward_with_its_upstream_or_not_at_all() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let shared = repo.branch("shared").open().perform(&session).await?;
    let main = repo.branch("main").open().perform(&session).await?;
    let other = repo.branch("other").open().perform(&session).await?;
    let named = |name: &str| -> Result<AttributeStatement> {
        Ok(AttributeStatement {
            the: "user/name".parse()?,
            of: format!("user:{name}").parse()?,
            is: name.to_string().into(),
            cardinality: Some(Cardinality::One),
        })
    };
    let written = main.transaction().assert(named("eve")?).commit().publish();
    written.perform(&session).await?;
    for branch in [&main, &other] {
        branch.set_upstream(&shared).perform(&session).await?;
    }
    main.push().perform(&session).await?;
    other.pull(QUERIED).perform(&session).await?;
    for (branch, name) in [(&main, "ann"), (&other, "bob")] {
        let written = branch.transaction().assert(named(name)?).commit().publish();
        written.perform(&session).await?;
        branch.rekey_storage(0).perform(&session).await?;
        assert!(branch.needs_migration(&session).await?);
    }

    let head = main.revision();
    let begun = main.migration().to_push().perform(&session).await?;
    let batch = begun.expect("a head").batch;
    let moved = other.migrate().sync(QUERIED).perform(&session).await?;
    assert_eq!(moved.revision, other.revision());
    let refused = batch.migrate().push(&main).perform(&session).await;
    assert!(
        matches!(
            refused,
            Err(SyncError::Push(PushError::NonFastForward { .. }))
        ),
        "{refused:?}"
    );
    main.refresh(&session).await?;
    assert_eq!(main.revision(), head);
    assert!(main.needs_migration(&session).await?);
    let written = main.transaction().assert(named("cat")?).commit().publish();
    let refused = written.perform(&session).await;
    assert!(
        matches!(refused, Err(CommitError::NeedsMigration(_))),
        "{refused:?}"
    );

    main.migrate().sync(QUERIED).perform(&session).await?;
    assert!(!main.needs_migration(&session).await?);
    shared.refresh(&session).await?;
    assert_eq!(shared.revision(), main.revision());
    other.pull(QUERIED).perform(&session).await?;
    assert_eq!(
        other.revision().map(|head| head.tree),
        main.revision().map(|head| head.tree)
    );
    let written = main.transaction().assert(named("cat")?).commit().publish();
    written.perform(&session).await?;
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
mod devices {
    use super::*;
    use dialog_corpus::{Changes, Entity, Fact, Selector, Update as _, Value};
    use dialog_credentials::Credential;
    use dialog_peer::{Peer, Session};
    use dialog_query::InductiveRule;
    use dialog_repository::helpers::{Failing, Interposing, Refusal, Under};
    use dialog_repository::{
        Branch, Migrated, Migration, PullError, Repository, RepositoryExt as _, Revision,
    };
    use dialog_storage::provider::storage::NativeSpace;
    use futures_util::TryStreamExt as _;
    use serde_json::json;
    use std::sync::Arc;

    use super::replica::{Replica, SPACE};

    const DEVICES: &[u8] =
        include_bytes!("../src/repository/branch/transaction/fixtures/v0.5.0-devices.json.zst");

    /// The branch both devices sync with. Its head is older than theirs.
    const SHARED: &str = "third";

    /// What each device holds once it is migrated: Ann was named, the rules of
    /// 0.5.0 ran, and a person edited what they wrote. Bob came by a pull 0.5.0
    /// ran no rule over.
    const KEPT: [(&str, &str, &[&str]); 4] = [
        ("app.out/label", "user:ann", &["Edited"]),
        ("app.out/later", "user:ann", &["Kept"]),
        ("app.out/label", "user:bob", &["Bob"]),
        ("app.out/later", "user:bob", &["Bob"]),
    ];

    fn text(is: &str) -> Value {
        Value::String(is.to_string())
    }

    fn entity(is: &str) -> Value {
        Value::Entity(is.parse().expect("an entity"))
    }

    /// A replica 0.5.0 wrote, open here.
    struct Store {
        repo: Arc<Repository<Credential>>,
        session: Peer<NativeSpace, Session>,
        _replica: Replica,
    }

    impl Store {
        async fn open() -> Result<Self> {
            let replica = Replica::open(DEVICES).await?;
            let session = replica.session.clone();
            let repo = replica.peer.space(SPACE).open().perform(&session).await?;
            Ok(Self {
                repo: Arc::new(repo),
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

        /// Writes one value, as a person would.
        async fn writes(
            &self,
            branch: &Branch,
            the: &str,
            of: &str,
            is: Value,
        ) -> Result<(), CommitError> {
            let written = branch.transaction().assert(said(the, of, is));
            written.commit().publish().perform(&self.session).await?;
            branch.refresh(&self.session).await?;
            Ok(())
        }
    }

    fn said(the: &str, of: &str, is: Value) -> Changes {
        let mut changes = Changes::new();
        let (the, of) = (the.parse().expect("a name"), of.parse().expect("an entity"));
        changes.associate(the, of, is, Cardinality::One);
        changes
    }

    /// Two devices that hold what 0.5.0 wrote, and the branch both sync with.
    struct Devices {
        store: Store,
        main: Branch,
        other: Branch,
    }

    impl Devices {
        async fn open() -> Result<Self> {
            let store = Store::open().await?;
            let shared = store.branch(SHARED).await?;
            let (main, other) = (store.branch("main").await?, store.branch("other").await?);
            for branch in [&main, &other] {
                let tracked = branch.set_upstream(&shared).perform(&store.session);
                tracked.await?;
            }
            Ok(Self { store, main, other })
        }

        /// The head of the branch both sync with.
        async fn shared(&self) -> Result<Option<Revision>> {
            Ok(self.store.branch(SHARED).await?.revision())
        }

        async fn sync(&self, branch: &Branch) -> Result<Migrated, SyncError> {
            let synced = branch.migrate().sync(QUERIED).perform(&self.store.session);
            let migrated = synced.await?;
            branch
                .refresh(&self.store.session)
                .await
                .map_err(CommitError::from)?;
            Ok(migrated)
        }

        /// Pulls and pushes `branch`, as a device does once it has migrated.
        async fn round(&self, branch: &Branch) -> Result<()> {
            let session = &self.store.session;
            branch.pull(QUERIED).perform(session).await?;
            branch.push().perform(session).await?;
            branch.refresh(session).await?;
            Ok(())
        }

        /// Asserts that nothing is left to do on `branch`, whose upstream holds
        /// what it does: no migration, no pull and no push.
        async fn settled(&self, branch: &Branch, when: &str) -> Result<()> {
            let session = &self.store.session;
            let head = branch.revision();
            assert_eq!(self.shared().await?, head, "{when}: the upstream has it");
            assert!(!branch.needs_migration(session).await?, "{when}");
            let again = branch.migrate().sync(QUERIED).perform(session).await?;
            assert!(again.is_empty(), "{when}: {again:?}");
            branch.refresh(session).await?;
            assert_eq!(branch.revision(), head, "{when}: nothing is written again");
            assert_eq!(
                self.shared().await?,
                head,
                "{when}: nothing is pushed again"
            );
            Ok(())
        }
    }

    /// One call moves the branch and its upstream to one head, and the other device
    /// follows it, with what a person wrote on each.
    #[dialog_common::test]
    async fn it_migrates_and_pushes_as_one_step() -> Result<()> {
        let devices = Devices::open().await?;
        let Devices { store, main, other } = &devices;
        let migrated = devices.sync(main).await?;
        assert!(!migrated.stored.is_empty(), "{migrated:?}");
        assert_eq!(migrated.revision, main.revision());
        devices.settled(main, "the first").await?;

        devices.sync(other).await?;
        devices.settled(other, "the second").await?;
        devices.round(main).await?;
        let trees = [main, other].map(|branch| branch.revision().expect("a head").tree);
        assert_eq!(trees[0], trees[1]);
        for (at, branch) in [main, other].into_iter().enumerate() {
            store.holds(branch, &KEPT, "both moved").await?;
            let note = format!("written by {at}");
            store
                .writes(branch, "plain/note", "id:three", text(&note))
                .await?;
        }
        Ok(())
    }

    /// A migration the upstream refuses, as another device pushed since the pull, is
    /// given up: the head stays, the migration is due as before, a commit is
    /// refused as before, and what was edited on the other device meanwhile is not
    /// undone by the migration that follows.
    #[dialog_common::test]
    async fn it_leaves_the_branch_as_it_was_where_the_push_is_refused() -> Result<()> {
        let devices = Devices::open().await?;
        let Devices { store, main, other } = &devices;
        let session = &store.session;
        let head = main.revision();
        let begun = main.migration().to_push().perform(session).await?;
        let batch = begun.expect("a head").batch;

        devices.sync(other).await?;
        let mine = entity("mine:after");
        store
            .writes(other, "view/over", "id:view", mine.clone())
            .await?;
        devices.round(other).await?;
        let theirs = devices.shared().await?;

        let refused = batch.migrate().push(main).perform(session).await;
        assert!(
            matches!(
                refused,
                Err(SyncError::Push(PushError::NonFastForward { .. }))
            ),
            "{refused:?}"
        );
        // The replica as another process opens it.
        let main = &store.branch("main").await?;
        assert_eq!(main.revision(), head, "the head stays");
        assert_eq!(devices.shared().await?, theirs, "the upstream stays");
        assert!(main.needs_migration(session).await?);
        let refused = store
            .writes(main, "plain/note", "id:three", text("lost"))
            .await;
        assert!(
            matches!(refused, Err(CommitError::NeedsMigration(_))),
            "{refused:?}"
        );

        devices.sync(main).await?;
        devices.settled(main, "after another try").await?;
        devices.round(other).await?;
        for branch in [main, other] {
            let read = store.values(branch, "view/over", "id:view").await?;
            assert_eq!(
                read.as_slice(),
                std::slice::from_ref(&mine),
                "the edit stands"
            );
            store.holds(branch, &KEPT, "after another try").await?;
        }
        Ok(())
    }

    /// One call goes on by itself where another device pushes at any point of it.
    #[dialog_common::test]
    async fn it_tries_again_where_another_device_pushes_meanwhile() -> Result<()> {
        for at in 1.. {
            let devices = Devices::open().await?;
            let Devices { store, main, other } = &devices;
            let env = Interposing::new(store.session.clone());
            let repo = store.repo.clone();
            env.under(Under::CellWrite, at, move |session| {
                Box::pin(async move {
                    // Its own process: it shares none of what is held in this one.
                    let session = &Failing::cold(session.clone());
                    let moving = repo.branch("other").open().perform(session).await;
                    let moving = moving.expect("it opens");
                    let synced = moving.migrate().sync(QUERIED).perform(session).await;
                    synced.expect("the other device syncs");
                    let edit = said("view/over", "id:view", entity("mine:after"));
                    let written = moving.transaction().assert(edit).commit().publish();
                    written.perform(session).await.expect("it is written");
                    moving.push().perform(session).await.expect("it is pushed");
                })
            });
            let synced = main.migrate().sync(QUERIED).perform(&env).await;
            if !env.fired() {
                assert!(at > 3, "the push is among the writes: {at}");
                return Ok(());
            }
            let when = format!("at write {at}");
            assert!(synced.is_ok(), "{when}: {synced:?}");
            main.refresh(&store.session).await?;
            other.refresh(&store.session).await?;
            // The other device's push can land after this one's.
            devices.round(main).await?;
            devices.settled(main, &when).await?;
            let read = store.values(main, "view/over", "id:view").await?;
            assert_eq!(read, [entity("mine:after")], "{when}: the edit stands");
            store.holds(main, &KEPT, &when).await?;
        }
        Ok(())
    }

    /// Another process of the same device (a second tab) does the same at any point
    /// of it: both end at one head, and nothing is moved twice.
    #[dialog_common::test]
    async fn it_ends_the_same_beside_another_process() -> Result<()> {
        for at in 1.. {
            let devices = Devices::open().await?;
            let Devices { store, main, other } = &devices;
            let env = Interposing::new(store.session.clone());
            let repo = store.repo.clone();
            env.under(Under::CellWrite, at, move |session| {
                Box::pin(async move {
                    // Its own process: it shares none of what is held in this one.
                    let session = &Failing::cold(session.clone());
                    let beside = repo.branch("main").open().perform(session).await;
                    let beside = beside.expect("it opens");
                    let synced = beside.migrate().sync(QUERIED).perform(session).await;
                    synced.expect("the other process syncs");
                    let edit = said("view/over", "id:view", entity("mine:after"));
                    let written = beside.transaction().assert(edit).commit().publish();
                    written.perform(session).await.expect("it is written");
                })
            });
            let synced = main.migrate().sync(QUERIED).perform(&env).await;
            if !env.fired() {
                return Ok(());
            }
            let when = format!("at write {at}");
            assert!(synced.is_ok(), "{when}: {synced:?}");
            main.refresh(&store.session).await?;
            devices.round(main).await?;
            devices.settled(main, &when).await?;
            let read = store.values(main, "view/over", "id:view").await?;
            assert_eq!(read, [entity("mine:after")], "{when}: the edit stands");
            devices.sync(other).await?;
            devices.settled(other, &when).await?;
            store.holds(other, &KEPT, &when).await?;
        }
        Ok(())
    }

    /// The process may end at any write of a cell, before the store takes it or
    /// after. The branch then holds the migration whole or not at all, a commit is
    /// refused where it does not, and another call ends as an undisturbed one does.
    #[dialog_common::test]
    async fn it_can_be_made_again_wherever_it_stops() -> Result<()> {
        for refusal in [Refusal::Cell, Refusal::CellTaken] {
            let (mut before, mut ahead) = (0, 0);
            for at in 1.. {
                let devices = Devices::open().await?;
                let Devices { store, main, other } = &devices;
                let when = format!("{refusal:?} {at}");
                let (head, base) = (main.revision(), devices.shared().await?);
                let env = Failing::cold(store.session.clone());
                env.refuse(refusal, at);
                let stopped = store.repo.branch("main").open().perform(&env).await?;
                let synced = stopped.migrate().sync(QUERIED).perform(&env).await;
                drop(stopped);
                if synced.is_ok() {
                    assert!(before > 0 && ahead > 0, "{refusal:?}: {before}, {ahead}");
                    break;
                }

                // The replica as another process opens it.
                let main = &store.branch("main").await?;
                let due = main.needs_migration(&store.session).await?;
                let shared = devices.shared().await?;
                if main.revision() == head {
                    assert!(due, "{when}: the branch has not moved");
                    let refused = store
                        .writes(main, "plain/note", "id:three", text("lost"))
                        .await;
                    assert!(
                        matches!(refused, Err(CommitError::NeedsMigration(_))),
                        "{when}: {refused:?}"
                    );
                    match shared == base {
                        true => before += 1,
                        false => ahead += 1,
                    }
                } else {
                    assert_eq!(main.revision(), shared, "{when}: moved once it was pushed");
                    assert!(!due, "{when}");
                }

                devices.sync(main).await?;
                devices.settled(main, &when).await?;
                if shared != base {
                    assert_eq!(shared, main.revision(), "{when}: what was pushed is taken");
                }
                devices.sync(other).await?;
                devices.settled(other, &when).await?;
                devices.round(main).await?;
                for branch in [main, other] {
                    store.holds(branch, &KEPT, &when).await?;
                }
            }
        }
        Ok(())
    }

    /// A chain that was not begun to be pushed is minted under the branch's own
    /// next versions, and one of another branch is no migration of this one: both
    /// are refused, and nothing is sent or written.
    #[dialog_common::test]
    async fn it_refuses_to_push_a_migration_begun_otherwise() -> Result<()> {
        let devices = Devices::open().await?;
        let Devices { store, main, other } = &devices;
        let session = &store.session;
        let (head, base) = (main.revision(), devices.shared().await?);
        for begun in [
            main.migration().perform(session).await?,
            other.migration().to_push().perform(session).await?,
        ] {
            let batch = begun.expect("a head").batch;
            let refused = batch.migrate().push(main).perform(session).await;
            assert!(
                matches!(
                    refused,
                    Err(SyncError::Commit(CommitError::NeedsMigration(_)))
                ),
                "{refused:?}"
            );
            main.refresh(session).await?;
            assert_eq!(main.revision(), head);
            assert_eq!(devices.shared().await?, base, "nothing is sent");
        }
        Ok(())
    }

    /// An application replaces its rules in a migration it pushes, and a commit made
    /// beside it is refused, and stands when it is made after.
    #[dialog_common::test]
    async fn it_pushes_what_an_application_adds() -> Result<()> {
        let devices = Devices::open().await?;
        let Devices { store, main, .. } = &devices;
        let session = &store.session;
        let begun = main.migration().to_push().perform(session).await?;
        let Migration { batch, rules, .. } = begun.expect("a head");
        let mut transaction = batch.transaction();
        for rule in rules {
            transaction = transaction.retract(rule);
        }
        // As notation says it: one that holds a label is left as it is.
        let rule: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": { "out": { "the": "app.out/label", "as": "text:" } } },
            "when": [{
                "assert": { "the": { "symbol:": "app.user/name" }, "cardinality": "one" },
                "where": { "of": { "?": { "name": "this" } }, "is": { "?": { "name": "out" } } }
            }],
            "unless": [{
                "assert": { "with": { "held": { "the": "app.out/label", "as": "text:" } } },
                "where": { "this": { "?": { "name": "this" } } }
            }]
        }))?;
        let transaction = transaction.assert(rule.clone());
        let batch = transaction.commit().perform(session).await?;
        let beside = store.branch("main").await?;
        let refused = store
            .writes(&beside, "plain/note", "id:three", text("beside"))
            .await;
        assert!(
            matches!(refused, Err(CommitError::NeedsMigration(_))),
            "{refused:?}"
        );
        let migrated = batch.migrate().push(main).perform(session).await?;
        assert_eq!(migrated.revision, main.revision());
        main.refresh(session).await?;
        devices.settled(main, "replaced").await?;
        store.holds(main, &KEPT[..3], "replaced").await?;
        let stored = Selector::new().the("dialog.rule/source".parse()?);
        let stored = main.claims().select(stored).to_owned().perform(session);
        let stored: Vec<Fact> = stored.await?.try_collect().await?;
        let stored: Vec<&Entity> = stored.iter().map(|fact| &fact.of).collect();
        assert_eq!(stored, [&rule.this()]);
        beside.refresh(session).await?;
        store
            .writes(&beside, "plain/note", "id:three", text("beside"))
            .await
            .expect("it is taken after the migration");
        let written: [(&str, &str, &[&str]); 1] = [("plain/note", "id:three", &["beside"])];
        store.holds(&beside, &written, "made after").await?;
        Ok(())
    }

    /// A device whose rules ran on 0.5.0 and that finds the space migrated, with
    /// nothing of its own to add, writes nothing: one that may only read has
    /// nothing to push then, and is not kept waiting for good.
    #[dialog_common::test]
    async fn it_mints_nothing_where_another_migrated_all_it_holds() -> Result<()> {
        let devices = Devices::open().await?;
        let session = &devices.store.session;
        let main = &devices.main;
        main.migrate().sync(QUERIED).perform(session).await?;
        main.refresh(session).await?;
        let head = main.revision();
        let late = devices.store.branch(SHARED).await?;
        assert_eq!(late.revision(), head);
        assert!(
            late.needs_migration(session).await?,
            "its own rules did not run"
        );
        late.set_upstream(main).perform(session).await?;

        let migrated = late.migrate().sync(QUERIED).perform(session).await?;
        assert_eq!(migrated.revision, None);
        late.refresh(session).await?;
        main.refresh(session).await?;
        assert_eq!((late.revision(), main.revision()), (head.clone(), head));
        assert!(!late.needs_migration(session).await?);
        devices
            .store
            .writes(&late, "plain/note", "id:late", text("after"))
            .await?;
        Ok(())
    }

    /// A branch with no upstream has nothing to push to, and is left as it was.
    #[dialog_common::test]
    async fn it_asks_for_an_upstream() -> Result<()> {
        let store = Store::open().await?;
        let main = store.branch("main").await?;
        let head = main.revision();
        let refused = main.migrate().sync(QUERIED).perform(&store.session).await;
        assert!(
            matches!(
                refused,
                Err(SyncError::Pull(PullError::BranchHasNoUpstream { .. }))
            ),
            "{refused:?}"
        );
        main.refresh(&store.session).await?;
        assert_eq!(main.revision(), head);
        assert!(main.needs_migration(&store.session).await?);
        Ok(())
    }

    /// What a person does on a device that has migrated.
    const ACTS: [&str; 5] = ["edits what a rule wrote", "takes back what a rule wrote", "takes back what a rule wrote for what had arrived", "points the view elsewhere", "takes the view back"];

    async fn acts(store: &Store, branch: &Branch, act: &str) -> Result<()> {
        let (the, of, is) = match act {
            "edits what a rule wrote" => ("app.out/label", "user:ann", Some(text("Later"))),
            "takes back what a rule wrote" => ("app.out/label", "user:ann", None),
            "takes back what a rule wrote for what had arrived" => ("app.out/label", "user:bob", None),
            "points the view elsewhere" => ("view/over", "id:view", Some(entity("mine:after"))),
            _ => ("view/over", "id:view", None),
        };
        match is {
            Some(is) => store.writes(branch, the, of, is).await?,
            None => {
                let mut changes = Changes::new();
                for is in store.values(branch, the, of).await? { changes.dissociate(the.parse()?, of.parse()?, is); }
                branch.transaction().assert(changes).commit().publish().perform(&store.session).await?;
                branch.refresh(&store.session).await?;
            }
        }
        Ok(())
    }

    /// All that is looked at, in one line.
    async fn all(store: &Store, branch: &Branch) -> Result<String> {
        let mut line = String::new();
        for (the, of) in [("app.out/label", "user:ann"), ("app.out/later", "user:ann"), ("app.out/label", "user:bob"), ("app.out/later", "user:bob"), ("view/over", "id:view")] {
            let mut is: Vec<String> = store.values(branch, the, of).await?.iter().map(|is| match is { Value::String(is) => is.to_string(), Value::Entity(is) => is.to_string().chars().take(14).collect(), is => format!("{is:?}") }).collect();
            is.sort();
            line += &format!("{the} {of}={is:?} ");
        }
        Ok(line)
    }

    async fn level(devices: &Devices, wanted: &str, when: &str) -> Result<bool> {
        let Devices { store, main, other } = devices;
        for _ in 0..2 { for branch in [main, other] {
            branch.refresh(&store.session).await?;
            if let Err(e) = devices.sync(branch).await { println!("R {when}: SYNC FAILED {e:#}"); return Ok(false) }
        } }
        let (a, b) = (all(store, main).await?, all(store, other).await?);
        let trees = [main, other].map(|branch| branch.revision().expect("a head").tree);
        let mut good = true;
        if a != b || trees[0] != trees[1] { good = false; println!("R {when}: NOT LEVEL\n   {a}\n   {b}"); }
        if a != wanted { good = false; println!("R {when}: OTHER THAN UNDISTURBED\n   {a}\n   {wanted}"); }
        for branch in [main, other] { if branch.needs_migration(&store.session).await? { good = false; println!("R {when}: STILL DUE") } }
        Ok(good)
    }

    /// Undisturbed: main moves, the other follows and somebody acts there.
    async fn undisturbed(act: &str) -> Result<String> {
        let devices = Devices::open().await?;
        devices.sync(&devices.main).await?;
        devices.sync(&devices.other).await?;
        acts(&devices.store, &devices.other, act).await?;
        level(&devices, "", "undisturbed (differs from nothing by itself)").await?;
        all(&devices.store, &devices.main).await
    }

    /// main stops at each write; the other device moves, somebody acts there and it
    /// is pushed; main goes on, by the call or, `alone`, by today's three.
    #[dialog_common::test]
    async fn review_s1_stopped_and_the_other_went_on() -> Result<()> {
        for act in ACTS {
            let wanted = undisturbed(act).await?;
            for alone in [false, true] { for refusal in [Refusal::Cell, Refusal::CellTaken] {
                let (mut good, mut ran, mut ahead) = (0, 0, 0);
                for at in 1.. {
                    let devices = Devices::open().await?;
                    let Devices { store, other, .. } = &devices;
                    let base = devices.shared().await?;
                    let env = Failing::cold(store.session.clone());
                    env.refuse(refusal, at);
                    let stopped = store.repo.branch("main").open().perform(&env).await?;
                    let synced = stopped.migrate().sync(QUERIED).perform(&env).await;
                    drop(stopped);
                    if synced.is_ok() { break }
                    let taken = devices.shared().await? != base;
                    ahead += usize::from(taken);
                    let when = format!("S1 {act}, alone {alone}, {refusal:?} {at}, taken {taken}");
                    let main = &store.branch("main").await?;
                    if alone { if main.needs_migration(&store.session).await? { main.migrate().perform(&store.session).await?; main.refresh(&store.session).await?; } }
                    devices.sync(other).await?;
                    acts(store, other, act).await?;
                    devices.round(other).await?;
                    ran += 1;
                    good += usize::from(level(&devices, &wanted, &when).await?);
                }
                println!("R S1 {act}, alone {alone}, {refusal:?}: {good} of {ran} as undisturbed, {ahead} stopped after the push was taken");
            } }
        }
        Ok(())
    }

    /// As s1 without a stop: the other moved first, main moves after. For what is
    /// known of a device that moves later (#2295).
    #[dialog_common::test]
    async fn review_s0_the_later_one() -> Result<()> {
        for act in ACTS {
            let wanted = undisturbed(act).await?;
            let devices = Devices::open().await?;
            devices.sync(&devices.other).await?;
            acts(&devices.store, &devices.other, act).await?;
            devices.round(&devices.other).await?;
            let good = level(&devices, &wanted, &format!("S0 {act}")).await?;
            println!("R S0 {act}: {good}");
        }
        Ok(())
    }

    /// Two processes of one device and another device, all at once, each with its own
    /// handles; which goes on when is drawn at random. Then somebody acts on each.
    #[dialog_common::test]
    async fn review_s2_at_once() -> Result<()> {
        let (mut failed, mut good, mut unlevel) = (std::collections::BTreeMap::new(), 0, 0);
        const RUNS: u64 = 120;
        for seed in 0..RUNS {
            let devices = Devices::open().await?;
            let Devices { store, main, other } = &devices;
            let one = |name: &'static str, salt: u64| { let session = store.session.clone(); let repo = store.repo.clone(); async move {
                let session = Failing::cold(session);
                let mut state = (seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ salt.wrapping_mul(0xBF58_476D_1CE4_E5B9);
                let branch = repo.branch(name).open().perform(&session).await.expect("opens");
                let mut work = Box::pin(async { branch.migrate().sync(QUERIED).perform(&session).await });
                let done = std::future::poll_fn(|cx| {
                    state ^= state << 13; state ^= state >> 7; state ^= state << 17;
                    if state % 3 != 0 { cx.waker().wake_by_ref(); return std::task::Poll::Pending }
                    work.as_mut().poll(cx)
                }).await;
                done.map(drop).map_err(|e| format!("{e:#}").chars().take(110).collect::<String>())
            } };
            let (a, b, c) = futures_util::future::join3(one("main", 1), one("main", 2), one("other", 3)).await;
            for (who, done) in [("main", a), ("main beside", b), ("other", c)] { if let Err(e) = done { *failed.entry(format!("{who}: {e}")).or_insert(0) += 1; } }
            for branch in [main, other] { branch.refresh(&store.session).await?; }
            let heads = [main.needs_migration(&store.session).await?, other.needs_migration(&store.session).await?];
            if heads != [false, false] { println!("R S2 seed {seed}: still due {heads:?}"); }
            for branch in [main, other] { devices.sync(branch).await?; }
            acts(store, main, "points the view elsewhere").await?;
            acts(store, main, "takes back what a rule wrote").await?;
            for _ in 0..2 { for branch in [main, other] { devices.sync(branch).await?; } }
            let (x, y) = (all(store, main).await?, all(store, other).await?);
            if x == y { good += 1 } else { unlevel += 1; println!("R S2 seed {seed} NOT LEVEL\n  {x}\n  {y}") }
            if seed == 0 { println!("R S2 {x}"); }
            let right = x.contains("app.out/label user:ann=[] ") && x.contains("view/over id:view=[\"mine:after\"]") && x.contains("app.out/later user:ann=[\"Kept\"]");
            if !right { println!("R S2 seed {seed} WRONG {x}"); }
        }
        println!("R S2 of {RUNS}: level {good}, not {unlevel}; calls that failed: {failed:?}");
        Ok(())
    }
}

/// Devices that share a space 0.5.0 wrote through a remote.
#[cfg(not(target_arch = "wasm32"))]
mod remote {
    use super::*;
    use dialog_capability::Subject;
    use dialog_corpus::{Changes, Fact, Selector, Update as _, Value};
    use dialog_credentials::{Ed25519Signer, SignerCredential};
    use dialog_effects::MethodExt as _;
    use dialog_effects::archive::ArchiveError;
    use dialog_effects::storage::Location;
    use dialog_peer::helpers::Seed;
    use dialog_peer::{Peer, Session};
    use dialog_remote_fs::FsAddress;

    use dialog_repository::{
        Branch, ConnectedBranch, PullError, Repository, RepositoryExt as _, SiteAddress,
        UploadError, contact,
    };
    use dialog_storage::provider::storage::VolatileSpace;
    use dialog_varsig::Principal as _;
    use futures_util::TryStreamExt as _;
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::{Path, PathBuf};
    use tempfile::TempDir;

    use super::replica::unpack;

    const SHARED: &[u8] =
        include_bytes!("../src/repository/branch/transaction/fixtures/v0.5.0-shared-20.json.zst");

    /// The directory the space is shared in.
    fn shared() -> Result<TempDir> {
        let shared = tempfile::tempdir()?;
        unpack(SHARED, shared.path())?;
        Ok(shared)
    }

    /// Every file under `at`, with what it holds.
    fn files(at: &Path) -> Result<BTreeMap<PathBuf, Vec<u8>>> {
        let mut found = BTreeMap::new();
        for entry in fs::read_dir(at)? {
            let path = entry?.path();
            match path.is_dir() {
                true => found.extend(files(&path)?),
                false => drop(found.insert(path.clone(), fs::read(&path)?)),
            }
        }
        Ok(found)
    }

    /// What a device may do in the space.
    enum May {
        Write,
        Read,
    }

    struct Device {
        session: Peer<VolatileSpace, Session>,
        branch: Branch,
        tracked: ConnectedBranch,
    }

    impl Device {
        /// A device that holds nothing of the space yet.
        async fn join(shared: &Path, seed: u64, may: May) -> Result<Self> {
            let keys = Seed::new(seed);
            let (session, peer) = keys.session_with_peer().await;
            let owner = Ed25519Signer::import(&[7; 32]).await?;
            let owner: Repository<SignerCredential> = SignerCredential::from(owner).into();
            let grant = match may {
                May::Write => {
                    let all = owner.access().claim(&owner).delegate(peer.did());
                    all.perform(&session).await?
                }
                May::Read => {
                    let reads = Subject::from(owner.did()).reader();
                    let reads = owner.access().claim(reads).delegate(peer.did());
                    reads.perform(&session).await?
                }
            };
            peer.access().save(grant).perform(&session).await?;
            let replica = peer
                .space(keys.name("replica"))
                .create()
                .with_credential(keys.signer("replica").await?)
                .perform(&session)
                .await?;
            let site = Location::at(shared.join("site").to_string_lossy().to_string());
            let address = SiteAddress::Fs(FsAddress::new(site));
            let host = Ed25519Signer::import(&[9; 32]).await?;
            let named = contact(host.did()).add_address(address).name("origin");
            named.perform(&session).await?;
            let origin = contact("origin").connect().repository(owner.did());
            let origin = origin.open().perform(&session).await?;
            let branch = replica.branch("main").open().perform(&session).await?;
            let tracked = origin.branch("main").open().perform(&session).await?;
            branch
                .set_upstream(tracked.clone())
                .perform(&session)
                .await?;
            Ok(Self {
                session,
                branch,
                tracked,
            })
        }

        async fn sync(&self) -> Result<(), SyncError> {
            let synced = self.branch.migrate().sync(Download::Everything);
            let synced = synced.perform(&self.session).await;
            self.branch.refresh(&self.session).await.expect("it reads");
            synced.map(drop)
        }

        async fn note(&self) -> Result<Vec<Value>> {
            let note = Selector::new()
                .of("id:one".parse()?)
                .the("plain/note".parse()?);
            let facts = self.branch.claims().select(note).to_owned();
            let facts: Vec<Fact> = facts.perform(&self.session).await?.try_collect().await?;
            Ok(facts.into_iter().map(|fact| fact.is).collect())
        }

        async fn writes(&self, is: &str) -> Result<(), CommitError> {
            let mut changes = Changes::new();
            let (the, of) = ("plain/note".parse(), "id:one".parse());
            let (the, of) = (the.expect("a relation"), of.expect("an entity"));
            changes.associate(the, of, Value::String(is.into()), Cardinality::One);
            let written = self.branch.transaction().assert(changes).commit().publish();
            written.perform(&self.session).await?;
            Ok(())
        }

        /// It reads what it held, and a save is refused.
        async fn waits(&self) -> Result<()> {
            assert!(self.branch.needs_migration(&self.session).await?);
            assert_eq!(self.note().await?, [Value::String("first".into())]);
            let refused = self.writes("second").await;
            assert!(
                matches!(refused, Err(CommitError::NeedsMigration(_))),
                "{refused:?}"
            );
            assert_eq!(self.note().await?, [Value::String("first".into())]);
            Ok(())
        }
    }

    /// A space nobody shares migrates by itself: it has no upstream to ask.
    #[dialog_common::test]
    async fn it_migrates_a_space_without_a_remote_alone() -> Result<()> {
        let shared = shared()?;
        let device = Device::join(shared.path(), 1, May::Write).await?;
        let pull = device.branch.pull(Download::Everything);
        pull.perform(&device.session).await?;
        let unset = device.branch.unset_upstream(device.tracked.clone());
        unset.perform(&device.session).await?;
        drop(shared);
        device.waits().await?;
        device.branch.migrate().perform(&device.session).await?;
        device.branch.refresh(&device.session).await?;
        assert!(!device.branch.needs_migration(&device.session).await?);
        device.writes("second").await?;
        assert_eq!(device.note().await?, [Value::String("second".into())]);
        Ok(())
    }

    /// Where the remote is out of reach the call says so, and not that a
    /// migration is due. The device reads on, and migrates once it is back.
    #[dialog_common::test]
    async fn it_waits_for_a_remote_out_of_reach() -> Result<()> {
        let shared = shared()?;
        let device = Device::join(shared.path(), 1, May::Write).await?;
        let pull = device.branch.pull(Download::Everything);
        pull.perform(&device.session).await?;
        let head = device.branch.revision();
        let (site, away) = (shared.path().join("site"), shared.path().join("away"));
        fs::rename(&site, &away)?;
        let refused = device.sync().await;
        assert!(
            matches!(
                refused,
                Err(SyncError::Pull(PullError::FetchRemoteBranch(_)))
            ),
            "{refused:?}"
        );
        assert_eq!(device.branch.revision(), head);
        device.waits().await?;

        if site.exists() {
            fs::remove_dir_all(&site)?;
        }
        fs::rename(&away, &site)?;
        device.sync().await?;
        device.writes("second").await?;
        device.sync().await?;
        let other = Device::join(shared.path(), 2, May::Write).await?;
        other.sync().await?;
        assert_eq!(other.note().await?, [Value::String("second".into())]);
        Ok(())
    }

    /// One who may only read cannot migrate the space: its push is refused,
    /// nothing is written to the remote, and it reads on in the earlier form.
    /// Once somebody who may write migrated the space, it takes that.
    #[dialog_common::test]
    async fn it_takes_the_migration_of_another_where_it_may_only_read() -> Result<()> {
        let shared = shared()?;
        let reader = Device::join(shared.path(), 1, May::Read).await?;
        let before = files(shared.path())?;
        let refused = reader.sync().await;
        assert!(
            matches!(
                refused,
                Err(SyncError::Push(PushError::Upload(
                    UploadError::RemoteWrite(ArchiveError::Authorization(_))
                )))
            ),
            "{refused:?}"
        );
        reader.waits().await?;
        assert_eq!(files(shared.path())?, before, "nothing is written");

        let writer = Device::join(shared.path(), 2, May::Write).await?;
        writer.sync().await?;
        writer.writes("second").await?;
        writer.sync().await?;
        reader.sync().await?;
        assert!(!reader.branch.needs_migration(&reader.session).await?);
        assert_eq!(reader.note().await?, [Value::String("second".into())]);
        assert_eq!(reader.branch.revision(), writer.branch.revision());
        Ok(())
    }
}
