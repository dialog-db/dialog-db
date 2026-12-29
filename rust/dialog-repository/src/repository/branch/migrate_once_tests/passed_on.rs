//! What a branch that waits for its migration is made into: every branch that
//! takes its head over waits as well, whichever way it came by it. And what a
//! migration leaves where it has little to do.

use super::*;
use dialog_effects::MethodExt as _;
use dialog_effects::branch::prelude::{
    BranchExt as _, BranchesExt as _, CreateBranchExt as _, CreateRevisionExt as _,
};

/// Two branches wrote one cell on 0.5.0, unknown to each other
/// (`transaction/fixtures/README.md`).
const CROSSED: &[u8] = include_bytes!("../transaction/fixtures/v0.5.0-crossed.json.zst");

/// `main` was migrated and then pulled what a device on 0.5.0 wrote, a rule
/// among it. A branch made from it is refused a commit and a push as it is,
/// with nothing written, and once migrated it runs that rule.
#[dialog_common::test]
async fn it_waits_as_the_branch_it_was_made_from_does() -> Result<()> {
    for how in [
        "is reset to its head",
        "is reset to a commit on a snapshot of it",
        "is created at its head",
        "pulls it",
        "pulls it into a branch of its own",
        "is pulled from one that pulled it",
    ] {
        let store = Store::open(DEVICES).await?;
        let env = &store.session;
        let main = store.branch("main").await?;
        store.migrate(&main).await?;
        let made = match how {
            "pulls it into a branch of its own" => {
                let other = store.branch("other").await?;
                store.migrate(&other).await?;
                assert!(!other.needs_migration(env).await?, "{how}: not before");
                other
            }
            _ => store.branch("made").await?,
        };
        store.pull(&main, &store.branch("late").await?).await?;
        let head = main.revision().expect("a head");
        assert_ne!(head.format.level()?, 0, "{how}: this release minted it");
        assert!(main.needs_migration(env).await?, "{how}");
        match how {
            "is reset to its head" => made.reset(head).perform(env).await?,
            "is created at its head" => {
                let branches = main.subject().writer().branches();
                let create = branches.branch(made.name()).create().revision(head);
                create.perform(env).await?;
            }
            "is reset to a commit on a snapshot of it" => {
                let snapshot = main.snapshot().expect("a head");
                let mut note = Changes::new();
                let (the, of) = ("plain/note".parse()?, "id:snapshot".parse()?);
                note.associate(the, of, text("taken"), Cardinality::One);
                let written = snapshot.transaction().assert(note).commit();
                written.perform(env).await?;
                assert_ne!(snapshot.revision(), head, "{how}: it was minted on");
                made.reset(snapshot.revision()).perform(env).await?;
            }
            "is pulled from one that pulled it" => {
                let between = store.branch("between").await?;
                store.pull(&between, &main).await?;
                store.pull(&made, &between).await?;
            }
            _ => store.pull(&made, &main).await?,
        }
        made.refresh(env).await?;

        let head = made.revision();
        for made in [&made, &store.branch(made.name()).await?] {
            assert!(made.needs_migration(env).await?, "{how}: it waits");
            let refused = store.writes(made, "app.user/name", "user:cat", "Cat").await;
            assert!(
                matches!(refused, Err(CommitError::NeedsMigration(_))),
                "{how}: {refused:?}"
            );
            let shared = store.branch("shared").await?;
            let refused = made.push().to(&shared).perform(env).await;
            assert!(
                matches!(refused, Err(PushError::NeedsMigration { .. })),
                "{how}: {refused:?}"
            );
            made.refresh(env).await?;
            assert_eq!(made.revision(), head, "{how}: nothing is written");
            shared.refresh(env).await?;
            assert_eq!(shared.revision(), None, "{how}: nothing is pushed");
        }

        let migrated = store.migrate(&made).await?;
        assert!(!migrated.rules.reinstalled.is_empty(), "{how}");
        assert!(!made.needs_migration(env).await?, "{how}: migrated");
        store
            .writes(&made, "app.user/name", "user:cat", "Cat")
            .await?;
        let cat = [("app.out/noted", "user:cat", ["Cat"].as_slice())];
        store.holds(&made, &cat, how).await?;
        // The migration of one is not that of the other.
        assert!(main.needs_migration(env).await?, "{how}: main waits still");
    }
    Ok(())
}

/// A reference to a concept stands under a value a device wrote later that had
/// not seen it. The migration leaves it as it is: written anew under the
/// concept's new name it would stand over the later value.
#[dialog_common::test]
async fn it_carries_no_reference_from_under_a_later_value() -> Result<()> {
    let store = Store::open(CROSSED).await?;
    let main = store.branch("main").await?;
    let before = store.values(&main, "view/over", "id:view").await?;
    let [Value::Entity(_), Value::String(_)] = &before[..] else {
        panic!("both are held: {before:?}");
    };
    let read = async || {
        let predicate = serde_json::from_value(json!({
            "with": { "out": { "the": "view/over", "cardinality": "one" } }
        }))?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("out".into(), Term::var("out"));
        let rows = main.select(ConceptQuery { predicate, terms });
        let rows = rows.perform(&store.session).try_vec().await?;
        let rows = rows.iter().map(|row| Ok(row.get::<Value>("out")?));
        rows.collect::<Result<Vec<Value>>>()
    };
    assert_eq!(read().await?, [text("mine")], "the later one is read");

    let migrated = store.migrate(&main).await?;
    assert_eq!(migrated.rules.reinstalled.len(), 1, "{migrated:?}");
    assert_eq!(read().await?, [text("mine")], "and is after the migration");
    let after = store.values(&main, "view/over", "id:view").await?;
    assert_eq!(after, before, "nothing is written there");
    Ok(())
}

/// A branch 0.5.0 stored no rule on has nothing to convert. Its migration
/// leaves a head of this release all the same, and is over: a second writes
/// nothing, and the branch saves.
#[dialog_common::test]
async fn it_ends_the_migration_of_a_branch_without_rules() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let third = store.branch("third").await?;
    assert!(store.stored(&third).await?.is_empty(), "no rule is there");
    assert!(third.needs_migration(&store.session).await?);
    let head = third.revision();
    let cell = third.induction_cell();
    cell.resolve().perform(&store.session).await?;
    let mark = cell.content().expect("0.5.0 marked its commit");

    let migrated = store.migrate(&third).await?;
    assert!(migrated.rules.reinstalled.is_empty(), "{migrated:?}");
    assert_ne!(third.revision(), head, "a head of this release");
    assert!(!third.needs_migration(&store.session).await?, "it is over");
    // So it is where the process ended once the head had moved, before the mark.
    cell.resolve().perform(&store.session).await?;
    cell.publish(mark).perform(&store.session).await?;
    let third = store.branch("third").await?;
    assert!(!third.needs_migration(&store.session).await?, "it is over");
    let head = third.revision();
    let again = store.migrate(&third).await?;
    assert_eq!(again.revision, None, "{again:?}");
    assert_eq!(third.revision(), head, "nothing is left to write");
    store.writes(&third, "plain/note", "id:one", "kept").await?;
    let kept = [("plain/note", "id:one", ["kept"].as_slice())];
    store.holds(&third, &kept, "it saves").await
}

/// A migration is published by its own end, which converts the rules that are
/// left, and by nothing else; and that end takes no chain that is not one.
#[dialog_common::test]
async fn it_ends_a_migration_and_nothing_else_as_one() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let env = &store.session;
    let main = store.branch("main").await?;
    let head = main.revision();
    let begun = main.migration().perform(env).await?;
    let Migration { batch, .. } = begun.expect("a head");
    let mut note = Changes::new();
    let (the, of) = ("plain/note".parse()?, "id:two".parse()?);
    note.associate(the, of, text("lost"), Cardinality::One);
    let batch = batch.transaction().assert(note).commit();
    let refused = batch.perform(env).await?.publish().perform(env).await;
    assert!(
        matches!(refused, Err(CommitError::NeedsMigration(_))),
        "{refused:?}"
    );
    main.refresh(env).await?;
    assert_eq!(main.revision(), head, "nothing is written");
    assert!(main.needs_migration(env).await?);

    store.migrate(&main).await?;
    let head = main.revision();
    let mut note = Changes::new();
    let (the, of) = ("plain/note".parse()?, "id:two".parse()?);
    note.associate(the, of, text("lost"), Cardinality::One);
    let batch = main
        .transaction()
        .assert(note)
        .commit()
        .perform(env)
        .await?;
    let refused = batch.migrate().perform(env).await;
    assert!(
        matches!(refused, Err(CommitError::NeedsMigration(_))),
        "{refused:?}"
    );
    main.refresh(env).await?;
    assert_eq!(main.revision(), head, "nothing is written");
    Ok(())
}
