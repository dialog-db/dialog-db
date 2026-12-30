//! An effect of 0.5.0's that a device got by its last sync, before it migrated
//! and with no commit of its own between. `late` installed `noted`, which notes
//! whoever is named; `third` named Bob and `fourth` named Eve, and neither had seen
//! the effect.

use super::*;

const NOTED: &str = "app.out/noted";

/// Where the installer never comes back, a device that got the effect by its
/// last sync has what it wrote whether it saves something else, the same name
/// again or another one.
#[dialog_common::test]
async fn it_runs_it_whatever_the_device_saves_next() -> Result<()> {
    for (the, is, noted) in [
        ("plain/note", "x", "Eve"),
        ("app.user/name", "Eve", "Eve"),
        ("app.user/name", "Eva", "Eva"),
    ] {
        let store = Store::open(DEVICES).await?;
        let (late, fourth) = (store.branch("late").await?, store.branch("fourth").await?);
        store.pull(&fourth, &late).await?;
        store.migrate(&fourth).await?;
        store.writes(&fourth, the, "user:eve", is).await?;
        store
            .holds(&fourth, &[(NOTED, "user:eve", &[noted])], is)
            .await?;
    }
    Ok(())
}

/// How the installer gets to run its effect over what a sync brought.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Then {
    Nothing,
    Save,
    Induce,
    StackSync,
}

/// Where the installer migrates first, the effect comes to the next device
/// converted, and is not told from one an application wrote in place of a rule
/// that had run: that device leaves it out for what it alone knew. The
/// installer never held that, and runs the effect over it once it has it: at
/// its next commit, `induce` or stack sync, and not at a pull by itself, which
/// runs no rule.
#[dialog_common::test]
async fn it_runs_a_converted_effect_where_it_was_installed() -> Result<()> {
    let bob = |held| [(NOTED, "user:bob", held)];
    for then in [Then::Nothing, Then::Save, Then::Induce, Then::StackSync] {
        let store = Store::open(DEVICES).await?;
        let (late, third) = (store.branch("late").await?, store.branch("third").await?);
        store.migrate(&late).await?;
        store.writes(&late, "plain/note", "id:l", "before").await?;

        store.pull(&third, &late).await?;
        store.migrate(&third).await?;
        store.writes(&third, "plain/note", "id:t", "after").await?;
        store.holds(&third, &bob(&[]), "the limit").await?;

        if then == Then::StackSync {
            late.set_upstream(&third).perform(&store.session).await?;
            let stack = late.stack().perform(&store.session).await?;
            let sync = stack.sync(Download::MinimalRanges);
            sync.perform(&store.session).await?;
        } else {
            store.pull(&late, &third).await?;
        }
        match then {
            Then::Save => store.writes(&late, "plain/note", "id:l", "saved").await?,
            Then::Induce => {
                late.induce(&store.session).await?;
            }
            _ => {}
        }
        late.refresh(&store.session).await?;
        let held: &[&str] = if then == Then::Nothing { &[] } else { &["Bob"] };
        store.holds(&late, &bob(held), &format!("{then:?}")).await?;

        store.pull(&third, &late).await?;
        store.holds(&third, &bob(held), "synced back").await?;
    }
    Ok(())
}

/// A device that migrates before it pulls gets the effect as any new rule, and
/// runs it over all it holds at its next commit.
#[dialog_common::test]
async fn it_runs_a_converted_effect_that_comes_after_the_migration() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let (late, third) = (store.branch("late").await?, store.branch("third").await?);
    store.migrate(&late).await?;
    store.migrate(&third).await?;
    store.pull(&third, &late).await?;
    store.writes(&third, "plain/note", "id:t", "after").await?;
    store
        .holds(&third, &[(NOTED, "user:bob", &["Bob"])], "saved")
        .await
}

/// Lands what a person takes back, as a peer's data arrives.
async fn takes(store: &Store, branch: &Branch, the: &str, of: &str, is: &str) -> Result<()> {
    let mut takes = Changes::new();
    takes.dissociate(the.parse()?, of.parse()?, text(is));
    arrive(branch, &store.session, takes).await?;
    branch.refresh(&store.session).await?;
    Ok(())
}

/// It fires once, over what this device alone knew too, though nothing was
/// saved between the sync and the migration. A second migration, and what is
/// saved after, fire it for nothing again.
#[dialog_common::test]
async fn it_runs_an_effect_that_came_with_the_last_sync() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let (late, fourth) = (store.branch("late").await?, store.branch("fourth").await?);
    store
        .holds(&fourth, &[(NOTED, "user:eve", &[])], "alone")
        .await?;
    store.pull(&fourth, &late).await?;
    store
        .holds(&fourth, &[(NOTED, "user:eve", &[])], "synced")
        .await?;
    store.migrate(&fourth).await?;
    store
        .holds(&fourth, &[(NOTED, "user:eve", &["Eve"])], "migrated")
        .await?;

    let mut takes = Changes::new();
    takes.dissociate(NOTED.parse()?, "user:eve".parse()?, text("Eve"));
    let taken = fourth.transaction().assert(takes).commit().publish();
    taken.perform(&store.session).await?;
    fourth.refresh(&store.session).await?;
    let head = fourth.revision();
    let again = store.migrate(&fourth).await?;
    assert!(again.is_empty(), "{again:?}");
    assert_eq!(fourth.revision(), head);
    store.writes(&fourth, "plain/note", "id:f", "after").await?;
    store
        .holds(&fourth, &[(NOTED, "user:eve", &[])], "it ran once")
        .await
}

/// Two devices that both got it by their last sync each fire it over all they
/// hold. What it wrote where it was installed stands, an edit of it among that,
/// and what both write is one value. What a person took back since it ran is
/// written again: 0.5.0 does the same at the next commit, and it is as it is,
/// not as it should be (dialog-db/dialog-db#2295).
#[dialog_common::test]
async fn it_replaces_nothing_where_two_devices_run_it_late() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let late = store.branch("late").await?;
    store
        .holds(&late, &[(NOTED, "user:dan", &["Dan"])], "it ran")
        .await?;
    store
        .land(
            &late,
            &[(NOTED, "user:ann", text("Edited"), Cardinality::One)],
        )
        .await?;
    takes(&store, &late, NOTED, "user:dan", "Dan").await?;
    let before: [(&str, &str, &[&str]); 2] =
        [(NOTED, "user:ann", &["Edited"]), (NOTED, "user:dan", &[])];
    store.holds(&late, &before, "by hand").await?;

    let (third, fourth) = (store.branch("third").await?, store.branch("fourth").await?);
    for device in [&third, &fourth] {
        store.pull(device, &late).await?;
        store.migrate(device).await?;
    }
    let cells: [(&str, &str, &[&str]); 4] = [
        (NOTED, "user:ann", &["Edited"]),
        (NOTED, "user:bob", &["Bob"]),
        (NOTED, "user:dan", &["Dan"]),
        (NOTED, "user:eve", &["Eve"]),
    ];
    for turn in ["synced", "after"] {
        store.pull(&third, &fourth).await?;
        store.writes(&third, "plain/note", "id:t", turn).await?;
        store.pull(&fourth, &third).await?;
        store.writes(&fourth, "plain/note", "id:f", turn).await?;
        store.holds(&third, &cells, turn).await?;
        store.holds(&fourth, &cells, turn).await?;
    }
    Ok(())
}

/// One this device had run before is not taken for new where an older device
/// installs it again or another migrated it since.
#[dialog_common::test]
async fn it_runs_no_effect_again_that_came_back() -> Result<()> {
    for migrated in [false, true] {
        let store = Store::open(DEVICES).await?;
        let (main, other) = (store.branch("main").await?, store.branch("other").await?);
        let label = "app.out/label";
        store
            .holds(&main, &[(label, "user:ann", &["Edited"])], "before")
            .await?;
        takes(&store, &main, label, "user:ann", "Edited").await?;
        if migrated {
            store.migrate(&other).await?;
        }
        // Every body once more, by another write.
        let bodies = store.bodies(&other).await?;
        let mut again = Changes::new();
        for (rule, body) in bodies {
            let body = Value::Bytes(body);
            again.associate(source_attr(), rule, body, Cardinality::Many);
        }
        arrive(&other, &store.session, again).await?;
        other.refresh(&store.session).await?;
        store.pull(&main, &other).await?;
        store.migrate(&main).await?;
        store
            .holds(&main, &[(label, "user:ann", &[])], "it had run")
            .await?;
    }
    Ok(())
}
