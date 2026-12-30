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

/// Says that the rules `branch` has ran over all it holds.
pub(super) async fn ran(store: &Store, branch: &Branch) -> Result<()> {
    let cell = branch.induction_cell();
    cell.resolve().perform(&store.session).await?;
    let head = branch.revision().expect("a head");
    cell.publish(head).perform(&store.session).await?;
    Ok(())
}

/// Names `of` on `branch` alone, where the rules it has ran over it.
async fn names(store: &Store, branch: &Branch, of: &str, is: &str) -> Result<()> {
    let name = [("app.user/name", of, text(is), Cardinality::One)];
    store.land(branch, &name).await?;
    ran(store, branch).await
}

/// The same where the installer migrated first, so that the effect comes
/// converted: no rule went for it, so it is new here. 0.5.0 runs it at the next
/// commit of this device, whether or not the installer ever returns.
#[dialog_common::test]
async fn it_runs_an_effect_another_device_converted() -> Result<()> {
    let fay = |held: &'static [&'static str]| [(NOTED, "user:fay", held)];
    let store = Store::open(DEVICES).await?;
    let (late, third) = (store.branch("late").await?, store.branch("third").await?);
    names(&store, &third, "user:fay", "Fay").await?;
    store.migrate(&late).await?;
    store.holds(&late, &fay(&[]), "it never met her").await?;
    store.pull(&third, &late).await?;
    store.holds(&third, &fay(&[]), "synced").await?;
    store.migrate(&third).await?;
    store.holds(&third, &fay(&["Fay"]), "migrated").await?;
    store.pull(&late, &third).await?;
    store.holds(&late, &fay(&["Fay"]), "synced back").await
}

/// An effect an application wrote on another device in place of one that had run
/// here writes nothing again that the other wrote: what a person took back
/// before stays gone. (One taken back since is written again
/// by an effect that asks whether there is none, as it is at any commit.)
#[dialog_common::test]
async fn it_runs_no_effect_over_all_that_took_the_place_of_one() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let (main, other) = (store.branch("main").await?, store.branch("other").await?);
    let label = "app.out/label";
    store
        .holds(&main, &[(label, "user:ann", &["Edited"])], "before")
        .await?;
    takes(&store, &main, label, "user:ann", "Edited").await?;
    ran(&store, &main).await?;
    names(&store, &main, "user:fay", "Fay").await?;
    names(&store, &other, "user:gil", "Gil").await?;
    store.replace(&other, library()?).await?;
    store.pull(&main, &other).await?;
    store.migrate(&main).await?;
    let cells: [(&str, &str, &[&str]); 3] = [
        (label, "user:ann", &[]),
        (label, "user:fay", &[]),
        (label, "user:gil", &["Gil"]),
    ];
    store.holds(&main, &cells, "migrated").await?;
    store.writes(&main, "plain/note", "id:m", "after").await?;
    store.holds(&main, &cells, "saved").await
}

/// An effect that writes each of `writes` of whoever has a value of `reads`, and
/// leaves who holds the last of them.
pub(super) fn writer(reads: &str, writes: &[&str]) -> Result<InductiveRule> {
    let mut with = serde_json::Map::new();
    let mut when = Vec::new();
    for (at, the) in writes.iter().enumerate() {
        let name = format!("out{at}");
        with.insert(name.clone(), json!({ "the": the, "as": "text:" }));
        when.push(json!({
            "assert": { "the": { "symbol:": reads }, "cardinality": "one" },
            "where": { "of": var("this"), "is": var(&name) }
        }));
    }
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": with },
        "when": when,
        "unless": [{
            "assert": { "with": { "held": { "the": writes.last(), "as": "text:" } } },
            "where": { "this": var("this") }
        }]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some(reads.into()),
    })?)
}

/// An effect in the place of one that had run here writes what that one did not:
/// of whom it matched nothing, and in a relation it had not. 0.5.0 writes both.
/// A match is written whole, so what a person took back of the old effect's
/// comes back beside a value that is new, and only there.
#[dialog_common::test]
async fn it_writes_what_the_effect_it_took_the_place_of_never_did() -> Result<()> {
    let (label, title, extra) = ("app.out/label", "app.user/title", "app.out/extra");
    let nobody: &[&str] = &[];
    for (rule, ann, ivy, extras) in [
        (writer("app.user/name", &[label])?, nobody, nobody, nobody),
        (writer(title, &[label])?, nobody, &["Dr"], nobody),
        (
            writer("app.user/name", &[label, extra])?,
            &["Ann"],
            nobody,
            &["Ann"],
        ),
    ] {
        let store = Store::open(DEVICES).await?;
        let (main, other) = (store.branch("main").await?, store.branch("other").await?);
        takes(&store, &main, label, "user:ann", "Edited").await?;
        let doctor = [(title, "user:ivy", text("Dr"), Cardinality::One)];
        store.land(&main, &doctor).await?;
        ran(&store, &main).await?;
        store.replace(&other, vec![rule]).await?;
        store.pull(&main, &other).await?;
        store.migrate(&main).await?;
        let cells: [(&str, &str, &[&str]); 3] = [
            (label, "user:ann", ann),
            (label, "user:ivy", ivy),
            (extra, "user:ann", extras),
        ];
        store.holds(&main, &cells, "migrated").await?;
        store.writes(&main, "plain/note", "id:m", "after").await?;
        store.holds(&main, &cells, "saved").await?;
    }
    Ok(())
}

/// The same on what 0.5.1 wrote, each device's last act on it a pull: whether the
/// device that replaced the effect has moved too or this one moves alone, it has
/// what 0.5.1 writes at its next commit, but for a value a person took back that
/// nothing new stands beside.
#[dialog_common::test]
async fn it_writes_what_0_5_1_would_where_an_effect_was_replaced() -> Result<()> {
    let (label, later) = ("app.out/label", "app.out/later");
    let main: [(&str, &str, &[&str]); 6] = [
        (label, "user:ann", &["Ann"]),
        (label, "user:bob", &["Bob"]),
        (label, "user:ivy", &["Dr"]),
        (later, "user:ann", &["Ann"]),
        (later, "user:bob", &["Bob"]),
        (later, "user:ivy", &[]),
    ];
    let alone: [(&str, &str, &[&str]); 3] = [
        (label, "user:ann", &["Ann"]),
        (label, "user:bob", &[]),
        (label, "user:ivy", &[]),
    ];
    for (device, from, held) in [("main", "other", &main[..]), ("alone", "third", &alone)] {
        for both in [false, true] {
            let store = Store::open(REPLACED).await?;
            let (here, there) = (store.branch(device).await?, store.branch(from).await?);
            if both {
                store.migrate(&there).await?;
                store.pull(&here, &there).await?;
            }
            let migrated = store.migrate(&here).await?;
            assert!(migrated.set_aside.is_empty(), "{:?}", migrated.set_aside);
            store.holds(&here, held, "migrated").await?;
            store.writes(&here, "plain/note", "id:a", "y").await?;
            store.holds(&here, held, "saved").await?;
        }
    }
    Ok(())
}

/// How a device gets to run its effects over what a sync brought.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Then {
    Nothing,
    Save,
    Induce,
    StackSync,
}

/// The installer never held a name that comes to it after it migrated, and runs
/// the effect over it at its next commit, `induce` or stack sync. A pull by
/// itself runs no rule.
#[dialog_common::test]
async fn it_runs_an_effect_over_what_comes_after_the_migration() -> Result<()> {
    for then in [Then::Nothing, Then::Save, Then::Induce, Then::StackSync] {
        let store = Store::open(DEVICES).await?;
        let (late, third) = (store.branch("late").await?, store.branch("third").await?);
        store.migrate(&late).await?;
        store.writes(&late, "plain/note", "id:l", "before").await?;
        store.migrate(&third).await?;
        store
            .writes(&third, "app.user/name", "user:fay", "Fay")
            .await?;
        store
            .holds(&third, &[(NOTED, "user:fay", &[])], "it has no effect")
            .await?;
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
            Then::Nothing | Then::StackSync => {}
        }
        late.refresh(&store.session).await?;
        let held: &[&str] = if then == Then::Nothing { &[] } else { &["Fay"] };
        store
            .holds(&late, &[(NOTED, "user:fay", held)], &format!("{then:?}"))
            .await?;
    }
    Ok(())
}

/// A device that migrates before it pulls gets the effect as any new rule, and
/// runs it over all it holds at its next commit.
#[dialog_common::test]
async fn it_runs_a_converted_effect_that_comes_after_the_migration() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let (late, third) = (store.branch("late").await?, store.branch("third").await?);
    names(&store, &third, "user:fay", "Fay").await?;
    store.migrate(&late).await?;
    store.migrate(&third).await?;
    store.pull(&third, &late).await?;
    store.writes(&third, "plain/note", "id:t", "after").await?;
    store
        .holds(&third, &[(NOTED, "user:fay", &["Fay"])], "saved")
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

/// One this device had run is not run again, whichever device migrates first,
/// and also where an older device installs it once more: a cell it wrote and a
/// person emptied stays empty.
#[dialog_common::test]
async fn it_runs_no_effect_again_that_came_back() -> Result<()> {
    for (other_first, main_first) in [(false, false), (true, false), (true, true)] {
        let when = format!("other first: {other_first}, main first: {main_first}");
        let store = Store::open(DEVICES).await?;
        let (main, other) = (store.branch("main").await?, store.branch("other").await?);
        let label = "app.out/label";
        store
            .holds(&main, &[(label, "user:ann", &["Edited"])], "before")
            .await?;
        takes(&store, &main, label, "user:ann", "Edited").await?;
        if main_first {
            store.migrate(&main).await?;
        }
        if other_first {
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
        let cells: [(&str, &str, &[&str]); 1] = [(label, "user:ann", &[])];
        store.holds(&main, &cells, &when).await?;
        store.writes(&main, "plain/note", "id:m", "after").await?;
        store.holds(&main, &cells, &when).await?;
    }
    Ok(())
}

/// A device that joins a space another has migrated runs none of its effects
/// over what the space held: its rules start at the head it adopts. What comes
/// after fires them.
#[dialog_common::test]
async fn it_runs_nothing_over_a_space_a_device_joins() -> Result<()> {
    for migrates in [false, true] {
        let store = Store::open(DEVICES).await?;
        let (late, new) = (store.branch("late").await?, store.branch("new").await?);
        store.migrate(&late).await?;
        takes(&store, &late, NOTED, "user:eve", "Eve").await?;
        store.pull(&new, &late).await?;
        if migrates {
            assert!(store.migrate(&new).await?.is_empty());
        }
        store
            .writes(&new, "app.user/name", "user:fay", "Fay")
            .await?;
        let cells: [(&str, &str, &[&str]); 2] =
            [(NOTED, "user:eve", &[]), (NOTED, "user:fay", &["Fay"])];
        store.holds(&new, &cells, "joined").await?;
    }
    Ok(())
}
