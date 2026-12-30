//! What a migration leaves as it is, and what it runs the rules over all the
//! same.

use super::*;
use crate::repository::branch::undecodable_tests::{claim, next_version, undecodable};
use crate::repository::secrets::PERSONA;
use crate::schema::{RootVault, vault};
use dialog_corpus::Statement as _;
use futures_util::stream;

/// A match that would write what is there already replaces nothing: it is not
/// among those said to be left.
#[dialog_common::test]
async fn it_leaves_no_match_for_a_value_that_is_there() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let one = Cardinality::One;
    let same = ("app.out/label", "user:bob", text("Bob"), one);
    let other = ("app.out/later", "user:bob", text("Bill"), one);
    store.land(&main, &[same, other]).await?;
    let migrated = store.migrate(&main).await?;
    let said = |the: &str| {
        let left = migrated.set_aside.iter();
        left.filter(|aside| aside.reason.contains(the)).count()
    };
    assert_eq!(said("app.out/label"), 0, "{:?}", migrated.set_aside);
    assert_eq!(said("app.out/later"), 1, "{:?}", migrated.set_aside);
    let bob: [(&str, &str, &[&str]); 2] = [
        ("app.out/label", "user:bob", &["Bob"]),
        ("app.out/later", "user:bob", &["Bill"]),
    ];
    store.holds(&main, &bob, "migrated").await
}

/// What a rule concludes may be stored already beneath a value a person wrote
/// later. The match is left, and said to be: written again, the older value
/// would take the edit's place.
#[dialog_common::test]
async fn it_leaves_an_edit_over_the_value_a_rule_concludes() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    for is in ["Bob", "Edited"] {
        let many = Cardinality::Many;
        let claim = ("app.out/label", "user:bob", text(is), many);
        store.land(&main, &[claim]).await?;
    }
    let label: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "out": { "the": "app.out/label", "as": "text:", "cardinality": "one" } }
    }))?;
    let bob = async || {
        let read = store.answers(&main, label.clone()).await?;
        let read = read.into_iter().filter(|(this, _)| this == "user:bob");
        Ok::<_, anyhow::Error>(read.map(|(_, out)| out).collect::<Vec<_>>())
    };
    assert_eq!(bob().await?, ["Edited"], "before");
    let migrated = store.migrate(&main).await?;
    assert_eq!(bob().await?, ["Edited"], "the edit stands");
    let mut left = migrated.set_aside.iter();
    assert!(
        left.any(|aside| aside.reason.contains("app.out/label of user:bob")),
        "{:?}",
        migrated.set_aside
    );
    Ok(())
}

/// An effect that says what fires it says that what it writes takes the place
/// of what is there. One that does not is held to what it adds. The `unless`
/// ends each match, as an effect with a trigger must.
#[dialog_common::test]
async fn it_replaces_a_value_by_an_effect_with_a_trigger_alone() -> Result<()> {
    for triggered in [false, true] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        let held = ("app.out/fresh", "user:bob", text("Bill"), Cardinality::One);
        store.land(&main, &[held]).await?;
        let mut rule: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": { "out": { "the": "app.out/fresh", "as": "text:" } } },
            "when": [{
                "assert": { "the": { "symbol:": "app.user/name" }, "cardinality": "one" },
                "where": { "of": var("this"), "is": var("out") }
            }],
            "unless": [{
                "assert": { "with": { "held": { "the": "app.out/fresh", "as": "text:" } } },
                "where": { "this": var("this"), "held": var("out") }
            }]
        }))?;
        if triggered {
            rule = rule.labeled(Label {
                trigger: Some("app.user/name".into()),
            })?;
        }
        let begun = main.migration().perform(&store.session).await?;
        let batch = begun.expect("a head").batch;
        let batch = batch.transaction().assert(rule).commit();
        let batch = batch.perform(&store.session).await?;
        batch.migrate().perform(&store.session).await?;
        main.refresh(&store.session).await?;
        let is: &[&str] = if triggered { &["Bob"] } else { &["Bill"] };
        let bob = [("app.out/fresh", "user:bob", is)];
        store
            .holds(&main, &bob, &format!("triggered: {triggered}"))
            .await?;
    }
    Ok(())
}

/// A reference that came and that no rule has run over fires under the name the
/// migration gives it, in a cell of its own. The effect reads it as a field: one
/// that reads the relation by itself runs over all of it.
#[dialog_common::test]
async fn it_fires_for_a_reference_that_came_under_its_new_name() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let was = store.values(&main, "view/over", "id:view").await?;
    let came = ("view/over", "id:came", was[0].clone(), Cardinality::One);
    store.land(&main, &[came]).await?;
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "out": { "the": "app.saw/over", "as": "entity:" } } },
        "when": [{
            "assert": { "with": { "over": { "the": "view/over", "as": "entity:" } } },
            "where": { "this": var("this"), "over": var("out") }
        }]
    }))?;
    let begun = main.migration().perform(&store.session).await?;
    let batch = begun.expect("a head").batch;
    let batch = batch.transaction().assert(rule).commit();
    let batch = batch.perform(&store.session).await?;
    batch.migrate().perform(&store.session).await?;
    main.refresh(&store.session).await?;
    let now = Value::Entity(alias()?.this());
    assert_ne!(now, was[0]);
    let saw = store.values(&main, "app.saw/over", "id:came").await?;
    assert_eq!(saw, [now]);
    let saw = store.values(&main, "app.saw/over", "id:view").await?;
    assert!(saw.is_empty(), "0.5.0 had run over that one: {saw:?}");
    Ok(())
}

/// What a person said of a rule stays where the application withdraws it.
#[dialog_common::test]
async fn it_leaves_what_a_person_said_of_a_rule_it_withdraws() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let rules = store.stored(&main).await?;
    let of = rules[0].to_string();
    let said = ("app.about/rule", &*of, text("ours"), Cardinality::One);
    store.land(&main, &[said]).await?;
    store.replace(&main, library()?).await?;
    let now = store.stored(&main).await?;
    assert!(rules.iter().all(|rule| !now.contains(rule)), "withdrawn");
    let said = [("app.about/rule", &*of, ["ours"].as_slice())];
    store.holds(&main, &said, "the rule is gone").await
}

/// What a peer wrote that is no rule, where a rule's body is kept, and a vault
/// recorded for the persona under an entity that is no principal: neither stops
/// a migration, and every rule is converted.
#[dialog_common::test]
async fn it_migrates_beside_what_does_not_read() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let mut vault = Changes::new();
    let nobody = RootVault {
        this: "id:nobody".parse()?,
        name: vault::Name(PERSONA.to_string()),
    };
    nobody.assert(&mut vault);
    arrive(&main, &store.session, vault).await?;
    main.refresh(&store.session).await?;
    let body = claim(source_attr().as_str(), text("body"))?;
    let entries = undecodable(&body, b"body", &[0xFF; 4], &next_version(&main)?)?;
    let raw = main.commit(stream::empty()).with_entries(entries);
    raw.perform(&store.session).await?;
    main.refresh(&store.session).await?;

    let migrated = store.migrate(&main).await?;
    assert_eq!(migrated.rules.reinstalled.len(), 5, "{migrated:?}");
    assert!(!main.needs_migration(&store.session).await?);
    store.holds(&main, &KEPT, "migrated").await
}

/// Another tab moves the branch after this one read its head. This one goes on
/// from there: it writes nothing where that tab migrated it, and migrates what
/// that tab pulled. A migration the application adds to is refused instead.
#[dialog_common::test]
async fn it_migrates_from_the_head_another_tab_left() -> Result<()> {
    for migrated in [true, false] {
        let store = Store::open(DEVICES).await?;
        let here = store.branch("main").await?;
        let there = store.branch("main").await?;
        let head = here.revision();
        let begun = here.migration().perform(&store.session).await?;
        match migrated {
            true => drop(store.migrate(&there).await?),
            false => {
                let late = store.branch("late").await?;
                store.pull(&there, &late).await?;
            }
        }
        let left = there.revision();
        assert_ne!(left, head);
        assert_eq!(here.revision(), head, "this tab has not seen it");

        // One that adds nothing would write the very head that tab did.
        let mut note = Changes::new();
        let (the, of) = ("plain/note".parse()?, "id:own".parse()?);
        note.associate(the, of, text("mine"), Cardinality::One);
        let batch = begun.expect("a head").batch;
        let batch = batch.transaction().assert(note).commit();
        let own = batch.perform(&store.session).await?.migrate();
        let own = own.perform(&store.session).await;
        assert!(
            matches!(
                own,
                Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
            ),
            "{own:?}"
        );
        let again = here.migrate().perform(&store.session).await?;
        assert_eq!(again.is_empty(), migrated, "{again:?}");
        here.refresh(&store.session).await?;
        assert_eq!(here.revision() == left, migrated);
        assert!(!here.needs_migration(&store.session).await?);
        // What that tab pulled had dropped the rule that labels, so no rule is
        // left to label Bob.
        let mut kept = KEPT;
        if !migrated {
            kept[2].2 = &[];
        }
        store.holds(&here, &kept, "migrated").await?;
        let own = [("plain/note", "id:own", [].as_slice())];
        store.holds(&here, &own, "refused").await?;
    }
    Ok(())
}

/// A head of this level that does not say a migration is due does not say that
/// none is: its tree is asked, and one laid out as an older release did waits.
#[dialog_common::test]
async fn it_asks_the_tree_under_a_head_that_says_nothing() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("fresh").await?;
    store.writes(&main, "plain/note", "id:one", "was").await?;
    assert!(!main.needs_migration(&store.session).await?);
    main.rekey_storage(0).perform(&store.session).await?;
    main.refresh(&store.session).await?;
    let head = main.revision().expect("a head");
    assert!(!head.format.await_migration(), "the head says nothing");
    assert!(main.needs_migration(&store.session).await?);
    let refused = store.writes(&main, "plain/note", "id:one", "now").await;
    assert!(
        matches!(refused, Err(CommitError::NeedsMigration(_))),
        "{refused:?}"
    );
    main.refresh(&store.session).await?;
    assert_eq!(main.revision(), Some(head), "nothing is written");
    store.migrate(&main).await?;
    assert!(!main.needs_migration(&store.session).await?);
    store.writes(&main, "plain/note", "id:one", "now").await?;
    let now = [("plain/note", "id:one", ["now"].as_slice())];
    store.holds(&main, &now, "migrated").await
}
