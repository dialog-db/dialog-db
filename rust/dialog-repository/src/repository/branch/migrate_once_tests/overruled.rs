//! A value a person stored over what a rule concludes, where the rule reads a
//! reference that the migration writes anew. Whichever of the two was read
//! before is read after.

use dialog_query::attribute::declaration::Declaration;

use super::carried::{MEETINGS, PAGE, Two, VIEW, Way, converts, ran};
use super::*;

pub(super) const LABEL: &str = "app.shown/label";
pub(super) const TEXT: &str = "app.shown/text";

/// Concludes the label of what has a view and a text: the text.
pub(super) fn labels() -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "out": { "the": LABEL, "as": "text:", "cardinality": "one" } } },
        "when": [{
            "assert": { "with": {
                "over": { "the": VIEW.0, "as": "entity:" },
                "text": { "the": TEXT, "as": "text:" },
            } },
            "where": { "this": var("this"), "over": var("over"), "text": var("out") }
        }]
    }))?)
}

/// Two level devices with the rule: of `id:later` a person wrote the label
/// after the view, and of `id:earlier` before it. The view names `was`, or what
/// that of the space does.
async fn overruled(more: usize, was: Option<Value>) -> Result<Two> {
    let two = Two::open(more).await?;
    let install = two.a.transaction().assert(labels()?).commit().publish();
    // 0.5.0 stored the rule, so nothing but the mark says how it came.
    if let Err(error) = install.perform(&two.store.session).await {
        let mut changes = Changes::new();
        dialog_query::Statement::assert(labels()?, &mut changes);
        assert!(matches!(error, CommitError::NeedsMigration(_)), "{error:?}");
        arrive(&two.a, &two.store.session, changes).await?;
        two.a.refresh(&two.store.session).await?;
        ran(&two.store, &two.a, &two.wrote).await?;
    }
    let was = was.unwrap_or(two.was.clone());
    for of in ["id:later", "id:earlier"] {
        two.says(&two.a, TEXT, of, text("the rule's")).await?;
    }
    two.says(&two.a, LABEL, "id:earlier", text("hand")).await?;
    for of in ["id:later", "id:earlier"] {
        two.says(&two.a, VIEW.0, of, was.clone()).await?;
    }
    two.says(&two.a, LABEL, "id:later", text("hand")).await?;
    two.store.pull(&two.b, &two.a).await?;
    ran(&two.store, &two.b, &two.wrote).await?;
    Ok(two)
}

/// What a read of the label as one value gives of each thing.
async fn shown(two: &Two, branch: &Branch) -> Result<Vec<(String, String)>> {
    let out = json!({ "the": LABEL, "as": "text:", "cardinality": "one" });
    let predicate = serde_json::from_value(json!({ "with": { "out": out } }))?;
    two.store.answers(branch, predicate).await
}

fn rows(rows: &[(&str, &str)]) -> Vec<(String, String)> {
    let rows = rows.iter();
    rows.map(|(of, is)| (of.to_string(), is.to_string()))
        .collect()
}

/// The person's value is read where it was the later, and the rule's where the
/// view was.
#[dialog_common::test]
async fn it_reads_the_later_of_a_persons_value_and_a_rules() -> Result<()> {
    let before = rows(&[("id:earlier", "the rule's"), ("id:later", "hand")]);
    for (way, more) in MEETINGS {
        let two = overruled(more, None).await?;
        two.store.migrate(&two.a).await?;
        assert_eq!(shown(&two, &two.a).await?, before, "migrated {way:?}");
        two.meet(way).await?;
        for branch in [&two.a, &two.b] {
            assert_eq!(shown(&two, branch).await?, before, "{way:?} {more}");
        }
    }
    Ok(())
}

/// A person's edit or removal of such a value, which the device that migrated
/// did not know of, stands: that one wrote the value again, and nobody chose it
/// anew.
#[dialog_common::test]
async fn it_keeps_an_edit_of_a_value_that_was_written_again() -> Result<()> {
    for more in [0, 3] {
        for edit in ["changes", "removes", "back"] {
            let two = overruled(more, None).await?;
            let of = "id:later";
            let read = match edit {
                "changes" => {
                    two.says(&two.b, LABEL, of, text("mine")).await?;
                    "mine"
                }
                "removes" => {
                    two.takes(&two.b, LABEL, of, text("hand")).await?;
                    "the rule's"
                }
                // The view is chosen anew, so the rule's is the later.
                _ => {
                    let was = two.store.values(&two.b, VIEW.0, of).await?;
                    two.says(&two.b, VIEW.0, of, entity("mine:b")).await?;
                    two.says(&two.b, VIEW.0, of, was[0].clone()).await?;
                    "the rule's"
                }
            };
            let read = rows(&[("id:earlier", "the rule's"), (of, read)]);
            assert_eq!(shown(&two, &two.b).await?, read, "before, {edit}");
            two.store.migrate(&two.a).await?;
            two.meet(Way::Pulls).await?;
            for branch in [&two.a, &two.b] {
                assert_eq!(shown(&two, branch).await?, read, "{edit}, {more}");
            }
        }
    }
    Ok(())
}

/// The other way round: another device migrated and wrote the value again, and
/// this one had since changed what the rule reads, and not sent it. The rule's
/// is still the later.
#[dialog_common::test]
async fn it_reads_a_rules_value_that_became_the_later_elsewhere() -> Result<()> {
    for more in [0, 3] {
        for (the, is, read) in [
            (VIEW.0, entity("mine:b"), "the rule's"),
            (TEXT, text("changed"), "changed"),
        ] {
            let two = overruled(more, None).await?;
            let of = "id:later";
            two.says(&two.b, the, of, is).await?;
            let read = rows(&[("id:earlier", "the rule's"), (of, read)]);
            assert_eq!(shown(&two, &two.b).await?, read, "before, {the}");
            two.store.migrate(&two.a).await?;
            two.meet(Way::Pulls).await?;
            for branch in [&two.a, &two.b] {
                assert_eq!(shown(&two, branch).await?, read, "{the}, {more}");
            }
        }
    }
    Ok(())
}

/// A person saved the same value anew after changing what the rule reads, and
/// had not sent either. The value then stands by two claims, the person's and
/// the one another device's migration wrote, and is as new as the person's.
#[dialog_common::test]
async fn it_reads_a_value_that_a_person_saved_anew_elsewhere() -> Result<()> {
    for (way, more) in MEETINGS {
        let two = overruled(more, None).await?;
        let of = "id:later";
        two.says(&two.b, VIEW.0, of, entity("mine:b")).await?;
        two.takes(&two.b, LABEL, of, text("hand")).await?;
        two.says(&two.b, LABEL, of, text("hand")).await?;
        let read = rows(&[("id:earlier", "the rule's"), (of, "hand")]);
        assert_eq!(shown(&two, &two.b).await?, read, "before");
        two.store.migrate(&two.a).await?;
        two.meet(way).await?;
        for branch in [&two.a, &two.b] {
            assert_eq!(shown(&two, branch).await?, read, "{way:?}, {more}");
        }
    }
    Ok(())
}

/// A value that was taken back or changed does not return where the process ended
/// right after that save, so that no rule had run up to it. Nor does what the
/// rule reads. Of a value that the migration wrote again so much is known where
/// the device pulls that, and not where a migrated one pulls the edit, as for
/// any other.
#[dialog_common::test]
async fn it_brings_back_no_value_of_a_save_the_rules_did_not_run_up_to() -> Result<()> {
    let of = "id:later";
    for more in [0, 3] {
        for the in [TEXT, VIEW.0, LABEL] {
            for changes in [false, true] {
                let two = overruled(more, None).await?;
                let mark = two.mark(&two.b).await?;
                let is = match the {
                    _ if the == VIEW.0 => entity("mine:b"),
                    _ => text("mine"),
                };
                if changes {
                    two.says(&two.b, the, of, is).await?;
                } else {
                    let was = two.store.values(&two.b, the, of).await?.remove(0);
                    two.takes(&two.b, the, of, was).await?;
                }
                let holds = two.store.values(&two.b, the, of).await?;
                let read = shown(&two, &two.b).await?;
                two.lags(&two.b, mark).await?;
                two.store.migrate(&two.a).await?;
                two.meet(Way::Pulls).await?;
                for branch in [&two.a, &two.b] {
                    let case = format!("{more}: {the}, {changes}");
                    assert_eq!(two.store.values(branch, the, of).await?, holds, "{case}");
                    assert_eq!(shown(&two, branch).await?, read, "{case}");
                }
            }
        }
    }
    Ok(())
}

/// A value that two people had saved is as new as the later of the two, and not
/// as the claim that a migration wrote for one: what a third typed after both is
/// read.
#[dialog_common::test]
async fn it_dates_a_value_that_two_people_saved_by_the_later() -> Result<()> {
    let two = overruled(0, None).await?;
    let (store, of) = (&two.store, "id:later");
    let c = &store.branch("third").await?;
    store.pull(c, &two.b).await?;
    ran(store, c, &two.wrote).await?;
    for branch in [&two.a, c] {
        two.takes(branch, LABEL, of, text("hand")).await?;
        two.says(branch, LABEL, of, text("hand")).await?;
    }
    // What this one writes again is later than all the others wrote.
    notes(&two, &two.a, 6).await?;
    store.migrate(&two.a).await?;
    notes(&two, &two.b, 4).await?;
    two.says(&two.b, LABEL, of, text("theirs")).await?;
    let read = rows(&[("id:earlier", "the rule's"), (of, "theirs")]);
    let turns = [(&two.b, &two.a), (c, &two.b), (&two.a, c), (&two.b, c)];
    for (to, from) in turns {
        syncs(store, to, from).await?;
    }
    for branch in [&two.a, &two.b, c] {
        assert_eq!(shown(&two, branch).await?, read);
    }
    Ok(())
}

/// Save `many` notes that no rule reads, so that what `branch` saves next is later.
async fn notes(two: &Two, branch: &Branch, many: usize) -> Result<()> {
    for turn in 0..many {
        let note = text(&format!("note {turn}"));
        two.says(branch, "plain/note", "id:later", note).await?;
    }
    Ok(())
}

/// Pull, and migrate where that asks for it, as an application does.
async fn syncs(store: &Store, to: &Branch, from: &Branch) -> Result<()> {
    store.pull(to, from).await?;
    if to.needs_migration(&store.session).await? {
        store.migrate(to).await?;
    }
    Ok(())
}

/// One device may write again what another had written again: that is as new as
/// what the person typed first, and what a third typed after it is read.
#[dialog_common::test]
async fn it_dates_a_copy_of_a_copy_by_what_a_person_typed() -> Result<()> {
    let two = overruled(0, None).await?;
    let (store, of) = (&two.store, "id:later");
    let c = &store.branch("third").await?;
    store.pull(c, &two.b).await?;
    ran(store, c, &two.wrote).await?;
    // This one saves the view anew, so its migration writes it anew too.
    two.takes(&two.b, VIEW.0, of, two.was.clone()).await?;
    two.says(&two.b, VIEW.0, of, two.was.clone()).await?;
    notes(&two, &two.a, 3).await?;
    two.says(&two.a, LABEL, of, text("typed")).await?;
    notes(&two, &two.a, 4).await?;
    store.migrate(&two.a).await?;
    notes(&two, c, 5).await?;
    two.says(c, LABEL, of, text("typed later")).await?;
    let turns = [(&two.b, &two.a), (c, &two.b), (&two.a, c), (&two.b, c)];
    for (to, from) in turns {
        syncs(store, to, from).await?;
    }
    let read = rows(&[("id:earlier", "the rule's"), (of, "typed later")]);
    for branch in [&two.a, &two.b, c] {
        assert_eq!(shown(&two, branch).await?, read);
    }
    Ok(())
}

/// What makes the rule's the later may be of a third person, whose device saw no
/// value of the rule's: they changed the text and took the view back, and this
/// one had chosen another view and not sent it.
#[dialog_common::test]
async fn it_reads_a_rules_value_that_a_third_person_made_the_later() -> Result<()> {
    for more in 0..4 {
        let two = overruled(0, None).await?;
        let (store, of) = (&two.store, "id:later");
        let c = &store.branch("third").await?;
        store.pull(c, &two.b).await?;
        ran(store, c, &two.wrote).await?;
        for turn in 0..more {
            let note = text(&format!("note {turn}"));
            two.says(&two.a, "plain/note", of, note).await?;
        }
        store.migrate(&two.a).await?;
        two.says(c, VIEW.0, of, entity("mine:c")).await?;
        two.says(&two.b, "plain/note", of, text("mine")).await?;
        two.says(&two.b, TEXT, of, text("theirs")).await?;
        for view in store.values(&two.b, VIEW.0, of).await? {
            two.takes(&two.b, VIEW.0, of, view).await?;
        }
        let read = rows(&[("id:earlier", "the rule's"), (of, "theirs")]);
        for (to, from) in [(&two.b, &two.a), (&two.a, &two.b), (c, &two.a), (&two.a, c)] {
            store.pull(to, from).await?;
            store.migrate(to).await?;
        }
        for branch in [&two.a, c] {
            assert_eq!(shown(&two, branch).await?, read, "{more}");
        }
    }
    Ok(())
}

/// A reference that a person takes back after the migration and then writes by
/// hand is as new as that, though the migration had written the same.
#[dialog_common::test]
async fn it_dates_a_reference_a_person_wrote_by_itself() -> Result<()> {
    let two = overruled(0, None).await?;
    let (session, of) = (&two.store.session, "id:later");
    two.says(&two.b, VIEW.0, of, entity("mine:b")).await?;
    two.store.migrate(&two.a).await?;
    let view = two.store.values(&two.a, VIEW.0, of).await?.remove(0);
    let (the, at) = (
        VIEW.0.parse::<dialog_corpus::Relation>()?,
        of.parse::<Entity>()?,
    );
    let (mut back, mut label, mut same) = (Changes::new(), Changes::new(), Changes::new());
    back.dissociate(the.clone(), at.clone(), view.clone());
    label.associate(LABEL.parse()?, at.clone(), text("mine"), Cardinality::One);
    same.associate(the, at, view, Cardinality::One);
    for changes in [back, label, same] {
        let saved = two.a.transaction().assert(changes).commit().publish();
        saved.perform(session).await?;
    }
    let read = rows(&[("id:earlier", "the rule's"), (of, "the rule's")]);
    assert_eq!(shown(&two, &two.a).await?, read, "before");
    two.meet(Way::Pulls).await?;
    for branch in [&two.a, &two.b] {
        assert_eq!(shown(&two, branch).await?, read);
    }
    Ok(())
}

/// A person who takes a value back and writes it again in one commit chose it,
/// and it stands over what another device did to the earlier one and had not
/// sent: also a value that the migration had written again just before.
#[dialog_common::test]
async fn it_keeps_a_value_that_a_person_wrote_again() -> Result<()> {
    for (the, of) in [("plain/note", "id:note"), (LABEL, "id:later")] {
        for edit in [None, Some("other")] {
            let two = overruled(0, None).await?;
            if the != LABEL {
                two.says(&two.a, the, of, text("hand")).await?;
                two.store.pull(&two.b, &two.a).await?;
                ran(&two.store, &two.b, &two.wrote).await?;
            }
            match edit {
                Some(other) => two.says(&two.b, the, of, text(other)).await?,
                None => two.takes(&two.b, the, of, text("hand")).await?,
            }
            two.store.migrate(&two.a).await?;
            let mut again = Changes::new();
            again.dissociate(the.parse()?, of.parse()?, text("hand"));
            again.associate(the.parse()?, of.parse()?, text("hand"), Cardinality::One);
            let saved = two.a.transaction().assert(again).commit().publish();
            saved.perform(&two.store.session).await?;
            two.meet(Way::Pulls).await?;
            for branch in [&two.a, &two.b] {
                let holds = two.store.values(branch, the, of).await?;
                assert!(holds.contains(&text("hand")), "{the}, {edit:?}: {holds:?}");
                assert_eq!(holds.len(), 1 + edit.iter().len(), "{the}: {holds:?}");
            }
        }
    }
    Ok(())
}

/// In a relation that holds many values nothing is written again: a read gives
/// each, so none is overruled, and one that another device removed and did not
/// send stays removed.
#[dialog_common::test]
async fn it_writes_nothing_again_where_many_values_hold() -> Result<()> {
    for removes in [false, true] {
        let two = overruled(0, None).await?;
        let of = "id:later";
        // Declared to hold many, as an attribute of the application.
        let many: AttributeDescriptor = serde_json::from_value(json!({
            "the": LABEL, "as": "text:", "cardinality": "many"
        }))?;
        let mut declared = Changes::new();
        Declaration::of(&many)?.assert_into(&mut declared);
        for branch in [&two.a, &two.b] {
            arrive(branch, &two.store.session, declared.clone()).await?;
            branch.refresh(&two.store.session).await?;
            ran(&two.store, branch, &two.wrote).await?;
        }
        if removes {
            two.takes(&two.b, LABEL, of, text("hand")).await?;
        }
        two.store.migrate(&two.a).await?;
        two.meet(Way::Pulls).await?;
        for branch in [&two.a, &two.b] {
            let holds = two.store.values(branch, LABEL, of).await?;
            let is = if removes { vec![] } else { vec![text("hand")] };
            assert_eq!(holds, is, "{removes}");
        }
    }
    Ok(())
}

/// The same where the application writes the reference by itself and says so:
/// the value is written again in a commit of its own, and an edit of it that was
/// not sent stands.
#[dialog_common::test]
async fn it_reads_the_later_where_the_application_carries() -> Result<()> {
    for edit in ["none", "changes", "removes"] {
        let two = overruled(0, Some(entity(PAGE.0))).await?;
        let of = "id:later";
        let read = match edit {
            "changes" => {
                two.says(&two.b, LABEL, of, text("mine")).await?;
                "mine"
            }
            "removes" => {
                two.takes(&two.b, LABEL, of, text("hand")).await?;
                "the rule's"
            }
            _ => "hand",
        };
        let read = rows(&[("id:earlier", "the rule's"), (of, read)]);
        converts(&two.store, &two.a, PAGE.1).await?;
        for (to, from) in [(&two.b, &two.a), (&two.a, &two.b)] {
            two.store.pull(to, from).await?;
            if to.needs_migration(&two.store.session).await? {
                converts(&two.store, to, PAGE.1).await?;
            }
        }
        for branch in [&two.a, &two.b] {
            assert_eq!(shown(&two, branch).await?, read, "{edit}");
        }
    }
    Ok(())
}
