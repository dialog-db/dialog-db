//! A value a person stored over what a rule concludes, where the rule reads a
//! reference that the migration writes anew. Whichever of the two was read
//! before is read after.

use std::slice::from_ref;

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

/// The two and what they sync through, each of them migrated with
/// [`sync`](crate::Migrate::sync): `first` before the other.
struct Synced {
    two: Two,
    hub: Branch,
    a_first: bool,
}

impl Synced {
    async fn open(more: usize, a_first: bool) -> Result<Self> {
        let two = overruled(more, None).await?;
        let hub = two.store.branch("hub").await?;
        two.store.pull(&hub, &two.a).await?;
        for branch in [&two.a, &two.b] {
            let upstream = branch.set_upstream(&hub);
            upstream.perform(&two.store.session).await?;
        }
        Ok(Self { two, hub, a_first })
    }

    /// A third device, which holds what `from` does.
    async fn third(&self, name: &str, from: &Branch) -> Result<Branch> {
        let Two { store, wrote, .. } = &self.two;
        let third = store.branch(name).await?;
        store.pull(&third, from).await?;
        ran(store, &third, wrote).await?;
        let upstream = third.set_upstream(&self.hub);
        upstream.perform(&store.session).await?;
        Ok(third)
    }

    /// The one that migrates first, and the other.
    fn devices(&self) -> [&Branch; 2] {
        let two = [&self.two.a, &self.two.b];
        [
            two[usize::from(!self.a_first)],
            two[usize::from(self.a_first)],
        ]
    }

    /// Pulls and pushes `branch`, and migrates it where that is due.
    async fn syncs(&self, branch: &Branch) -> Result<()> {
        let session = &self.two.store.session;
        self.hub.refresh(session).await?;
        let sync = branch.migrate().sync(Download::MinimalRanges);
        sync.perform(session).await?;
        branch.refresh(session).await?;
        self.hub.refresh(session).await?;
        Ok(())
    }

    /// Writes `is` on `branch`, which has migrated, as a person does.
    async fn writes(&self, branch: &Branch, the: &str, of: &str, is: Value) -> Result<()> {
        let mut changes = Changes::new();
        changes.associate(the.parse()?, of.parse()?, is, Cardinality::One);
        let saved = branch.transaction().assert(changes).commit().publish();
        saved.perform(&self.two.store.session).await?;
        Ok(())
    }

    /// Takes `is` back on `branch`, which has migrated.
    async fn takes(&self, branch: &Branch, the: &str, of: &str, is: Value) -> Result<()> {
        let mut changes = Changes::new();
        changes.dissociate(the.parse()?, of.parse()?, is);
        let saved = branch.transaction().assert(changes).commit().publish();
        saved.perform(&self.two.store.session).await?;
        Ok(())
    }

    /// Syncs until both are level, and says that a sync after that writes
    /// nothing.
    async fn level(&self) -> Result<()> {
        let [first, other] = self.devices();
        for branch in [first, other] {
            self.syncs(branch).await?;
        }
        let head = first.revision();
        for branch in [first, other, first] {
            assert_eq!(branch.revision(), head, "they are level");
            self.syncs(branch).await?;
            assert_eq!(branch.revision(), head, "a second sync writes nothing");
        }
        Ok(())
    }
}

/// One device had migrated, and since then changed what the rule reads, or typed
/// a label of its own. The other had an older label, not sent, that its
/// migration wrote again. The later change is read, whichever migrated first.
#[dialog_common::test]
async fn it_reads_a_change_after_a_migration_over_an_older_value() -> Result<()> {
    let of = "id:later";
    for (a_first, more) in [(true, 0), (true, 3), (false, 0), (false, 3)] {
        for (the, is, read) in [
            (VIEW.0, entity("mine:a"), "the rule's"),
            (TEXT, text("changed"), "changed"),
            (LABEL, text("typed"), "typed"),
        ] {
            let synced = Synced::open(more, a_first).await?;
            let two = &synced.two;
            let [first, other] = synced.devices();
            two.says(other, LABEL, of, text("older")).await?;
            synced.syncs(first).await?;
            synced.writes(first, the, of, is).await?;
            let read = rows(&[("id:earlier", "the rule's"), (of, read)]);
            assert_eq!(shown(two, first).await?, read, "before, {the}");
            synced.syncs(other).await?;
            synced.level().await?;
            for branch in [first, other] {
                assert_eq!(shown(two, branch).await?, read, "{the}, {a_first}, {more}");
            }
        }
    }
    Ok(())
}

/// The same for a view that the other had chosen before: its migration carried
/// it to the name it has now, and that is newer for this alone.
#[dialog_common::test]
async fn it_reads_a_change_after_a_migration_over_an_older_reference() -> Result<()> {
    let of = "id:later";
    for the in [VIEW.0, LABEL] {
        let synced = Synced::open(0, true).await?;
        let two = &synced.two;
        let [first, other] = synced.devices();
        two.says(other, VIEW.0, of, entity("mine:b")).await?;
        two.says(other, VIEW.0, of, two.was.clone()).await?;
        synced.syncs(first).await?;
        let is = match the {
            LABEL => text("typed"),
            _ => entity("mine:a"),
        };
        synced.writes(first, the, of, is.clone()).await?;
        synced.syncs(other).await?;
        synced.level().await?;
        for branch in [first, other] {
            match the {
                LABEL => {
                    let read = rows(&[("id:earlier", "the rule's"), (of, "typed")]);
                    assert_eq!(shown(two, branch).await?, read);
                }
                _ => assert_eq!(two.store.read_one(branch, the, of).await?, from_ref(&is)),
            }
        }
    }
    Ok(())
}

/// A label that was stored after the change is the later, and is read; and one
/// that this device took back after it had migrated stays away.
#[dialog_common::test]
async fn it_reads_a_value_stored_after_a_change_that_followed_a_migration() -> Result<()> {
    let of = "id:later";
    let synced = Synced::open(0, true).await?;
    let two = &synced.two;
    let [first, other] = synced.devices();
    synced.syncs(first).await?;
    synced.writes(first, TEXT, of, text("changed")).await?;
    // As new as a commit is by how many it follows.
    for at in 0..40 {
        two.says(other, "plain/note", "id:note", text(&format!("{at}")))
            .await?;
    }
    two.says(other, LABEL, of, text("newest")).await?;
    synced.syncs(other).await?;
    synced.level().await?;
    let read = rows(&[("id:earlier", "the rule's"), (of, "newest")]);
    for branch in [first, other] {
        assert_eq!(shown(two, branch).await?, read);
    }

    let synced = Synced::open(0, true).await?;
    let two = &synced.two;
    let [first, other] = synced.devices();
    two.says(other, TEXT, "id:else", text("elsewhere")).await?;
    synced.syncs(first).await?;
    synced.takes(first, LABEL, of, text("hand")).await?;
    synced.syncs(other).await?;
    synced.level().await?;
    let read = rows(&[("id:earlier", "the rule's"), (of, "the rule's")]);
    for branch in [first, other] {
        assert_eq!(shown(two, branch).await?, read);
    }
    Ok(())
}

/// What a device's own migration wrote again is no newer for that either: it is
/// not written over what another typed later, once a third brings its migration
/// and this device had changed what the rule reads.
#[dialog_common::test]
async fn it_keeps_a_later_value_over_what_its_own_migration_wrote_again() -> Result<()> {
    let of = "id:later";
    // By how far the first is ahead when it types. Of two as new the names of
    // their commits say which is read, and those are drawn anew each time.
    for ahead in [0, 0, 0, 0, 1, 1, 1, 1, 2, 3] {
        let synced = Synced::open(0, true).await?;
        let two = &synced.two;
        let third = synced.third("third", &two.b).await?;

        synced.syncs(&two.a).await?;
        two.says(&third, LABEL, of, text("early")).await?;
        two.says(&two.b, LABEL, of, text("another")).await?;
        let view = two.store.values(&two.a, VIEW.0, of).await?;
        synced.takes(&two.a, VIEW.0, of, view[0].clone()).await?;
        synced.syncs(&third).await?;
        for at in 0..ahead {
            synced
                .writes(&two.a, "plain/note", "id:note", text(&format!("{at}")))
                .await?;
        }
        synced.writes(&two.a, LABEL, of, text("latest")).await?;
        let view = two.store.values(&third, VIEW.0, of).await?;
        synced.takes(&third, VIEW.0, of, view[0].clone()).await?;
        for _ in 0..2 {
            for branch in [&two.a, &two.b, &third] {
                synced.syncs(branch).await?;
            }
        }
        for branch in [&two.a, &two.b, &third] {
            let labels = shown(two, branch).await?;
            let label = labels.iter().find(|(is, _)| is == of);
            assert_eq!(label.map(|(_, is)| is.as_str()), Some("latest"));
        }
    }
    Ok(())
}

/// A device that changed nothing may have to write the later of two labels again,
/// where a migration wrote the earlier one again. Where the text was changed after
/// both, the rule's value is still the one that is read. Not every device writes it
/// again: the one named `fourth` does, and `third` is held to the same.
#[dialog_common::test]
async fn it_reads_a_text_changed_after_the_later_of_two_labels() -> Result<()> {
    let of = "id:later";
    for name in ["third", "fourth"] {
        let synced = Synced::open(0, true).await?;
        let two = &synced.two;
        let third = synced.third(name, &two.a).await?;
        two.says(&two.a, LABEL, of, text("theirs")).await?;
        notes(two, &two.a, 4).await?;
        notes(two, &two.b, 1).await?;
        two.says(&two.b, LABEL, of, text("mine")).await?;
        two.says(&two.b, TEXT, of, text("new")).await?;
        let read = rows(&[("id:earlier", "the rule's"), (of, "new")]);
        synced.syncs(&two.a).await?;
        for branch in [&two.b, &third, &two.a, &two.b] {
            synced.syncs(branch).await?;
            assert_eq!(shown(two, branch).await?, read, "{name}");
        }
    }
    Ok(())
}

/// A migration may write a label over two claims of it, one that a person made
/// and a newer one of another migration, which stands for an older one. It is as
/// new as the person's, and read over what a third typed before that.
#[dialog_common::test]
async fn it_dates_a_value_by_the_newest_of_what_it_was_written_over() -> Result<()> {
    let of = "id:later";
    let synced = Synced::open(0, true).await?;
    let two = &synced.two;
    let third = synced.third("third", &two.b).await?;
    let again = async |branch: &Branch, the: &str, is: Value| {
        two.takes(branch, the, of, is.clone()).await?;
        two.says(branch, the, of, is).await
    };
    again(&two.a, LABEL, text("hand")).await?;
    notes(two, &two.a, 10).await?;
    again(&two.b, VIEW.0, two.was.clone()).await?;
    notes(two, &two.b, 4).await?;
    again(&two.b, LABEL, text("hand")).await?;
    notes(two, &third, 3).await?;
    two.says(&third, LABEL, of, text("typed")).await?;
    for _ in 0..2 {
        for branch in [&two.a, &two.b, &third] {
            synced.syncs(branch).await?;
        }
    }
    let read = rows(&[("id:earlier", "the rule's"), (of, "hand")]);
    for branch in [&two.a, &two.b, &third] {
        assert_eq!(shown(two, branch).await?, read);
    }
    Ok(())
}

/// A person chose a view of their own on a device that had not moved, and its
/// migration wrote that again beside taking out the one another had carried. Who
/// had carried it took theirs back, and not the one that was chosen: it stays
/// stored on both, whether either had saved what was there again or not.
#[dialog_common::test]
async fn it_keeps_a_view_that_was_chosen_where_another_took_the_carried_one_back() -> Result<()> {
    let of = "id:later";
    for way in 0..8 {
        let [moved_saves, other_saves, twice] = [1, 2, 4].map(|bit| way & bit != 0);
        let synced = Synced::open(0, true).await?;
        let two = &synced.two;
        synced.syncs(&two.a).await?;
        if twice {
            two.says(&two.b, VIEW.0, of, entity("mine:before")).await?;
        }
        two.says(&two.b, VIEW.0, of, entity("mine:b")).await?;
        if other_saves {
            two.takes(&two.b, VIEW.0, of, entity("mine:b")).await?;
            two.says(&two.b, VIEW.0, of, entity("mine:b")).await?;
        }
        synced.syncs(&two.b).await?;
        for view in two.store.values(&two.a, VIEW.0, of).await? {
            if moved_saves {
                synced.takes(&two.a, VIEW.0, of, view.clone()).await?;
                synced.writes(&two.a, VIEW.0, of, view.clone()).await?;
            }
            synced.takes(&two.a, VIEW.0, of, view).await?;
        }
        synced.level().await?;
        for branch in [&two.a, &two.b] {
            let held = two.store.values(branch, VIEW.0, of).await?;
            assert_eq!(held, [entity("mine:b")], "{way}");
        }
    }
    Ok(())
}

/// A device saved a label again that its own migration had written again. Another
/// migration writes it again too, for the claim that the save took back. The
/// device still holds the label, so it had not taken it back.
#[dialog_common::test]
async fn it_keeps_a_label_that_was_saved_again_after_a_migration() -> Result<()> {
    let of = "id:later";
    let synced = Synced::open(0, true).await?;
    let two = &synced.two;
    let third = synced.third("third", &two.b).await?;
    let typed = text("typed");
    synced.syncs(&two.a).await?;
    two.says(&third, LABEL, of, text("before")).await?;
    notes(two, &third, 4).await?;
    two.says(&third, LABEL, of, typed.clone()).await?;
    synced.takes(&two.a, LABEL, of, text("hand")).await?;
    synced.syncs(&third).await?;
    synced.takes(&third, LABEL, of, typed.clone()).await?;
    synced.writes(&third, LABEL, of, typed.clone()).await?;
    two.takes(&two.b, VIEW.0, of, two.was.clone()).await?;
    two.says(&two.b, VIEW.0, of, two.was.clone()).await?;
    two.takes(&two.b, LABEL, of, text("hand")).await?;
    for _ in 0..2 {
        for branch in [&two.a, &two.b, &third] {
            synced.syncs(branch).await?;
        }
    }
    for branch in [&two.a, &two.b, &third] {
        let held = two.store.values(branch, LABEL, of).await?;
        assert_eq!(held, [typed.clone()]);
    }
    Ok(())
}

/// A device that had not moved saved its view again and then typed a label. Its
/// migration writes the view again over that save and over what another had
/// carried, which is no newer than the view was. So the label is the later one,
/// whatever the lines of the two migrations are called, which is drawn anew.
#[dialog_common::test]
async fn it_dates_a_reference_by_what_each_it_was_written_over_stands_for() -> Result<()> {
    let of = "id:later";
    for _ in 0..8 {
        let synced = Synced::open(0, true).await?;
        let two = &synced.two;
        let typed = text("typed");
        two.says(&two.b, VIEW.0, of, two.was.clone()).await?;
        two.says(&two.b, LABEL, of, typed.clone()).await?;
        synced.syncs(&two.a).await?;
        synced.takes(&two.a, LABEL, of, text("hand")).await?;
        for branch in [&two.b, &two.a, &two.b] {
            synced.syncs(branch).await?;
        }
        let read = rows(&[("id:earlier", "the rule's"), (of, "typed")]);
        for branch in [&two.a, &two.b] {
            assert_eq!(shown(two, branch).await?, read);
        }
    }
    Ok(())
}
