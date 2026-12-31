//! An edit that another device's migration did not know of. Two devices of a
//! 0.5.0 space hold a view that names a concept, and a rule with a name and a
//! comment. A person edits them on one, and the other migrates, which writes
//! each anew under the name it has now. The edit stands on both.
//!
//! The two may meet in three ways, and each case runs in all of them.

use std::cmp::Reverse;
use std::fmt::Debug;
use std::slice::from_ref;

use dialog_corpus::history_key;
use dialog_corpus::{Datum, Key, State};
use dialog_query::attribute::declaration::Declaration;
use dialog_search_tree::Manifest;
use futures_util::stream;

use super::*;
use crate::repository::branch::upgrade::{Decoded, moved};

const VIEW: (&str, &str) = ("view/over", "id:view");
const NAME: &str = "dialog.meta/name";
const ABOUT: &str = "app.about/rule";

/// How the device with the edit meets the one that migrates.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    /// It pulls what that one migrated.
    Pulls,
    /// What it wrote is pulled by that one, which had migrated.
    IsPulled,
    /// Both had migrated.
    Apart,
}

/// Every way, each where the two stand level and where the one that migrates
/// wrote more.
const MEETINGS: [(Way, usize); 6] = [
    (Way::Pulls, 0),
    (Way::Pulls, 3),
    (Way::IsPulled, 0),
    (Way::IsPulled, 3),
    (Way::Apart, 0),
    (Way::Apart, 3),
];

/// Says that `branch` is on 0.5.0 and its rules ran over all it holds. What a
/// test lands there is minted by this release, so the mark is given the format
/// 0.5.0 gives one, that of `wrote`.
async fn ran(store: &Store, branch: &Branch, wrote: &Revision) -> Result<()> {
    let cell = branch.induction_cell();
    cell.resolve().perform(&store.session).await?;
    let head = branch.revision().expect("a head");
    let format = wrote.format.clone();
    let mark = Revision { format, ..head };
    cell.publish(mark).perform(&store.session).await?;
    Ok(())
}

/// Two devices on 0.5.0 that are level: `a` migrates, and a person writes on
/// `b`.
struct Two {
    store: Store,
    a: Branch,
    b: Branch,
    /// What the view names, as 0.5.0 calls it.
    was: Value,
    /// The entity 0.5.0 stored a rule under.
    rule: String,
    /// A head 0.5.0 wrote.
    wrote: Revision,
}

impl Two {
    async fn open(more: usize) -> Result<Self> {
        let store = Store::open(DEVICES).await?;
        let (a, b) = (store.branch("main").await?, store.branch("joined").await?);
        let rule = store.stored(&a).await?[0].to_string();
        let wrote = a.revision().expect("a head");
        let one = Cardinality::One;
        let said = [
            (NAME, rule.as_str(), entity("first:"), one),
            (ABOUT, rule.as_str(), text("first"), one),
        ];
        store.land(&a, &said).await?;
        let was = store.values(&a, VIEW.0, VIEW.1).await?;
        let two = Self {
            store,
            a,
            b,
            was: was[0].clone(),
            rule,
            wrote,
        };
        two.store.pull(&two.b, &two.a).await?;
        ran(&two.store, &two.a, &two.wrote).await?;
        ran(&two.store, &two.b, &two.wrote).await?;
        for at in 0..more {
            let note = format!("id:more{at}");
            two.says(&two.a, "plain/note", &note, text("more")).await?;
        }
        Ok(two)
    }

    /// Writes `is` on `branch` as a person does on 0.5.0.
    async fn says(&self, branch: &Branch, the: &str, of: &str, is: Value) -> Result<()> {
        let said = [(the, of, is, Cardinality::One)];
        self.store.land(branch, &said).await?;
        ran(&self.store, branch, &self.wrote).await
    }

    /// Takes `is` back on `branch` as a person does on 0.5.0.
    async fn takes(&self, branch: &Branch, the: &str, of: &str, is: Value) -> Result<()> {
        let mut changes = Changes::new();
        changes.dissociate(the.parse()?, of.parse()?, is);
        arrive(branch, &self.store.session, changes).await?;
        branch.refresh(&self.store.session).await?;
        ran(&self.store, branch, &self.wrote).await
    }

    /// Removes the rule, and what is said of it, on `branch`, as a person does
    /// on 0.5.0.
    async fn removes(&self, branch: &Branch) -> Result<()> {
        let rule = Selector::new().of(self.rule.parse::<Entity>()?);
        let facts = branch.claims().select(rule).to_owned();
        let facts: Vec<Fact> = facts
            .perform(&self.store.session)
            .await?
            .try_collect()
            .await?;
        let mut changes = Changes::new();
        for Fact { the, of, is } in facts {
            changes.dissociate(the, of, is);
        }
        arrive(branch, &self.store.session, changes).await?;
        branch.refresh(&self.store.session).await?;
        ran(&self.store, branch, &self.wrote).await
    }

    /// The rule, as it is stored once `migrated` is.
    async fn moved(&self, migrated: &Branch) -> Result<Entity> {
        let about = Selector::new().the(ABOUT.parse()?);
        let about = migrated.claims().select(about).to_owned();
        let about: Vec<Fact> = about
            .perform(&self.store.session)
            .await?
            .try_collect()
            .await?;
        Ok(about[0].of.clone())
    }

    /// Removes `rule`, and what is said of it, on `branch`, as a person does on
    /// this release.
    async fn uninstalls(&self, branch: &Branch, rule: &Entity) -> Result<()> {
        let session = &self.store.session;
        let facts = branch.claims().select(Selector::new().of(rule.clone()));
        let facts: Vec<Fact> = facts
            .to_owned()
            .perform(session)
            .await?
            .try_collect()
            .await?;
        let mut said = Changes::new();
        let mut body = None;
        for Fact { the, of, is } in facts {
            match is {
                Value::Bytes(bytes) if the == source_attr() => body = moved(&bytes),
                is if the.as_str() == ABOUT => said.dissociate(the, of, is),
                _ => {}
            }
        }
        let transaction = branch.transaction().assert(said);
        let transaction = match body.expect("the rule is stored") {
            Decoded::Deductive(rule) => transaction.retract(rule),
            Decoded::Inductive(rule) => transaction.retract(rule),
        };
        transaction.commit().publish().perform(session).await?;
        branch.refresh(session).await?;
        Ok(())
    }

    /// Migrates `a`, and `b` where they move apart.
    async fn migrate(&self, way: Way) -> Result<()> {
        if way == Way::Apart {
            self.store.migrate(&self.b).await?;
        }
        self.store.migrate(&self.a).await?;
        Ok(())
    }

    /// Syncs the two until neither has anything new, each asking after every
    /// pull whether it has to migrate, as an application does.
    async fn meet(&self, way: Way) -> Result<()> {
        let (a, b) = (&self.a, &self.b);
        let turns = match way {
            Way::IsPulled => [(a, b), (b, a), (a, b), (b, a)],
            _ => [(b, a), (a, b), (b, a), (a, b)],
        };
        for (at, (to, from)) in turns.into_iter().enumerate() {
            self.store.pull(to, from).await?;
            if to.needs_migration(&self.store.session).await? {
                assert!(at < 2, "{way:?}: it ends");
                self.store.migrate(to).await?;
            }
        }
        assert_eq!(a.revision(), b.revision(), "{way:?}: they are level");
        Ok(())
    }

    /// What a read of the view as one value gives, on both.
    async fn views(&self, is: &[Value], when: impl Debug) -> Result<()> {
        for branch in [&self.a, &self.b] {
            let read = self.store.read_one(branch, VIEW.0, VIEW.1).await?;
            assert_eq!(read, is, "{when:?}");
        }
        Ok(())
    }

    /// What `the` says of the rules `branch` stores, the latest first, and what
    /// is left of it under the entity 0.5.0 stored the rule at.
    async fn said(&self, branch: &Branch, the: &str) -> Result<(Vec<Value>, Vec<Value>)> {
        let mut said = Vec::new();
        for rule in self.store.stored(branch).await? {
            let cell = Selector::new().of(rule).the(the.parse()?);
            let rows = branch.claims().select(cell).perform(&self.store.session);
            let rows: Vec<FactView> = rows.await?.try_collect().await?;
            for row in rows {
                said.push((row.standing(), row.to_owned()?.is));
            }
        }
        said.sort_by_key(|(standing, _)| Reverse(*standing));
        let said = said.into_iter().map(|(_, is)| is).collect();
        Ok((said, self.store.values(branch, the, &self.rule).await?))
    }
}

/// The concept of the view, by the name it has now.
fn now() -> Result<Value> {
    Ok(Value::Entity(alias()?.this()))
}

/// Where nobody edited anything, both read the concept by its new name.
#[dialog_common::test]
async fn it_carries_a_reference_nobody_edited() -> Result<()> {
    for (way, more) in MEETINGS {
        let two = Two::open(more).await?;
        two.migrate(way).await?;
        two.meet(way).await?;
        two.views(&[now()?], (way, more)).await?;
        for branch in [&two.a, &two.b] {
            let name = two.said(branch, NAME).await?;
            assert_eq!(name, (vec![entity("first:")], vec![]), "{way:?}");
            let about = two.said(branch, ABOUT).await?;
            assert_eq!(about, (vec![text("first")], vec![]), "{way:?}");
        }
    }
    Ok(())
}

/// A view that a person pointed elsewhere stays there, and holds nothing else.
#[dialog_common::test]
async fn it_keeps_an_edit_the_migration_did_not_know_of() -> Result<()> {
    for (way, more) in MEETINGS {
        for edits in [1, 5] {
            let two = Two::open(more).await?;
            for at in 0..edits {
                let mine = entity(&format!("mine:{at}"));
                two.says(&two.b, VIEW.0, VIEW.1, mine).await?;
            }
            two.migrate(way).await?;
            two.meet(way).await?;
            let mine = [entity(&format!("mine:{}", edits - 1))];
            two.views(&mine, (way, more, edits)).await?;
            let held = two.store.values(&two.a, VIEW.0, VIEW.1).await?;
            assert_eq!(held, mine, "{way:?}, {more}, {edits}");
        }
    }
    Ok(())
}

/// An edit that names something by what 0.5.0 called it is read by the name it
/// has now: the view pointed away and back, or at another thing that has a new
/// name.
#[dialog_common::test]
async fn it_reads_an_edit_by_the_name_it_has_now() -> Result<()> {
    for (way, _) in MEETINGS {
        for (more, saves, back) in [
            (0, 0, true),
            (12, 4, true),
            (0, 4, true),
            (0, 0, false),
            (12, 4, false),
            (0, 4, false),
        ] {
            let two = Two::open(more).await?;
            for at in 0..saves {
                let note = format!("id:own{at}");
                two.says(&two.b, "plain/note", &note, text("own")).await?;
            }
            if back {
                two.says(&two.b, VIEW.0, VIEW.1, entity("mine:b")).await?;
                two.says(&two.b, VIEW.0, VIEW.1, two.was.clone()).await?;
            } else {
                two.says(&two.b, VIEW.0, VIEW.1, entity(&two.rule)).await?;
            }
            two.migrate(way).await?;
            let rule = Value::Entity(two.moved(&two.a).await?);
            two.meet(way).await?;
            let read = if back { now()? } else { rule };
            two.views(&[read], (way, more, saves, back)).await?;
        }
    }
    Ok(())
}

/// A reference that a person took back does not return.
#[dialog_common::test]
async fn it_brings_back_no_reference_that_was_taken_back() -> Result<()> {
    for (way, more) in MEETINGS {
        let two = Two::open(more).await?;
        two.takes(&two.b, VIEW.0, VIEW.1, two.was.clone()).await?;
        two.migrate(way).await?;
        two.meet(way).await?;
        two.views(&[], (way, more)).await?;
    }
    Ok(())
}

/// Of a list of references, one that was taken out stays out, and those that
/// were put in or left there stay in. The list is declared, or is not.
#[dialog_common::test]
async fn it_keeps_a_list_that_was_edited() -> Result<()> {
    for (way, more) in MEETINGS {
        for (takes, declared) in [(true, true), (true, false), (false, true), (false, false)] {
            let two = Two::open(more).await?;
            if declared {
                let many: AttributeDescriptor = serde_json::from_value(json!({
                    "the": VIEW.0, "as": "entity:", "cardinality": "many"
                }))?;
                let mut declares = Changes::new();
                Declaration::of(&many)?.assert_into(&mut declares);
                arrive(&two.a, &two.store.session, declares).await?;
                two.a.refresh(&two.store.session).await?;
                ran(&two.store, &two.a, &two.wrote).await?;
            }
            let put = [(VIEW.0, VIEW.1, entity("mine:put"), Cardinality::Many)];
            two.store.land(&two.b, &put).await?;
            ran(&two.store, &two.b, &two.wrote).await?;
            if takes {
                two.takes(&two.b, VIEW.0, VIEW.1, two.was.clone()).await?;
            }
            two.migrate(way).await?;
            two.meet(way).await?;
            let mut held = two.store.values(&two.b, VIEW.0, VIEW.1).await?;
            held.sort_by_key(Value::to_bytes);
            let mut list = match takes {
                true => vec![entity("mine:put")],
                false => vec![entity("mine:put"), now()?],
            };
            list.sort_by_key(Value::to_bytes);
            assert_eq!(held, list, "{way:?}, {more}, {takes}, {declared}");
        }
    }
    Ok(())
}

/// Where a person had edited the view on each device before either moved, the
/// later edit is read, as it is where nobody moves.
#[dialog_common::test]
async fn it_reads_the_later_of_two_edits_made_before() -> Result<()> {
    for (way, more) in MEETINGS {
        // How many saves the one on `b` is behind the other, or ahead of it.
        for (saves, later) in [(1, false), (more + 4, true), (more + 12, true)] {
            let two = Two::open(more).await?;
            two.says(&two.a, VIEW.0, VIEW.1, entity("mine:a")).await?;
            two.says(&two.a, VIEW.0, VIEW.1, two.was.clone()).await?;
            for at in 0..saves {
                let mine = entity(&format!("mine:{at}"));
                two.says(&two.b, VIEW.0, VIEW.1, mine).await?;
            }
            two.migrate(way).await?;
            two.meet(way).await?;
            let read = match later {
                true => entity(&format!("mine:{}", saves - 1)),
                false => now()?,
            };
            two.views(&[read], (way, more, saves)).await?;
        }
    }
    Ok(())
}

/// What a person chose where the branch had moved is no carried reference: it
/// stands over the edit made before, also where they chose the same concept.
#[dialog_common::test]
async fn it_leaves_what_was_chosen_after_the_migration() -> Result<()> {
    for (way, more) in MEETINGS {
        for same in [false, true] {
            let two = Two::open(more).await?;
            two.says(&two.b, VIEW.0, VIEW.1, entity("mine:b")).await?;
            two.migrate(way).await?;
            let mut chosen = vec![entity("mine:a")];
            if same {
                chosen.push(now()?);
            }
            for chosen in &chosen {
                let mut edit = Changes::new();
                let (the, of) = (VIEW.0.parse()?, VIEW.1.parse()?);
                edit.associate(the, of, chosen.clone(), Cardinality::One);
                let edit = two.a.transaction().assert(edit).commit().publish();
                edit.perform(&two.store.session).await?;
                two.a.refresh(&two.store.session).await?;
            }
            two.meet(way).await?;
            let read = chosen.last().cloned();
            two.views(read.as_slice(), (way, more, same)).await?;
        }
    }
    Ok(())
}

/// Two edits of one view that met on 0.5.0: the one that lost there loses still,
/// though what is read is a reference the migration carried over it.
#[dialog_common::test]
async fn it_brings_back_no_edit_that_had_lost_before() -> Result<()> {
    for (way, more) in MEETINGS {
        let two = Two::open(more).await?;
        let (store, a, b) = (&two.store, &two.a, &two.b);
        two.says(b, VIEW.0, VIEW.1, entity("mine:lost")).await?;
        for _ in 0..3 {
            two.says(a, VIEW.0, VIEW.1, entity("mine:other")).await?;
            two.says(a, VIEW.0, VIEW.1, two.was.clone()).await?;
        }
        store.pull(a, b).await?;
        store.pull(b, a).await?;
        ran(store, a, &two.wrote).await?;
        ran(store, b, &two.wrote).await?;
        let held = store.values(b, VIEW.0, VIEW.1).await?;
        assert_eq!(held.len(), 2, "both are held: {held:?}");
        assert_eq!(
            store.read_one(b, VIEW.0, VIEW.1).await?,
            from_ref(&two.was),
            "the one on `b` lost"
        );
        two.says(b, "plain/note", "id:own", text("own")).await?;
        two.migrate(way).await?;
        two.meet(way).await?;
        two.views(&[now()?], (way, more)).await?;
    }
    Ok(())
}

/// What a person says of a rule is said of the rule as it is now, by its new
/// entity, and nothing of it is left at the earlier one.
#[dialog_common::test]
async fn it_keeps_what_was_said_of_a_rule() -> Result<()> {
    for (way, more) in MEETINGS {
        let two = Two::open(more).await?;
        two.says(&two.b, NAME, &two.rule, entity("mine:")).await?;
        two.says(&two.b, ABOUT, &two.rule, text("mine")).await?;
        two.migrate(way).await?;
        two.meet(way).await?;
        for branch in [&two.a, &two.b] {
            let name = two.said(branch, NAME).await?;
            assert_eq!(name, (vec![entity("mine:")], vec![]), "{way:?}, {more}");
            let about = two.said(branch, ABOUT).await?;
            assert_eq!(about, (vec![text("mine")], vec![]), "{way:?}, {more}");
        }
    }
    Ok(())
}

/// A name and a comment that a person took back do not return.
#[dialog_common::test]
async fn it_brings_back_nothing_that_was_said_of_a_rule() -> Result<()> {
    for (way, more) in MEETINGS {
        let two = Two::open(more).await?;
        two.takes(&two.b, NAME, &two.rule, entity("first:")).await?;
        two.takes(&two.b, ABOUT, &two.rule, text("first")).await?;
        two.migrate(way).await?;
        two.meet(way).await?;
        for branch in [&two.a, &two.b] {
            assert_eq!(two.said(branch, NAME).await?, (vec![], vec![]), "{way:?}");
            assert_eq!(two.said(branch, ABOUT).await?, (vec![], vec![]), "{way:?}");
        }
    }
    Ok(())
}

/// A rule that a person removed does not return, and neither does what was said
/// of it. Every other rule stays.
#[dialog_common::test]
async fn it_brings_back_no_rule_that_was_removed() -> Result<()> {
    for (way, more) in MEETINGS {
        let two = Two::open(more).await?;
        let kept = two.store.stored(&two.a).await?.len() - 1;
        two.removes(&two.b).await?;
        two.migrate(way).await?;
        two.meet(way).await?;
        for branch in [&two.a, &two.b] {
            let stored = two.store.stored(branch).await?;
            assert_eq!(stored.len(), kept, "{way:?}, {more}");
            assert_eq!(two.said(branch, NAME).await?, (vec![], vec![]), "{way:?}");
            assert_eq!(two.said(branch, ABOUT).await?, (vec![], vec![]), "{way:?}");
        }
    }
    Ok(())
}

/// The same for one that was removed on this release, where the other device
/// moved by itself.
#[dialog_common::test]
async fn it_brings_back_no_rule_that_was_removed_since() -> Result<()> {
    for more in [0, 3] {
        for own in [false, true] {
            let two = Two::open(more).await?;
            two.migrate(Way::Apart).await?;
            let kept = two.store.stored(&two.a).await?.len() - 1;
            let rule = two.moved(&two.a).await?;
            let on = if own { &two.a } else { &two.b };
            two.uninstalls(on, &rule).await?;
            two.meet(Way::Apart).await?;
            for branch in [&two.a, &two.b] {
                let stored = two.store.stored(branch).await?;
                assert_eq!(stored.len(), kept, "{more}, {own}");
                assert!(!stored.contains(&rule), "{more}, {own}");
                assert_eq!(two.said(branch, ABOUT).await?.0, [], "{more}, {own}");
            }
        }
    }
    Ok(())
}

/// A rule that one removed while the other renamed it is gone whole, whichever
/// of them migrated.
#[dialog_common::test]
async fn it_removes_a_rule_that_was_renamed_elsewhere() -> Result<()> {
    for (way, more) in MEETINGS {
        for own in [false, true] {
            let two = Two::open(more).await?;
            let kept = two.store.stored(&two.a).await?.len() - 1;
            let (on, by) = if own {
                (&two.a, &two.b)
            } else {
                (&two.b, &two.a)
            };
            two.removes(on).await?;
            two.says(by, NAME, &two.rule, entity("mine:")).await?;
            two.migrate(way).await?;
            two.meet(way).await?;
            for branch in [&two.a, &two.b] {
                let stored = two.store.stored(branch).await?;
                assert_eq!(stored.len(), kept, "{way:?}, {more}, {own}");
            }
        }
    }
    Ok(())
}

/// An edit of a view stands where the other device removed the rules once it
/// had migrated: which concept the view named is known from the rule that was.
#[dialog_common::test]
async fn it_keeps_an_edit_where_the_rule_was_removed() -> Result<()> {
    for (way, more) in MEETINGS {
        for taken in [false, true] {
            let two = Two::open(more).await?;
            let read = if taken {
                two.takes(&two.b, VIEW.0, VIEW.1, two.was.clone()).await?;
                vec![]
            } else {
                two.says(&two.b, VIEW.0, VIEW.1, entity("mine:")).await?;
                vec![entity("mine:")]
            };
            two.migrate(way).await?;
            for rule in two.store.stored(&two.a).await? {
                two.uninstalls(&two.a, &rule).await?;
            }
            two.meet(way).await?;
            two.views(&read, (way, more, taken)).await?;
        }
    }
    Ok(())
}

/// A comment written on the rule once it had moved stands over one made before
/// elsewhere, and so does the later of two that were made before.
#[dialog_common::test]
async fn it_reads_the_later_of_what_was_said_of_a_rule() -> Result<()> {
    for (way, more) in MEETINGS {
        for (after, saves) in [(true, 0), (false, 0), (false, more + 3)] {
            let two = Two::open(more).await?;
            two.says(&two.a, ABOUT, &two.rule, text("theirs")).await?;
            two.says(&two.a, ABOUT, &two.rule, text("a")).await?;
            for at in 0..saves {
                let note = format!("id:own{at}");
                two.says(&two.b, "plain/note", &note, text("own")).await?;
            }
            two.says(&two.b, ABOUT, &two.rule, text("b")).await?;
            two.migrate(way).await?;
            if after {
                let rules = two.store.stored(&two.a).await?;
                for rule in rules.iter().map(Entity::as_str) {
                    if !two.store.values(&two.a, ABOUT, rule).await?.is_empty() {
                        two.store.writes(&two.a, ABOUT, rule, "after").await?;
                    }
                }
            }
            two.meet(way).await?;
            let read = match (after, saves) {
                (true, _) => "after",
                (_, 0) => "a",
                _ => "b",
            };
            for branch in [&two.a, &two.b] {
                let (said, _) = two.said(branch, ABOUT).await?;
                assert_eq!(said.first(), Some(&text(read)), "{way:?}, {more}: {said:?}");
            }
        }
    }
    Ok(())
}

/// Two devices that moved apart are told of a migration that is due once they
/// meet. Until it runs nothing is refused, whether the application asks or
/// not, and nothing but the edit waits for it.
#[dialog_common::test]
async fn it_refuses_nothing_while_the_one_that_is_due_waits() -> Result<()> {
    let two = Two::open(0).await?;
    let (store, a, b) = (&two.store, &two.a, &two.b);
    two.says(b, VIEW.0, VIEW.1, entity("mine:b")).await?;
    two.migrate(Way::Apart).await?;
    assert!(!b.needs_migration(&store.session).await?);
    store.pull(b, a).await?;
    assert!(b.needs_migration(&store.session).await?, "one is due");
    // A save, a push and a pull go through, and so do more of each.
    for at in 0..2 {
        let note = format!("id:note{at}");
        store.writes(b, "plain/note", &note, "saved").await?;
        store.pull(a, b).await?;
        store.writes(a, "plain/other", &note, "saved").await?;
        store.pull(b, a).await?;
    }
    assert!(!a.needs_migration(&store.session).await?);
    // A handle opened anew knows of it too, and says so until it has run.
    let b = &store.branch("joined").await?;
    assert!(b.needs_migration(&store.session).await?, "it is kept");
    let migrated = store.migrate(b).await?;
    assert!(migrated.stored.is_empty(), "there is no rule to convert");
    assert!(migrated.rules.reinstalled.is_empty(), "{migrated:?}");
    assert!(!b.needs_migration(&store.session).await?);
    let again = store.branch("joined").await?;
    assert!(!again.needs_migration(&store.session).await?);
    store.pull(a, b).await?;
    // The handle that was open before sees what the other wrote.
    two.b.refresh(&store.session).await?;
    two.views(&[entity("mine:b")], "once it ran").await?;
    for at in 0..2 {
        let read = store
            .values(a, "plain/note", &format!("id:note{at}"))
            .await?;
        assert_eq!(read, [text("saved")], "what was saved meanwhile");
    }
    Ok(())
}

/// Both had moved, and a person then changes the view or takes it away on `a`,
/// where they had not seen what `b` did: before `a` pulls what `b` merged, or
/// after. That stands, whether the migration that is due on `b` has run or not.
/// The one order left out is where it had run and `a` had not pulled: that edit
/// is undone (#2676).
#[dialog_common::test]
async fn it_keeps_an_edit_made_while_one_is_due() -> Result<()> {
    for (pulled, removes) in [(false, false), (false, true), (true, false), (true, true)] {
        for ran in [false, true] {
            if ran && !pulled {
                continue;
            }
            let two = Two::open(0).await?;
            let (store, a, b) = (&two.store, &two.a, &two.b);
            // So that they moved apart.
            two.says(b, "plain/note", "id:own", text("own")).await?;
            two.migrate(Way::Apart).await?;
            let other = &store.branch("between").await?;
            store.pull(other, a).await?;
            store.pull(b, other).await?;
            assert!(b.needs_migration(&store.session).await?);
            if ran {
                store.migrate(b).await?;
            }
            if pulled {
                store.pull(a, b).await?;
            }
            let (the, of): (_, Entity) = (VIEW.0.parse()?, VIEW.1.parse()?);
            let mut edit = Changes::new();
            match removes {
                true => edit.dissociate(the, of, now()?),
                false => edit.associate(the, of, entity("mine:a"), Cardinality::One),
            }
            let edit = a.transaction().assert(edit).commit().publish();
            edit.perform(&store.session).await?;
            a.refresh(&store.session).await?;
            for _ in 0..2 {
                for (to, from) in [(a, b), (b, a)] {
                    store.pull(to, from).await?;
                    if to.needs_migration(&store.session).await? {
                        store.migrate(to).await?;
                    }
                }
            }
            assert_eq!(a.revision(), b.revision());
            let read = if removes {
                vec![]
            } else {
                vec![entity("mine:a")]
            };
            two.views(&read, (pulled, removes, ran)).await?;
        }
    }
    Ok(())
}

/// Two devices that moved apart, merge at the same time and each run what is
/// due come to one head, and stay there.
#[dialog_common::test]
async fn it_ends_where_both_run_it_at_once() -> Result<()> {
    for edited in [false, true] {
        let two = Two::open(0).await?;
        let (store, a, b) = (&two.store, &two.a, &two.b);
        let other = &store.branch("between").await?;
        store.pull(other, a).await?;
        if edited {
            // Written again by both: the edit is later, and `a` made one too.
            two.says(a, VIEW.0, VIEW.1, entity("mine:a")).await?;
            two.says(a, VIEW.0, VIEW.1, two.was.clone()).await?;
            for at in 0..4 {
                let mine = entity(&format!("mine:{at}"));
                two.says(b, VIEW.0, VIEW.1, mine).await?;
            }
        }
        two.migrate(Way::Apart).await?;
        // `other` holds what `b` pushed before it pulled.
        store.pull(other, b).await?;
        store.pull(b, a).await?;
        store.pull(a, other).await?;
        for branch in [a, b] {
            assert!(branch.needs_migration(&store.session).await?, "{edited}");
            store.migrate(branch).await?;
        }
        for _ in 0..2 {
            for (to, from) in [(a, b), (b, a)] {
                store.pull(to, from).await?;
                assert!(!to.needs_migration(&store.session).await?, "it ends");
            }
        }
        assert_eq!(a.revision(), b.revision(), "{edited}: one head");
        let read = if edited { entity("mine:3") } else { now()? };
        two.views(&[read], edited).await?;
    }
    Ok(())
}

/// Three devices that moved apart, where nobody edited anything, keep the
/// reference, whichever meet first.
#[dialog_common::test]
async fn it_loses_no_reference_on_three_devices() -> Result<()> {
    for turned in [false, true] {
        let two = Two::open(0).await?;
        let (store, a, b) = (&two.store, &two.a, &two.b);
        let c = &store.branch("third").await?;
        store.pull(c, a).await?;
        for (at, branch) in [a, b, c].into_iter().enumerate() {
            let note = format!("id:own{at}");
            two.says(branch, "plain/note", &note, text("own")).await?;
            store.migrate(branch).await?;
        }
        let pairs = [
            (b, a),
            (c, b),
            (a, c),
            (b, c),
            (c, a),
            (a, b),
            (b, a),
            (c, a),
        ];
        for at in 0..2 * pairs.len() {
            let (to, from) = match turned {
                false => pairs[at % pairs.len()],
                true => pairs[(2 * pairs.len() - 1 - at) % pairs.len()],
            };
            store.pull(to, from).await?;
            if to.needs_migration(&store.session).await? {
                assert!(at < pairs.len(), "{turned}: it ends");
                store.migrate(to).await?;
            }
            let read = store.read_one(to, VIEW.0, VIEW.1).await?;
            assert_eq!(read, [now()?], "{turned}, {at}");
        }
        assert_eq!(a.revision(), b.revision(), "{turned}");
        assert_eq!(a.revision(), c.revision(), "{turned}");
    }
    Ok(())
}

/// A record that a peer wrote into the history of a migration, and that does
/// not read here, stops no migration and no save after it.
#[dialog_common::test]
async fn it_settles_beside_a_record_that_does_not_read() -> Result<()> {
    for way in [Way::Pulls, Way::IsPulled] {
        let two = Two::open(0).await?;
        let (store, a, b) = (&two.store, &two.a, &two.b);
        two.says(b, VIEW.0, VIEW.1, entity("mine:b")).await?;
        two.says(b, ABOUT, &two.rule, text("mine")).await?;
        two.migrate(way).await?;
        // Beside the record of each reference and of each rule it wrote.
        let named = Selector::new().the(VIEW.0.parse()?).of(VIEW.1.parse()?);
        let bodies = Selector::new().the(source_attr());
        let mut entries = Vec::new();
        for cells in [named, bodies] {
            let rows = a.claims().select(cells).perform(&store.session);
            let rows: Vec<FactView> = rows.await?.try_collect().await?;
            for row in rows {
                let Fact { the, of, .. } = row.to_owned()?;
                for version in row.versions() {
                    let is = text("peer");
                    let key = history_key(version, &of, &the, &is, &Manifest::default());
                    let mut key = key.as_ref().to_vec();
                    let at = key.windows(4).position(|part| part == b"peer");
                    let at = at.expect("the key holds the value");
                    key[at..at + 4].copy_from_slice(&[0xFF; 4]);
                    let (the, of) = (the.clone(), of.clone());
                    let datum = Datum::for_fact(&Fact { the, of, is });
                    entries.push((Key::from(key), State::Added(datum)));
                }
            }
        }
        assert!(entries.len() > 1);
        let mut before = Vec::new();
        for (the, of, _) in KEPT {
            before.push(store.values(a, the, of).await?);
        }
        let raw = a.commit(stream::empty()).with_entries(entries);
        raw.perform(&store.session).await?;
        a.refresh(&store.session).await?;

        two.meet(way).await?;
        for branch in [a, b] {
            let written = store.writes(branch, "plain/note", "id:last", "after");
            written.await?;
            let rules = store.stored(branch).await?;
            assert!(!rules.contains(&two.rule.parse()?), "{way:?}: converted");
            for ((the, of, _), before) in KEPT.iter().zip(&before) {
                let now = store.values(branch, the, of).await?;
                assert_eq!(now, *before, "{way:?}: {the} of {of}");
            }
        }
    }
    Ok(())
}

/// Three devices, two with an edit of their own: all end on one of them, the
/// same, and none writes over another in turns.
#[dialog_common::test]
async fn it_ends_alike_on_three_devices() -> Result<()> {
    for apart in [false, true] {
        let two = Two::open(0).await?;
        let (store, a, b) = (&two.store, &two.a, &two.b);
        let c = &store.branch("third").await?;
        store.pull(c, a).await?;
        ran(store, c, &two.wrote).await?;
        two.says(b, VIEW.0, VIEW.1, entity("mine:b")).await?;
        for at in 0..6 {
            let mine = entity(&format!("mine:c{at}"));
            two.says(c, VIEW.0, VIEW.1, mine).await?;
        }
        store.migrate(a).await?;
        if apart {
            store.migrate(b).await?;
            store.migrate(c).await?;
        }
        // Each syncs with what the others pushed, `a` holding it.
        let mut settled = None;
        for _ in 0..4 {
            for (to, from) in [(b, a), (a, b), (c, a), (a, c), (b, a)] {
                store.pull(to, from).await?;
                if to.needs_migration(&store.session).await? {
                    assert!(settled.is_none(), "{apart}: it ends");
                    store.migrate(to).await?;
                }
            }
            settled = a.revision();
        }
        for branch in [a, b, c] {
            assert_eq!(branch.revision(), settled, "{apart}: they are level");
            let read = store.read_one(branch, VIEW.0, VIEW.1).await?;
            assert_eq!(read, [entity("mine:c5")], "{apart}: the later edit");
        }
    }
    Ok(())
}

/// A migration that puts an edit right does so once: one that is cut short
/// leaves nothing, and another writes nothing.
#[dialog_common::test]
async fn it_puts_an_edit_right_once() -> Result<()> {
    for edited in [true, false] {
        let two = Two::open(0).await?;
        let (store, a, b) = (&two.store, &two.a, &two.b);
        if edited {
            // One that is written again: the other device edited it as well.
            two.says(a, VIEW.0, VIEW.1, entity("mine:a")).await?;
            two.says(a, VIEW.0, VIEW.1, two.was.clone()).await?;
        }
        for at in 0..4 {
            let mine = entity(&format!("mine:{at}"));
            two.says(b, VIEW.0, VIEW.1, mine).await?;
        }
        store.migrate(a).await?;
        store.pull(b, a).await?;
        let head = b.revision();
        let begun = b.migration().perform(&store.session).await?;
        drop(begun);
        b.refresh(&store.session).await?;
        assert_eq!(b.revision(), head, "nothing is written");
        store.migrate(b).await?;
        let head = b.revision();
        let again = store.migrate(b).await?;
        assert_eq!(again.revision, None, "{again:?}");
        assert_eq!(b.revision(), head, "nothing is left to write");
        store.pull(a, b).await?;
        two.views(&[entity("mine:3")], edited).await?;
    }
    Ok(())
}

/// A name the application gives a concept in no rule is carried by what it
/// says, and an edit of such a reference stands as well, where the application
/// says so on both devices.
#[dialog_common::test]
async fn it_keeps_an_edit_of_what_the_application_renamed() -> Result<()> {
    for edited in [false, true] {
        let two = Two::open(0).await?;
        let (store, a, b) = (&two.store, &two.a, &two.b);
        let of = "id:page";
        two.says(a, VIEW.0, of, entity("page:old")).await?;
        store.pull(b, a).await?;
        ran(store, b, &two.wrote).await?;
        if edited {
            two.says(b, VIEW.0, of, entity("mine:b")).await?;
        }
        let migrate = async |branch: &Branch| {
            let begun = branch.migration().perform(&store.session).await?;
            let batch = begun.expect("a head").batch;
            let batch = batch.rename("page:old".parse()?, "page:new".parse()?);
            batch.migrate().perform(&store.session).await?;
            branch.refresh(&store.session).await?;
            anyhow::Ok(())
        };
        migrate(a).await?;
        store.pull(b, a).await?;
        if edited {
            migrate(b).await?;
        }
        store.pull(a, b).await?;
        let read = match edited {
            true => entity("mine:b"),
            false => entity("page:new"),
        };
        for branch in [a, b] {
            let is = store.read_one(branch, VIEW.0, of).await?;
            assert_eq!(is, from_ref(&read), "{edited}");
        }
    }
    Ok(())
}

/// What the application's own writes carry in a migration: a page it gives
/// another name, in a view and in what is said of the page.
const PAGE: (&str, &str) = ("page:old", "page:new");

/// A migration in which the application writes what it finds under the earlier
/// name of [`PAGE`] by itself, and says so. It asks to migrate as often as it is
/// told to.
async fn converts(store: &Store, branch: &Branch, to: &str) -> Result<()> {
    let session = &store.session;
    let begun = branch.migration().perform(session).await?;
    let mut batch = begun.expect("a head").batch;
    let from: Entity = PAGE.0.parse()?;
    let names = Selector::new().is(Value::Entity(from.clone()));
    let said = Selector::new().of(from.clone());
    let mut changes = Changes::new();
    for (facts, named) in [(names, true), (said, false)] {
        let facts = branch.claims().select(facts).to_owned();
        let facts: Vec<Fact> = facts.perform(session).await?.try_collect().await?;
        for Fact { the, of, is } in facts {
            changes.dissociate(the.clone(), of.clone(), is.clone());
            let (of, is) = match named {
                true => (of, entity(to)),
                false => (to.parse()?, is),
            };
            changes.associate(the, of, is, Cardinality::Many);
        }
    }
    if !changes.is_empty() {
        let transaction = batch.transaction().assert(changes);
        batch = transaction.commit().perform(session).await?;
    }
    let batch = batch.carries(from, to.parse()?);
    batch.migrate().perform(session).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// What an application carries by its own writes is settled as what the
/// migration carries: an edit of the view, or of what is said of the page, that
/// the other device did not know of stands, and what was taken back stays so.
#[dialog_common::test]
async fn it_keeps_an_edit_of_what_the_application_carries() -> Result<()> {
    const TITLE: &str = "page/title";
    const OF: &str = "id:page";
    for (way, more) in MEETINGS {
        for edit in ["none", "changes", "removes", "returns"] {
            let two = Two::open(more).await?;
            let (store, a, b) = (&two.store, &two.a, &two.b);
            two.says(a, VIEW.0, OF, entity(PAGE.0)).await?;
            two.says(a, TITLE, PAGE.0, text("first")).await?;
            store.pull(b, a).await?;
            ran(store, b, &two.wrote).await?;
            let (view, title) = match edit {
                "changes" => {
                    two.says(b, VIEW.0, OF, entity("mine:b")).await?;
                    two.says(b, TITLE, PAGE.0, text("mine")).await?;
                    (vec![entity("mine:b")], vec![text("mine")])
                }
                "removes" => {
                    two.takes(b, VIEW.0, OF, entity(PAGE.0)).await?;
                    two.takes(b, TITLE, PAGE.0, text("first")).await?;
                    (vec![], vec![])
                }
                "returns" => {
                    two.says(b, VIEW.0, OF, entity("mine:b")).await?;
                    two.says(b, VIEW.0, OF, entity(PAGE.0)).await?;
                    two.says(b, TITLE, PAGE.0, text("mine")).await?;
                    two.says(b, TITLE, PAGE.0, text("first")).await?;
                    (vec![entity(PAGE.1)], vec![text("first")])
                }
                _ => (vec![entity(PAGE.1)], vec![text("first")]),
            };
            if way == Way::Apart {
                converts(store, b, PAGE.1).await?;
            }
            converts(store, a, PAGE.1).await?;
            let turns = match way {
                Way::IsPulled => [(a, b), (b, a), (a, b), (b, a)],
                _ => [(b, a), (a, b), (b, a), (a, b)],
            };
            for (at, (to, from)) in turns.into_iter().enumerate() {
                store.pull(to, from).await?;
                if to.needs_migration(&store.session).await? {
                    assert!(at < 2, "{way:?}, {edit}: it ends");
                    converts(store, to, PAGE.1).await?;
                }
            }
            for branch in [a, b] {
                let is = store.values(branch, VIEW.0, OF).await?;
                assert_eq!(is, view, "{way:?}, {more}, {edit}");
                let is = store.values(branch, TITLE, PAGE.1).await?;
                assert_eq!(is, title, "{way:?}, {more}, {edit}");
                let is = store.values(branch, TITLE, PAGE.0).await?;
                assert_eq!(is, [], "{way:?}, {more}, {edit}");
            }
        }
    }
    Ok(())
}

/// Two devices may give one thing two names. Both read the same one then, and
/// neither runs the migration for ever.
#[dialog_common::test]
async fn it_ends_alike_where_one_name_became_two() -> Result<()> {
    let two = Two::open(0).await?;
    let (store, a, b) = (&two.store, &two.a, &two.b);
    let of = "id:page";
    two.says(a, VIEW.0, of, entity(PAGE.0)).await?;
    store.pull(b, a).await?;
    ran(store, b, &two.wrote).await?;
    converts(store, a, PAGE.1).await?;
    converts(store, b, "page:other").await?;
    for (at, (to, from, name)) in [
        (b, a, "page:other"),
        (a, b, PAGE.1),
        (b, a, "page:other"),
        (a, b, PAGE.1),
    ]
    .into_iter()
    .enumerate()
    {
        store.pull(to, from).await?;
        if to.needs_migration(&store.session).await? {
            assert!(at < 2, "it ends");
            converts(store, to, name).await?;
        }
    }
    let read = store.read_one(a, VIEW.0, of).await?;
    assert_eq!(read.len(), 1);
    assert_eq!(read, store.read_one(b, VIEW.0, of).await?);
    Ok(())
}
