//! An edit that another device's migration did not know of. Two devices of a
//! 0.5.0 space hold a view that names a concept, and a rule with a name and a
//! comment. A person edits them on one, and the other migrates, which writes
//! each anew under the name it has now. The edit stands on both.
//!
//! The two may meet in two ways, and each case runs in both.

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

pub(super) const VIEW: (&str, &str) = ("view/over", "id:view");
const NAME: &str = "dialog.meta/name";
const ABOUT: &str = "app.about/rule";

/// How the device with the edit meets the one that migrates.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Way {
    /// It pulls what that one migrated.
    Pulls,
    /// What it wrote is pulled by that one, which had migrated.
    IsPulled,
}

/// Every way, each where the two stand level and where the one that migrates
/// wrote more.
pub(super) const MEETINGS: [(Way, usize); 4] = [
    (Way::Pulls, 0),
    (Way::Pulls, 3),
    (Way::IsPulled, 0),
    (Way::IsPulled, 3),
];

/// Says that `branch` is on 0.5.0 and its rules ran over all it holds. What a
/// test lands there is minted by this release, so the mark is given the format
/// 0.5.0 gives one, that of `wrote`.
pub(super) async fn ran(store: &Store, branch: &Branch, wrote: &Revision) -> Result<()> {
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
pub(super) struct Two {
    pub(super) store: Store,
    pub(super) a: Branch,
    pub(super) b: Branch,
    /// What the view names, as 0.5.0 calls it.
    pub(super) was: Value,
    /// The entity 0.5.0 stored a rule under.
    rule: String,
    /// A head 0.5.0 wrote.
    pub(super) wrote: Revision,
}

impl Two {
    pub(super) async fn open(more: usize) -> Result<Self> {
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
    pub(super) async fn says(&self, branch: &Branch, the: &str, of: &str, is: Value) -> Result<()> {
        let said = [(the, of, is, Cardinality::One)];
        self.store.land(branch, &said).await?;
        ran(&self.store, branch, &self.wrote).await
    }

    /// Takes `is` back on `branch` as a person does on 0.5.0.
    pub(super) async fn takes(
        &self,
        branch: &Branch,
        the: &str,
        of: &str,
        is: Value,
    ) -> Result<()> {
        let mut changes = Changes::new();
        changes.dissociate(the.parse()?, of.parse()?, is);
        arrive(branch, &self.store.session, changes).await?;
        branch.refresh(&self.store.session).await?;
        ran(&self.store, branch, &self.wrote).await
    }

    /// Where the rules of `branch` last ran.
    pub(super) async fn mark(&self, branch: &Branch) -> Result<Revision> {
        let cell = branch.induction_cell();
        cell.resolve().perform(&self.store.session).await?;
        Ok(cell.content().expect("a mark"))
    }

    /// Say that the rules of `branch` last ran at `mark`, as where the process
    /// ended between a save and that.
    pub(super) async fn lags(&self, branch: &Branch, mark: Revision) -> Result<()> {
        let cell = branch.induction_cell();
        cell.resolve().perform(&self.store.session).await?;
        cell.publish(mark).perform(&self.store.session).await?;
        Ok(())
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
                is if the == source_attr() => body = moved(&is),
                is if the.as_str() == ABOUT => said.dissociate(the, of, is),
                _ => {}
            }
        }
        let transaction = branch.transaction().assert(said);
        let transaction = match body.expect("the rule is stored") {
            Decoded::Deductive(rule) => transaction.retract(rule),
            Decoded::Inductive(rule) => transaction.retract(rule),
            Decoded::Syntax(rule) => transaction.retract(*rule),
        };
        transaction.commit().publish().perform(session).await?;
        branch.refresh(session).await?;
        Ok(())
    }

    /// Syncs the two until neither has anything new, each asking after every
    /// pull whether it has to migrate, as an application does.
    pub(super) async fn meet(&self, way: Way) -> Result<()> {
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
        two.store.migrate(&two.a).await?;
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
            two.store.migrate(&two.a).await?;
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
            two.store.migrate(&two.a).await?;
            let rule = Value::Entity(two.moved(&two.a).await?);
            two.meet(way).await?;
            let read = if back { now()? } else { rule };
            two.views(&[read], (way, more, saves, back)).await?;
        }
    }
    Ok(())
}

/// What names a rule by the entity 0.5.0 stored it under, and was written once
/// a device had migrated, stays as it was written: the migration of the other
/// device carries only what was written before.
#[dialog_common::test]
async fn it_leaves_the_earlier_name_of_a_rule_written_since() -> Result<()> {
    const LINK: (&str, &str) = ("link/referent", "id:link");
    for (way, more) in MEETINGS {
        let two = Two::open(more).await?;
        let session = &two.store.session;
        two.says(&two.b, VIEW.0, VIEW.1, entity("mine:b")).await?;
        two.says(&two.b, VIEW.0, VIEW.1, entity(&two.rule)).await?;
        two.store.migrate(&two.a).await?;
        let rule = Value::Entity(two.moved(&two.a).await?);
        let mut link = Changes::new();
        let (the, of) = (LINK.0.parse()?, LINK.1.parse()?);
        link.associate(the, of, entity(&two.rule), Cardinality::One);
        let link = two.a.transaction().assert(link).commit().publish();
        link.perform(session).await?;
        two.a.refresh(session).await?;
        two.meet(way).await?;
        for branch in [&two.a, &two.b] {
            let is = two.store.values(branch, LINK.0, LINK.1).await?;
            assert_eq!(is, [entity(&two.rule)], "{way:?}, {more}");
        }
        two.views(&[rule], (way, more)).await?;
    }
    Ok(())
}

/// A reference that a person took back does not return.
#[dialog_common::test]
async fn it_brings_back_no_reference_that_was_taken_back() -> Result<()> {
    for (way, more) in MEETINGS {
        let two = Two::open(more).await?;
        two.takes(&two.b, VIEW.0, VIEW.1, two.was.clone()).await?;
        two.store.migrate(&two.a).await?;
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
            two.store.migrate(&two.a).await?;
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
            two.store.migrate(&two.a).await?;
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
            two.store.migrate(&two.a).await?;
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
        two.store.migrate(&two.a).await?;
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
        two.store.migrate(&two.a).await?;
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
        two.store.migrate(&two.a).await?;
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
        two.store.migrate(&two.a).await?;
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

/// Nor does it, or anything a person took back or wrote anew, where the process
/// ended right after that save, so that no rule had run up to it.
#[dialog_common::test]
async fn it_brings_back_nothing_of_a_save_the_rules_did_not_run_up_to() -> Result<()> {
    for (way, more) in MEETINGS {
        for edit in ["removes", "takes", "says"] {
            let two = Two::open(more).await?;
            let stored = two.store.stored(&two.a).await?.len();
            let mark = two.mark(&two.b).await?;
            let (kept, read) = match edit {
                "removes" => {
                    two.removes(&two.b).await?;
                    (stored - 1, None)
                }
                "takes" => {
                    let was = two.was.clone();
                    two.takes(&two.b, VIEW.0, VIEW.1, was).await?;
                    (stored, Some(vec![]))
                }
                _ => {
                    let is = entity("mine:");
                    two.says(&two.b, VIEW.0, VIEW.1, is.clone()).await?;
                    (stored, Some(vec![is]))
                }
            };
            two.lags(&two.b, mark).await?;
            two.store.migrate(&two.a).await?;
            two.meet(way).await?;
            for branch in [&two.a, &two.b] {
                let stored = two.store.stored(branch).await?.len();
                assert_eq!(stored, kept, "{way:?}, {more}, {edit}");
                if let Some(read) = &read {
                    let holds = two.store.values(branch, VIEW.0, VIEW.1).await?;
                    assert_eq!(holds, *read, "{way:?}, {more}, {edit}");
                }
            }
        }
    }
    Ok(())
}

/// So it is where each pulls, migrates and pushes as one step: the migration is
/// minted on a line of its own then, and the device is told by its own writer.
#[dialog_common::test]
async fn it_brings_back_no_rule_that_was_removed_and_not_sent() -> Result<()> {
    for more in [0, 3] {
        let two = Two::open(more).await?;
        let session = &two.store.session;
        let kept = two.store.stored(&two.a).await?.len() - 1;
        let shared = two.store.branch("shared").await?;
        two.store.pull(&shared, &two.a).await?;
        for branch in [&two.a, &two.b] {
            branch.set_upstream(&shared).perform(session).await?;
        }
        two.removes(&two.b).await?;
        for branch in [&two.a, &two.b, &two.a] {
            let sync = branch.migrate().sync(Download::MinimalRanges);
            sync.perform(session).await?;
            branch.refresh(session).await?;
            assert!(!branch.needs_migration(session).await?);
        }
        assert_eq!(two.a.revision(), two.b.revision(), "they are level");
        for branch in [&two.a, &two.b] {
            let stored = two.store.stored(branch).await?;
            assert_eq!(stored.len(), kept, "{more}");
            assert_eq!(two.said(branch, NAME).await?, (vec![], vec![]), "{more}");
            assert_eq!(two.said(branch, ABOUT).await?, (vec![], vec![]), "{more}");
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
            two.store.migrate(&two.a).await?;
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
            two.store.migrate(&two.a).await?;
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
            two.store.migrate(&two.a).await?;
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

/// A record that a peer wrote into the history of a migration, and that does
/// not read here, stops no migration and no save after it.
#[dialog_common::test]
async fn it_settles_beside_a_record_that_does_not_read() -> Result<()> {
    for way in [Way::Pulls, Way::IsPulled] {
        let two = Two::open(0).await?;
        let (store, a, b) = (&two.store, &two.a, &two.b);
        two.says(b, VIEW.0, VIEW.1, entity("mine:b")).await?;
        two.says(b, ABOUT, &two.rule, text("mine")).await?;
        two.store.migrate(&two.a).await?;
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
    // Each syncs with what the others pushed, `a` holding it.
    let mut settled = None;
    for _ in 0..4 {
        for (to, from) in [(b, a), (a, b), (c, a), (a, c), (b, a)] {
            store.pull(to, from).await?;
            if to.needs_migration(&store.session).await? {
                assert!(settled.is_none(), "it ends");
                store.migrate(to).await?;
            }
        }
        settled = a.revision();
    }
    for branch in [a, b, c] {
        assert_eq!(branch.revision(), settled, "they are level");
        let read = store.read_one(branch, VIEW.0, VIEW.1).await?;
        assert_eq!(read, [entity("mine:c5")], "the later edit");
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
pub(super) const PAGE: (&str, &str) = ("page:old", "page:new");

/// A migration in which the application writes what it finds under the earlier
/// name of [`PAGE`] by itself, and says so. It asks to migrate as often as it is
/// told to.
pub(super) async fn converts(store: &Store, branch: &Branch, to: &str) -> Result<()> {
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

/// A migration in which the application withdraws the rule that is stored at
/// `rule` by itself, and installs `by` for it in the same commit. It says so of
/// each of `said`. It asks to migrate as often as it is told to.
async fn substitutes(
    store: &Store,
    branch: &Branch,
    (rule, by, said): (&Entity, &[InductiveRule], &[InductiveRule]),
) -> Result<()> {
    let session = &store.session;
    let begun = branch.migration().perform(session).await?;
    let Migration {
        mut batch, rules, ..
    } = begun.expect("a head");
    if let Some(stored) = rules.into_iter().find(|stored| stored.entity() == rule) {
        let mut transaction = batch.transaction().retract(stored);
        for by in by {
            transaction = transaction.assert(by.clone());
        }
        batch = transaction.commit().perform(session).await?;
    }
    for by in said {
        batch = batch.replaces(rule.clone(), by.this());
    }
    batch.migrate().perform(session).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// A rule that the application replaces with one of its own is judged as one the
/// migration converts: where a person had removed it, nothing that another
/// device installed for it stays, whether the two migrated apart or not. Where
/// nobody had, all of it stays, though each device's migration withdrew the
/// earlier one.
#[dialog_common::test]
async fn it_brings_back_no_rule_the_application_replaced() -> Result<()> {
    let by = library()?;
    let expected: BTreeSet<Entity> = by.iter().map(InductiveRule::this).collect();
    for (way, more) in MEETINGS {
        for (removed, apart) in [(true, false), (true, true), (false, false), (false, true)] {
            let two = Two::open(more).await?;
            let (store, a, b) = (&two.store, &two.a, &two.b);
            let rule: Entity = two.rule.parse()?;
            if removed {
                two.removes(b).await?;
            }
            substitutes(store, a, (&rule, &by, &by)).await?;
            if apart {
                substitutes(store, b, (&rule, &by, &by)).await?;
            }
            let turns = match way {
                Way::IsPulled => [(a, b), (b, a), (a, b), (b, a)],
                _ => [(b, a), (a, b), (b, a), (a, b)],
            };
            for (to, from) in turns {
                store.pull(to, from).await?;
                substitutes(store, to, (&rule, &by, &by)).await?;
            }
            let case = format!("{way:?}, {more}, removed {removed}, apart {apart}");
            assert_eq!(a.revision(), b.revision(), "{case}: they are level");
            for branch in [a, b] {
                let stored = store.stored(branch).await?;
                let ours: BTreeSet<Entity> = stored.into_iter().collect();
                let ours: BTreeSet<Entity> = ours.intersection(&expected).cloned().collect();
                match removed {
                    true => assert_eq!(ours, BTreeSet::new(), "{case}"),
                    false => assert_eq!(ours, expected, "{case}"),
                }
                for by in &expected {
                    let indexed = store.indexes(branch, by).await?;
                    assert_eq!(indexed.is_empty(), removed, "{case}");
                }
            }
        }
    }
    Ok(())
}

/// Two devices that each put another rule in the place of one, by the
/// application or one of them by Dialog alone, did not remove it: both rules
/// stay once they meet. Where a third had removed it, neither does.
#[dialog_common::test]
async fn it_keeps_each_rule_that_two_devices_put_in_the_place_of_one() -> Result<()> {
    let said = library()?;
    let ours: Vec<Entity> = said.iter().map(InductiveRule::this).collect();
    for more in [0, 3] {
        for (alone, removed) in [(false, false), (true, false), (false, true), (true, true)] {
            let two = Two::open(more).await?;
            let (store, a, b) = (&two.store, &two.a, &two.b);
            let rule: Entity = two.rule.parse()?;
            let c = &store.branch("third").await?;
            store.pull(c, b).await?;
            ran(store, c, &two.wrote).await?;
            if removed {
                two.removes(c).await?;
            }
            substitutes(store, a, (&rule, &said[..1], &said)).await?;
            let mut expected = BTreeSet::from([ours[0].clone()]);
            if alone {
                let migrated = store.migrate(b).await?.rules.reinstalled;
                let moved = migrated.into_iter().find(|(from, _)| *from == rule);
                expected.insert(moved.expect("it moved").1);
            } else {
                substitutes(store, b, (&rule, &said[1..], &said)).await?;
                expected.insert(ours[1].clone());
            }
            let every = [a, b, c];
            for (to, from) in [
                (0, 1),
                (1, 0),
                (2, 0),
                (0, 2),
                (1, 0),
                (2, 1),
                (0, 2),
                (1, 0),
            ] {
                store.pull(every[to], every[from]).await?;
                substitutes(store, every[to], (&rule, &[], &said)).await?;
            }
            let case = format!("{more}, alone {alone}, removed {removed}");
            for branch in every {
                assert_eq!(branch.revision(), a.revision(), "{case}: they are level");
                let stored: BTreeSet<Entity> = store.stored(branch).await?.into_iter().collect();
                let stored: BTreeSet<Entity> = stored.intersection(&expected).cloned().collect();
                match removed {
                    true => assert_eq!(stored, BTreeSet::new(), "{case}"),
                    false => assert_eq!(stored, expected, "{case}"),
                }
            }
        }
    }
    Ok(())
}

/// A person who removed such a rule and saved it again has it: what another
/// device put in its place meanwhile stays, on both, and one more migration
/// that says the same writes nothing.
#[dialog_common::test]
async fn it_keeps_what_replaced_a_rule_that_was_saved_again() -> Result<()> {
    let by = library()?;
    let expected: BTreeSet<Entity> = by.iter().map(InductiveRule::this).collect();
    for (way, more) in MEETINGS {
        for apart in [false, true] {
            let two = Two::open(more).await?;
            let (store, a, b) = (&two.store, &two.a, &two.b);
            let session = &store.session;
            let rule: Entity = two.rule.parse()?;
            let facts = Selector::new().of(rule.clone());
            let facts = b.claims().select(facts).to_owned();
            let facts: Vec<Fact> = facts.perform(session).await?.try_collect().await?;
            two.removes(b).await?;
            let mut again = Changes::new();
            for Fact { the, of, is } in facts {
                again.associate(the, of, is, Cardinality::Many);
            }
            arrive(b, session, again).await?;
            b.refresh(session).await?;
            ran(store, b, &two.wrote).await?;

            substitutes(store, a, (&rule, &by, &by)).await?;
            if apart {
                substitutes(store, b, (&rule, &by, &by)).await?;
            }
            let turns = match way {
                Way::IsPulled => [(a, b), (b, a), (a, b), (b, a)],
                _ => [(b, a), (a, b), (b, a), (a, b)],
            };
            for (to, from) in turns {
                store.pull(to, from).await?;
                substitutes(store, to, (&rule, &by, &by)).await?;
            }
            let case = format!("{way:?}, {more}, apart {apart}");
            for branch in [a, b] {
                let stored: BTreeSet<Entity> = store.stored(branch).await?.into_iter().collect();
                let stored: BTreeSet<Entity> = stored.intersection(&expected).cloned().collect();
                assert_eq!(stored, expected, "{case}");
                let head = branch.revision();
                substitutes(store, branch, (&rule, &by, &by)).await?;
                assert_eq!(branch.revision(), head, "{case}: nothing is left");
            }
        }
    }
    Ok(())
}

/// One rule put in the place of two is removed only with both. One that a
/// person installed anew is theirs, and one the space never held changes
/// nothing.
#[dialog_common::test]
async fn it_removes_what_replaced_a_rule_only_with_all_it_replaced() -> Result<()> {
    let by = &library()?[..1];
    let new = by[0].this();
    for (way, more) in MEETINGS {
        for (removed, stands) in [("one", true), ("both", false), ("one, installed", true)] {
            let two = Two::open(more).await?;
            let (store, a, b) = (&two.store, &two.a, &two.b);
            let session = &store.session;
            let rule: Entity = two.rule.parse()?;
            let others = store.stored(a).await?.into_iter();
            let other = others.into_iter().find(|other| *other != rule);
            // Stored by one commit, as a library is.
            let old = [rule.clone(), other.expect("another rule")];
            let never = "rule:never".parse()?;
            two.removes(b).await?;
            if removed == "both" {
                let facts = Selector::new().of(old[1].clone());
                let facts = b.claims().select(facts).to_owned();
                let facts: Vec<Fact> = facts.perform(session).await?.try_collect().await?;
                let mut gone = Changes::new();
                for Fact { the, of, is } in facts {
                    gone.dissociate(the, of, is);
                }
                arrive(b, session, gone).await?;
                b.refresh(session).await?;
                ran(store, b, &two.wrote).await?;
            }
            let replaced: &[Entity] = match removed {
                "one, installed" => &old[..1],
                _ => &old,
            };
            let says = [replaced, &[never]].concat();
            puts(store, a, &says, by).await?;
            if removed == "one, installed" {
                let gone = a.transaction().retract(by[0].clone()).commit();
                gone.publish().perform(session).await?;
                a.refresh(session).await?;
                let again = a.transaction().assert(by[0].clone()).commit();
                again.publish().perform(session).await?;
                a.refresh(session).await?;
            }
            let turns = match way {
                Way::IsPulled => [(a, b), (b, a), (a, b), (b, a)],
                _ => [(b, a), (a, b), (b, a), (a, b)],
            };
            for (to, from) in turns {
                store.pull(to, from).await?;
                puts(store, to, &says, by).await?;
            }
            for branch in [a, b] {
                let stored = store.stored(branch).await?;
                assert_eq!(stored.contains(&new), stands, "{way:?}, {more}: {removed}");
            }
            assert_eq!(a.revision(), b.revision(), "{way:?}, {more}: {removed}");
        }
    }
    Ok(())
}

/// Migrate `branch` as [`substitutes`] does, with `by` for each of `rules`.
async fn puts(
    store: &Store,
    branch: &Branch,
    rules: &[Entity],
    by: &[InductiveRule],
) -> Result<()> {
    let session = &store.session;
    let begun = branch.migration().perform(session).await?;
    let Migration {
        batch,
        rules: stored,
        ..
    } = begun.expect("a head");
    let mut transaction = batch.transaction();
    for stored in stored {
        if rules.contains(stored.entity()) {
            transaction = transaction.retract(stored);
            for by in by {
                transaction = transaction.assert(by.clone());
            }
        }
    }
    let mut batch = transaction.commit().perform(session).await?;
    for rule in rules {
        for by in by {
            batch = batch.replaces(rule.clone(), by.this());
        }
    }
    batch.migrate().perform(session).await?;
    branch.refresh(session).await?;
    Ok(())
}
