//! What a table that is carried from change to change keeps beside its rows.
//!
//! A table read once is walked whole. One that a subscription holds is asked,
//! at each change, for the few rows a changed fact meets and for the few
//! things whose rows came out different. Neither may cost what the table
//! holds, so it finds its rows by the entity an operand of them holds, and
//! notes each row it changes with what the row was before.

use super::{Answer, Finding, Held, Key, Member, Row, Rows};
use crate::{Entity, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
#[cfg(test)]
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

/// The rows of a table by the entities they hold, and what those it changed
/// since it was last [read](Carried::settle) were before.
///
/// The table changes this wherever it changes its total, and nowhere else.
#[derive(Clone, Debug, Default)]
pub(super) struct Carried {
    columns: BTreeMap<Entity, BTreeMap<String, Column>>,
    /// Each row changed since, as it was: `None` for one not held then.
    before: BTreeMap<Entity, BTreeMap<Key, Option<Held>>>,
    /// How many held rows lookups and walks have read, for the tests that pin that a
    /// change reads the rows it meets and not every one.
    #[cfg(test)]
    pub(super) found: Arc<AtomicUsize>,
}

/// The rows of one concept by what one operand of them holds.
///
/// Only entities are told apart. Two numbers of unlike types can agree, so a
/// row holding anything but an entity, or nothing, is found by every lookup:
/// a lookup may find a row that does not join, and never misses one that
/// does.
#[derive(Clone, Debug, Default)]
struct Column {
    entities: HashMap<Entity, BTreeSet<Key>>,
    others: BTreeSet<Key>,
}

impl Column {
    fn add(&mut self, key: &Key, held: Option<&Value>) {
        let Some(Value::Entity(entity)) = held else {
            self.others.insert(key.clone());
            return;
        };
        match self.entities.get_mut(entity) {
            Some(keys) => {
                keys.insert(key.clone());
            }
            None => {
                let keys = BTreeSet::from([key.clone()]);
                self.entities.insert(entity.clone(), keys);
            }
        }
    }

    fn remove(&mut self, key: &[u8], held: Option<&Value>) {
        let Some(Value::Entity(entity)) = held else {
            self.others.remove(key);
            return;
        };
        if let Some(keys) = self.entities.get_mut(entity) {
            keys.remove(key);
            if keys.is_empty() {
                self.entities.remove(entity);
            }
        }
    }

    /// The keys of the rows that hold `entity`, and of those that may.
    fn at(&self, entity: &Entity) -> (Option<&BTreeSet<Key>>, &BTreeSet<Key>) {
        (self.entities.get(entity), &self.others)
    }
}

impl Carried {
    /// What is kept of `total`, the rows of the recursion through `members`.
    pub(super) fn of(members: &BTreeMap<Entity, Member>, total: &Rows) -> Self {
        let mut carried = Carried::default();
        for (concept, member) in members {
            let columns = member
                .operands
                .iter()
                .map(|operand| (operand.to_string(), Column::default()))
                .collect();
            carried.columns.insert(concept.clone(), columns);
        }
        for (concept, rows) in total {
            for (key, held) in rows {
                carried.add(concept, key, &held.first.row);
            }
        }
        carried
    }

    /// The table holds `row` under `key` from now on.
    pub(super) fn add(&mut self, concept: &Entity, key: &Key, row: &Row) {
        for (operand, column) in self.columns.get_mut(concept).into_iter().flatten() {
            column.add(key, row.get(operand));
        }
    }

    /// The table no longer holds `row`, which it held under `key`.
    pub(super) fn remove(&mut self, concept: &Entity, key: &[u8], row: &Row) {
        for (operand, column) in self.columns.get_mut(concept).into_iter().flatten() {
            column.remove(key, row.get(operand));
        }
    }

    /// The row under `key` is about to change, and is `held` now.
    pub(super) fn note(&mut self, concept: &Entity, key: &Key, held: Option<&Held>) {
        let noted = match self.before.get_mut(concept) {
            Some(noted) => noted,
            None => self.before.entry(concept.clone()).or_default(),
        };
        if !noted.contains_key(key) {
            noted.insert(key.clone(), held.cloned());
        }
    }

    /// How many rows [`find`](Self::find) would find, `None` where nothing of
    /// `bound` tells rows apart.
    pub(super) fn count(&self, concept: &Entity, bound: &[(&str, Entity)]) -> Option<usize> {
        let (held, others) = self.narrowest(concept, bound)?;
        Some(held.map_or(0, BTreeSet::len) + others.len())
    }

    /// The operand of `bound` with the fewest rows, by the keys of those.
    fn narrowest(
        &self,
        concept: &Entity,
        bound: &[(&str, Entity)],
    ) -> Option<(Option<&BTreeSet<Key>>, &BTreeSet<Key>)> {
        let columns = self.columns.get(concept)?;
        bound
            .iter()
            .filter_map(|(operand, entity)| Some(columns.get(*operand)?.at(entity)))
            .min_by_key(|(held, others)| held.map_or(0, BTreeSet::len) + others.len())
    }

    /// The rows of `concept` in `total` that can hold each of `bound`,
    /// whichever read finds them: every one that does, and perhaps some that do
    /// not. `None` where nothing of `bound` tells rows apart.
    pub(super) fn find<'t>(
        &self,
        total: &'t Rows,
        concept: &Entity,
        bound: &[(&str, Entity)],
    ) -> Option<Vec<&'t Answer>> {
        let (held, others) = self.narrowest(concept, bound)?;
        let Some(rows) = total.get(concept) else {
            return Some(Vec::new());
        };
        let keys = held.into_iter().flatten().chain(others);
        let found: Vec<&Answer> = keys
            .filter_map(|key| rows.get(key))
            .flat_map(Held::iter)
            .collect();
        #[cfg(test)]
        self.reads(found.len());
        Some(found)
    }

    /// The entities whose rows of `concept` in `total`, as `finding` finds
    /// them, differ from what they were when the table was last
    /// [settled](Self::settle).
    pub(super) fn moved(
        &self,
        total: &Rows,
        concept: &Entity,
        finding: &Finding,
    ) -> BTreeSet<Entity> {
        let rows = total.get(concept);
        let mut moved = BTreeSet::new();
        for (key, before) in self.before.get(concept).into_iter().flatten() {
            let now = rows.and_then(|rows| rows.get(key));
            let each =
                |held: Option<&Held>| held.map(|held| finding.each(held)).unwrap_or_default();
            let (before, now) = (each(before.as_ref()), each(now));
            let same = before.len() == now.len()
                && before
                    .iter()
                    .zip(&now)
                    .all(|((was, before), (is, now))| was == is && alike(before, now));
            if same {
                continue;
            }
            let about = now.values().chain(before.values()).next();
            if let Some(Value::Entity(this)) = about.and_then(|answer| answer.row.get("this")) {
                moved.insert(this.clone());
            }
        }
        moved
    }

    /// Counts `rows` held rows as read.
    #[cfg(test)]
    pub(super) fn reads(&self, rows: usize) {
        self.found.fetch_add(rows, Ordering::Relaxed);
    }

    /// Whoever holds the table took in what [`moved`](Self::moved).
    pub(super) fn settle(&mut self) {
        self.before.clear();
    }
}

/// Whether a read outside the recursion reads the same of `before` as of
/// `now`, each a row as it stands among what that read finds.
fn alike(before: &Answer, now: &Answer) -> bool {
    before.row == now.row
        && before.standing == now.standing
        // Of rows that stand equal the read elects by where they come from.
        && before.installed == now.installed
        && before.fields == now.fields
        && before.displaced == now.displaced
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// A row that another rule now gives reads differently, though it says
    /// and stands as it did: where it stands equal with another value the
    /// read elects by where each comes from, so whoever holds the answers
    /// has to take it in again.
    #[dialog_common::test]
    fn it_tells_a_row_from_itself_given_by_another_rule() -> anyhow::Result<()> {
        use crate::concept::query::rules::{Installed, RuleSource};
        let row = || Row::from_iter([("value", Value::String("x".into()))]);
        let by = |nth: u64| -> anyhow::Result<Answer> {
            let mut answer = Answer::new(row(), None);
            let rule = format!("rule:{nth}").parse()?;
            answer.installed = Some(RuleSource::new(Installed::Registered(nth), rule));
            Ok(answer)
        };
        assert!(alike(&by(1)?, &by(1)?));
        assert!(!alike(&by(1)?, &by(3)?));
        assert!(!alike(&by(1)?, &Answer::new(row(), None)));
        Ok(())
    }

    /// A lookup by an entity misses no row that can join with it: beside the
    /// rows that hold it, those that hold something else than an entity
    /// there, or nothing, whichever came first.
    #[dialog_common::test]
    fn it_finds_rows_that_hold_no_entity_by_every_entity() -> anyhow::Result<()> {
        let concept: Entity = "id:concept".parse()?;
        let (a, b): (Entity, Entity) = ("id:a".parse()?, "id:b".parse()?);
        let held = [
            Some(Value::Entity(a.clone())),
            Some(Value::Entity(b.clone())),
            Some(Value::String("a".into())),
            None,
        ];
        let columns = BTreeMap::from([("value".to_string(), Column::default())]);
        let mut carried = Carried {
            columns: BTreeMap::from([(concept.clone(), columns)]),
            ..Carried::default()
        };
        let mut total = Rows::new();
        for (at, value) in held.iter().enumerate() {
            let row = Row::from_iter(value.clone().map(|value| ("value", value)));
            let key: Key = Arc::from([at as u8]);
            carried.add(&concept, &key, &row);
            let rows = total.entry(concept.clone()).or_default();
            rows.insert(key, Held::of(Answer::new(row, None)));
        }
        let found = |carried: &Carried, entity: &Entity| -> Vec<Option<Value>> {
            let bound = [("value", entity.clone())];
            let rows = carried.find(&total, &concept, &bound);
            let rows = rows.expect("an operand that tells rows apart");
            rows.iter()
                .map(|answer| answer.row.get("value").cloned())
                .collect()
        };
        let [of_a, of_b, text, nothing] = held.clone();
        assert_eq!(found(&carried, &a), [of_a, text.clone(), nothing.clone()]);
        assert_eq!(found(&carried, &b), [of_b, text, nothing.clone()]);

        let row = &total[&concept][&[2u8][..]].first.row;
        carried.remove(&concept, &[2], row);
        assert_eq!(found(&carried, &b), [held[1].clone(), nothing]);
        Ok(())
    }
}
