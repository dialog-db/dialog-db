//! The cells a transaction wrote under cardinality one, found by the
//! entity and attribute bounds of a read.

use std::collections::{BTreeMap, btree_map::Entry};
use std::ops::Bound;

use dialog_corpus::selector::Constrained;
use dialog_corpus::{Entity, NameShape, Relation, Selector};

/// One entry per cell a write under cardinality one asserted, kept
/// past its retraction: the cells a read of a range must settle. Kept
/// by attribute then entity and by entity then attribute, on their
/// spellings, so a read bounded on either (exactly or by prefix) ranges
/// to its cells without encoding a key: a cell is its attribute and
/// entity, and a read settles it whatever value it holds.
#[derive(Clone, Debug, Default)]
pub(crate) struct ElectingCells {
    by_attribute: BTreeMap<String, BTreeMap<String, (Relation, Entity)>>,
    by_entity: BTreeMap<String, BTreeMap<String, (Relation, Entity)>>,
}

/// The entries of `map` whose key is `exact`, starts with `prefix`, or
/// all of them, in key order.
fn keyed<'m, V>(
    map: &'m BTreeMap<String, V>,
    exact: Option<&str>,
    prefix: Option<&str>,
) -> Box<dyn Iterator<Item = &'m V> + 'm> {
    match (exact, prefix) {
        (Some(key), _) => Box::new(map.get(key).into_iter()),
        (None, Some(prefix)) => {
            let prefix = prefix.to_owned();
            Box::new(
                map.range::<str, _>((Bound::Included(prefix.as_str()), Bound::Unbounded))
                    .take_while(move |(key, _)| key.starts_with(&prefix))
                    .map(|(_, value)| value),
            )
        }
        (None, None) => Box::new(map.values()),
    }
}

impl ElectingCells {
    /// Keep the cell. Returns whether it was not kept before.
    pub(crate) fn insert(&mut self, the: &Relation, of: &Entity) -> bool {
        let entities = self
            .by_attribute
            .entry(the.as_str().to_owned())
            .or_default();
        let Entry::Vacant(cell) = entities.entry(of.as_str().to_owned()) else {
            return false;
        };
        cell.insert((the.clone(), of.clone()));
        self.by_entity
            .entry(of.as_str().to_owned())
            .or_default()
            .insert(the.as_str().to_owned(), (the.clone(), of.clone()));
        true
    }

    /// Whether no cell is kept.
    pub(crate) fn is_empty(&self) -> bool {
        self.by_attribute.is_empty()
    }

    /// The kept cells within the entity and attribute bounds of
    /// `selector`. A bound on the value is ignored: the cell's writes
    /// may succeed a claim of a value they do not share. Ranged on the
    /// attribute when the read bounds one exactly or by prefix, else on
    /// the entity when the read bounds one; a read bounding neither,
    /// or only an attribute's name, shape or range, visits every cell
    /// and keeps those its bounds admit.
    pub(crate) fn within(&self, selector: &Selector<Constrained>) -> Vec<(Relation, Entity)> {
        let admits_attribute = |the: &Relation| {
            selector
                .attribute_lower()
                .is_none_or(|bound| bound.admits(the.as_str().as_bytes(), true))
                && selector
                    .attribute_upper()
                    .is_none_or(|bound| bound.admits(the.as_str().as_bytes(), false))
                && selector
                    .attribute_name()
                    .is_none_or(|name| the.name() == name.as_str())
                && selector.name_shape().is_none_or(|shape| {
                    the.name()
                        .as_bytes()
                        .first()
                        .and_then(|&first| NameShape::classify(first))
                        == Some(shape)
                })
        };
        let the = selector.attribute().map(Relation::as_str);
        let the_prefix = selector.attribute_prefix();
        let of = selector.entity().map(Entity::as_str);
        let of_prefix = selector.entity_prefix();
        let cells: Box<dyn Iterator<Item = &(Relation, Entity)>> =
            if the.is_some() || the_prefix.is_some() || (of.is_none() && of_prefix.is_none()) {
                Box::new(
                    keyed(&self.by_attribute, the, the_prefix)
                        .flat_map(move |entities| keyed(entities, of, of_prefix)),
                )
            } else {
                Box::new(
                    keyed(&self.by_entity, of, of_prefix)
                        .flat_map(move |attributes| keyed(attributes, the, the_prefix)),
                )
            };
        cells
            .filter(|(the, _)| admits_attribute(the))
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;

    fn cell(the: &str, of: &str) -> (Relation, Entity) {
        (the.parse().expect("attribute"), of.parse().expect("entity"))
    }

    /// A read bounded below an attribute finds the cells whose attribute
    /// sorts below the bound, and not the cell at it.
    #[dialog_common::test]
    fn it_finds_the_cells_below_an_attribute() {
        let mut cells = ElectingCells::default();
        for (the, of) in [
            cell("person/age", "id:a"),
            cell("person/name", "id:a"),
            cell("person/role", "id:a"),
            cell("person/age", "id:b"),
        ] {
            assert!(cells.insert(&the, &of));
        }
        let within = |selector: Selector<Constrained>| {
            let mut found = cells.within(&selector);
            found.sort();
            found
        };
        let (_, of) = cell("person/age", "id:a");
        assert_eq!(
            within(Selector::new().of(of).the_less_than("person/role")),
            vec![cell("person/age", "id:a"), cell("person/name", "id:a")]
        );
        assert_eq!(
            within(
                Selector::new()
                    .the_starting_with("person/")
                    .the_less_than("person/name")
            ),
            vec![cell("person/age", "id:a"), cell("person/age", "id:b")]
        );
    }

    /// A read bounded on the attribute, its prefix, its name or its
    /// shape, on the entity or its prefix, or on nothing, finds the
    /// cells within its bounds; a bound on the value finds them all.
    #[dialog_common::test]
    fn it_finds_the_cells_within_a_reads_bounds() {
        let mut cells = ElectingCells::default();
        for (the, of) in [
            cell("person/name", "id:a"),
            cell("person/name", "id:b"),
            cell("person/age", "id:a"),
            cell("list/Mx", "id:a"),
            cell("other/name", "id:c"),
        ] {
            assert!(cells.insert(&the, &of));
        }
        let (the, of) = cell("person/name", "id:a");
        assert!(!cells.insert(&the, &of), "kept once");
        let within = |selector: Selector<Constrained>| {
            let mut found = cells.within(&selector);
            found.sort();
            found
        };

        assert_eq!(
            within(Selector::new().the(the.clone())),
            vec![cell("person/name", "id:a"), cell("person/name", "id:b")]
        );
        assert_eq!(
            within(Selector::new().the(the.clone()).of(of.clone())),
            vec![cell("person/name", "id:a")]
        );
        assert_eq!(
            within(Selector::new().of(of.clone())),
            vec![
                cell("list/Mx", "id:a"),
                cell("person/age", "id:a"),
                cell("person/name", "id:a")
            ]
        );
        assert_eq!(
            within(Selector::new().the_starting_with("person/")),
            vec![
                cell("person/age", "id:a"),
                cell("person/name", "id:a"),
                cell("person/name", "id:b")
            ]
        );
        assert_eq!(
            within(Selector::new().the_starting_with("person/").of(of.clone())),
            vec![cell("person/age", "id:a"), cell("person/name", "id:a")]
        );
        assert_eq!(
            within(
                Selector::new()
                    .of_starting_with("id:")
                    .with_name("name".parse::<dialog_corpus::Name>().expect("name"))
            ),
            vec![
                cell("other/name", "id:c"),
                cell("person/name", "id:a"),
                cell("person/name", "id:b")
            ]
        );
        assert_eq!(
            within(
                Selector::new()
                    .of(of.clone())
                    .with_name_shape(NameShape::Position)
            ),
            vec![cell("list/Mx", "id:a")]
        );
        assert_eq!(
            within(
                Selector::new()
                    .with_name_shape(NameShape::Position)
                    .is(dialog_corpus::Value::String("x".into()))
            ),
            vec![cell("list/Mx", "id:a")],
            "a shape alone visits every cell"
        );
        assert_eq!(
            within(Selector::new().is(dialog_corpus::Value::String("x".into()))).len(),
            5,
            "a value bound reads every cell"
        );
        assert_eq!(
            within(
                Selector::new()
                    .of(of.clone())
                    .the_greater_than("person/age")
                    .the_less_than("person/role")
            ),
            vec![cell("person/name", "id:a")],
            "an attribute range keeps the cells its bounds admit"
        );
        assert!(within(Selector::new().the(cell("person/born", "id:a").0)).is_empty());
        assert!(within(Selector::new().of_starting_with("id:z")).is_empty());
        assert!(!cells.is_empty());
        assert!(ElectingCells::default().is_empty());
    }
}
