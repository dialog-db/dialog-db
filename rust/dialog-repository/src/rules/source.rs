//! Reading a stored rule's source map back, to say a refusal of the
//! rule in the names its author wrote.
//!
//! A rule's body is stored in its canonical spelling, which names its
//! variables `~N` ([`dialog_query::rule::canonical`]), and the names its
//! author wrote are kept beside it, in a source map of their own
//! ([`dialog_query::rule::source`]). A refusal about a stored body is
//! made from the body, so it names a variable as the body does; where
//! it names one, [`RuleError::written`](crate::RuleError) says it as the
//! map says it was written.
//!
//! The map is read only on the way to a person: never while a rule is
//! resolved, dispatched or evaluated. Several maps of one rule (one rule
//! written by two documents under different names) are told apart by
//! their entities, the smallest read first. A map that does not decode,
//! or names a variable the body does not hold, is passed over and the
//! next read, and the branch reports it under `dialog.source/invalid`;
//! the rule runs as before. A rule with no map (one built in Rust and
//! committed without one, or stored by an earlier release) is said in
//! its stored names.

use std::collections::BTreeSet;

use dialog_corpus::selector::Constrained;
use dialog_corpus::{Entity, Fact, Selector, Value};
use dialog_query::rule::source::{SourceMap, SourceMapError, names_attr, of_attr};

/// The selector of the maps of `subject`: their `dialog.source/of`.
pub(crate) fn maps_of(subject: &Entity) -> Selector<Constrained> {
    Selector::new()
        .the(of_attr())
        .is(Value::Entity(subject.clone()))
}

/// The selector of the names of the map `map`.
pub(crate) fn names_of(map: &Entity) -> Selector<Constrained> {
    Selector::new().the(names_attr()).of(map.clone())
}

/// The selector of every map's `dialog.source/of`.
pub(crate) fn every_map() -> Selector<Constrained> {
    Selector::new().the(of_attr())
}

/// The map entities `facts` (rows of [`maps_of`]) name, sorted, each once.
pub(crate) fn map_entities(facts: impl IntoIterator<Item = Fact>) -> Vec<Entity> {
    let mut maps: Vec<Entity> = facts.into_iter().map(|fact| fact.of).collect();
    maps.sort();
    maps.dedup();
    maps
}

/// The values of `facts` (rows of [`names_of`]), each once.
pub(crate) fn names_values(facts: impl IntoIterator<Item = Fact>) -> Vec<Value> {
    let mut values: Vec<Value> = Vec::new();
    for fact in facts {
        if !values.contains(&fact.is) {
            values.push(fact.is);
        }
    }
    values
}

/// The map one map entity holds, from the `dialog.source/names` values
/// stored under it, checked against `variables`, the variables of the
/// body it describes, where the body is read.
pub(crate) fn read_map(
    entity: &Entity,
    subject: &Entity,
    names: &[Value],
    variables: Option<&BTreeSet<String>>,
) -> Result<SourceMap, SourceMapError> {
    let names = match names {
        [] => {
            return Err(SourceMapError::Undecodable {
                reason: "the map holds no names".to_string(),
            });
        }
        [names] => names,
        _ => return Err(SourceMapError::Ambiguous),
    };
    let map = SourceMap::decode(names)?;
    if map.entity(subject) != *entity {
        return Err(SourceMapError::Forged);
    }
    if let Some(variables) = variables {
        map.check(variables)?;
    }
    Ok(map)
}

/// What the maps of one rule say: the map read, the first by entity that
/// reads, and every map passed over, with why.
#[derive(Debug, Default)]
pub(crate) struct Picked {
    /// The map the rule is said by.
    pub(crate) map: Option<SourceMap>,
    /// The maps passed over.
    pub(crate) invalid: Vec<(Entity, SourceMapError)>,
}

/// Pick among `maps` of `subject`, each map entity with its names,
/// sorted by entity: the first that reads against `variables`.
pub(crate) fn pick(
    subject: &Entity,
    maps: Vec<(Entity, Vec<Value>)>,
    variables: Option<&BTreeSet<String>>,
) -> Picked {
    let mut picked = Picked::default();
    for (entity, names) in maps {
        match read_map(&entity, subject, &names, variables) {
            Ok(map) if picked.map.is_none() => picked.map = Some(map),
            Ok(_) => {}
            Err(error) => picked.invalid.push((entity, error)),
        }
    }
    picked
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{pick, read_map};
    use dialog_corpus::{Entity, Value};
    use dialog_query::rule::source::SourceMapError;

    fn entity(uri: &str) -> Entity {
        uri.parse().expect("an entity")
    }

    /// A map holding two lists of names, or none, is not read.
    #[dialog_common::test]
    fn it_reads_one_list_of_names_alone() {
        let (map, rule) = (entity("source:a"), entity("rule:a"));
        assert!(matches!(
            read_map(&map, &rule, &[], None),
            Err(SourceMapError::Undecodable { .. })
        ));
        let names = [Value::String("a".into()), Value::String("b".into())];
        assert!(matches!(
            read_map(&map, &rule, &names, None),
            Err(SourceMapError::Ambiguous)
        ));
    }

    /// The first map that reads is picked, and each that does not is
    /// reported.
    #[dialog_common::test]
    fn it_picks_the_first_map_that_reads() {
        let corrupt = entity("source:a");
        let picked = pick(
            &entity("rule:a"),
            vec![(corrupt.clone(), vec![Value::String("x".into())])],
            None,
        );
        assert!(picked.map.is_none());
        assert!(matches!(
            picked.invalid.as_slice(),
            [(entity, SourceMapError::Undecodable { .. })] if *entity == corrupt
        ));
    }
}
