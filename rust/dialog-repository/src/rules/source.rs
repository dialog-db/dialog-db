//! Reading a stored rule's source map back, to say a refusal of the
//! rule in the names its author wrote.
//!
//! A rule's body is stored in its canonical spelling, which names its
//! variables `~N` ([`dialog_query::rule::canonical`]), and the names its
//! author wrote are kept apart, under `dialog.source/names`
//! ([`dialog_query::rule::source`]). A refusal about
//! a stored body is made from the body, so it names a variable as the
//! body does; where it names one, [`RuleError::written`](crate::RuleError)
//! says it as the map says it was written.
//!
//! The map is read only on the way to a person: never to resolve,
//! dispatch or evaluate a rule. A query's [`Report`](crate::Report) is on
//! that way whether or not anyone reads it: a query whose derivation
//! reaches a rule left out for a variable it names reads that rule's body
//! and maps to say so, for each such rule a peer wrote, once for each
//! state and rule set read ([`LeftOut`](crate::rules::LeftOut)). Where
//! they cannot be read the query answers all the same, and its report
//! says so ([`Entry::NamesUnread`](crate::Entry::NamesUnread)). A query
//! that leaves no such rule out reads no map.
//!
//! Several maps of one rule (one rule
//! written by two documents under different names) are told apart by
//! their values, the smallest that names the refused variable read. A map
//! that does not decode, or names a variable the body does not hold, is
//! passed over, and the branch reports it under `dialog.source/invalid`;
//! the rule runs as before. A rule with no map (one whose every name is
//! written as stored, or stored by an earlier release) is said in its
//! stored names.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use dialog_corpus::selector::Constrained;
use dialog_corpus::{Entity, Fact, Selector, Value};
use dialog_query::rule::source::{SourceMap, SourceMapError, maps_at, names_attr};

/// The selector of the maps of the rule `subject`.
pub(crate) fn maps_of(subject: &Entity) -> Selector<Constrained> {
    Selector::new().the(names_attr()).of(maps_at(subject))
}

/// The selector of every map held.
pub(crate) fn every_map() -> Selector<Constrained> {
    Selector::new().the(names_attr())
}

/// The values of `facts` (rows of [`maps_of`]), each once, in the order a
/// pick reads them ([`order`]).
pub(crate) fn map_values(facts: impl IntoIterator<Item = Fact>) -> Vec<Value> {
    let mut values: Vec<Value> = Vec::new();
    for fact in facts {
        if !values.contains(&fact.is) {
            values.push(fact.is);
        }
    }
    values.sort_by(order);
    values
}

/// The order maps are read in: by their bytes, smallest first, a value
/// that is no bytes before every one that is.
pub(crate) fn order(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Bytes(a), Value::Bytes(b)) => a.cmp(b),
        (Value::Bytes(_), _) => Ordering::Greater,
        (_, Value::Bytes(_)) => Ordering::Less,
        (a, b) => format!("{a:?}").cmp(&format!("{b:?}")),
    }
}

/// The map one value holds, checked against `variables`, the variables
/// of the body it describes.
fn read_map(value: &Value, variables: &BTreeSet<String>) -> Result<SourceMap, SourceMapError> {
    let map = SourceMap::decode(value)?;
    map.check(variables)?;
    Ok(map)
}

/// The map one value holds, read against `bodies`, the variables of each
/// body its entity holds that decodes: an entity may hold two (one rule
/// beside another a peer moved there), and a map describes one of them,
/// so it reads if it reads against any. Where it reads against none, why
/// it does not read against the first; where no body decodes there, it
/// describes no rule here ([`SourceMapError::Orphaned`]), as one whose
/// body a peer withdrew alone. `None` where the entity is of another
/// definition, whose variables are not known here: the map has only to
/// decode.
pub(crate) fn read_against(
    value: &Value,
    bodies: Option<&[BTreeSet<String>]>,
) -> Result<SourceMap, SourceMapError> {
    let Some(bodies) = bodies else {
        return SourceMap::decode(value);
    };
    let Some(first) = bodies.first() else {
        return Err(SourceMapError::Orphaned);
    };
    let error = match read_map(value, first) {
        Ok(map) => return Ok(map),
        Err(error) => error,
    };
    bodies[1..]
        .iter()
        .find_map(|variables| read_map(value, variables).ok())
        .ok_or(error)
}

/// The map a refusal naming the stored variable `name` is said by, of
/// `maps` sorted by [`order`]: the first that reads against `variables`,
/// those of the body refused, and holds `name`. One that reads and does
/// not hold it says nothing of the refusal, and hides none that does.
pub(crate) fn pick(
    maps: Vec<Value>,
    variables: &BTreeSet<String>,
    name: &str,
) -> Option<SourceMap> {
    maps.iter()
        .filter_map(|value| read_map(value, variables).ok())
        .find(|map| map.written(name).is_some())
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{map_values, pick, read_against, read_map};
    use dialog_corpus::{Fact, Value};
    use dialog_query::rule::source::{Name, SourceMap, SourceMapError, names_attr};
    use std::collections::BTreeSet;

    /// Of the maps that read against the body, the first in order that
    /// names the refused variable is picked, whichever order the maps
    /// were held in: one that does not decode, one naming a variable the
    /// body does not hold and one naming only another variable of it each
    /// come before it and are passed over.
    #[dialog_common::test]
    fn it_picks_the_first_map_naming_the_variable() {
        let body = variables(&["this", "~0", "~1"]);
        let mut maps = [
            map(&[("~1", "place")]),
            Value::String("x".into()),
            map(&[("~0", "text")]),
            map(&[("b", "far")]),
            map(&[("~1", "layer")]),
        ];
        for _ in 0..maps.len() {
            maps.rotate_left(1);
            let held = map_values(maps.iter().cloned().map(|is| Fact {
                the: names_attr(),
                of: "rule:a".parse().expect("an entity"),
                is,
            }));
            let written = |name: &str| {
                pick(held.clone(), &body, name)
                    .and_then(|map| map.written(name).map(str::to_string))
            };
            assert_eq!(written("~1").as_deref(), Some("layer"), "{held:?}");
            assert_eq!(written("~0").as_deref(), Some("text"), "{held:?}");
            assert_eq!(written("this"), None, "{held:?}");
        }
    }

    fn variables(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    /// A map of each (stored, written) pair of `names`.
    fn map(names: &[(&str, &str)]) -> Value {
        SourceMap::new(names.iter().map(|(stored, written)| Name {
            stored: (*stored).into(),
            written: (*written).into(),
        }))
        .expect("a map")
        .encode()
    }

    /// Of two maps each reading against one of an entity's two bodies
    /// alone, both read, in either order of the bodies. A map naming a
    /// variable neither body holds is refused with why it does not read
    /// against the first; with no body it is orphaned.
    #[dialog_common::test]
    fn it_reads_a_map_against_each_body() {
        // A head about one entity names it `this`; one about two names
        // every variable `~N`.
        let one = variables(&["this", "~0", "~1"]);
        let two = variables(&["~0", "~1", "~2"]);
        let of_one = map(&[("this", "document"), ("~1", "layer")]);
        let of_two = map(&[("~2", "title")]);
        assert!(matches!(
            read_map(&of_one, &two),
            Err(SourceMapError::Unknown { name }) if name == "this"
        ));
        assert!(matches!(
            read_map(&of_two, &one),
            Err(SourceMapError::Unknown { name }) if name == "~2"
        ));
        let of_neither = map(&[("~7", "far")]);
        for bodies in [[one.clone(), two.clone()], [two, one]] {
            for map in [&of_one, &of_two] {
                assert_eq!(
                    read_against(map, Some(&bodies)),
                    SourceMap::decode(map),
                    "{bodies:?}"
                );
            }
            assert!(matches!(
                read_against(&of_neither, Some(&bodies)),
                Err(SourceMapError::Unknown { name }) if name == "~7"
            ));
        }
        assert_eq!(
            read_against(&of_one, Some(&[])),
            Err(SourceMapError::Orphaned)
        );
        assert_eq!(read_against(&of_one, None), SourceMap::decode(&of_one));
        assert!(matches!(
            read_against(&Value::String("x".into()), None),
            Err(SourceMapError::Undecodable { .. })
        ));
    }
}
