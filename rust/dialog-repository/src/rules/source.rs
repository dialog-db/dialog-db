//! Reading a stored rule's source map back, to say a refusal of the
//! rule in the names its author wrote.
//!
//! A rule's body is stored in its canonical spelling, which names its
//! variables `~N` ([`dialog_query::rule::canonical`]), and the names its
//! author wrote are kept on the rule's entity beside it, under
//! `dialog.source/names` ([`dialog_query::rule::source`]). A refusal about
//! a stored body is made from the body, so it names a variable as the
//! body does; where it names one, [`RuleError::written`](crate::RuleError)
//! says it as the map says it was written.
//!
//! The map is read only on the way to a person: never while a rule is
//! resolved, dispatched or evaluated. Several maps of one rule (one rule
//! written by two documents under different names) are told apart by
//! their values, the smallest read first. A map that does not decode, or
//! names a variable the body does not hold, is passed over and the next
//! read, and the branch reports it under `dialog.source/invalid`; the
//! rule runs as before. A rule with no map (one whose every name is
//! written as stored, or stored by an earlier release) is said in its
//! stored names.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use dialog_corpus::selector::Constrained;
use dialog_corpus::{Entity, Fact, Selector, Value};
use dialog_query::rule::source::{SourceMap, SourceMapError, names_attr};

/// The selector of the maps `subject` holds.
pub(crate) fn maps_of(subject: &Entity) -> Selector<Constrained> {
    Selector::new().the(names_attr()).of(subject.clone())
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
/// of the body it describes, where the body is read.
pub(crate) fn read_map(
    value: &Value,
    variables: Option<&BTreeSet<String>>,
) -> Result<SourceMap, SourceMapError> {
    let map = SourceMap::decode(value)?;
    if let Some(variables) = variables {
        map.check(variables)?;
    }
    Ok(map)
}

/// The map one value holds, read against `bodies`, the variables of each
/// body its entity holds that decodes: an entity may hold two (one rule
/// beside another a peer moved there), and a map describes one of them,
/// so it reads if it reads against any. Where it reads against none, why
/// it does not read against the first; where no body decodes there, it
/// describes no rule here ([`SourceMapError::Orphaned`]), as one whose
/// body a peer withdrew alone.
pub(crate) fn read_against(
    value: &Value,
    bodies: &[BTreeSet<String>],
) -> Result<SourceMap, SourceMapError> {
    let Some(first) = bodies.first() else {
        return Err(SourceMapError::Orphaned);
    };
    let error = match read_map(value, Some(first)) {
        Ok(map) => return Ok(map),
        Err(error) => error,
    };
    bodies[1..]
        .iter()
        .find_map(|variables| read_map(value, Some(variables)).ok())
        .ok_or(error)
}

/// The map a rule is said by, of `maps` sorted by [`order`]: the first
/// that reads against the first of `bodies` it reads against, `bodies`
/// being the variables of each body the rule's entity holds (`None` for
/// one that does not decode, which any map that decodes reads against).
pub(crate) fn pick_against(
    maps: Vec<Value>,
    bodies: &[Option<BTreeSet<String>>],
) -> Option<SourceMap> {
    bodies
        .iter()
        .find_map(|variables| pick(maps.clone(), variables.as_ref()).map)
}

/// What the maps of one rule say: the map read, the first in order that
/// reads, and every map passed over, with why.
#[derive(Debug, Default)]
pub(crate) struct Picked {
    /// The map the rule is said by.
    pub(crate) map: Option<SourceMap>,
    /// The maps passed over.
    pub(crate) invalid: Vec<(Value, SourceMapError)>,
}

/// Pick among `maps`, sorted by [`order`]: the first that reads against
/// `variables`.
pub(crate) fn pick(maps: Vec<Value>, variables: Option<&BTreeSet<String>>) -> Picked {
    let mut picked = Picked::default();
    for value in maps {
        match read_map(&value, variables) {
            Ok(map) if picked.map.is_none() => picked.map = Some(map),
            Ok(_) => {}
            Err(error) => picked.invalid.push((value, error)),
        }
    }
    picked
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{map_values, pick, pick_against, read_against, read_map};
    use dialog_corpus::{Fact, Value};
    use dialog_query::rule::source::{Name, SourceMap, SourceMapError, names_attr};
    use std::collections::BTreeSet;

    fn map(written: &str) -> Value {
        SourceMap::new([Name {
            stored: "~1".into(),
            written: written.into(),
        }])
        .expect("a map")
        .encode()
    }

    /// The first map in order that reads is picked, whichever order the
    /// maps were held in, and each that does not is reported.
    #[dialog_common::test]
    fn it_picks_the_first_map_that_reads() {
        let corrupt = Value::String("x".into());
        let held = |values: Vec<Value>| {
            map_values(values.into_iter().map(|is| Fact {
                the: names_attr(),
                of: "rule:a".parse().expect("an entity"),
                is,
            }))
        };
        let one = held(vec![map("layer"), corrupt.clone(), map("place")]);
        let two = held(vec![map("place"), map("layer"), corrupt.clone()]);
        assert_eq!(one, two, "one order however they were held");
        let picked = pick(one, None);
        let expected = pick(vec![map("layer").min_by_bytes(map("place"))], None);
        assert_eq!(picked.map, expected.map);
        assert!(matches!(
            picked.invalid.as_slice(),
            [(value, SourceMapError::Undecodable { .. })] if *value == corrupt
        ));
    }

    fn variables(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    /// A map of each (stored, written) pair of `names`.
    fn map_of(names: &[(&str, &str)]) -> Value {
        SourceMap::new(names.iter().map(|(stored, written)| Name {
            stored: (*stored).into(),
            written: (*written).into(),
        }))
        .expect("a map")
        .encode()
    }

    /// Of two maps each reading against one of an entity's two bodies
    /// alone, both read, in either order of the bodies, and a rule held
    /// beside one of them is said by it. A map naming a variable neither
    /// body holds is refused with why it does not read against the first;
    /// with no body it is orphaned.
    #[dialog_common::test]
    fn it_reads_a_map_against_each_body() {
        // A head about one entity names it `this`; one about two names
        // every variable `~N`.
        let one = variables(&["this", "~0", "~1"]);
        let two = variables(&["~0", "~1", "~2"]);
        let of_one = map_of(&[("this", "document"), ("~1", "layer")]);
        let of_two = map_of(&[("~2", "title")]);
        assert!(matches!(
            read_map(&of_one, Some(&two)),
            Err(SourceMapError::Unknown { name }) if name == "this"
        ));
        assert!(matches!(
            read_map(&of_two, Some(&one)),
            Err(SourceMapError::Unknown { name }) if name == "~2"
        ));
        let of_neither = map_of(&[("~7", "far")]);
        for bodies in [[one.clone(), two.clone()], [two, one]] {
            let held = bodies.clone().map(Some);
            for map in [&of_one, &of_two] {
                let read = SourceMap::decode(map);
                assert_eq!(read_against(map, &bodies), read, "{bodies:?}");
                assert_eq!(
                    pick_against(vec![map.clone()], &held),
                    read.ok(),
                    "{bodies:?}"
                );
            }
            assert!(matches!(
                read_against(&of_neither, &bodies),
                Err(SourceMapError::Unknown { name }) if name == "~7"
            ));
            assert_eq!(pick_against(vec![of_neither.clone()], &held), None);
        }
        assert_eq!(read_against(&of_one, &[]), Err(SourceMapError::Orphaned));
    }

    trait Smallest {
        fn min_by_bytes(self, other: Value) -> Value;
    }

    impl Smallest for Value {
        fn min_by_bytes(self, other: Value) -> Value {
            match (&self, &other) {
                (Value::Bytes(a), Value::Bytes(b)) if b < a => other,
                _ => self,
            }
        }
    }
}
