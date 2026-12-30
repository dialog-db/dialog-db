//! The definitions this process named last.
//!
//! What names a definition is worked out from the whole of it, which takes
//! longer than all the rest of compiling a small rule. An application that hands
//! its rules to every query compiles the same few again and again, and a commit
//! reads back what it has just named. Both find it here.
//!
//! A definition is known by the exact bytes of the value it is written as, so
//! one that would be named otherwise is never taken for it. Only what this
//! process names itself is held: what a peer wrote takes no place of it.

use super::named::NamedDefinition;
use crate::corpus::{Entity, Value};
use std::collections::HashMap;
use std::mem::take;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

/// How many definitions are held before the older ones are let go: at most
/// twice as many are held at once.
const HELD: usize = 128;

/// The largest value of a definition that is held, in bytes.
const LARGEST: usize = 1 << 13;

static KNOWN: LazyLock<Mutex<Known>> = LazyLock::new(Mutex::default);

#[derive(Default)]
struct Known {
    newer: Generation,
    older: Generation,
}

#[derive(Default)]
struct Generation {
    /// By the bytes of the value each was written as.
    written: HashMap<Vec<u8>, Arc<NamedDefinition>>,
    /// By the entity that names each.
    named: HashMap<Entity, Arc<NamedDefinition>>,
}

fn known() -> MutexGuard<'static, Known> {
    // Each entry is whole by itself, so one left by a panic is no worse.
    KNOWN.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The definition written as `written`, where it was named lately.
pub(super) fn written_as(written: &[u8]) -> Option<Arc<NamedDefinition>> {
    let mut known = known();
    if let Some(held) = known.newer.written.get(written) {
        return Some(held.clone());
    }
    let held = known.older.written.get(written)?.clone();
    known.hold(written.to_vec(), held.clone());
    Some(held)
}

/// The definition `entity` names, where it was named lately and `value` is, to
/// the byte, what it is stored as.
pub(super) fn stored_as(entity: &Entity, value: &Value) -> Option<Arc<NamedDefinition>> {
    let held = {
        let known = known();
        let held = (known.newer.named.get(entity)).or_else(|| known.older.named.get(entity));
        held?.clone()
    };
    (held.value().to_bytes() == value.to_bytes()).then_some(held)
}

/// Holds `named`, which was written as `written`.
pub(super) fn hold(written: Vec<u8>, named: &NamedDefinition) {
    if written.len() <= LARGEST {
        known().hold(written, Arc::new(named.clone()));
    }
}

impl Known {
    fn hold(&mut self, written: Vec<u8>, named: Arc<NamedDefinition>) {
        if self.newer.written.len() >= HELD {
            self.older = take(&mut self.newer);
        }
        self.newer
            .named
            .insert(named.entity().clone(), named.clone());
        self.newer.written.insert(written, named);
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::super::text;
    use super::*;
    use crate::definition::Definition;

    fn rule(at: usize, value: &str) -> Value {
        let read = format!("(_ dialog/claim-one {{:the :in/v{at} :of ?0 :is ?1}})");
        let write = format!("(_ dialog/claim-one {{:the :out/v{at} :of ?0 :is {value}}})");
        text::value(&format!(
            "(deduce {{:when #{{{read}}} :assert #{{{write}}}}})"
        ))
    }

    /// A definition has the name it was given before, however many were named
    /// between, and each is told from one that differs only in a number's type.
    #[dialog_common::test]
    fn it_names_a_definition_as_before() {
        let name = |value: &Value| {
            let definition = Definition::read(value).expect("a definition");
            definition.named().expect("a name")
        };
        let rules: Vec<Value> = (0..3 * HELD)
            .map(|at| rule(at, ["(float 1)", "(natural 1)"][at % 2]))
            .collect();
        let first: Vec<NamedDefinition> = rules.iter().map(name).collect();
        for (value, first) in rules.iter().zip(&first) {
            assert_eq!(name(value).entity(), first.entity());
            assert_eq!(name(value).value().to_bytes(), first.value().to_bytes());
        }
        let [float, natural] = ["(float 1)", "(natural 1)"].map(|one| name(&rule(0, one)));
        assert_ne!(float.entity(), natural.entity());
    }

    /// A rule that is only read, as a peer's is, takes no place: neither where
    /// it is found by its name nor where it is by what it is written as. Naming
    /// it here does.
    #[dialog_common::test]
    fn it_holds_no_rule_it_only_read() {
        let bare = "{:when #{(_ dialog/claim-one {:the :peer/in :of ?0 :is ?1})}
                     :assert #{(_ dialog/claim-one {:the :peer/out :of ?0 :is ?1})}";
        let stored = text::value(&format!("(deduce {bare} :version \"1\"}})"));
        let read = NamedDefinition::of(&stored).expect("a peer's rule");
        let again = NamedDefinition::read(read.entity(), &stored).expect("a peer's rule");
        assert_eq!(again.entity(), read.entity());
        let written = text::value(&format!("(deduce {bare}}})")).to_bytes();
        assert!(stored_as(read.entity(), &stored).is_none());
        assert!(written_as(&written).is_none());

        let named = read.definition().named().expect("a name");
        assert!(stored_as(named.entity(), named.value()).is_some());
        assert!(written_as(&written).is_some());
    }

    /// What another wrote under the name of one that is held is not taken for
    /// it.
    #[dialog_common::test]
    fn it_takes_no_other_value_for_the_one_it_named() {
        let named = |at| {
            let value = rule(at, "(float 1)");
            let definition = Definition::read(&value).expect("a definition");
            definition.named().expect("a name")
        };
        let (one, other) = (named(1), named(2));
        assert!(NamedDefinition::read(one.entity(), one.value()).is_ok());
        assert!(matches!(
            NamedDefinition::read(one.entity(), other.value()),
            Err(crate::definition::NamedError::Forged { .. })
        ));
    }
}
