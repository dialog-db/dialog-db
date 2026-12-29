//! Syntax trait for query forms

use std::collections::HashSet;
use std::fmt;
use std::iter::once;
use std::mem::take;
use std::sync::Arc;

/// The set of variable names that have been bound so far during query planning.
///
/// As the planner selects premises for execution, each premise declares which
/// variables it will bind (via its [`Candidate`](crate::planner::Candidate)).
/// Those names are added to the `Environment`, and subsequent premises are
/// re-evaluated against it — a premise that was `Blocked` may become `Viable`
/// once the variables it needs appear here.
///
/// At execution time, `Environment` is also stored inside each [`Plan`](crate::planner::Plan)
/// to record which variables were already bound when the plan was created and
/// which the plan itself will bind.
///
/// Also used as the prerequisite set during planning: a premise declares which
/// variables must already be bound before it can execute. A premise becomes
/// viable once its prerequisites are all satisfied (i.e. present in the
/// planning environment).
///
/// The set is shared and copied on write: every step of a cached plan
/// carries environments, and evaluating the plan clones it once per
/// row that reaches it, where copying each set would allocate every
/// name again.
///
/// A plan binds a few names at each step and keeps what was bound before
/// each, so past [`SMALL`] names the set is kept in parts, none sharing a
/// name with another: what is added goes into a part of its own, and parts of
/// one size become one, as in a counter. A plan of `n` steps then copies each
/// name some `log n` times and not `n`.
#[derive(Clone, Default)]
pub struct Environment {
    variables: Arc<HashSet<String>>,
    /// The other parts, the largest first. None in a set that never had more
    /// than [`SMALL`] names. A plan keeps many sets, so one without parts
    /// pays a pointer for them.
    parts: Option<Arc<Vec<Arc<HashSet<String>>>>>,
}

/// How many names a set holds in one part, copied whole where it is shared
/// and one is added: more than all but few rules bind.
const SMALL: usize = 64;

impl PartialEq for Environment {
    fn eq(&self, other: &Self) -> bool {
        match (&self.parts, &other.parts) {
            (None, None) => self.variables == other.variables,
            _ => self.len() == other.len() && self.iter().all(|name| other.contains(name)),
        }
    }
}

impl Eq for Environment {}

impl fmt::Debug for Environment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

impl Environment {
    /// Create a new empty environment
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a variable name to the bound set. Returns `&mut Self` for chaining.
    pub fn add(&mut self, name: impl Into<String>) -> &mut Self {
        let name = name.into();
        if !self.contains(&name) {
            self.insert(name);
        }
        self
    }

    /// Add `name`, which the set does not hold.
    fn insert(&mut self, name: String) {
        if self.variables.len() >= SMALL && Arc::strong_count(&self.variables) > 1 {
            let mut part = take(&mut self.variables);
            let parts = Arc::make_mut(self.parts.get_or_insert_default());
            while let Some(last) = parts.pop_if(|last| last.len() <= part.len()) {
                Arc::make_mut(&mut part).extend(last.iter().cloned());
            }
            parts.push(part);
        }
        Arc::make_mut(&mut self.variables).insert(name);
    }

    /// The parts beside the one names are added to.
    fn others(&self) -> impl Iterator<Item = &Arc<HashSet<String>>> {
        self.parts.iter().flat_map(|parts| parts.iter())
    }

    /// Returns true if a variable name is bound in this environment.
    pub fn contains(&self, name: &str) -> bool {
        self.variables.contains(name) || self.others().any(|part| part.contains(name))
    }

    /// Removes a variable name from the bound set. Returns true if it was present.
    pub fn remove(&mut self, name: &str) -> bool {
        if self.variables.contains(name) {
            return Arc::make_mut(&mut self.variables).remove(name);
        }
        if !self.contains(name) {
            return false;
        }
        let parts = self.parts.iter_mut().flat_map(Arc::make_mut);
        let mut held = parts.filter(|part| part.contains(name));
        held.next()
            .is_some_and(|part| Arc::make_mut(part).remove(name))
    }

    /// Returns the number of bound variables.
    pub fn len(&self) -> usize {
        self.variables.len() + self.others().map(|part| part.len()).sum::<usize>()
    }

    /// Returns true if there are no bound variables.
    pub fn is_empty(&self) -> bool {
        self.variables.is_empty() && self.others().all(|part| part.is_empty())
    }

    /// Extends this environment with all names from `other`, returning the
    /// delta (the set of names that were new to this environment).
    pub fn extend(&mut self, other: &Environment) -> Environment {
        let mut delta = Environment::new();
        for name in other.iter() {
            if !self.contains(name) {
                delta.insert(name.to_string());
                self.insert(name.to_string());
            }
        }
        delta
    }

    /// Adds all names from `other`, as [`extend`](Self::extend) does, for a
    /// caller that does not ask which were new: planning a rule binds each
    /// step's variables this way, and the delta was a set built to be
    /// dropped.
    pub(crate) fn absorb(&mut self, other: &Environment) {
        if self.is_empty() {
            self.clone_from(other);
            return;
        }
        for name in other.iter() {
            if !self.contains(name) {
                self.insert(name.to_string());
            }
        }
    }

    /// Iterate over the bound variable names.
    pub fn iter(&self) -> impl Iterator<Item = &str> {
        once(&self.variables)
            .chain(self.others())
            .flat_map(|part| part.iter())
            .map(String::as_str)
    }
}

impl fmt::Display for Environment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut iter = self.iter();
        if let Some(name) = iter.next() {
            write!(f, "{}", name)?;
        }
        for name in iter {
            write!(f, ", {}", name)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Absorbing binds what extending does, and leaves the other set, whose
    /// names it may share, as it was.
    #[dialog_common::test]
    fn it_absorbs_what_it_would_extend_by() {
        let of = |names: &[&str]| {
            let mut env = Environment::new();
            for name in names {
                env.add(*name);
            }
            env
        };
        for (held, other) in [
            (vec![], vec![]),
            (vec![], vec!["x", "y"]),
            (vec!["x"], vec![]),
            (vec!["x"], vec!["x", "y"]),
            (vec!["x", "y"], vec!["x"]),
        ] {
            let (mut absorbed, mut extended, other) = (of(&held), of(&held), of(&other));
            let before = of(&other.iter().collect::<Vec<_>>());
            absorbed.absorb(&other);
            extended.extend(&other);
            assert_eq!(absorbed, extended);
            absorbed.add("z");
            assert_eq!(other, before);
        }
    }

    /// A set grown a name at a time, each step kept as a plan keeps it, holds
    /// what one of the same names in one part does, and copies few of them.
    #[dialog_common::test]
    fn it_grows_in_parts() {
        let names: Vec<String> = (0..2000).map(|at| format!("v{at}")).collect();
        let mut grown = Environment::new();
        let mut kept = Vec::new();
        for (at, name) in names.iter().enumerate() {
            kept.push(grown.clone());
            assert!(!grown.contains(name));
            grown.add(name.as_str());
            assert!(grown.contains(name));
            assert_eq!(grown.len(), at + 1);
        }
        for (at, held) in kept.iter().enumerate() {
            assert_eq!(held.len(), at);
            assert!(!held.contains(&names[at]));
            assert!(at == 0 || held.contains(&names[at - 1]));
        }
        assert!((1..=12).contains(&grown.others().count()));
        let mut whole = Environment::new();
        names.iter().rev().for_each(|name| {
            whole.add(name.as_str());
        });
        assert!(whole.parts.is_none());
        assert_eq!(grown, whole);
        assert_eq!(whole, grown);
        assert!(grown.remove("v7") && !grown.contains("v7"));
        assert_ne!(grown, whole);
        assert_eq!(grown.iter().collect::<HashSet<_>>().len(), 1999);
    }

    #[dialog_common::test]
    fn it_adds_and_contains() {
        let mut env = Environment::new();
        env.add("x");
        env.add("y");

        assert_eq!(env.len(), 2);
        assert!(env.contains("x"));
        assert!(env.contains("y"));
        assert!(!env.contains("z"));

        // Duplicate add doesn't increase size
        env.add("x");
        assert_eq!(env.len(), 2);
    }

    #[dialog_common::test]
    fn it_removes() {
        let mut env = Environment::new();
        env.add("x");
        assert!(env.remove("x"));
        assert!(!env.contains("x"));
        assert!(!env.remove("x"));
    }

    #[dialog_common::test]
    fn it_extends_returning_delta() {
        let mut env = Environment::new();
        env.add("x");

        let mut other = Environment::new();
        other.add("x");
        other.add("y");

        let delta = env.extend(&other);
        assert_eq!(env.len(), 2);
        assert_eq!(delta.len(), 1);
        assert!(delta.contains("y"));
        assert!(!delta.contains("x"));
    }

    #[dialog_common::test]
    fn it_iterates() {
        let mut env = Environment::new();
        env.add("a");
        env.add("b");

        let mut names: Vec<&str> = env.iter().collect();
        names.sort();
        assert_eq!(names, vec!["a", "b"]);
    }

    #[dialog_common::test]
    fn it_is_empty() {
        let env = Environment::new();
        assert!(env.is_empty());
        assert_eq!(env.len(), 0);
    }

    #[dialog_common::test]
    fn it_displays() {
        let mut env = Environment::new();
        let display = format!("{}", env);
        assert_eq!(display, "");

        env.add("x");
        let display = format!("{}", env);
        assert_eq!(display, "x");
    }
}
