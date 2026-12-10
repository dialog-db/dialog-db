//! Read-side claim type representing a stored EAV datum.

use crate::attribute::Relation;
use crate::concept::Conclusion;
pub use crate::corpus::{CorpusRelation, Entity, Fact, Value};
use serde::{Deserialize, Serialize};

/// A claim represents a stored EAV datum with full metadata.
///
/// This is the result type for relation queries. It carries the attribute
/// identifier alongside the entity and value.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Claim {
    /// The claim identifier (e.g., "user/name")
    pub the: Relation,
    /// The entity (subject)
    pub of: Entity,
    /// The value (object)
    pub is: Value,
}

impl Claim {
    /// Get the attribute for this claim
    pub fn the(&self) -> &Relation {
        &self.the
    }

    /// Get the domain of this claim's attribute
    pub fn domain(&self) -> &str {
        self.the.domain()
    }

    /// Get the name of this claim's attribute
    pub fn name(&self) -> &str {
        self.the.name()
    }

    /// Get the entity of this claim
    pub fn of(&self) -> &Entity {
        &self.of
    }

    /// Get the value of this claim
    pub fn is(&self) -> &Value {
        &self.is
    }
}

impl Conclusion for Claim {
    /// The claim's subject entity. Lets claim-valued query results
    /// participate in subject-keyed machinery (e.g. per-entity
    /// incremental maintenance) uniformly with concept conclusions.
    fn this(&self) -> &Entity {
        &self.of
    }
}

impl From<Fact> for Claim {
    fn from(fact: Fact) -> Self {
        Claim {
            the: Relation::from(fact.the),
            of: fact.of,
            is: fact.is,
        }
    }
}

impl From<&Fact> for Claim {
    fn from(fact: &Fact) -> Self {
        Claim {
            the: Relation::from(fact.the.clone()),
            of: fact.of.clone(),
            is: fact.is.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Claim;
    use std::mem::size_of;

    /// A claim is three fields and nothing per row beside them: the
    /// layer a row was read from is the match's `in` binding, not a
    /// field of the claim.
    #[test]
    fn claim_is_48_bytes() {
        assert_eq!(size_of::<Claim>(), 48);
    }
}
