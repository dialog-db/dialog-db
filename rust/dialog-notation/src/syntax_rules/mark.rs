//! The keys a rule about syntax leaves out of what it asserts, by the mark
//! `(option ?name)` ([`crate::pattern::optional`]), asked of the claims.

use crate::CollectedError;
use crate::pattern::optional::{Place, marked, parts};
use crate::phase::claim::{Claim, Relations, Type};
use crate::syntax::Syntax;

/// A key a rule about syntax asserts by `(option ?name)`: left out where the
/// variable holds nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mark {
    /// The relation whose value is the record the key is of, where it is
    /// of one.
    pub record: Option<String>,
    /// The key.
    pub key: String,
    /// The variable.
    pub name: String,
}

impl Mark {
    /// Refuse the mark where every claim of its key known to `relations`
    /// says that the key always has a value. A key no claim is known of is
    /// refused for that where something is written under it.
    pub(crate) fn check(&self, relations: &Relations) -> Result<(), CollectedError> {
        let refused = |kind: &Type, claim: &Claim| {
            Err(CollectedError::Required {
                name: self.name.as_str().into(),
                key: self.key.as_str().into(),
                kind: kind.form().to_string().into(),
                claim: crate::phase::claim::spelled(&claim.form).to_string().into(),
            })
        };
        // The key of a record is a member its claim types.
        let of_record = self.record.iter().flat_map(|name| relations.claims(name));
        let mut members = of_record
            .filter_map(|claim| match claim.value() {
                Type::Record(members) => Some((claim, members)),
                _ => None,
            })
            .flat_map(|(claim, members)| members.iter().map(move |held| (claim, held)))
            .filter(|(_, (member, _))| *member == self.key)
            .peekable();
        if let Some((claim, (_, field))) = members.peek().copied() {
            return match members.any(|(_, (_, field))| field.optional) {
                true => Ok(()),
                false => refused(&field.kind, claim),
            };
        }
        let claims = relations.claims(&self.key);
        match claims.first() {
            // Of many values there may be none.
            Some(claim)
                if !claims
                    .iter()
                    .any(|claim| claim.optional() || claim.starred()) =>
            {
                refused(claim.value(), claim)
            }
            _ => Ok(()),
        }
    }
}

/// The marks of what `template` asserts, whether or not the form may leave
/// out what the variable holds: a key marked is one that may be missing.
pub(crate) fn marks(template: &Syntax) -> Vec<Mark> {
    fn walk(node: &Syntax, record: Option<&str>, place: Place, found: &mut Vec<Mark>) {
        for part in parts(node, place) {
            match (
                part.key,
                marked(part.node).filter(|_| part.place == Place::Asserted),
            ) {
                (Some(key), Some(name)) => found.push(Mark {
                    record: record.map(str::to_string),
                    key: key.to_string(),
                    name: name.to_string(),
                }),
                // Only a map right under a relation is its record.
                (key, _) => walk(part.node, key, part.place, found),
            }
        }
    }
    let mut found = Vec::new();
    walk(template, None, Place::Other, &mut found);
    found
}
