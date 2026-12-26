//! The keys a rule about syntax leaves out of what it asserts, by the mark
//! `(option ?name)` ([`crate::pattern::optional`]), asked of the claims.

use crate::CollectedError;
use crate::pattern::optional::{marked, parts};
use crate::phase::claim::{Claim, Relations, Type};
use crate::syntax::Syntax;

/// A key a rule about syntax leaves out of what it asserts where its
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
                claim: claim.form.to_string().into(),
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
            Some(claim) if !claims.iter().any(Claim::optional) => refused(claim.value(), claim),
            _ => Ok(()),
        }
    }
}

/// The marks of `template` whose variable `nothing` says may hold nothing.
pub(crate) fn marks(template: &Syntax, nothing: &dyn Fn(&str) -> bool) -> Vec<Mark> {
    fn walk(
        node: &Syntax,
        record: Option<&str>,
        nothing: &dyn Fn(&str) -> bool,
        found: &mut Vec<Mark>,
    ) {
        for part in parts(node, false) {
            match (part.key, marked(part.node).filter(|name| nothing(name))) {
                (Some(key), Some(name)) => found.push(Mark {
                    record: record.map(str::to_string),
                    key: key.to_string(),
                    name: name.to_string(),
                }),
                // Only a map right under a relation is its record.
                (key, _) => walk(part.node, key, nothing, found),
            }
        }
    }
    let mut found = Vec::new();
    walk(template, None, nothing, &mut found);
    found
}
