//! The two core forms every definition expands to, and the only ones a
//! rule is (decided, journal of 2026-12-06, "two forms, agreed"):
//!
//! ```clj
//! (deduce {:when #{…} :unless #{…} :assert #{…}})
//! (induce {:when #{…} :unless #{…} :assert #{…} :retract #{…}})
//! ```
//!
//! A rule is one or the other, never both. Any other key of the map is
//! a fact about the definition and not part of what it is: `:name`,
//! `:description`. Expanding gives a core form in short names; resolving
//! gives the same two forms with every fact primitive
//! ([`super::primitive`]).

use std::fmt;

use crate::Error;
use crate::syntax::Syntax;
use crate::written::{Path, Segment};

use super::{Refusal, member, members, set};

/// Which core form: one that deduces, or one that writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// `deduce`: concludes facts that hold while its match holds, never
    /// kept.
    Deduce,
    /// `induce`: writes when a match comes to hold.
    Induce,
}

impl Kind {
    /// The word the form is written with.
    pub fn word(self) -> &'static str {
        match self {
            Kind::Deduce => "deduce",
            Kind::Induce => "induce",
        }
    }

    /// The kind a word names.
    pub fn of(word: &str) -> Option<Kind> {
        match word {
            "deduce" => Some(Kind::Deduce),
            "induce" => Some(Kind::Induce),
            _ => None,
        }
    }
}

/// A member of a set of a core form, with where it was written: what a
/// refusal of it, in any later phase, is said at.
#[derive(Clone, Debug, PartialEq)]
pub struct Member {
    /// The member, a fact of one relation, a formula or a constraint.
    pub form: Syntax,
    /// The way to what it was written as, inside the written form.
    pub at: Path,
    /// Where the member is one relation of a fact written with several,
    /// `(?t :todo/title ?x :todo/status :todo)`, which pair it is: its
    /// relation is the written fact's part `2 * pair`, its value the
    /// part after.
    pub pair: Option<usize>,
    /// Whether a rule about syntax made the member, so nothing in the
    /// written form is it: [`at`](Self::at) is then the form the rule
    /// rewrote, and a way inside the member is said there.
    pub made: bool,
}

impl Member {
    /// A member written as it stands at `at`.
    pub fn at(form: Syntax, at: Path) -> Self {
        Member {
            form,
            at,
            pair: None,
            made: false,
        }
    }

    /// The way, inside the written form, to the part of this member at
    /// `inside`, a way into [`form`](Self::form).
    pub fn written(&self, inside: &[Segment]) -> Path {
        let mut path = self.at.clone();
        if self.made {
            return path;
        }
        match (self.pair, inside.split_first()) {
            (Some(pair), Some((Segment::Item(at), rest))) => {
                path.push(Segment::Item(2 * pair + at));
                path.extend(rest.iter().cloned());
            }
            _ => path.extend(inside.iter().cloned()),
        }
        path
    }
}

/// A core form: a rule, in short names or primitive.
#[derive(Clone, Debug, PartialEq)]
pub struct Core {
    /// `deduce` or `induce`.
    pub kind: Kind,
    /// What must hold.
    pub when: Vec<Member>,
    /// What must not.
    pub unless: Vec<Member>,
    /// What is concluded, or asserted.
    pub assert: Vec<Member>,
    /// What is retracted: an `induce`'s only.
    pub retract: Vec<Member>,
    /// The other keys, facts about the definition, in the order
    /// [`form`](Self::form) prints them: `:name`, then `:description`,
    /// then the rest as written.
    pub keys: Vec<(String, Syntax)>,
}

impl Core {
    /// An empty core form of `kind`.
    pub fn new(kind: Kind) -> Self {
        Core {
            kind,
            when: Vec::new(),
            unless: Vec::new(),
            assert: Vec::new(),
            retract: Vec::new(),
            keys: Vec::new(),
        }
    }

    /// The value of the key `name`.
    pub fn key(&self, name: &str) -> Option<&Syntax> {
        self.keys
            .iter()
            .find_map(|(key, value)| (key == name).then_some(value))
    }

    /// Put the keys in the order they are printed in.
    pub(crate) fn order(&mut self) {
        let rank = |key: &str| match key {
            "name" => 0,
            "description" => 1,
            _ => 2,
        };
        self.keys.sort_by_key(|(key, _)| rank(key));
    }

    /// The form, printed as the notation's data:
    /// `(induce {:when #{…} :assert #{…} :name :grocery/flip})`. A set
    /// with nothing in it is left out, but `:when`'s of a `deduce`.
    pub fn form(&self) -> Syntax {
        let sets = [
            ("when", &self.when),
            ("unless", &self.unless),
            ("assert", &self.assert),
            ("retract", &self.retract),
        ];
        let mut entries = Vec::new();
        for (key, members) in sets {
            if members.is_empty() {
                continue;
            }
            entries.push((
                Syntax::Reference(key.into()),
                set(members.iter().map(|member| member.form.clone()).collect()),
            ));
        }
        for (key, value) in &self.keys {
            entries.push((Syntax::Reference(key.clone()), value.clone()));
        }
        super::apply(self.kind.word(), vec![Syntax::Map(entries)])
    }

    /// The core form `tree` is, `(deduce {…})` or `(induce {…})`, each
    /// member of a set at its way into `tree`. `None` where `tree` is no
    /// core form.
    pub fn read(tree: &Syntax) -> Result<Option<Core>, Refusal> {
        let Some(kind) = tree.applies().and_then(Kind::of) else {
            return Ok(None);
        };
        let shape = || {
            (
                Path::new(),
                Error::Refused(format!(
                    "{tree} is no core form: it is `({} {{:when #{{…}} :assert #{{…}}}})`",
                    kind.word()
                )),
            )
        };
        // `(deduce (item/fresh ?i …) …)` is no core form: a document may
        // define a word of that name by rules about syntax.
        let Some(operand) = tree.operand() else {
            return Ok(None);
        };
        // The map, `(induce {:when …})`, or, as the reader gives a call
        // written as one struct of field names, its keys as named parts,
        // `(induce when: …)`. A named part beside the map, the
        // `description:` the check puts in, is a key too.
        let mut entries: Vec<(&str, &Syntax, Path, Path)> = Vec::new();
        match operand.items.as_slice() {
            [map @ Syntax::Map(written)] => {
                if crate::select::is_set(map) {
                    return Err(shape());
                }
                for (at, (key, value)) in written.iter().enumerate() {
                    let Some(name) = member(key) else {
                        return Err((
                            vec![Segment::Item(0), Segment::Key(at)],
                            Error::Refused(format!("{tree} has the key {key}: a key is a keyword")),
                        ));
                    };
                    entries.push((
                        name,
                        value,
                        vec![Segment::Item(0), Segment::Key(at)],
                        vec![Segment::Item(0), Segment::Value(at)],
                    ));
                }
            }
            [] if !operand.terms.is_empty() => {}
            _ => return Ok(None),
        }
        for (name, value) in &operand.terms {
            entries.push((
                name,
                value,
                vec![Segment::Term(name.clone())],
                vec![Segment::Term(name.clone())],
            ));
        }
        let mut core = Core::new(kind);
        for (name, value, _, at) in entries {
            let into = match name {
                "when" => Some(&mut core.when),
                "unless" => Some(&mut core.unless),
                "assert" => Some(&mut core.assert),
                "retract" => Some(&mut core.retract),
                _ => None,
            };
            let Some(into) = into else {
                if !core.keys.iter().any(|(key, _)| key == name) {
                    core.keys.push((name.to_string(), value.clone()));
                }
                continue;
            };
            let Some(parts) = members(value) else {
                return Err((
                    at,
                    Error::Refused(format!(
                        "{tree} gives `:{name}` {value}: it is a set, `#{{…}}`"
                    )),
                ));
            };
            for (index, part) in parts.into_iter().enumerate() {
                let mut path = at.clone();
                path.push(Segment::Value(index));
                // A member that is a set is the facts of one written
                // with several relations, as the reader gives it
                // ([`super::read::facts`]): each is a member.
                match members(part) {
                    Some(facts) => {
                        for (pair, fact) in facts.into_iter().enumerate() {
                            into.push(Member {
                                form: fact.clone(),
                                at: path.clone(),
                                pair: Some(pair),
                                made: false,
                            });
                        }
                    }
                    None => into.push(Member::at(part.clone(), path)),
                }
            }
        }
        core.order();
        // A rule is one form or the other, and a deduction is never
        // retracted: it is concluded again the next time it is asked
        // for.
        if kind == Kind::Deduce && !core.retract.is_empty() {
            return Err((
                vec![Segment::Item(0)],
                Error::Refused(format!(
                    "{tree} retracts: a `deduce` concludes, and what it concludes is never \
                     kept, so there is nothing to retract; a rule that writes is an `induce`"
                )),
            ));
        }
        if kind == Kind::Deduce && core.assert.is_empty() {
            return Err((
                vec![Segment::Item(0)],
                Error::Refused(format!("{tree} concludes nothing: `:assert #{{…}}`")),
            ));
        }
        Ok(Some(core))
    }
}

/// What a written core form `tree` gives under `:when`, as written:
/// the value of each key `:when` of its map, and of its named part
/// `when:`, which the reader gives for a map whose keys are all
/// keywords. [`Core::read`] reads `:when` from the same places; this
/// reads it whatever else the form gets wrong.
pub(crate) fn when_written(tree: &Syntax) -> Vec<&Syntax> {
    let Some(operand) = tree.operand() else {
        return Vec::new();
    };
    let mut written: Vec<&Syntax> = operand
        .items
        .iter()
        .filter_map(|item| match item {
            Syntax::Map(entries) => Some(entries),
            _ => None,
        })
        .flatten()
        .filter(|(key, _)| member(key) == Some("when"))
        .map(|(_, value)| value)
        .collect();
    written.extend(operand.terms.get("when"));
    written
}

impl fmt::Display for Core {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.form())
    }
}
