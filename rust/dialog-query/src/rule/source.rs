//! A rule's source map: its variables as its author wrote them.
//!
//! A rule is stored in its canonical spelling (see
//! [`canonical`](crate::rule::canonical)), which renames every variable
//! but `this` to `~N`, so one rule written two ways is one entity. A
//! refusal about a stored rule reads that body, and would say `?~1`
//! where its author wrote `?layer`. The source map keeps the author's
//! names beside the rule, and is read back only to say a stored name as
//! it was written.
//!
//! The map is no part of the rule. It is an entity of its own,
//! `source:<hash>`, hashed from the entity it describes and the names it
//! holds, with two attributes ([`dialog_corpus::tree::SOURCE_STORAGE`]):
//!
//! - `dialog.source/of`, the entity it describes, a `rule:` today, and
//!   any other the engine stores in a canonical spelling later;
//! - `dialog.source/names`, bytes: dag-cbor, the encoding a rule's body
//!   is stored in, of a map whose `names` is a list of maps, each with
//!   the name as stored, `stored`, and as written, `written`. Bytes, not
//!   a composite value, since building a composite and its reference for
//!   every rule installed cost a rule install a third of its
//!   instructions; dag-cbor costs a fraction of that.
//!
//! So the rule's identity is what it was, and two documents writing one
//! rule under different names write one rule and two maps. A name is a
//! map of its own so that it can carry more later (a span in the text it
//! was written in): a reader takes the keys it knows and passes over the
//! rest.

use std::error::Error;

use crate::identity;
use crate::rule::canonical::Identity;
use merkle_reference::Reference;
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::sync::{Arc, OnceLock};

use crate::corpus::{Entity, Value};
use crate::rule::deductive::rename::{Rename, variables};
use crate::rule::{DeductiveRule, InductiveRule};
use crate::{Update, the};
use dialog_corpus::Relation as CorpusRelation;
use serde::{Deserialize, Serialize};

/// The `dialog.source/of` attribute: the entity a source map describes.
pub fn of_attr() -> CorpusRelation {
    the!("dialog.source/of").into()
}

/// The `dialog.source/names` attribute: the names a source map holds,
/// encoded as [`SourceMap::encode`] gives them.
pub fn names_attr() -> CorpusRelation {
    the!("dialog.source/names").into()
}

/// The `dialog.source/invalid` attribute: a source map a branch holds
/// and does not read, valued with why. Never stored: a branch answers it
/// from the maps its layers hold, as it answers `dialog.rule/invalid`
/// from the rule bodies they hold.
pub fn invalid_attr() -> CorpusRelation {
    the!("dialog.source/invalid").into()
}

/// One variable, as the stored body names it and as its author wrote it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Name {
    /// The name in the stored body, `~1`.
    pub stored: String,
    /// The name its author wrote, `layer`.
    pub written: String,
}

/// The names of a stored rule as its author wrote them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceMap {
    /// Each name, sorted by its stored spelling, each stored name once.
    names: Vec<Name>,
}

/// Why a source map is not read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceMapError {
    /// Its names do not decode: not a list of maps each holding a
    /// stored and a written name as text, or a stored name given twice.
    Undecodable {
        /// What did not decode.
        reason: String,
    },
    /// It names a variable the body it describes does not hold.
    Unknown {
        /// The stored name the body does not hold.
        name: String,
    },
    /// The map holds more than one list of names, or describes more
    /// than one entity.
    Ambiguous,
    /// The map is stored under an entity other than the one its subject
    /// and names hash to ([`SourceMap::entity`]).
    Forged,
}

impl Display for SourceMapError {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            SourceMapError::Undecodable { reason } => {
                write!(f, "undecodable: the names do not decode: {reason}")
            }
            SourceMapError::Unknown { name } => write!(
                f,
                "unknown: the map names ?{name}, which the body it describes does not hold"
            ),
            SourceMapError::Ambiguous => write!(
                f,
                "ambiguous: the map holds more than one list of names, or describes more than \
                 one entity"
            ),
            SourceMapError::Forged => write!(
                f,
                "forged: the map is stored under an entity its subject and names do not hash to"
            ),
        }
    }
}

impl Error for SourceMapError {}

impl SourceMap {
    /// The map of the labelling `labels` a rule's canonical spelling was
    /// made by, each variable as given to its name in the identity:
    /// every name the labelling changed, but one the engine made up for
    /// itself (beginning with a NUL) or one already in the canonical
    /// spelling (beginning with `~`), which tells a reader nothing the
    /// stored body does not. `None` when no name is left.
    pub(crate) fn of_labels(labels: &Rename) -> Option<SourceMap> {
        let mut names: Vec<Name> = labels
            .iter()
            .filter(|(written, stored)| {
                written != stored && !written.starts_with('\u{0}') && !written.starts_with('~')
            })
            .map(|(written, stored)| Name {
                stored: stored.clone(),
                written: written.clone(),
            })
            .collect();
        if names.is_empty() {
            return None;
        }
        names.sort();
        Some(SourceMap { names })
    }

    /// The names, sorted by their stored spelling.
    pub fn names(&self) -> &[Name] {
        &self.names
    }

    /// The name `stored` as its author wrote it, if the map holds it.
    pub fn written(&self, stored: &str) -> Option<&str> {
        self.names
            .binary_search_by(|name| name.stored.as_str().cmp(stored))
            .ok()
            .map(|at| self.names[at].written.as_str())
    }

    /// The map of `names`, each stored name once.
    pub fn new(names: impl IntoIterator<Item = Name>) -> Result<SourceMap, SourceMapError> {
        let mut names: Vec<Name> = names.into_iter().collect();
        names.sort();
        if names
            .iter()
            .any(|name| name.stored.is_empty() || name.written.is_empty())
        {
            return Err(SourceMapError::Undecodable {
                reason: "an empty name".to_string(),
            });
        }
        if names
            .windows(2)
            .any(|pair| pair[0].stored == pair[1].stored)
        {
            return Err(SourceMapError::Undecodable {
                reason: "a stored name given twice".to_string(),
            });
        }
        Ok(SourceMap { names })
    }

    /// The names in their stored form: dag-cbor, the encoding a rule's
    /// body is stored in, of a map holding `names`, a list of maps, each
    /// with the name as stored under `stored` and as written under
    /// `written`, both text.
    fn bytes(&self) -> Vec<u8> {
        let encoded = Encoded {
            names: self
                .names
                .iter()
                .map(|name| EncodedName {
                    stored: &name.stored,
                    written: &name.written,
                })
                .collect(),
        };
        serde_ipld_dagcbor::to_vec(&encoded).expect("a list of names encodes")
    }

    /// The names as the value `dialog.source/names` holds: their stored
    /// form ([`bytes`](Self::bytes)) as bytes.
    pub fn encode(&self) -> Value {
        Value::Bytes(self.bytes())
    }

    /// The map `value` holds, as [`encode`](Self::encode) gives it. A key
    /// this release does not know, of the map or of a name, is passed
    /// over, so a later release may add one (a span) without this one
    /// refusing the map.
    pub fn decode(value: &Value) -> Result<SourceMap, SourceMapError> {
        let Value::Bytes(bytes) = value else {
            return Err(SourceMapError::Undecodable {
                reason: "not bytes".to_string(),
            });
        };
        let decoded: Decoded =
            serde_ipld_dagcbor::from_slice(bytes).map_err(|error| SourceMapError::Undecodable {
                reason: error.to_string(),
            })?;
        SourceMap::new(decoded.names.into_iter().map(|name| Name {
            stored: name.stored,
            written: name.written,
        }))
    }

    /// The entity the map of `subject` is stored under:
    /// `source:<hash>`, hashed from `subject` and the names, so two maps
    /// of one rule are two entities and one map written twice is one.
    pub fn entity(&self, subject: &Entity) -> Entity {
        entity_of(subject, &self.bytes())
    }

    /// Whether every stored name the map holds is a variable of
    /// `variables`, the names the body it describes holds: a map naming
    /// any other was not written for that body, and is not read.
    pub fn check(&self, variables: &BTreeSet<String>) -> Result<(), SourceMapError> {
        match self
            .names
            .iter()
            .find(|name| !variables.contains(&name.stored))
        {
            Some(name) => Err(SourceMapError::Unknown {
                name: name.stored.clone(),
            }),
            None => Ok(()),
        }
    }

    /// The facts of the map of `subject`: its `dialog.source/of` and its
    /// `dialog.source/names`, under [`entity`](Self::entity).
    pub fn facts(&self, subject: &Entity) -> [(CorpusRelation, Entity, Value); 2] {
        let entity = self.entity(subject);
        [
            (of_attr(), entity.clone(), Value::Entity(subject.clone())),
            (names_attr(), entity, self.encode()),
        ]
    }
}

/// The entity of the map of `subject` whose names are stored as `bytes`.
fn entity_of(subject: &Entity, bytes: &[u8]) -> Entity {
    let subject = subject.to_string();
    let mut hashed = Vec::with_capacity(subject.len() + 1 + bytes.len());
    hashed.extend_from_slice(subject.as_bytes());
    hashed.push(0);
    hashed.extend_from_slice(bytes);
    identity::entity("source:", Reference::hash(&hashed))
}

/// The names as they are encoded.
#[derive(Serialize)]
struct Encoded<'a> {
    names: Vec<EncodedName<'a>>,
}

/// A name as it is encoded.
#[derive(Serialize)]
struct EncodedName<'a> {
    stored: &'a str,
    written: &'a str,
}

/// The names as they are read: keys this release does not know are
/// passed over.
#[derive(Deserialize)]
struct Decoded {
    names: Vec<DecodedName>,
}

/// A name as it is read.
#[derive(Deserialize)]
struct DecodedName {
    stored: String,
    written: String,
}

/// The variables a stored rule's body holds, as its canonical spelling
/// names them: what a source map of it may name. The rule decoded from
/// the body runs under a working spelling that may name its locals
/// otherwise; the body, and its identity, spell them as stored.
pub fn body_variables(body: &[u8]) -> Option<BTreeSet<String>> {
    if let Ok(rule) = DeductiveRule::read(body) {
        return Some(stored_variables(rule.canonical_identity()));
    }
    InductiveRule::read(body)
        .ok()
        .map(|rule| stored_variables(rule.canonical_identity()))
}

/// The variables a canonical spelling names: those of its premises, its
/// writes, and a folding head's fields.
fn stored_variables(spelling: &Identity) -> BTreeSet<String> {
    let mut names = variables(&spelling.premises);
    if let Some(writes) = &spelling.writes {
        for (_, write) in writes.iter() {
            names.extend(write.variables().into_iter().map(str::to_string));
        }
    }
    if let Some(conclusion) = &spelling.conclusion {
        names.extend(conclusion.with().iter().map(|(name, _)| name.to_string()));
    }
    for (field, spec) in &spelling.reduce {
        names.insert(field.clone());
        if let Some(name) = spec.of.name() {
            names.insert(name.to_string());
        }
    }
    names
}

/// A source map carried by a compiled rule: display only, so it is no
/// part of what the rule is, and two rules differing in it alone are
/// equal. Holds the labelling the rule's canonical spelling was made by,
/// and the map's facts once they are first asked for: a rule laid over
/// every read of a query writes them each time.
#[derive(Debug, Clone, Default)]
pub struct Written(Option<Arc<Labelled>>);

/// A labelling and the map's facts made from it.
#[derive(Debug)]
struct Labelled {
    /// Each variable as given, to its stored name.
    labels: Rename,
    /// The map and its facts, made on first ask.
    facts: OnceLock<Option<Facts>>,
}

/// A map and its facts, of one subject.
#[derive(Debug)]
struct Facts {
    /// The entity the map describes.
    subject: Entity,
    /// The map.
    map: SourceMap,
    /// The entity it is stored under.
    entity: Entity,
    /// Its names, encoded.
    names: Value,
}

impl PartialEq for Written {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Written {
    /// The map of the labelling `labels`.
    pub(crate) fn of(labels: Rename) -> Self {
        Written(Some(Arc::new(Labelled {
            labels,
            facts: OnceLock::new(),
        })))
    }

    /// The map the labelling holds, as [`SourceMap::of_labels`] reads it.
    pub fn map(&self) -> Option<SourceMap> {
        let labelled = self.0.as_deref()?;
        match labelled.facts.get() {
            Some(facts) => facts.as_ref().map(|facts| facts.map.clone()),
            None => SourceMap::of_labels(&labelled.labels),
        }
    }

    /// The map's facts as `subject`'s, made once.
    fn facts(&self, subject: &Entity) -> Option<&Facts> {
        let labelled = self.0.as_deref()?;
        let made = labelled
            .facts
            .get_or_init(|| {
                SourceMap::of_labels(&labelled.labels).map(|map| {
                    let bytes = map.bytes();
                    Facts {
                        subject: subject.clone(),
                        entity: entity_of(subject, &bytes),
                        names: Value::Bytes(bytes),
                        map,
                    }
                })
            })
            .as_ref()?;
        // A labelling is one rule's, whose identity does not change.
        (made.subject == *subject).then_some(made)
    }

    /// Record the map of `subject` into `update` as the engine's own.
    pub(crate) fn record(&self, subject: &Entity, update: &mut impl Update) {
        if let Some(facts) = self.facts(subject) {
            update.record(
                of_attr(),
                facts.entity.clone(),
                Value::Entity(subject.clone()),
                dialog_corpus::Cardinality::Many,
            );
            update.record(
                names_attr(),
                facts.entity.clone(),
                facts.names.clone(),
                dialog_corpus::Cardinality::Many,
            );
        }
    }

    /// Withdraw the map of `subject` from `update` as the engine's own.
    pub(crate) fn unrecord(&self, subject: &Entity, update: &mut impl Update) {
        if let Some(facts) = self.facts(subject) {
            update.unrecord(
                of_attr(),
                facts.entity.clone(),
                Value::Entity(subject.clone()),
            );
            update.unrecord(names_attr(), facts.entity.clone(), facts.names.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{SourceMap, SourceMapError};
    use crate::corpus::Value;
    use crate::rule::deductive::rename::Rename;
    use std::collections::BTreeSet;

    fn map() -> SourceMap {
        let labels: Rename = [
            ("layer".to_string(), "~1".to_string()),
            ("text".to_string(), "~0".to_string()),
            ("this".to_string(), "this".to_string()),
            ("\u{0}0".to_string(), "~2".to_string()),
        ]
        .into_iter()
        .collect();
        SourceMap::of_labels(&labels).expect("a map")
    }

    /// A map holds every name the labelling changed and none it made up;
    /// it reads back as it was written.
    #[dialog_common::test]
    fn it_reads_back_what_it_writes() {
        let map = map();
        assert_eq!(map.written("~1"), Some("layer"));
        assert_eq!(map.written("~0"), Some("text"));
        assert_eq!(map.written("this"), None);
        assert_eq!(map.written("~2"), None);
        assert_eq!(SourceMap::decode(&map.encode()), Ok(map));
    }

    /// A name carrying a key this release does not know (a later span)
    /// is read for the keys it does.
    #[dialog_common::test]
    fn it_passes_over_a_key_it_does_not_know() {
        #[derive(serde::Serialize)]
        struct Later {
            names: Vec<LaterName>,
            version: u8,
        }
        #[derive(serde::Serialize)]
        struct LaterName {
            stored: &'static str,
            written: &'static str,
            span: (u32, u32),
        }
        let bytes = serde_ipld_dagcbor::to_vec(&Later {
            names: vec![LaterName {
                stored: "~1",
                written: "layer",
                span: (4, 10),
            }],
            version: 2,
        })
        .expect("it encodes");
        let map = SourceMap::decode(&Value::Bytes(bytes)).expect("the map reads");
        assert_eq!(map.written("~1"), Some("layer"));
    }

    /// What is not a list of names is refused, with why.
    #[dialog_common::test]
    fn it_refuses_what_is_no_map() {
        for value in [
            Value::String("layer".into()),
            Value::Bytes(vec![0xff, 0x00]),
            Value::Bytes(serde_ipld_dagcbor::to_vec(&vec!["~1"]).expect("it encodes")),
        ] {
            assert!(matches!(
                SourceMap::decode(&value),
                Err(SourceMapError::Undecodable { .. })
            ));
        }
    }

    /// A map naming a variable the body lacks fails its check.
    #[dialog_common::test]
    fn it_checks_its_names_against_the_body() {
        let map = map();
        let held: BTreeSet<String> = ["~0", "~1", "this"].map(String::from).into();
        assert_eq!(map.check(&held), Ok(()));
        let lacking: BTreeSet<String> = ["~0", "this"].map(String::from).into();
        assert!(matches!(
            map.check(&lacking),
            Err(SourceMapError::Unknown { name }) if name == "~1"
        ));
    }

    /// Two maps of one subject are two entities, and one map is one
    /// entity however often it is made.
    #[dialog_common::test]
    fn it_names_a_map_by_its_subject_and_names() {
        let subject = "rule:one".parse().expect("an entity");
        let other = "rule:two".parse().expect("an entity");
        assert_eq!(map().entity(&subject), map().entity(&subject));
        assert_ne!(map().entity(&subject), map().entity(&other));
        assert!(map().entity(&subject).to_string().starts_with("source:"));
    }
}
