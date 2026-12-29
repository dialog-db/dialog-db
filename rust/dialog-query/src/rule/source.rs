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
//! The map is no part of the rule's identity: it is one fact on the
//! rule's own entity, beside its body, `dialog.source/names`
//! ([`dialog_corpus::tree::SOURCE_STORAGE`]), whose value is bytes:
//! dag-cbor, the encoding a rule's body is stored in, of a map whose
//! `names` is a list of maps, each with the name as stored, `stored`,
//! and as written, `written`. The attribute names no kind of entity, so
//! a stored macro can keep its own map on its own entity under it.
//!
//! So the rule's identity is what it was, and two documents writing one
//! rule under different names write one rule holding two values of the
//! attribute. A map carries the names refusals print, names only, for
//! now: the layer variable of a deduction's head where it is no layer,
//! which a placed refusal names ([`printed`]). Any other rule holds none. A commit refuses such
//! a deduction, so no rule a commit installs stores a map: the commit and
//! a query a rule is laid over read the map the rule brings with it, and
//! a stored map is what a peer or another release wrote.
//!
//! A name is a map of its own so that it can carry more later (a span in
//! the text it was written in): a reader takes the keys it knows and
//! passes over the rest. Maps carry names only for now.
//!
//! The encoding is bytes, not a composite value: building a composite and
//! its reference for every rule installed cost a rule install a third of
//! its instructions, and dag-cbor costs a fraction of that.

use std::error::Error;

use crate::concept::descriptor::ConceptDescriptor;
use crate::rule::Writes;
use crate::rule::canonical::Identity;
use crate::term::Term;
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::corpus::{Entity, Value};
use crate::definition::definition_of;
use crate::rule::deductive::rename::{Rename, variables};
use crate::rule::{DeductiveRule, InductiveRule};
use crate::{Update, the};
use dialog_corpus::Relation as CorpusRelation;
use serde::{Deserialize, Serialize};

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
    /// stored and a written name as text, none at all (a rule with no
    /// name to keep writes no map), or a stored name given twice.
    Undecodable {
        /// What did not decode.
        reason: String,
    },
    /// It names a variable the body it describes does not hold.
    Unknown {
        /// The stored name the body does not hold.
        name: String,
    },
    /// It sits on an entity that holds no rule body that reads: a map
    /// left where a peer withdrew the body alone, or written beside no
    /// rule.
    Orphaned,
}

impl Display for SourceMapError {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            SourceMapError::Undecodable { reason } => {
                write!(f, "undecodable: the names do not decode: {reason}")
            }
            SourceMapError::Orphaned => write!(
                f,
                "orphaned: the entity holds no rule body the map could describe"
            ),
            SourceMapError::Unknown { name } => write!(
                f,
                "unknown: the map names ?{name}, which the body it describes does not hold"
            ),
        }
    }
}

impl Error for SourceMapError {}

impl SourceMap {
    /// The map of the labelling `labels` a rule's canonical spelling was
    /// made by, each variable as given to its name in the identity, of
    /// the names in `printed` alone ([`printed`]): every such name the
    /// labelling changed, but one the engine made up for itself
    /// (beginning with a NUL) or one already in the canonical spelling
    /// (beginning with `~`), which tells a reader nothing the stored body
    /// does not. `None` when no name is left.
    pub(crate) fn of_labels(labels: &Rename, printed: &BTreeSet<String>) -> Option<SourceMap> {
        let mut names: Vec<Name> = labels
            .iter()
            .filter(|(written, stored)| {
                printed.contains(*written)
                    && written != stored
                    && !written.starts_with('\u{0}')
                    && !written.starts_with('~')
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

    /// Record this map of `subject` into `update` as the engine's own: its
    /// one `dialog.source/names` fact, on `subject`, encoded by
    /// [`encode`](Self::encode).
    pub(crate) fn record(&self, subject: &Entity, update: &mut impl Update) {
        update.record(
            names_attr(),
            subject.clone(),
            self.encode(),
            dialog_corpus::Cardinality::Many,
        );
    }

    /// Withdraw this map of `subject` from `update` as the engine's own.
    pub(crate) fn unrecord(&self, subject: &Entity, update: &mut impl Update) {
        update.unrecord(names_attr(), subject.clone(), self.encode());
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

    /// The map of `names`, at least one, each stored name once.
    pub fn new(names: impl IntoIterator<Item = Name>) -> Result<SourceMap, SourceMapError> {
        let mut names: Vec<Name> = names.into_iter().collect();
        names.sort();
        if names.is_empty() {
            return Err(SourceMapError::Undecodable {
                reason: "no name".to_string(),
            });
        }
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

/// The variables, as written, a source map of a deduction holds: those
/// a report about the stored rule prints. One report prints a variable,
/// a placed refusal (`RuleError::Placed` in dialog-repository), and it
/// prints the layer variable of a deduction's head (`:in ?layer`) where
/// its body binds it to no layer. A deduction whose head names a layer is
/// not refused for it, and no report prints an induction's variables, or a
/// variable in a premise, so those rules write no map. A report that comes to print another
/// variable adds it here.
pub(crate) fn printed(conclusion: &ConceptDescriptor, writes: Option<&Writes>) -> BTreeSet<String> {
    let mut names: BTreeSet<String> = BTreeSet::new();
    let mut layer = |term: Option<&Term<Entity>>| {
        if let Some(name) = term.and_then(Term::name) {
            names.insert(name.to_string());
        }
    };
    for (_, field) in conclusion.with().iter() {
        layer(field.descriptor().layer());
    }
    for (_, write) in writes.iter().flat_map(|writes| writes.iter()) {
        layer(write.layer());
    }
    names
}

/// The variables a stored rule's body holds, as it names them: what a source
/// map of it may name. The rule read from the body may name them otherwise.
/// `None` where `body` is no rule this release reads.
pub fn body_variables(body: &Value) -> Option<BTreeSet<String>> {
    let Value::Bytes(body) = body else {
        return definition_of(body)?.variables().ok();
    };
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

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{SourceMap, SourceMapError, body_variables};
    use crate::Statement as _;
    use crate::TypeError;
    use crate::corpus::Value;
    use crate::rule::deductive::rename::Rename;
    use crate::rule::{DeductiveRule, DeductiveRuleDescriptor, InductiveRule};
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
        let printed: BTreeSet<String> =
            ["layer", "text", "this", "\u{0}0"].map(String::from).into();
        SourceMap::of_labels(&labels, &printed).expect("a map")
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

    /// What is not a list of names, or a list of none, is refused, with
    /// why.
    #[dialog_common::test]
    fn it_refuses_what_is_no_map() {
        for value in [
            Value::String("layer".into()),
            Value::Bytes(vec![0xff, 0x00]),
            Value::Bytes(serde_ipld_dagcbor::to_vec(&vec!["~1"]).expect("it encodes")),
            Value::Bytes(b"\xa1\x65names\x80".to_vec()),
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

    fn var(name: &str) -> serde_json::Value {
        serde_json::json!({ "?": { "name": name } })
    }

    /// `mail/body` of each titled document: the head written `in` `head`
    /// (a constant, or a variable `doc/layer` binds to a text, which is no
    /// layer) where given, and the
    /// title read `in` the variable `read` where given.
    fn body(head: Option<serde_json::Value>, read: Option<&str>) -> serde_json::Value {
        let mut title = serde_json::json!({ "the": "doc/title", "as": "text:" });
        if let Some(read) = read {
            title["in"] = var(read);
        }
        let mut field = serde_json::json!({ "the": "mail/body", "as": "text:" });
        let mut when = vec![serde_json::json!({
            "assert": { "with": { "title": title } },
            "where": { "this": var("this"), "title": var("text") }
        })];
        if let Some(head) = head {
            if head.is_object() {
                when.push(serde_json::json!({
                    "assert": { "with": { "layer": { "the": "doc/layer", "as": "text:" } } },
                    "where": { "this": var("this"), "layer": head.clone() }
                }));
            }
            field["in"] = head;
        }
        if let Some(read) = read {
            when.push(serde_json::json!({
                "assert": "==",
                "where": { "this": var(read), "is": { "entity:": "session:x" } }
            }));
        }
        serde_json::json!({ "with": { "text": field }, "when": when })
    }

    fn deduction(head: Option<serde_json::Value>, read: Option<&str>) -> DeductiveRule {
        let body = body(head, read);
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": body["with"] }, "when": body["when"]
        }))
        .expect("a descriptor");
        match descriptor.clone().compile() {
            Err(TypeError::NoDefinition { .. }) => descriptor.compile_unstored(),
            compiled => compiled,
        }
        .expect("a deduction")
    }

    /// A deduction whose head names a layer variable maps that variable
    /// alone, as written, to the name its stored body holds.
    #[dialog_common::test]
    fn it_maps_a_deduction_head_layer_variable_alone() {
        let rule = deduction(Some(var("layer")), None);
        let map = rule.source_map().expect("a placed deduction has a map");
        let written: Vec<&str> = map
            .names()
            .iter()
            .map(|name| name.written.as_str())
            .collect();
        assert_eq!(written, vec!["layer"]);
        let variables = body_variables(&rule.stored()).expect("the body reads");
        assert_eq!(map.check(&variables), Ok(()));
        assert!(map.names()[0].stored.parse::<usize>().is_ok(), "{map:?}");
    }

    /// A rule naming no variable a report prints has no map: a deduction
    /// into no layer or a constant one, one into a layer its body binds, one
    /// reading in a layer variable, and an induction into a layer variable.
    #[dialog_common::test]
    fn it_maps_nothing_a_report_does_not_print() {
        let mut bound = body(Some(var("layer")), None);
        bound["when"][1]["assert"]["with"]["layer"]["as"] = "entity:".into();
        for rule in [
            deduction(None, None),
            deduction(Some("session:x".into()), None),
            deduction(None, Some("at")),
        ] {
            assert!(rule.source_map().is_none(), "{rule:?}");
        }
        let placed: DeductiveRule = serde_json::from_value(serde_json::json!({
            "deduce": { "with": bound["with"] }, "when": bound["when"]
        }))
        .expect("a deduction");
        assert!(placed.source_map().is_none(), "{placed:?}");
        let induction: InductiveRule = serde_json::from_value(serde_json::json!({
            "assert!": { "with": bound["with"] }, "when": bound["when"]
        }))
        .expect("an induction");
        let mut installed = crate::Changes::new();
        induction.assert(&mut installed);
        assert!(
            installed
                .iter()
                .all(|(_, the, _)| the.as_str() != "dialog.source/names"),
            "an induction writes no map"
        );
    }

    /// A rule decoded from its stored body has no map, so installing it
    /// again writes none.
    #[dialog_common::test]
    fn it_maps_nothing_of_a_decoded_body() {
        let rule = deduction(Some(var("layer")), None);
        let decoded = DeductiveRule::decode(&rule.encode()).expect("it decodes");
        assert!(decoded.source_map().is_none());
        assert_eq!(decoded.this(), rule.this());
    }

    /// Two deductions differing in their variables' names and in the
    /// order of their premises are one rule: one identity, one body. Each
    /// keeps its own map, of its own written name.
    #[dialog_common::test]
    fn it_keeps_each_spelling_its_map_under_one_identity() {
        let spelled = |layer: &str, text: &str, reversed: bool| -> DeductiveRule {
            let mut when = vec![
                serde_json::json!({
                    "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
                    "where": { "this": var("this"), "title": var(text) }
                }),
                serde_json::json!({
                    "assert": { "with": { "layer": { "the": "doc/layer", "as": "text:" } } },
                    "where": { "this": var("this"), "layer": var(layer) }
                }),
            ];
            if reversed {
                when.reverse();
            }
            // A head field is the variable of its name: the head names
            // the title as the body does.
            let mut head = serde_json::Map::new();
            head.insert(
                text.to_string(),
                serde_json::json!({ "the": "mail/body", "as": "text:", "in": var(layer) }),
            );
            serde_json::from_value(serde_json::json!({
                "deduce": { "with": head },
                "when": when
            }))
            .expect("a deduction")
        };
        let (one, two) = (
            spelled("layer", "text", false),
            spelled("place", "words", true),
        );
        assert_eq!(one.this(), two.this(), "one identity");
        assert_eq!(one.encode(), two.encode(), "one body");
        let written = |rule: &DeductiveRule| -> Vec<String> {
            rule.source_map()
                .expect("a map")
                .names()
                .iter()
                .map(|name| name.written.clone())
                .collect()
        };
        assert_eq!(written(&one), vec!["layer"]);
        assert_eq!(written(&two), vec!["place"]);
        let stored =
            |rule: &DeductiveRule| rule.source_map().expect("a map").names()[0].stored.clone();
        assert_eq!(
            stored(&one),
            stored(&two),
            "both name the one stored variable"
        );
    }
}
