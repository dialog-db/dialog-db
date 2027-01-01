//! A rule's source map: how its author wrote it, where the stored rule does
//! not say.
//!
//! A rule is stored in one spelling, whoever writes it: its variables are
//! numbered and its parts sorted, so one rule written two ways is one
//! entity. The map says what each variable was called and in which order the
//! parts stood. It is read back to show a stored rule as it was written, and
//! to say a refusal of it in its author's names.
//!
//! The map is no part of the rule's identity: it is one fact,
//! `dialog.source/names` ([`dialog_corpus::tree::SOURCE_STORAGE`]), on an
//! entity made of the rule's own ([`maps_at`]). A map beside its rule's body
//! made every node of rules larger, and a save of many wait for more of them.
//! The fact's value is bytes:
//! dag-cbor of a map whose `names` is a map from each name as stored to the
//! name as written, whose `order` says where each part stood
//! ([`SourceMap::order`]), whose `blanks` says what the variables stored as
//! none were called ([`SourceMap::blanks`]) and whose `ties` says which were
//! tied by an `=` that the stored rule does not have ([`SourceMap::ties`]). The attribute names no kind of
//! entity, so a stored macro can keep its own map on its own entity under it.
//!
//! So the rule's identity is what it was, and two documents writing one
//! rule under different names write one rule. Two replicas may each write a
//! map of it, and then it holds both. Nothing that runs a rule reads one, and
//! a rule without any is as good a rule.
//!
//! A commit takes a map beside the rule it is of alone. One a branch holds may
//! still be what a peer or another release wrote, so a reader trusts nothing it
//! says: it takes the keys it knows and passes over the rest, and a map
//! of no names is one that says other things.
//!
//! Each is stored for every rule that has one, in every index, so a name is
//! no more than its two spellings: about 9 bytes, where a map with a key for
//! each took 25.
//!
//! The encoding is bytes, not a composite value: building a composite and
//! its reference for every rule installed cost a rule install a third of
//! its instructions, and dag-cbor costs a fraction of that.

use std::error::Error;

use crate::concept::descriptor::ConceptDescriptor;
use crate::rule::Writes;
use crate::rule::canonical::Identity;
use crate::term::Term;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::corpus::{Entity, Value};
use crate::definition::definition_of;
use crate::rule::deductive::rename::{Rename, variables};
use crate::rule::{DeductiveRule, InductiveRule};
use crate::{Statement, Update, the};
use dialog_corpus::Relation as CorpusRelation;
use serde::{Deserialize, Serialize};

/// The `dialog.source/names` attribute: the names a source map holds,
/// encoded as [`SourceMap::encode`] gives them.
pub fn names_attr() -> CorpusRelation {
    the!("dialog.source/names").into()
}

/// The scheme of the entities source maps are kept on.
const MAPS: &str = "source:";

/// Where the source maps of `rule` are kept: `source:` and the rule's own
/// entity. They lie apart from the rules, side by side, so that a save, which
/// reads rules and no map, waits for none.
pub fn maps_at(rule: &Entity) -> Entity {
    // Every entity is a URI, and one behind a scheme is one too.
    (format!("{MAPS}{rule}").parse()).unwrap_or_else(|_| rule.clone())
}

/// The rule whose maps are kept at `at` ([`maps_at`]): `None` where it is no
/// such place, which only a peer writes a map to.
pub fn mapped(at: &Entity) -> Option<Entity> {
    let rule = at.as_str().strip_prefix(MAPS)?.parse().ok()?;
    (maps_at(&rule) == *at).then_some(rule)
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
    /// None in a map read from a store that says other things alone.
    names: Vec<Name>,
    /// The parts of the rule as they were written, each by where it stands
    /// in the form the stored rule is shown as ([`SourceMap::order`]).
    order: Vec<Vec<usize>>,
    /// What the variables stored as none were called ([`SourceMap::blanks`]).
    blanks: Vec<String>,
    /// The variables that name what a part gives ([`SourceMap::ties`]).
    ties: Vec<Tie>,
}

/// A variable that its author tied by an `=`, `(?n = (count ?item))`. The
/// stored rule has what it is tied to in each place of the variable, and no
/// such part.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tie(
    /// What the variable was called.
    pub String,
    /// Which part, however small, of the form without it the variable stands
    /// for: the first that says so, counted from the form itself, each before
    /// those inside it.
    pub usize,
    /// Which part of the rule the `=` was.
    pub usize,
);

/// Why a source map is not read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceMapError {
    /// It does not decode: it is no map, or its names are not a
    /// map from a stored to a written name, both text, or one is empty. Made
    /// here ([`SourceMap::new`]), it holds no name
    /// (a rule with no name to keep writes no map).
    Undecodable {
        /// What did not decode.
        reason: String,
    },
    /// It names a variable the body it describes does not hold.
    Unknown {
        /// The stored name the body does not hold.
        name: String,
    },
    /// It sits on the entity of a rule that holds no rule body that
    /// reads: a map left where a peer withdrew the body alone, or written
    /// beside no rule. A map on any other definition is not judged.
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
        Some(SourceMap {
            names,
            order: Vec::new(),
            blanks: Vec::new(),
            ties: Vec::new(),
        })
    }

    /// This map, of a rule whose variables that are read nowhere were called
    /// `blanks` ([`blanks`](Self::blanks)).
    pub fn blank(mut self, blanks: Vec<String>) -> SourceMap {
        self.blanks = blanks;
        self
    }

    /// What each `_` was called, in the order they stand in the form this map
    /// gives: a variable that is read nowhere is stored as `_`. The empty name
    /// where the author wrote `_`. There may be fewer than the form has.
    pub fn blanks(&self) -> &[String] {
        &self.blanks
    }

    /// This map, of a rule in which `ties` were written ([`ties`](Self::ties)).
    pub fn tied(mut self, ties: Vec<Tie>) -> SourceMap {
        self.ties = ties;
        self
    }

    /// The variables that were tied by an `=` the stored rule does not have, as
    /// their parts stood. A map a peer wrote may name a part there is none of.
    pub fn ties(&self) -> &[Tie] {
        &self.ties
    }

    /// Whether the map says nothing of how the rule was written.
    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
            && self.order.is_empty()
            && self.blanks.is_empty()
            && self.ties.is_empty()
    }

    /// This map, of a rule whose parts were written in `order`
    /// ([`order`](Self::order)).
    pub fn ordered(mut self, order: Vec<Vec<usize>>) -> SourceMap {
        self.order = order;
        self
    }

    /// The parts of the rule in the order they were written, each the places
    /// it has among the parts of the form the stored rule is shown as, one for
    /// each fact it says. Empty where the map does not say. A map a peer wrote
    /// may name a place there is none of, or one twice: a reader that finds
    /// one leaves the order out. Whatever it says, the parts of a rule in
    /// another order are the same rule.
    pub fn order(&self) -> &[Vec<usize>] {
        &self.order
    }

    /// Record this map of `subject` into `update` as the engine's own: its
    /// one `dialog.source/names` fact, where the maps of `subject` are
    /// kept ([`maps_at`]), encoded by [`encode`](Self::encode).
    pub(crate) fn record(&self, subject: &Entity, update: &mut impl Update) {
        update.record(
            names_attr(),
            maps_at(subject),
            self.encode(),
            dialog_corpus::Cardinality::Many,
        );
    }

    /// Withdraw this map of `subject` from `update` as the engine's own.
    pub(crate) fn unrecord(&self, subject: &Entity, update: &mut impl Update) {
        update.unrecord(names_attr(), maps_at(subject), self.encode());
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
        let map = SourceMap::named(names)?;
        if map.names.is_empty() {
            return Err(SourceMapError::Undecodable {
                reason: "no name".to_string(),
            });
        }
        Ok(map)
    }

    /// The map of `names`, of which there may be none, each stored name once.
    /// One of none says nothing until it is [`ordered`](Self::ordered).
    pub fn named(names: impl IntoIterator<Item = Name>) -> Result<SourceMap, SourceMapError> {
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
        Ok(SourceMap {
            names,
            order: Vec::new(),
            blanks: Vec::new(),
            ties: Vec::new(),
        })
    }

    /// The names in their stored form: dag-cbor, the encoding a rule's
    /// body is stored in, of a map holding `names`, a map from each
    /// name as stored to it as written, both text.
    fn bytes(&self) -> Vec<u8> {
        let encoded = Encoded {
            names: self
                .names
                .iter()
                .map(|name| (name.stored.as_str(), name.written.as_str()))
                .collect(),
            order: (self.order.iter())
                .map(|places| match places[..] {
                    [place] => Part::One(place),
                    _ => Part::Each(places.clone()),
                })
                .collect(),
            blanks: &self.blanks,
            ties: &self.ties,
        };
        serde_ipld_dagcbor::to_vec(&encoded).expect("a map of names encodes")
    }

    /// The names as the value `dialog.source/names` holds: their stored
    /// form ([`bytes`](Self::bytes)) as bytes.
    pub fn encode(&self) -> Value {
        Value::Bytes(self.bytes())
    }

    /// The map `value` holds, as [`encode`](Self::encode) gives it. A key
    /// this release does not know, of the map or of a name, is passed
    /// over, so a later release may add one (a span) without this one
    /// refusing the map. For the same reason a map with no names is one of
    /// none.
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
        let map = SourceMap::named(
            (decoded.names.into_iter()).map(|(stored, written)| Name { stored, written }),
        )?;
        let order = decoded.order.into_iter().map(|part| match part {
            Part::One(place) => vec![place],
            Part::Each(places) => places,
        });
        let map = map.ordered(order.collect()).blank(decoded.blanks);
        Ok(map.tied(decoded.ties))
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

/// A source map to store of a rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mapped {
    /// The rule.
    pub rule: Entity,
    /// How it was written.
    pub map: SourceMap,
}

impl Statement for Mapped {
    fn assert(self, update: &mut impl Update) {
        self.map.record(&self.rule, update);
    }

    fn retract(self, update: &mut impl Update) {
        self.map.unrecord(&self.rule, update);
    }
}

/// The names as they are encoded.
#[derive(Serialize)]
struct Encoded<'a> {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    names: BTreeMap<&'a str, &'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    order: Vec<Part>,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    blanks: &'a [String],
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    ties: &'a [Tie],
}

/// Where a part as written stands in the form the stored rule is shown as.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Part {
    /// The one place of a part that says one fact, as most do.
    One(usize),
    /// The place of each fact the part says.
    Each(Vec<usize>),
}

/// The names as they are read: keys this release does not know are
/// passed over.
#[derive(Deserialize)]
struct Decoded {
    #[serde(default)]
    names: BTreeMap<String, String>,
    #[serde(default)]
    order: Vec<Part>,
    #[serde(default)]
    blanks: Vec<String>,
    #[serde(default)]
    ties: Vec<Tie>,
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

    use super::{SourceMap, SourceMapError, Tie, body_variables};
    use crate::Statement as _;
    use crate::TypeError;
    use crate::corpus::Value;
    use crate::rule::deductive::rename::Rename;
    use crate::rule::{DeductiveRule, DeductiveRuleDescriptor, InductiveRule};
    use std::collections::{BTreeMap, BTreeSet};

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
        assert_eq!(SourceMap::decode(&map.encode()), Ok(map.clone()));

        let whole = map
            .ordered(vec![vec![2], vec![0, 1], vec![], vec![3]])
            .blank(vec![String::new(), "words".into()])
            .tied(vec![Tie("n".into(), 4, 2)]);
        assert_eq!(SourceMap::decode(&whole.encode()), Ok(whole));
        let bare = SourceMap::named([])
            .expect("no name")
            .ordered(vec![vec![1], vec![0]]);
        assert_eq!(
            bare.encode(),
            Value::Bytes(b"\xa1\x65order\x82\x01\x00".to_vec())
        );
        assert_eq!(SourceMap::decode(&bare.encode()), Ok(bare));
    }

    /// A map with a key this release does not know (where each name stood in
    /// the text) is read for the keys it does.
    #[dialog_common::test]
    fn it_passes_over_a_key_it_does_not_know() {
        #[derive(serde::Serialize)]
        struct Later {
            names: BTreeMap<&'static str, &'static str>,
            spans: Vec<(u32, u32)>,
        }
        let bytes = serde_ipld_dagcbor::to_vec(&Later {
            names: [("~1", "layer")].into(),
            spans: vec![(4, 10)],
        })
        .expect("it encodes");
        let map = SourceMap::decode(&Value::Bytes(bytes)).expect("the map reads");
        assert_eq!(map.written("~1"), Some("layer"));
    }

    /// A map that says other things and no names, as a later release may
    /// write one, reads as a map of no name. None is made here.
    #[dialog_common::test]
    fn it_reads_a_map_of_no_name() {
        #[derive(serde::Serialize)]
        struct Later {
            order: Vec<u8>,
        }
        let later = serde_ipld_dagcbor::to_vec(&Later { order: vec![1, 0] }).expect("it encodes");
        for bytes in [later, b"\xa1\x65names\xa0".to_vec(), b"\xa0".to_vec()] {
            let map = SourceMap::decode(&Value::Bytes(bytes)).expect("the map reads");
            assert_eq!(map.names(), []);
            assert_eq!(map.check(&BTreeSet::new()), Ok(()));
        }
        assert!(matches!(
            SourceMap::new([]),
            Err(SourceMapError::Undecodable { .. })
        ));
    }

    /// What is no map, or whose names are no map of names, is refused, with
    /// why.
    #[dialog_common::test]
    fn it_refuses_what_is_no_map() {
        for value in [
            Value::String("layer".into()),
            Value::Bytes(vec![0xff, 0x00]),
            Value::Bytes(serde_ipld_dagcbor::to_vec(&vec!["~1"]).expect("it encodes")),
            Value::Bytes(b"\xa1\x65names\x01".to_vec()),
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
