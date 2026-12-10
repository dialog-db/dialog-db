//! What a read's `in` names: one layer, a variable bound to the layer
//! each row came from, or a list of layers, read alone, with or without
//! a pick electing across them.
//!
//! The first two are a [`Term`]: a constant reads that layer alone, a
//! named variable reads every layer and binds each row's, and the blank
//! reads every layer as one. The third is a [`LayerList`]: the layers a
//! read takes rows from, and the term the layer each row came from is
//! bound to. A layer not listed is not read, and a listed layer the
//! stack does not hold contributes nothing: a layer is a property facts
//! are filtered by.
//!
//! With no pick the list is a set, and the read binding a variable to
//! the layer is the read of that variable layer over the listed layers
//! alone: each layer elects its own claim of a cell under cardinality
//! one, one row per layer holding it, and under cardinality many every
//! claim comes out once from each layer holding it. With the binding
//! left blank a claim two listed layers hold, or elect, comes out once:
//! under cardinality many the read is the set of the claims the listed
//! layers hold; under cardinality one it is the winner each listed
//! layer elects, one row per distinct winner, so a cell whose layers
//! elect different claims gives a row for each, where a read with no
//! `in` gives the cell's one winner. The order of the list means
//! nothing.
//!
//! With a pick the list is ranked: `max`, the last listed ranking
//! highest (as `max` over a listed `as` reads the last listed value
//! present), or `min`, the first listed ranking highest. Such a read
//! takes, of each cell (an entity's claims of one relation), the claims
//! of the highest ranked listed layer holding it:
//!
//! - under cardinality one, the one claim that layer elects, as a read
//!   of that layer alone elects it;
//! - under cardinality many, every claim that layer holds of the cell,
//!   and none of a lower ranked layer's.
//!
//! A layer holds a cell when it holds a claim of it the read's type
//! reads: a claim of another type is one of another attribute, and a
//! claim no reader can read takes no part, as in any election. Under
//! cardinality many the type is the value term's as the row resolves
//! it, so a value an earlier premise binds reads as the same value
//! written as a constant does. Under cardinality one it is the type the
//! term declares, as every election of a cell's claim takes it, so a
//! constant of one type and a variable declaring none can elect apart,
//! as they do in a read with no list
//! ([#1013](https://github.com/dialog-db/dialog-db/issues/1013)).
//!
//! A claim a rule deduces lies in no layer. A read of a deduced
//! attribute through a list binding no layer reads every deduced claim,
//! as a constant layer and an unbound variable layer do; a list whose
//! layer variable is bound to a layer reads none, as a variable layer
//! bound to one does. The exception is the one rule deriving a concept's
//! field into a variable layer (`in: ?at`): a concept reading the field
//! in its own variable layer is that rule with the concept's variable
//! for `?at`, so the variable bound to a layer reads what the rule
//! derives from that layer. A list is no such renaming, so a list bound
//! to a layer still reads no deduced claim.
//!
//! A list is read and never written through: it names the layers a read
//! reads, not the one layer a write lands in. A rule's head naming one
//! is refused as the rule compiles ([`TypeError::ListedHead`]), and a
//! concept instance giving a value to a field naming one as it is built
//! ([`TypeError::ListedWrite`]). A concept that reads a field through a
//! list is read-only for that field; write and retract through a concept
//! or statement that names the one layer. A concept whose required field
//! is listed builds no instance, so it neither writes nor retracts one,
//! even an instance it reads; with the listed field optional, an
//! instance builds without it.
//!
//! [`TypeError::ListedHead`]: crate::TypeError::ListedHead
//! [`TypeError::ListedWrite`]: crate::TypeError::ListedWrite
//!
//! Spelled where a term stands in `in`, as a map from the pick, or from
//! `among` for none, to the layers, beside the term it binds when that
//! is not the blank:
//!
//! ```json
//! { "max": ["memory:", "session:"], "bind": { "?": { "name": "layer" } } }
//! { "among": ["memory:", "session:"], "bind": { "?": { "name": "layer" } } }
//! ```
//!
//! No term spells as such a map: a constant is a value, whose map form
//! is tagged by its type (`{"entity:": ..}`) or is a composite (`{"map":
//! ..}`, `{"list": ..}`), and a variable is its `?`.

use std::fmt::{self, Display, Formatter};

use serde::de::Error as _;
use serde::ser::SerializeMap as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::selection::Match;
use crate::term::buffer;
use crate::{Entity, Term, Value};

/// How a ranked [`LayerList`] ranks its layers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LayerPick {
    /// The last listed ranks highest.
    Max,
    /// The first listed ranks highest.
    Min,
}

impl LayerPick {
    /// The pick's name as the spelling writes it: `max` or `min`.
    pub fn name(self) -> &'static str {
        match self {
            LayerPick::Max => "max",
            LayerPick::Min => "min",
        }
    }
}

/// The key a list with no pick is spelled under.
const AMONG: &str = "among";

/// The pick a list spelled under `key` reads with, `None` for `among`;
/// `Err` for a key no list is spelled under.
fn picked(key: &str) -> Result<Option<LayerPick>, ()> {
    match key {
        "max" => Ok(Some(LayerPick::Max)),
        "min" => Ok(Some(LayerPick::Min)),
        AMONG => Ok(None),
        _ => Err(()),
    }
}

/// Why a [`LayerList`] is refused.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LayerListError {
    /// The list names no layer: a read of it could read nothing.
    #[error("a layer list names no layer")]
    Empty,
    /// A layer is listed twice, which would rank it twice.
    #[error("a layer list names {0} twice")]
    Repeated(Entity),
    /// The term the row's layer binds is a constant: it is a variable or
    /// the blank.
    #[error("a layer list binds the layer of a row to a variable or the blank, not a constant")]
    ConstantBinding,
}

/// A list of layers a read takes rows from, the pick electing across
/// them if any, and the term the layer of each row it reads binds (see
/// the [module](self)).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LayerList {
    pick: Option<LayerPick>,
    listed: Vec<Entity>,
    bind: Term<Entity>,
}

impl LayerList {
    /// The layers `listed`, ranked by `pick` when there is one, binding
    /// no term. Refused when the list is empty or names a layer twice.
    pub fn new(pick: Option<LayerPick>, listed: Vec<Entity>) -> Result<Self, LayerListError> {
        if listed.is_empty() {
            return Err(LayerListError::Empty);
        }
        for (at, layer) in listed.iter().enumerate() {
            if listed[..at].contains(layer) {
                return Err(LayerListError::Repeated(layer.clone()));
            }
        }
        Ok(Self {
            pick,
            listed,
            bind: Term::blank(),
        })
    }

    /// The layers `listed`, as a set: each elects its own claims.
    pub fn among(listed: Vec<Entity>) -> Result<Self, LayerListError> {
        Self::new(None, listed)
    }

    /// The layers `listed`, the last listed ranking highest.
    pub fn max(listed: Vec<Entity>) -> Result<Self, LayerListError> {
        Self::new(Some(LayerPick::Max), listed)
    }

    /// The layers `listed`, the first listed ranking highest.
    pub fn min(listed: Vec<Entity>) -> Result<Self, LayerListError> {
        Self::new(Some(LayerPick::Min), listed)
    }

    /// This list binding the layer each row read came from to `bind`, a
    /// variable or the blank. Refused for a constant.
    pub fn binding(self, bind: Term<Entity>) -> Result<Self, LayerListError> {
        if bind.is_constant() {
            return Err(LayerListError::ConstantBinding);
        }
        Ok(Self { bind, ..self })
    }

    /// The pick ranking the layers, `None` for a set.
    pub fn pick(&self) -> Option<LayerPick> {
        self.pick
    }

    /// Whether a pick ranks the layers: the read elects across them.
    pub fn elects(&self) -> bool {
        self.pick.is_some()
    }

    /// The layers, as listed.
    pub fn listed(&self) -> &[Entity] {
        &self.listed
    }

    /// The term the layer of each row read binds.
    pub fn bind(&self) -> &Term<Entity> {
        &self.bind
    }

    /// The layers in precedence order, the highest ranked first; as
    /// listed for a set.
    pub fn precedence(&self) -> Vec<Entity> {
        match self.pick {
            Some(LayerPick::Max) => self.listed.iter().rev().cloned().collect(),
            Some(LayerPick::Min) | None => self.listed.clone(),
        }
    }

    /// Where `layer` stands in precedence order, `0` the highest ranked;
    /// `None` for a layer not listed.
    pub fn rank(&self, layer: &Entity) -> Option<usize> {
        let at = self.listed.iter().position(|listed| listed == layer)?;
        Some(match self.pick {
            Some(LayerPick::Max) => self.listed.len() - 1 - at,
            Some(LayerPick::Min) | None => at,
        })
    }

    /// The layer a row binding this list's variable requires each row to
    /// come from: the one it binds the variable to, when it does.
    pub(crate) fn required(&self) -> Option<&Entity> {
        match &self.bind {
            Term::Constant(Value::Entity(layer)) => Some(layer),
            _ => None,
        }
    }

    /// The key the list is spelled under.
    fn key(&self) -> &'static str {
        self.pick.map_or(AMONG, LayerPick::name)
    }

    /// This list with its term `bind` resolved against `source`: a
    /// constant when the row binds the variable, which each row's layer
    /// must then be.
    fn resolve(&self, source: &Match) -> Self {
        Self {
            bind: self.bind.resolve(source),
            ..self.clone()
        }
    }
}

impl Display for LayerList {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "(")?;
        if let Some(pick) = self.pick {
            write!(f, "{} (", pick.name())?;
        }
        write!(f, "[")?;
        for (at, layer) in self.listed.iter().enumerate() {
            if at > 0 {
                write!(f, " ")?;
            }
            write!(f, "{layer}")?;
        }
        write!(f, "]")?;
        if !self.bind.is_blank() {
            write!(f, " {}", self.bind)?;
        }
        if self.pick.is_some() {
            write!(f, ")")?;
        }
        write!(f, ")")
    }
}

/// What a read's `in` names (see the [module](self)).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Layering {
    /// One layer, a variable bound to the layer each row came from, or
    /// the blank, which reads every layer as one.
    Term(Term<Entity>),
    /// A list of layers the read takes rows from alone.
    Listed(LayerList),
}

impl Default for Layering {
    fn default() -> Self {
        Layering::Term(Term::blank())
    }
}

impl From<Term<Entity>> for Layering {
    fn from(term: Term<Entity>) -> Self {
        Layering::Term(term)
    }
}

impl From<LayerList> for Layering {
    fn from(list: LayerList) -> Self {
        Layering::Listed(list)
    }
}

impl Layering {
    /// The term a row's layer binds: the term itself, or the term a list
    /// binds the layer of each row to.
    pub fn term(&self) -> &Term<Entity> {
        match self {
            Layering::Term(term) => term,
            Layering::Listed(list) => &list.bind,
        }
    }

    /// The name of the variable a row's layer binds, if one does.
    pub fn name(&self) -> Option<&str> {
        self.term().name()
    }

    /// The list, when this is one.
    pub fn list(&self) -> Option<&LayerList> {
        match self {
            Layering::Term(_) => None,
            Layering::Listed(list) => Some(list),
        }
    }

    /// The list, when this is one a pick elects across.
    pub fn election(&self) -> Option<&LayerList> {
        self.list().filter(|list| list.elects())
    }

    /// Whether this is the blank term every read without `in` carries.
    pub fn is_plain_blank(&self) -> bool {
        matches!(self, Layering::Term(term) if *term == Term::blank())
    }

    /// This layering resolved against `source`: its term, or the term
    /// its list binds, a constant where the row binds the variable. A
    /// list stays one: a row that binds its variable asks which listed
    /// layer a row came from, and an election's winner still has to be
    /// elected across them all.
    pub(crate) fn resolve(&self, source: &Match) -> Self {
        match self {
            Layering::Term(term) => Layering::Term(term.resolve(source)),
            Layering::Listed(list) => Layering::Listed(list.resolve(source)),
        }
    }

    /// This layering with its term replaced by what `change` makes of it.
    pub(crate) fn map_term(&self, change: impl FnOnce(&Term<Entity>) -> Term<Entity>) -> Self {
        match self {
            Layering::Term(term) => Layering::Term(change(term)),
            Layering::Listed(list) => Layering::Listed(LayerList {
                bind: change(&list.bind),
                ..list.clone()
            }),
        }
    }

    /// The layering `raw` spells, read as [`Deserialize`] reads one,
    /// from a value already read.
    ///
    /// A list is a map holding its pick (`max`, `min` or `among`) and,
    /// when it binds a term, `bind`, and nothing else: a map holding any
    /// other key beside a pick is refused, not read with the key dropped.
    /// A key this release does not know is one a later release may give
    /// a meaning (an option of the list, a second pick), and dropping it
    /// would read the list as one that means something else, reading
    /// other rows than its writer asked for and giving a rule holding it
    /// another identity. Refused, an older reader fails on it instead.
    pub(crate) fn from_json(raw: serde_json::Value) -> Result<Self, serde_json::Error> {
        let serde_json::Value::Object(mut map) = raw else {
            return Term::from_json(raw).map(Layering::Term);
        };
        let spelled = map
            .keys()
            .find_map(|key| picked(key).ok().map(|pick| (key.clone(), pick)));
        let Some((key, pick)) = spelled.filter(|_| !map.contains_key("?")) else {
            return Term::from_json(serde_json::Value::Object(map)).map(Layering::Term);
        };
        let listed = map.remove(&key).unwrap_or_default();
        let bind = map.remove("bind");
        if let Some(unknown) = map.keys().next() {
            return Err(serde_json::Error::custom(format!(
                "unknown field `{unknown}`, expected one of `max`, `min`, `among`, `bind`"
            )));
        }
        let serde_json::Value::Array(listed) = listed else {
            return Err(serde_json::Error::custom(format!(
                "`{key}` lists the layers read"
            )));
        };
        let listed = listed
            .into_iter()
            .map(|layer| match Term::<Entity>::from_json(layer)? {
                Term::Constant(Value::Entity(layer)) => Ok(layer),
                other => Err(serde_json::Error::custom(format!(
                    "`{key}` lists layers, and {other:?} is no layer"
                ))),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let list = LayerList::new(pick, listed).map_err(serde_json::Error::custom)?;
        let list = match bind {
            None => list,
            Some(bind) => list
                .binding(Term::from_json(bind)?)
                .map_err(serde_json::Error::custom)?,
        };
        Ok(Layering::Listed(list))
    }
}

impl Display for Layering {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Layering::Term(term) => write!(f, "{term}"),
            Layering::Listed(list) => write!(f, "{list}"),
        }
    }
}

impl Serialize for Layering {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Layering::Term(term) => term.serialize(serializer),
            Layering::Listed(list) => {
                let binds = list.bind != Term::blank();
                let mut map = serializer.serialize_map(Some(1 + usize::from(binds)))?;
                let listed: Vec<Value> = list.listed.iter().cloned().map(Value::Entity).collect();
                map.serialize_entry(list.key(), &listed)?;
                if binds {
                    map.serialize_entry("bind", &list.bind)?;
                }
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for Layering {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Layering::from_json(buffer(deserializer)?).map_err(D::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use serde_json::error::Category;
    use serde_json::json;

    fn layer(name: &str) -> Entity {
        name.parse().expect("a layer")
    }

    /// A layer that is a term spells as the term itself, the bytes a
    /// release before lists wrote for `in`, and those bytes read back as
    /// that term: a stored read, and the identity of a rule holding one,
    /// are unchanged.
    #[dialog_common::test]
    fn it_spells_a_term_layer_as_the_term_it_is() {
        for term in [
            Term::<Entity>::blank(),
            Term::var("layer"),
            Term::from(layer("session:a")),
        ] {
            let bytes = serde_ipld_dagcbor::to_vec(&term).expect("a term spells");
            let layering = Layering::from(term.clone());
            assert_eq!(
                serde_ipld_dagcbor::to_vec(&layering).expect("a layering spells"),
                bytes,
                "{term}"
            );
            let read: Layering = serde_ipld_dagcbor::from_slice(&bytes).expect("reads back");
            assert!(
                matches!(&read, Layering::Term(read) if *read == term),
                "{term}"
            );
            assert_eq!(
                serde_json::to_value(&layering).expect("spells"),
                serde_json::to_value(&term).expect("spells")
            );
        }
    }

    /// A list spells as a map from its pick (`among` for none) to its
    /// layers, beside the term it binds unless that is the blank, and
    /// reads back as the list it was, in dag-cbor and in JSON.
    #[dialog_common::test]
    fn it_reads_back_a_list_of_layers() {
        let listed = || vec![layer("memory:"), layer("session:")];
        let lists = [
            LayerList::max(listed()).expect("a list"),
            LayerList::min(listed()).expect("a list"),
            LayerList::among(listed()).expect("a list"),
            LayerList::max(listed())
                .and_then(|list| list.binding(Term::var("l")))
                .expect("a list"),
            LayerList::among(vec![layer("session:x")])
                .and_then(|list| list.binding(Term::var("l")))
                .expect("a list"),
        ];
        for list in lists {
            let layering = Layering::from(list.clone());
            let bytes = serde_ipld_dagcbor::to_vec(&layering).expect("spells");
            let read: Layering = serde_ipld_dagcbor::from_slice(&bytes).expect("reads back");
            assert!(
                matches!(&read, Layering::Listed(read) if *read == list),
                "{list}"
            );
            let spelled = serde_json::to_value(&layering).expect("spells");
            let read: Layering = serde_json::from_value(spelled.clone()).expect("reads back");
            assert!(
                matches!(&read, Layering::Listed(read) if *read == list),
                "{spelled}"
            );
        }
        assert_eq!(
            serde_json::to_value(Layering::from(
                LayerList::max(listed())
                    .and_then(|list| list.binding(Term::var("l")))
                    .expect("a list")
            ))
            .expect("spells"),
            json!({
                "max": ["memory:", "session:"],
                "bind": { "?": { "name": "l", "type": { "primitive": { "bits": 64 } } } }
            })
        );
    }

    /// A list of none, a layer listed twice, a constant bound, a key
    /// beside the list it does not know, two picks, and a listed item
    /// that is no layer are each refused.
    #[dialog_common::test]
    fn it_refuses_a_malformed_list_of_layers() {
        let refused = |spelled: serde_json::Value| {
            serde_json::from_value::<Layering>(spelled.clone())
                .err()
                .unwrap_or_else(|| panic!("{spelled} is refused"))
                .to_string()
        };
        assert!(refused(json!({ "max": [] })).contains("names no layer"));
        assert!(refused(json!({ "min": ["memory:", "memory:"] })).contains("twice"));
        assert!(
            refused(json!({ "max": ["memory:"], "bind": { "entity:": "memory:" } }))
                .contains("not a constant")
        );
        assert!(
            refused(json!({ "max": ["memory:"], "extra": true })).contains("unknown field `extra`")
        );
        assert!(
            refused(json!({ "max": ["memory:"], "min": ["memory:"] })).contains("unknown field")
        );
        assert!(refused(json!({ "among": [{ "?": { "name": "l" } }] })).contains("no layer"));
        assert!(refused(json!({ "among": "memory:" })).contains("lists the layers"));
    }

    /// A key beside a pick that a list does not know is refused, in JSON
    /// and in dag-cbor, for every pick, whatever its value: it is not
    /// dropped to read the list without it (see [`Layering::from_json`]).
    #[dialog_common::test]
    fn it_refuses_a_key_beside_a_list_it_does_not_know() {
        for pick in ["max", "min", "among"] {
            for (key, value) in [
                ("extra", json!(true)),
                ("order", json!("asc")),
                ("bind2", json!({ "?": { "name": "l" } })),
            ] {
                let mut spelled = serde_json::Map::new();
                spelled.insert(pick.to_string(), json!(["memory:", "session:"]));
                spelled.insert(key.to_string(), value);
                let spelled = serde_json::Value::Object(spelled);

                let refused = serde_json::from_value::<Layering>(spelled.clone())
                    .err()
                    .unwrap_or_else(|| panic!("{spelled} is refused"));
                assert!(
                    matches!(refused.classify(), Category::Data),
                    "{spelled}: {refused}"
                );
                assert!(
                    refused
                        .to_string()
                        .contains(&format!("unknown field `{key}`")),
                    "{spelled}: {refused}"
                );

                let bytes = serde_ipld_dagcbor::to_vec(&spelled).expect("spells");
                assert!(
                    matches!(
                        serde_ipld_dagcbor::from_slice::<Layering>(&bytes),
                        Err(serde_ipld_dagcbor::DecodeError::Msg(message))
                            if message.contains(&format!("unknown field `{key}`"))
                    ),
                    "{spelled}"
                );
            }
        }
    }
}
