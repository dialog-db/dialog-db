//! The value a tree is kept as while rules about syntax are evaluated.

use std::str::FromStr;
use std::sync::LazyLock;

use dialog_corpus::{Composite, CompositeDraft, CompositeError, CompositePart, Entity, Value};

use crate::compile::{PARTITION, PARTITION_LABEL};
use crate::diagnostic::Diagnostic;
use crate::parse::Parsed;
use crate::primitive::QUOTE;
use crate::syntax::{Parameters, long, unkept};
use crate::written::Segment;
use crate::{Error, Syntax, data};

/// An entry of a [`Syntax::Map`] being put in order: the key and the
/// value as they go into the tree, and the values they are on their
/// own, which order them.
struct Pair<'a> {
    /// The key and the value as written.
    written: &'a (Syntax, Syntax),
    key: CompositeDraft,
    value: CompositeDraft,
    key_bytes: Composite,
    /// Written only for a set, whose members their keys do not tell
    /// apart.
    value_bytes: Option<Composite>,
}

impl Pair<'_> {
    /// By key, then by value: each by the bytes it has as a value of
    /// its own.
    fn order(&self, other: &Self) -> std::cmp::Ordering {
        self.key_bytes
            .to_bytes()
            .cmp(&other.key_bytes.to_bytes())
            .then_with(|| match (&self.value_bytes, &other.value_bytes) {
                (Some(one), Some(other)) => one.to_bytes().cmp(&other.to_bytes()),
                _ => std::cmp::Ordering::Equal,
            })
    }
}

fn refusal(error: CompositeError) -> Error {
    Error::Refused(error.to_string())
}

/// The name of each field of a node and the entity of each type of
/// one, as the values a node holds them as: made once, since every node
/// of every tree is written with them.
struct Names {
    kind: Value,
    name: Value,
    value: Value,
    operator: Value,
    operand: Value,
    items: Value,
    entries: Value,
    application: Value,
    variable: Value,
    blank: Value,
    constant: Value,
    reference: Value,
    map: Value,
    tuple: Value,
    said: Value,
    form: Value,
    relations: Value,
}

static NAMES: LazyLock<Names> = LazyLock::new(|| {
    let kind = |name: &str| {
        Value::Entity(Entity::from_str(&format!("{name}:")).expect("a type's name is an entity"))
    };
    Names {
        kind: data::text("type"),
        name: data::text("name"),
        value: data::text("value"),
        operator: data::text("operator"),
        operand: data::text("operand"),
        items: data::text("items"),
        entries: data::text("entries"),
        application: kind("application"),
        variable: kind("variable"),
        blank: kind("blank"),
        constant: kind("constant"),
        reference: kind("reference"),
        map: kind("map"),
        tuple: kind("tuple"),
        said: kind("said"),
        form: data::text("form"),
        relations: data::text("relations"),
    }
});

/// A node of `kind` with `fields`, not written yet. The fields are
/// named apart, and none is `type`.
fn node<'a>(
    kind: &Value,
    fields: impl IntoIterator<Item = (&'a Value, CompositePart)>,
) -> Result<CompositeDraft, Error> {
    CompositeDraft::map(
        fields
            .into_iter()
            .chain([(&NAMES.kind, CompositePart::Value(kind.clone()))]),
    )
    .map_err(refusal)
}

fn list(nodes: &[Syntax]) -> Result<CompositePart, Error> {
    let items = nodes
        .iter()
        .map(Syntax::node_draft)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(CompositeDraft::tuple(items).map_err(refusal)?.into())
}

/// The value `draft` is written as.
fn built(draft: &CompositeDraft) -> Result<Composite, Error> {
    draft.build().map_err(refusal)
}

impl Syntax {
    /// The value the tree is kept as while rules about syntax are evaluated
    /// over it: a composite, every node a map that says its `type`. Unlike the
    /// value the form is ([`Syntax::value`]) it tells data that a rule read
    /// from syntax it writes, and `{:a 1}` from `{"a" 1}`. It is made and read
    /// within one compile, and is never stored or given to a query.
    ///
    /// | node | fields |
    /// |---|---|
    /// | `:application` | `operator`, a node; `operand`, a list of nodes |
    /// | `:variable` | `name`, text |
    /// | `:blank` | |
    /// | `:constant` | `value` |
    /// | `:reference` | `name`, a symbol |
    /// | `:map` | `entries`, a map from node to node |
    /// | `:tuple` | `items`, a list of nodes |
    /// | `:said` | `form`, a node; `relations`, a list of `[key values]`, in the order of the keys |
    ///
    /// The whole tree is drafted and its bytes are written once, so
    /// what this costs grows with the size of the tree and not with its
    /// depth.
    pub(crate) fn node(&self) -> Result<Value, Error> {
        built(&self.node_draft()?).map(Value::from)
    }

    /// The tree as the composite it is kept as, not written yet: the
    /// content of [`Syntax::node`], which a node above this one holds
    /// without this one's bytes being written and read back.
    fn node_draft(&self) -> Result<CompositeDraft, Error> {
        match self {
            Syntax::Application(operator, operand) => node(
                &NAMES.application,
                [
                    (&NAMES.operator, operator.node_draft()?.into()),
                    (&NAMES.operand, list(&operand.parts())?),
                ],
            ),
            Syntax::Variable(name) => {
                node(&NAMES.variable, [(&NAMES.name, data::text(name).into())])
            }
            Syntax::Blank => node(&NAMES.blank, []),
            Syntax::Constant(value) => {
                node(&NAMES.constant, [(&NAMES.value, value.clone().into())])
            }
            // A name is kept as a relation: one too long for it is
            // refused saying so, in the author's terms.
            Syntax::Reference(name) => node(
                &NAMES.reference,
                [(
                    &NAMES.name,
                    data::symbol(name)
                        .map_err(|_| Error::Refused(unkept(name).unwrap_or_else(|| long(name))))?
                        .into(),
                )],
            ),
            Syntax::Map(entries) => node(
                &NAMES.map,
                [(
                    &NAMES.entries,
                    // A key is a node, and a map's key is text, so the
                    // entries are pairs. They are kept in the order of
                    // their keys and not as written, since a struct
                    // says the same in any order, and a key twice is
                    // refused here as it would be in a map. A set's
                    // keys are all the empty label: it is kept in the
                    // order of its members, and a member twice is
                    // refused.
                    //
                    // The order is that of the bytes each key, and each
                    // member, has as a value of its own, so those are
                    // written here, apart from the tree's: every key,
                    // and every value where the keys do not tell the
                    // entries apart, which is in a set. A struct's
                    // values are never written but in the tree.
                    {
                        let set = crate::select::is_set(self);
                        let mut pairs = entries
                            .iter()
                            .map(|written| {
                                let (key, value) = written;
                                let key = key.node_draft()?;
                                let value = value.node_draft()?;
                                Ok(Pair {
                                    written,
                                    key_bytes: built(&key)?,
                                    value_bytes: set.then(|| built(&value)).transpose()?,
                                    key,
                                    value,
                                })
                            })
                            .collect::<Result<Vec<_>, Error>>()?;
                        pairs.sort_by(Pair::order);
                        let same = |pair: &[Pair]| {
                            pair[0].key_bytes == pair[1].key_bytes
                                && (!set || pair[0].value_bytes == pair[1].value_bytes)
                        };
                        if let Some(pair) = pairs.windows(2).find(|pair| same(pair)) {
                            let (key, member) = pair[1].written;
                            let (what, twice) = match set {
                                true => ("member", member),
                                false => ("key", key),
                            };
                            return Err(Error::Refused(format!(
                                "{self} says the {what} {twice} twice"
                            )));
                        }
                        let pairs = pairs
                            .into_iter()
                            .map(|pair| CompositeDraft::tuple([pair.key, pair.value]))
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(refusal)?;
                        CompositeDraft::tuple(pairs).map_err(refusal)?.into()
                    },
                )],
            ),
            Syntax::Tuple(items) => node(&NAMES.tuple, [(&NAMES.items, list(items)?)]),
            Syntax::Said(form, said) => {
                // What is said of a form says the same in any order: the
                // order of the bytes each pair has as a value of its own.
                let mut pairs = said
                    .iter()
                    .map(|said| {
                        let key: CompositePart = data::text(&said.key).into();
                        let pair =
                            CompositeDraft::tuple([key, list(&said.values)?]).map_err(refusal)?;
                        Ok((built(&pair)?, pair))
                    })
                    .collect::<Result<Vec<_>, Error>>()?;
                pairs.sort_by(|(one, _), (other, _)| one.to_bytes().cmp(&other.to_bytes()));
                let pairs = CompositeDraft::tuple(pairs.into_iter().map(|(_, pair)| pair))
                    .map_err(refusal)?;
                node(
                    &NAMES.said,
                    [
                        (&NAMES.form, form.node_draft()?.into()),
                        (&NAMES.relations, pairs.into()),
                    ],
                )
            }
        }
    }
}

/// `parsed`, a document of the rules that rules about syntax are lowered to,
/// with each form after a quote as the constant it is there: the value a tree
/// is kept as while rules are evaluated ([`Syntax::node`]), which is not what
/// the quote says in a document an author writes. A quote of nothing is the
/// empty name, which a set keeps each member under. The partition such a rule
/// parts a collection by is named as the engine's too ([`PARTITION`]).
pub(crate) fn quoted_as_nodes(mut parsed: Parsed) -> Parsed {
    let mut refused = Vec::new();
    for (at, tree) in parsed.trees.iter_mut().enumerate() {
        if let Err(error) = as_nodes(tree) {
            refused.push(Diagnostic::refused(None, vec![Segment::Item(at)], error));
        }
    }
    parsed.diagnostics.extend(refused);
    parsed
}

fn as_nodes(tree: &mut Syntax) -> Result<(), Error> {
    if tree.applies() == Some(QUOTE) {
        let empty = Syntax::Reference(String::new());
        let quoted = tree.operand().map(Parameters::parts).unwrap_or_default();
        *tree = Syntax::Constant(quoted.first().unwrap_or(&empty).node()?);
        return Ok(());
    }
    match tree {
        Syntax::Application(operator, operand) => {
            as_nodes(operator)?;
            operand.items.iter_mut().try_for_each(as_nodes)?;
            if let (Syntax::Map(_), [Syntax::Reference(name), Syntax::Map(_)]) =
                (&**operator, operand.items.as_mut_slice())
                && name == PARTITION_LABEL
            {
                *name = PARTITION.into();
            }
            operand.terms.values_mut().try_for_each(as_nodes)
        }
        Syntax::Map(entries) => entries.iter_mut().try_for_each(|(key, value)| {
            as_nodes(key)?;
            as_nodes(value)
        }),
        Syntax::Tuple(items) => items.iter_mut().try_for_each(as_nodes),
        Syntax::Said(form, said) => {
            as_nodes(form)?;
            let mut values = said.iter_mut().flat_map(|said| said.values.iter_mut());
            values.try_for_each(as_nodes)
        }
        Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => Ok(()),
    }
}
