use std::collections::HashMap;
use std::fmt::{self, Display};

use crate::corpus::Type as ValueType;
use crate::error::{FieldTypeError, TypeError};
use crate::formula::number::Numeric;
use crate::term::Term;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::Any;
use crate::{Cardinality, Field, Parameters, Requirement, Schema, Value};
use serde::{Deserialize, Serialize};

/// A single named parameter slot in a formula's schema.
///
/// Each `Cell` declares its name, an optional value type, and whether it is
/// required (must be bound before the formula runs) or optional/output
/// (will be produced by the formula). The `#[derive(Formula)]` macro
/// generates a [`Cells`] collection from a formula struct's fields:
/// non-`#[output]` fields become required cells, `#[output]` fields
/// become optional cells.
///
/// Cells are also used for type checking: [`Cell::check`] validates that a
/// [`Term`](crate::Term) matches the cell's declared type, and
/// [`Cell::conform`] additionally enforces requirement constraints.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cell {
    /// Name of this cell
    name: String,
    /// Description of this cell
    description: String,
    /// Kind (lattice type) of this cell. A concrete formula cell
    /// carries a singleton; a scheme-bounded cell carries the set
    /// the scheme variable ranges over (e.g. NUMERIC).
    #[serde(rename = "type")]
    content_type: Option<Kind>,
    /// Requirement for this cell
    requirement: Requirement,
    /// Scheme label: cells sharing a label share one type variable,
    /// instantiated fresh per use of the formula. `None` for
    /// concrete (non-generic) cells. The label is the formula's
    /// type-parameter name (e.g. `"N"`).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    scheme: Option<String>,
    /// Whether this cell is the *signed* image of its scheme: its type
    /// is the scheme's instantiation with the natural read as the
    /// integer (`SignedInt` for `UnsignedInt` or `SignedInt`, `Float`
    /// for `Float`), for a result that may be negative. The cell does
    /// not share the scheme's type variable; `content_type` carries
    /// [`Primitive::SIGNED_NUMERIC`](crate::type_system::Primitive::SIGNED_NUMERIC).
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    signed: bool,
}

impl Cell {
    /// Creates a new optional cell with the given name and optional content type.
    pub fn new(name: &'static str, content_type: Option<Kind>) -> Self {
        Cell {
            name: name.to_string(),
            description: String::new(),
            content_type,
            requirement: Requirement::Optional,
            scheme: None,
            signed: false,
        }
    }

    /// Sets the content type for this cell, returning `self` for chaining.
    pub fn typed(&mut self, content_type: Kind) -> &mut Self {
        self.content_type = Some(content_type);
        self
    }

    /// Sets a human-readable description for this cell, returning `self` for chaining.
    pub fn the(&mut self, description: &'static str) -> &mut Self {
        self.description = description.to_string();
        self
    }

    /// Labels this cell as a scheme slot: cells of one formula
    /// sharing a label share one bounded type variable. The cell's
    /// `content_type` carries the bound.
    pub fn scheme(&mut self, label: &'static str) -> &mut Self {
        self.scheme = Some(label.to_string());
        self
    }

    /// Returns the scheme label of this cell, if it is a scheme slot.
    pub fn scheme_label(&self) -> Option<&str> {
        self.scheme.as_deref()
    }

    /// Marks this cell as the signed image of the scheme `label`
    /// names: its type follows the scheme's instantiation, read as a
    /// number that may be negative (see the `signed` field).
    pub fn signed_of(&mut self, label: &'static str) -> &mut Self {
        self.scheme = Some(label.to_string());
        self.signed = true;
        self
    }

    /// Whether this cell is the signed image of its scheme rather
    /// than a slot sharing the scheme's type variable.
    pub fn is_signed(&self) -> bool {
        self.signed
    }

    /// Marks this cell as required, returning `self` for chaining.
    pub fn required(&mut self) -> &mut Self {
        self.requirement = Requirement::Required(None);
        self
    }

    /// Marks this cell as an output (optional), returning `self` for chaining.
    pub fn output(&mut self, _derivation: usize) -> &mut Self {
        self.requirement = Requirement::Optional;
        self
    }

    /// Sets what this cell needs, such as a choice group's.
    pub(crate) fn needs(&mut self, requirement: Requirement) -> &mut Self {
        self.requirement = requirement;
        self
    }

    /// Consumes and returns the cell, finalizing the builder chain.
    pub fn done(self) -> Self {
        self
    }

    /// Returns the name of this cell.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the description of this cell.
    pub fn description(&self) -> &str {
        &self.description
    }

    /// Returns the content type of this cell, if specified.
    pub fn content_type(&self) -> &Option<Kind> {
        &self.content_type
    }

    /// Returns the requirement level of this cell.
    pub fn requirement(&self) -> &Requirement {
        &self.requirement
    }

    /// Type checks that the provided parameter is compatible with
    /// this cell's kind: the meet of the two must be inhabited. A
    /// kindless cell accepts anything; a kindless term is accepted
    /// by any cell (inference resolves it at rule-compile time).
    pub fn check(&self, param: &Term<Any>) -> Result<(), FieldTypeError> {
        // A number written out where the row gives the type is of each type it
        // adapts to: `2` as a difference is the integer it is, `7 - 5` of
        // naturals, and one past every integer is a float. Elsewhere one held
        // by its digits is the number arithmetic computes with.
        let literal = match param {
            Term::Constant(value) if self.computes() => Numeric::literal(value),
            _ => None,
        };
        let kind = match literal {
            Some(number) if self.scheme.is_some() => Some(Kind::from(number.admissible())),
            Some(number) => Some(Kind::from(Value::from(number).data_type())),
            None => param.kind(),
        };
        match (self.content_type(), kind) {
            (None, _) | (_, None) => Ok(()),
            (Some(expected), Some(actual)) => {
                if expected.intersect(&actual).is_some() {
                    Ok(())
                } else {
                    Err(FieldTypeError::KindMismatch {
                        expected: expected.clone(),
                        actual: Box::new(param.clone()),
                    })
                }
            }
        }
    }

    /// Whether this cell is of a number arithmetic computes with, which a
    /// decimal is not.
    pub(crate) fn computes(&self) -> bool {
        self.content_type.as_ref().is_some_and(|kind| {
            let types = kind.primitive_part();
            types.contains(ValueType::Float) && !types.contains(ValueType::Decimal)
        })
    }

    /// The number written out as `param`, as the one type of number this
    /// cell is made in: `3` as the result of a floor is the integer `3`. The
    /// number made is compared with it by value, so what type it was written
    /// in says nothing. `None` where `param` is no number, or none of that
    /// type (`2.5` is no integer), or the cell is an operand, or shares a
    /// scheme, whose type the row says.
    fn as_made(&self, param: &Term<Any>) -> Option<Term<Any>> {
        let Term::Constant(value) = param else {
            return None;
        };
        if self.requirement.is_required() || self.scheme.is_some() {
            return None;
        }
        let made = self.content_type.as_ref()?.primitive_part();
        let made = [
            ValueType::UnsignedInt,
            ValueType::SignedInt,
            ValueType::Float,
        ]
        .into_iter()
        .find(|number| made == Primitive::singleton(*number))?;
        let number = Numeric::try_from(value.clone()).ok()?.adapt(made)?;
        Some(Term::Constant(number.into()))
    }

    /// Validates that a parameter conforms to this cell's type and requirement constraints.
    pub fn conform(&self, param: Option<&Term<Any>>) -> Result<(), FieldTypeError> {
        // We check that cell type matches term type.
        if let Some(param) = param {
            self.check(param)?;
        }

        // Verify that required parameter is provided
        if self.requirement().is_required() {
            match param {
                Some(Term::Constant(_)) => Ok(()),
                Some(Term::Variable { name: Some(_), .. }) => Ok(()),
                Some(Term::Variable { name: None, .. }) => Err(FieldTypeError::BlankRequirement),
                None => Err(FieldTypeError::OmittedRequirement),
            }?;
        };

        Ok(())
    }
}

impl Display for Cell {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let prefix = if self.requirement.is_required() {
            ""
        } else {
            "?"
        };

        if let Some(content_type) = &self.content_type {
            write!(f, "{}{}: {}", prefix, self.name, content_type)
        } else {
            write!(f, "{}{}: Value", prefix, self.name)
        }
    }
}

/// Builder for constructing a [`Cells`] collection via a callback.
pub struct CellsBuilder {
    cells: HashMap<String, Cell>,
}

impl CellsBuilder {
    /// Adds a new cell with the given name and optional type, returning it for further configuration.
    pub fn cell(&mut self, name: &'static str, content_type: Option<Kind>) -> &mut Cell {
        let cell = Cell::new(name, content_type);
        self.cells.insert(name.to_string(), cell);
        self.cells.get_mut(name).unwrap()
    }
}

/// The complete set of parameter slots for a formula, keyed by name.
///
/// A `Cells` collection is the formula equivalent of a [`Schema`](crate::Schema):
/// it lists every input and output parameter together with type and
/// requirement metadata. The collection is typically built once (via the
/// `#[derive(Formula)]` macro) and stored in a `static OnceLock` so all
/// applications of the same formula share a single schema instance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(transparent)]
pub struct Cells(HashMap<String, Cell>);
impl Cells {
    /// Creates a new `Cells` collection using a builder callback.
    pub fn define<F>(define: F) -> Self
    where
        F: FnOnce(&mut CellsBuilder),
    {
        let mut builder = CellsBuilder {
            cells: HashMap::new(),
        };
        define(&mut builder);
        Self(builder.cells)
    }

    /// Inserts a cell into this collection, keyed by its name.
    pub fn insert(&mut self, cell: Cell) {
        self.0.insert(cell.name.clone(), cell);
    }

    /// Creates an empty `Cells` collection.
    pub fn new() -> Self {
        Cells(HashMap::new())
    }

    /// Creates a `Cells` collection from an iterator of [`Cell`] values.
    pub fn from<T: Iterator<Item = Cell>>(source: T) -> Cells {
        let mut cells = Self::default();
        for cell in source {
            cells.0.insert(cell.name.clone(), cell);
        }
        cells
    }

    /// Returns an iterator over all dependencies as (name, requirement) pairs.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Cell)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v))
    }

    /// Returns a reference to the cell with the given name, if it exists.
    pub fn get(&self, name: &str) -> Option<&Cell> {
        self.0.get(name)
    }

    /// Returns the number of cells in this collection.
    pub fn count(&self) -> usize {
        self.0.len()
    }

    /// Returns an iterator over the cell names in this collection.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(|k| k.as_str())
    }

    /// Conforms the provided parameters to the schema of the cells. A number
    /// written out as what a formula makes is taken as that number of the
    /// type the formula makes it in ([`Cell::as_made`]).
    pub fn conform(&self, mut parameters: Parameters) -> Result<Parameters, TypeError> {
        for (name, cell) in self.iter() {
            if let Some(number) = parameters.get(name).and_then(|param| cell.as_made(param)) {
                parameters.insert(name.to_string(), number);
            }
            cell.conform(parameters.get(name))
                .map_err(|e| e.at(name.into()))?;
        }

        Ok(parameters)
    }
}

impl<T: Iterator<Item = Cell>> From<T> for Cells {
    fn from(source: T) -> Self {
        Self::from(source)
    }
}

impl From<&Cells> for Schema {
    fn from(cells: &Cells) -> Self {
        let mut schema = Schema::new();
        for (name, cell) in cells.iter() {
            schema.insert(
                name.into(),
                Field {
                    description: cell.description.clone(),
                    content_type: cell.content_type.clone(),
                    requirement: cell.requirement.clone(),
                    cardinality: Cardinality::One,
                },
            );
        }
        schema
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Type;
    use crate::formula::Formula;
    use crate::formula::math::{Floor, Sum};

    /// What `math/floor` is written with as its result.
    fn floor_made(is: Value) -> Result<Option<Term<Any>>, TypeError> {
        let mut terms = Parameters::new();
        terms.insert("of".to_string(), Term::var("x"));
        terms.insert("is".to_string(), Term::Constant(is));
        let conformed = <Floor as Formula>::cells().conform(terms)?;
        Ok(conformed.get("is").cloned())
    }

    /// A whole number is the integer a floor makes, in whichever type it
    /// is written; one that is no integer is refused, and so is a text.
    #[dialog_common::test]
    fn it_takes_a_number_written_as_the_result_in_the_type_made() -> anyhow::Result<()> {
        for written in [
            Value::UnsignedInt(3),
            Value::SignedInt(3),
            Value::Float(3.0),
        ] {
            assert_eq!(
                floor_made(written)?,
                Some(Term::Constant(Value::SignedInt(3)))
            );
        }
        for refused in [
            Value::Float(2.5),
            Value::UnsignedInt(u128::MAX),
            Value::String("3".into()),
        ] {
            assert!(
                matches!(
                    floor_made(refused.clone()),
                    Err(TypeError::KindMismatch { .. })
                ),
                "{refused:?}"
            );
        }
        Ok(())
    }

    /// The numbers of a sum are of whichever type the row is, so each stays
    /// as it was written.
    #[dialog_common::test]
    fn it_leaves_the_numbers_of_a_scheme_as_written() -> anyhow::Result<()> {
        let mut terms = Parameters::new();
        terms.insert("of".to_string(), Term::Constant(Value::UnsignedInt(3)));
        terms.insert("with".to_string(), Term::var("x"));
        terms.insert("is".to_string(), Term::Constant(Value::UnsignedInt(5)));
        let conformed = <Sum as Formula>::cells().conform(terms.clone())?;
        assert_eq!(conformed, terms);
        Ok(())
    }

    #[dialog_common::test]
    fn it_evaluates_cells() -> anyhow::Result<()> {
        let cells = Cells::define(|builder| {
            builder
                .cell("name", Some(Kind::from(Type::String)))
                .the("name field")
                .required();

            builder
                .cell("age", Some(Kind::from(Type::UnsignedInt)))
                .the("age field")
                .output(15);
        });

        assert_eq!(cells.count(), 2);
        assert_eq!(cells.get("name").unwrap().name(), "name");
        assert_eq!(
            *cells.get("name").unwrap().content_type(),
            Some(Kind::from(Type::String))
        );
        assert_eq!(cells.get("name").unwrap().description(), "name field");
        assert_eq!(
            cells.get("name").unwrap().requirement(),
            &Requirement::Required(None)
        );

        assert_eq!(cells.get("age").unwrap().name(), "age");
        assert_eq!(
            *cells.get("age").unwrap().content_type(),
            Some(Kind::from(Type::UnsignedInt))
        );
        assert_eq!(cells.get("age").unwrap().description(), "age field");
        assert_eq!(
            cells.get("age").unwrap().requirement(),
            &Requirement::Optional
        );
        Ok(())
    }

    /// `From<&Cells> for Schema` lifts each cell's
    /// `Option<Type>` content_type into the unified
    /// `Option<type_system::Type>`. Typed cells produce
    /// `Some(Primitive(singleton(vt)))`; untyped cells produce
    /// `None` (unknown).
    #[dialog_common::test]
    fn schema_from_cells_lifts_content_types() {
        let cells = Cells::define(|builder| {
            builder
                .cell("name", Some(Kind::from(Type::String)))
                .required();
            builder.cell("untyped", None).required();
        });
        let schema = Schema::from(&cells);

        let name = schema.get("name").expect("name field present");
        let content = name.content_type().expect("name kind present");
        assert_eq!(content.as_value_type(), Some(Type::String));

        let untyped = schema.get("untyped").expect("untyped field present");
        assert!(untyped.content_type().is_none());
    }
}
