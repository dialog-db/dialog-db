//! How a rule's body gives its head a number of a sized type.
//!
//! A body compares numbers by value: `0.5` is not the `0` a `natural:8`
//! reads of it, whether the head it concludes into is a `natural:8` or not
//! (#1785). So where a body does more with a number than read it once, and the
//! head holds it in a sized type, the body is planned without that type, and
//! the row it gives is read through it once, after every premise.

use crate::selection::{Match, Selection};
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::{Binding, EvaluationError, Term};
use core::future::ready;
use core::pin::Pin;
use futures_util::TryStreamExt as _;
use std::sync::Arc;

/// The suffix of the variable a body holds a number in that the rule
/// concludes under the name before it.
const BODY: &str = "~body";

/// The name a body holds the number in that it concludes as `field`.
pub(super) fn held_as(field: &str) -> String {
    format!("{field}{BODY}")
}

/// A field of a head that takes its value from a variable of the body, read
/// through a sized number type.
#[derive(Debug, Clone, PartialEq)]
pub struct Conclusion {
    /// The variable the head names.
    field: Arc<str>,
    /// The variable the body holds the value in: the same, unless a caller
    /// may bind the field.
    held: Arc<str>,
    /// The type the head reads the value through.
    kind: Kind,
}

impl Conclusion {
    /// The conclusion of `field`, which the body holds in `held`.
    pub(super) fn new(field: &str, held: &str, kind: Kind) -> Self {
        Conclusion {
            field: field.into(),
            held: held.into(),
            kind,
        }
    }

    /// The variable the head names.
    pub(super) fn field(&self) -> &str {
        &self.field
    }

    /// Whether `row` concludes: the number its body holds is one the type
    /// reads, and is what the caller bound the field to where it did. The
    /// field is bound to it, and stands as the number read.
    pub(crate) fn conclude(&self, row: &mut Match) -> Result<bool, EvaluationError> {
        let value = match row.lookup(&Term::<Any>::var(&*self.held)) {
            Ok(Binding::Present(value)) => value,
            Ok(Binding::Absent) => {
                if row.value_of(&self.field).is_some() {
                    return Ok(false);
                }
                row.bind_absent_variable(&*self.field)?;
                return Ok(true);
            }
            Err(_) => return Ok(true),
        };
        let value = match value.data_type().is_number() {
            true => match self.kind.view(value) {
                Some(value) => value,
                None => return Ok(false),
            },
            false if self.kind.primitive_part().contains(value.data_type()) => value,
            false => return Ok(false),
        };
        if self.field == self.held {
            row.rebind(&self.field, value);
            return Ok(true);
        }
        match row.lookup(&Term::<Any>::var(&*self.field)) {
            Ok(Binding::Present(asked)) => {
                return Ok(asked == value || asked.same_number(&value));
            }
            Ok(Binding::Absent) => return Ok(false),
            Err(_) => {}
        }
        row.bind(&Term::var(&*self.field), value)?;
        if let Some(standing) = row.standing_of(&self.held) {
            row.cite_variable_standing(&self.field, standing);
        }
        Ok(true)
    }
}

/// The rows of `selection`, each with what it concludes, less those that
/// conclude nothing.
pub(super) fn concluding<'a>(
    selection: Pin<Box<dyn Selection + 'a>>,
    conclusions: Option<Arc<Vec<Conclusion>>>,
) -> Pin<Box<dyn Selection + 'a>> {
    let Some(conclusions) = conclusions else {
        return selection;
    };
    Box::pin(selection.try_filter_map(move |mut row| {
        let concluded = conclusions
            .iter()
            .try_fold(true, |held, one| Ok(held && one.conclude(&mut row)?));
        ready(concluded.map(|concluded| concluded.then_some(row)))
    }))
}
