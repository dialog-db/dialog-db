//! Tables a body looks its values up in: a list of tuples written out, read
//! for what stands beside a value.
//!
//! ```clj
//! (?t :todo/state ?s)
//! ({:of [[0 :open] [1 :doing] [2 :done]]} collection-member [?rank ?s])
//! ```
//!
//! A table costs next to nothing, so a plan would begin with it, and then
//! find the facts by each of its values in turn. That helps where the table
//! says which values are asked for. One that has every value the variable may
//! hold says nothing of the kind: the facts would be read once for each case
//! where one read finds them all, and whatever is read of them waits longer.
//! So it is looked up once what the value is read of has bound it.

use std::borrow::Cow;
use std::collections::BTreeSet;

use dialog_corpus::{Entity, Value};

use super::compared;
use crate::constraint::{Constraint, Equality};
use crate::formula::query::FormulaQuery;
use crate::pattern::Pattern;
use crate::type_system::Among;
use crate::types::Any;
use crate::{Premise, Proposition, Term};

/// The variable the table `premise` reads is looked up by, where the table
/// has a row for each value it may hold and nothing says which are asked for.
pub(super) fn looked_up<'a>(premise: &Premise, premises: &'a [Premise]) -> Option<&'a str> {
    let Premise::Assert(Proposition::Formula(FormulaQuery::CollectionMember(query))) = premise
    else {
        return None;
    };
    let row = query.is.name()?;
    let table = written(&query.of, premises)?;
    let Value::Composite(table) = table.as_ref() else {
        return None;
    };
    let cells = premises.iter().find_map(|other| cells(other, row))?;
    let said = |cell: &&Term<Any>| match cell.name() {
        Some(name) => premises.iter().any(|other| narrows(other, name)),
        None => cell.is_constant(),
    };
    if cells.iter().any(said) {
        return None;
    }
    cells.iter().enumerate().find_map(|(at, cell)| {
        let kind = cell.kind()?;
        let Among::Entities(cases) = kind.refinement()?.among.as_deref()? else {
            return None;
        };
        let held: BTreeSet<Entity> = (table.items())
            .filter_map(|row| match row {
                Value::Composite(row) => row.items().nth(at),
                _ => None,
            })
            .filter_map(|value| match value {
                Value::Entity(case) => Some(case),
                _ => None,
            })
            .collect();
        cases.is_subset(&held).then(|| cell.name())?
    })
}

/// The value `term` is, written in its place or said to equal it.
fn written<'a>(term: &'a Term<Value>, premises: &[Premise]) -> Option<Cow<'a, Value>> {
    let name = match term {
        Term::Constant(value) => return Some(Cow::Borrowed(value)),
        Term::Variable { name, .. } => name.as_deref()?,
    };
    premises.iter().find_map(|premise| {
        let equal = equality(premise)?;
        let is = match (&equal.this, &equal.is) {
            (Pattern::Term(term), is) | (is, Pattern::Term(term)) if term.name() == Some(name) => {
                is
            }
            _ => return None,
        };
        is.as_value().map(Cow::Owned)
    })
}

/// The equality `premise` is, where it is one that must hold.
fn equality(premise: &Premise) -> Option<&Equality> {
    match premise {
        Premise::Assert(Proposition::Constraint(Constraint::Equality(equal))) => Some(equal),
        _ => None,
    }
}

/// The terms `premise` takes the tuple `row` apart into.
fn cells<'a>(premise: &'a Premise, row: &str) -> Option<Vec<&'a Term<Any>>> {
    let equal = equality(premise)?;
    let parts = match (&equal.this, &equal.is) {
        (Pattern::Term(whole), Pattern::List(parts))
        | (Pattern::List(parts), Pattern::Term(whole))
            if whole.name() == Some(row) =>
        {
            parts
        }
        _ => return None,
    };
    let terms = parts.items().iter().map(|part| match part {
        Pattern::Term(term) => Some(term),
        _ => None,
    });
    terms.collect()
}

/// Whether `premise` compares `name` with a constant.
fn narrows(premise: &Premise, name: &str) -> bool {
    if let Some(equal) = equality(premise) {
        let is = |side: &Pattern| matches!(side, Pattern::Term(term) if term.name() == Some(name));
        let said = |side: &Pattern| matches!(side, Pattern::Term(Term::Constant(_)));
        return is(&equal.this) && said(&equal.is) || said(&equal.this) && is(&equal.is);
    }
    matches!(compared(premise), Some([Some(one), None] | [None, Some(one)]) if one == name)
}
