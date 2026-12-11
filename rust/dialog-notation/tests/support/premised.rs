//! What a query's premises answer, asked with no rule, against what the
//! query itself answers: [`Query::premised`] is what the compiler made
//! of the query, so the two agree on every row.

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::Query;
use dialog_notation::live::Reader;
use dialog_notation::store::Read;
use dialog_query::query::PremiseQuery;

/// One row, each column's parameter name beside its value.
type Row = Vec<(String, String)>;

/// The rows `query` answers on `store`, and the rows the premises
/// [`Query::premised`] gives answer there, each said by the query's
/// columns and the entity the row is about: equal sets, and how many
/// rows they hold. The entity of a premise row is the variable
/// `premised` names as the entity, where the query's entity is one.
pub async fn agree<S: Read<E>, E: Reader>(store: &S, query: &Query, env: &E) -> Result<usize> {
    let columns = query.columns();
    let row = |entity: Option<String>,
               values: &std::collections::BTreeMap<String, dialog_query::Value>|
     -> Row {
        entity
            .map(|entity| ("entity".to_string(), entity))
            .into_iter()
            .chain(columns.iter().filter_map(|(label, _)| {
                values
                    .get(label)
                    .map(|value| (label.clone(), format!("{value:?}")))
            }))
            .collect()
    };
    let (premises, _, entity) = query.premised();
    // The entity a row of the query is about, where the query's entity
    // is a variable: the row's, as the query reports it.
    let about = |reported: &dialog_notation::Syntax| -> Option<String> {
        entity.as_ref()?;
        match reported {
            dialog_notation::Syntax::Application(_, operand) => {
                operand.items.first().and_then(|item| match item {
                    dialog_notation::Syntax::Constant(value) => Some(format!("{value:?}")),
                    _ => None,
                })
            }
            _ => None,
        }
    };
    let answered: BTreeSet<Row> = match query.asked_query() {
        Some(asked) => store
            .read(asked.clone(), &[], env)
            .await?
            .rows
            .iter()
            .map(|found| {
                let entity =
                    entity.as_ref().and(found.entity().map(|entity| {
                        format!("{:?}", dialog_query::Value::Entity(entity.clone()))
                    }));
                query.asked_values(found).map(|values| row(entity, &values))
            })
            .collect::<Result<_, _>>()?,
        None => store
            .read(query.select.clone(), query.rule.as_slice(), env)
            .await?
            .rows
            .iter()
            .map(|found| {
                let entity = about(&query.row(found)?);
                query.values(found).map(|values| row(entity, &values))
            })
            .collect::<Result<_, _>>()?,
    };

    let mut selected: Vec<String> = Vec::new();
    for (_, variable) in &columns {
        if Some(variable) != entity.as_ref() && !selected.contains(variable) {
            selected.push(variable.clone());
        }
    }
    // The entity is read as the row's entity, which the premises bind as
    // the variable `premised` names.
    let mut asked = PremiseQuery::new(premises, selected)?;
    if let Some(entity) = &entity {
        asked = asked.this(entity.clone())?;
    }
    let premised: BTreeSet<Row> = store
        .read(asked, &[], env)
        .await?
        .rows
        .iter()
        .map(|found| {
            let of = || {
                found
                    .entity()
                    .map(|entity| dialog_query::Value::Entity(entity.clone()))
            };
            let values = columns
                .iter()
                .filter_map(|(label, variable)| {
                    let value = match Some(variable) == entity.as_ref() {
                        true => of(),
                        false => found.get(variable).cloned(),
                    };
                    value.map(|value| (label.clone(), value))
                })
                .collect();
            row(
                entity.as_ref().and(of()).map(|value| format!("{value:?}")),
                &values,
            )
        })
        .collect();
    assert_eq!(answered, premised, "{query:?}");
    Ok(answered.len())
}
