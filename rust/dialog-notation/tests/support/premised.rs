//! What a query's premises answer, asked with no rule, against what the
//! query itself answers: [`Query::premised`] is what the compiler made
//! of the query, so the two agree on every row.

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::Query;
use dialog_notation::live::Reader;
use dialog_notation::store::Read;
use dialog_query::query::PremiseQuery;

/// One row, each column's label beside its value.
type Row = Vec<(String, String)>;

/// The rows `query` answers on `store`, and the rows the premises
/// [`Query::premised`] gives answer there, each said by the query's
/// columns: equal sets, and how many rows they hold.
pub async fn agree<S: Read<E>, E: Reader>(store: &S, query: &Query, env: &E) -> Result<usize> {
    let columns = query.columns();
    let row = |values: &std::collections::BTreeMap<String, dialog_query::Value>| -> Row {
        columns
            .iter()
            .filter_map(|(label, _)| {
                values
                    .get(label)
                    .map(|value| (label.clone(), format!("{value:?}")))
            })
            .collect()
    };
    let answered: BTreeSet<Row> = match query.asked_query() {
        Some(asked) => store
            .read(asked.clone(), &[], env)
            .await?
            .rows
            .iter()
            .map(|found| query.asked_values(found).map(|values| row(&values)))
            .collect::<Result<_, _>>()?,
        None => store
            .read(query.select.clone(), query.rule.as_slice(), env)
            .await?
            .rows
            .iter()
            .map(|found| query.values(found).map(|values| row(&values)))
            .collect::<Result<_, _>>()?,
    };

    let (premises, _) = query.premised();
    let mut selected: Vec<String> = Vec::new();
    for (_, variable) in &columns {
        if variable != "this" && !selected.contains(variable) {
            selected.push(variable.clone());
        }
    }
    // A column that is the entity is read as the row's entity, which the
    // premises bind as `this`.
    let mut asked = PremiseQuery::new(premises, selected)?;
    if columns.iter().any(|(_, variable)| variable == "this") {
        asked = asked.this("this")?;
    }
    let premised: BTreeSet<Row> = store
        .read(asked, &[], env)
        .await?
        .rows
        .iter()
        .map(|found| {
            columns
                .iter()
                .filter_map(|(label, variable)| {
                    let value = match variable.as_str() {
                        "this" => found
                            .entity()
                            .map(|entity| dialog_query::Value::Entity(entity.clone())),
                        variable => found.get(variable).cloned(),
                    };
                    value.map(|value| (label.clone(), format!("{value:?}")))
                })
                .collect()
        })
        .collect();
    assert_eq!(answered, premised, "{query:?}");
    Ok(answered.len())
}
