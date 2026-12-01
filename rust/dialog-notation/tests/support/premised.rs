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

    let (premises, variables) = query.premised();
    // Each column is a variable the premises bind, which the map says
    // what the author wrote for, where the author wrote one.
    let mut selected: Vec<String> = Vec::new();
    for (_, variable) in &columns {
        if variable != "this" && !selected.contains(variable) {
            selected.push(variable.clone());
        }
    }
    for written in variables.values() {
        assert!(!written.is_empty(), "{variables:?}");
    }
    let asked = PremiseQuery::new(premises, selected)?;
    let premised: BTreeSet<Row> = store
        .read(asked, &[], env)
        .await?
        .rows
        .iter()
        .map(|found| {
            columns
                .iter()
                .filter_map(|(label, variable)| {
                    found
                        .get(variable)
                        .map(|value| (label.clone(), format!("{value:?}")))
                })
                .collect()
        })
        .collect();
    assert_eq!(answered, premised, "{query:?}");
    Ok(answered.len())
}
