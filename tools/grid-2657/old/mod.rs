use super::Device;
use anyhow::{Result, bail};
use dialog_corpus::{Changes, Entity, Pick, Relation, Update as _, Value};
use dialog_query::DeductiveRule;

pub fn set(changes: &mut Changes, the: Relation, of: Entity, is: Value) {
    changes.associate(the, of, is, Pick::Last);
}
pub fn concept_of(rule: &DeductiveRule) -> Entity {
    rule.conclusion().this()
}
pub fn key(row: &dialog_query::ConceptConclusion) -> Result<String> {
    Ok(row.get::<String>("out/key")?)
}
pub async fn migrate(_: &Device) -> Result<()> {
    bail!("0.5.1 moves nothing")
}
pub async fn due(_: &Device) -> Result<bool> {
    Ok(false)
}
