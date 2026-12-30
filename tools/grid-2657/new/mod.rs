use super::Device;
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update as _, Value};
use dialog_query::DeductiveRule;

pub fn set(changes: &mut Changes, the: Relation, of: Entity, is: Value) {
    changes.associate(the, of, is, Cardinality::One);
}
pub fn concept_of(rule: &DeductiveRule) -> Entity {
    rule.conclusion().this()
}
pub fn key(row: &dialog_query::ConceptConclusion) -> Result<String> {
    Ok(row.get::<String>("out/key")?)
}
pub async fn migrate(device: &Device) -> Result<()> {
    device.branch().await?.migrate().perform(&device.env).await?;
    Ok(())
}
pub async fn due(device: &Device) -> Result<bool> {
    Ok(device.branch().await?.needs_migration(&device.env).await?)
}
