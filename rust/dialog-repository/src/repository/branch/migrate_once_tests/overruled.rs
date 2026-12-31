//! A value a person stored over what a rule concludes, where the rule reads a
//! reference that the migration writes anew. Whichever of the two was read
//! before is read after.

use super::carried::{MEETINGS, Two, VIEW, ran};
use super::*;

const LABEL: &str = "app.shown/label";
const TEXT: &str = "app.shown/text";

/// Concludes the label of what has a view and a text: the text.
fn labels() -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "out": { "the": LABEL, "as": "text:", "cardinality": "one" } } },
        "when": [{
            "assert": { "with": {
                "over": { "the": VIEW.0, "as": "entity:" },
                "text": { "the": TEXT, "as": "text:" },
            } },
            "where": { "this": var("this"), "over": var("over"), "text": var("out") }
        }]
    }))?)
}

/// Two level devices with the rule: of `id:later` a person wrote the label
/// after the view, and of `id:earlier` before it.
async fn overruled(more: usize) -> Result<Two> {
    let two = Two::open(more).await?;
    let install = two.a.transaction().assert(labels()?).commit().publish();
    // 0.5.0 stored the rule, so nothing but the mark says how it came.
    if let Err(error) = install.perform(&two.store.session).await {
        let mut changes = Changes::new();
        dialog_query::Statement::assert(labels()?, &mut changes);
        assert!(matches!(error, CommitError::NeedsMigration(_)), "{error:?}");
        arrive(&two.a, &two.store.session, changes).await?;
        two.a.refresh(&two.store.session).await?;
        ran(&two.store, &two.a, &two.wrote).await?;
    }
    let was = two.store.values(&two.a, VIEW.0, VIEW.1).await?[0].clone();
    for of in ["id:later", "id:earlier"] {
        two.says(&two.a, TEXT, of, text("the rule's")).await?;
    }
    two.says(&two.a, LABEL, "id:earlier", text("hand")).await?;
    for of in ["id:later", "id:earlier"] {
        two.says(&two.a, VIEW.0, of, was.clone()).await?;
    }
    two.says(&two.a, LABEL, "id:later", text("hand")).await?;
    two.store.pull(&two.b, &two.a).await?;
    ran(&two.store, &two.b, &two.wrote).await?;
    Ok(two)
}

/// What a read of the label as one value gives of each thing.
async fn shown(two: &Two, branch: &Branch) -> Result<Vec<(String, String)>> {
    let out = json!({ "the": LABEL, "as": "text:", "cardinality": "one" });
    let predicate = serde_json::from_value(json!({ "with": { "out": out } }))?;
    two.store.answers(branch, predicate).await
}

fn rows(rows: &[(&str, &str)]) -> Vec<(String, String)> {
    let rows = rows.iter();
    rows.map(|(of, is)| (of.to_string(), is.to_string()))
        .collect()
}

/// The person's value is read where it was the later, and the rule's where the
/// view was.
#[dialog_common::test]
async fn it_reads_the_later_of_a_persons_value_and_a_rules() -> Result<()> {
    let before = rows(&[("id:earlier", "the rule's"), ("id:later", "hand")]);
    for (way, more) in MEETINGS {
        let two = overruled(more).await?;
        two.store.migrate(&two.a).await?;
        assert_eq!(shown(&two, &two.a).await?, before, "migrated {way:?}");
        two.meet(way).await?;
        for branch in [&two.a, &two.b] {
            assert_eq!(shown(&two, branch).await?, before, "{way:?} {more}");
        }
    }
    Ok(())
}
