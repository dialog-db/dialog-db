//! What [`Branch::export`] wrote is taken by [`Branch::import`], of the same
//! space or another.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::history::REVISION_ATTRIBUTE;
use dialog_corpus::{DialogCorpusError, Entity, Fact, Instruction, Pick, Value};
use dialog_csv::{CsvExporter, CsvImporter};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{ConceptQuery, Parameters, Term, the};
use futures_util::stream;
use serde_json::{Map, Value as Json, json};
use std::collections::BTreeSet;
use std::io::Cursor;
use std::str::from_utf8;

use crate::CommitError;
use crate::helpers::test_repo;
use dialog_peer::helpers::test_session_with_peer;

fn note(of: &str, text: &str) -> Result<Fact> {
    Ok(Fact {
        the: "note/body".parse()?,
        of: of.parse()?,
        is: Value::String(text.into()),
        cause: None,
    })
}

/// The rows of a CSV without their causes, the revisions among them or not.
fn rows(csv: &[u8], revisions: bool) -> Result<BTreeSet<String>> {
    let text = from_utf8(csv)?;
    Ok(text
        .lines()
        .skip(1)
        .filter(|row| revisions || !row.starts_with(REVISION_ATTRIBUTE))
        .map(|row| row.rsplit_once(',').map_or(row, |(row, _)| row).to_string())
        .collect())
}

/// An export holds the revisions of its branch, whose records a commit takes
/// from nobody. They stay out, and every fact goes in.
#[dialog_common::test]
async fn it_imports_what_it_exported() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let spilled = "a".repeat(100_000);
    let mut notes = vec![
        note("note:1", "first")?,
        note("note:2", "second")?,
        note("note:3", &spilled)?,
        note("note:4", "")?,
    ];
    notes[3].is = Value::Bytes((0..100_000).map(|at| (at % 251) as u8).collect());
    for note in notes {
        let commit = branch.commit(stream::iter([Instruction::Assert(note, Pick::Last)]));
        commit.perform(&operator).await?;
    }
    let mut exported = Vec::new();
    let export = branch.export(CsvExporter::from(&mut exported));
    export.perform(&operator).await?;
    assert!(rows(&exported, true)? != rows(&exported, false)?);

    let copy = repo.branch("copy").open().perform(&operator).await?;
    let import = copy.import(CsvImporter::from(Cursor::new(exported.clone())));
    import.perform(&operator).await?;
    let mut again = Vec::new();
    let export = copy.export(CsvExporter::from(&mut again));
    export.perform(&operator).await?;
    assert!(rows(&again, false)? == rows(&exported, false)?);
    assert_eq!(rows(&exported, false)?.len(), 4);
    Ok(())
}

/// A rule goes in whole, its body too, which is longer than an import could
/// read before: another space that takes the export concludes what this one
/// does.
#[dialog_common::test]
async fn it_imports_a_rule_that_answers() -> Result<()> {
    let concept = |fields: &[(&str, &str)]| {
        let fields = fields.iter();
        let with: Map<String, Json> = fields
            .map(|(name, the)| (name.to_string(), json!({ "the": the, "as": "text:" })))
            .collect();
        json!({ "with": with })
    };
    let var = |name: &str| json!({ "?": { "name": name } });
    let concludes = concept(&[("a", "y/a"), ("b", "y/b")]);
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": concludes,
        "when": [{
            "assert": concept(&[("a", "x/a"), ("b", "x/b")]),
            "where": { "this": var("this"), "a": var("a"), "b": var("b") }
        }]
    }))?;
    let (operator, profile) = test_session_with_peer().await;
    let from = test_repo(&operator, &profile).await;
    let from = from.branch("main").open().perform(&operator).await?;
    let alice: Entity = "id:alice".parse()?;
    let write = from
        .transaction()
        .assert(the!("x/a").of(alice.clone()).is("a".to_string()))
        .assert(the!("x/b").of(alice.clone()).is("b".to_string()))
        .assert(rule.compile()?);
    write.commit().publish().perform(&operator).await?;
    let mut exported = Vec::new();
    let export = from.export(CsvExporter::from(&mut exported));
    export.perform(&operator).await?;

    let to = test_repo(&operator, &profile).await;
    let to = to.branch("main").open().perform(&operator).await?;
    let import = to.import(CsvImporter::from(Cursor::new(exported)));
    import.perform(&operator).await?;
    for branch in [&from, &to] {
        let mut terms = Parameters::new();
        for name in ["this", "a", "b"] {
            terms.insert(name.to_string(), Term::<Any>::var(name));
        }
        let predicate = serde_json::from_value(concludes.clone())?;
        let read = branch.select(ConceptQuery { predicate, terms });
        let rows = read.perform(&operator).try_vec().await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get::<Entity>("this")?, alice);
        assert_eq!(rows[0].get::<String>("a")?, "a");
        assert_eq!(rows[0].get::<String>("b")?, "b");
    }
    Ok(())
}

/// Any other row under the reserved namespace refuses the import, as before,
/// and nothing of the file is written.
#[dialog_common::test]
async fn it_refuses_a_file_that_claims_a_delegation() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let csv = "the,of,as,is,cause\nnote/body,note:1,text,first,\n\
               dialog.ucan/audience,note:2,text,somebody,\n";
    let import = branch.import(CsvImporter::from(Cursor::new(csv.as_bytes())));
    let refused = import.perform(&operator).await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::Fact(DialogCorpusError::ReservedRelation(_)))
        ),
        "{refused:?}"
    );
    assert!(branch.revision().is_none());
    Ok(())
}
