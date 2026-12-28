//! What [`Branch::export`] wrote is taken by [`Branch::import`], of the same
//! space or another.

use anyhow::Result;
use dialog_corpus::history::REVISION_ATTRIBUTE;
use dialog_corpus::{DialogCorpusError, Fact, Instruction, Pick, Value};
use dialog_csv::{CsvExporter, CsvImporter};
use futures_util::stream;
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
    let long = "a".repeat(1_000);
    for (of, text) in [("note:1", "first"), ("note:2", "second"), ("note:3", &long)] {
        let written = Instruction::Assert(note(of, text)?, Pick::Last);
        let commit = branch.commit(stream::iter([written]));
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
    assert_eq!(rows(&again, false)?, rows(&exported, false)?);
    assert_eq!(rows(&exported, false)?.len(), 3);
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
