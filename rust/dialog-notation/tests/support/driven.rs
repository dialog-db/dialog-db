//! Rules about syntax read and used by the driver
//! (`dialog_notation::syntax_rules`), with no branch: what the tests
//! about what a form comes to share.

use anyhow::{Context as _, Result};
use dialog_notation::phase::{Core, Member, Words};
use dialog_notation::syntax_rules::{Expanded, Rules, StoredRules};
use dialog_notation::{Analyzer, Checked, Error, Syntax};
use dialog_peer::helpers::test_session_with_peer;

/// `text` read as one form.
#[allow(dead_code)]
pub fn one(text: &str) -> Syntax {
    dialog_notation::parse(text)
        .expect("reads")
        .into_iter()
        .next()
        .expect("one form")
}

/// `text` checked by `analyzer` with the rules about syntax it defines,
/// on a branch that stores none.
#[allow(dead_code)]
pub async fn check(analyzer: &Analyzer, text: &str) -> Result<Checked> {
    let (operator, _profile) = test_session_with_peer().await;
    Ok(dialog_notation::check(analyzer, StoredRules::None, text, &operator).await?)
}

/// `text` checked form by form, as [`check`] checks it whole.
#[allow(dead_code)]
pub async fn check_forms(analyzer: &Analyzer, text: &str) -> Result<Checked> {
    let (operator, _profile) = test_session_with_peer().await;
    Ok(dialog_notation::check_forms(analyzer, StoredRules::None, text, &operator).await?)
}

/// What the rules `written` make of `form`, or why it is refused.
#[allow(dead_code)]
pub async fn expanded(written: &[&str], form: &str) -> Result<Result<Expanded, Error>> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = Rules::read(&written.join("\n"))?;
    let mut expanded = rules.expand(&[one(form)], &operator).await?;
    Ok(expanded.remove(0))
}

/// The one core form `form` comes to by the rules `written` and then by
/// Dialog's own words, which are not rules.
#[allow(dead_code)]
pub async fn core(written: &[&str], form: &str) -> Result<Core> {
    let expanded = expanded(written, form).await??;
    let [made] = expanded.forms.as_slice() else {
        anyhow::bail!("{form} came to {} forms", expanded.forms.len());
    };
    Words::new()
        .expand(made)
        .map_err(|(_, error)| error)?
        .with_context(|| format!("{made} is no core form"))
}

/// The members of a core form's set, as written.
#[allow(dead_code)]
pub fn shown(members: &[Member]) -> Vec<String> {
    members
        .iter()
        .map(|member| member.form.to_string())
        .collect()
}

/// Why the rules `written` are refused where they are read.
#[allow(dead_code)]
pub fn refused(written: &str) -> String {
    match Rules::read(written) {
        Err(error) => error.to_string(),
        Ok(_) => panic!("{written} is not refused"),
    }
}
