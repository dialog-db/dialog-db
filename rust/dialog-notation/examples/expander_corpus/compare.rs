//! How two results are compared: what the old expander gives and what the
//! driver gives of one form, both as forms.
//!
//! Nothing here names an expander, so both runners use it.

use std::collections::BTreeSet;

use anyhow::{Context, Result};
use dialog_notation::{Syntax, read};

/// What a form comes to: its core forms and claims, or why it is refused.
pub type Outcome = Result<Vec<Syntax>, String>;

/// The forms `text` writes.
pub fn forms(text: &str) -> Result<Vec<Syntax>> {
    read(text)?
        .iter()
        .map(|tree| Ok(Syntax::try_from(tree)?))
        .collect()
}

/// The one form `text` writes.
pub fn form(text: &str) -> Result<Syntax> {
    let mut forms = forms(text)?;
    anyhow::ensure!(forms.len() == 1, "{text}: {} forms", forms.len());
    forms.pop().context("a form")
}

/// `text` with every variable an expansion made its own spelled one way.
///
/// The old expander prints one `?x[0]`, the number telling uses apart,
/// and the driver `?x-3ec40e43f933`. Both are written `?x_own`, or
/// `?x_own2` for the second a form holds under one name, in the order
/// they stand. Text in quotes is left alone.
pub fn settled(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut met: Vec<(String, String)> = Vec::new();
    let mut rest = text;
    let mut quoted = false;
    while let Some(next) = rest.chars().next() {
        if quoted && next == '\\' {
            let taken: String = rest.chars().take(2).collect();
            rest = &rest[taken.len()..];
            out.push_str(&taken);
            continue;
        }
        if next == '"' {
            quoted = !quoted;
        }
        if quoted || next != '?' {
            out.push(next);
            rest = &rest[next.len_utf8()..];
            continue;
        }
        let end = rest
            .find(|c: char| c.is_whitespace() || "(){}\",".contains(c))
            .unwrap_or(rest.len());
        // A bracket that closes a list around the variable is not of it.
        let mut word = &rest[..end];
        while word.ends_with(']') && word.matches(']').count() > word.matches('[').count() {
            word = &word[..word.len() - 1];
        }
        rest = &rest[word.len()..];
        match own(word) {
            None => out.push_str(word),
            Some(name) => {
                let at = met.iter().position(|(_, whole)| whole == word);
                let at = at.unwrap_or_else(|| {
                    met.push((name.to_string(), word.to_string()));
                    met.len() - 1
                });
                let nth = met[..=at].iter().filter(|(held, _)| held == name).count();
                out.push_str(name);
                out.push_str("_own");
                if nth > 1 {
                    out.push_str(&nth.to_string());
                }
            }
        }
    }
    out
}

/// The name an author wrote for the variable `word` is, where it is one
/// an expansion made its own.
fn own(word: &str) -> Option<&str> {
    if let Some((name, tag)) = word.split_once('[') {
        return tag.ends_with(']').then_some(name);
    }
    let (name, digits) = word.rsplit_once('-')?;
    (digits.len() == 12 && digits.chars().all(|c| c.is_ascii_hexdigit())).then_some(name)
}

/// What `form` is compared by: the reference of the value it is, which
/// does not depend on the order a set is written in.
///
/// Left out are a set with nothing in it, which one side writes and the
/// other does not, and `:name`, which is said about a rule and is no
/// part of it (#1481).
fn identity(form: &Syntax) -> Result<String> {
    let mut read = self::form(&settled(&form.to_string()))?;
    let empty = self::form("#{}")?;
    if let Some(operand) = read.operand_mut() {
        operand
            .terms
            .retain(|key, term| *term != empty && key != "name");
    }
    Ok(read.entity()?.to_string())
}

/// Whether two results are one: the same forms, in whatever order.
pub fn alike(one: &[Syntax], other: &[Syntax]) -> Result<bool> {
    let told = |forms: &[Syntax]| forms.iter().map(identity).collect::<Result<BTreeSet<_>>>();
    Ok(told(one)? == told(other)?)
}

/// The results the old expander gave, as `expected.txt` keeps them:
/// `# macro / case`, then a form a line, or `! why` where the form is
/// refused.
pub fn expected(text: &str) -> Result<Vec<(String, Outcome)>> {
    let mut read: Vec<(String, Outcome)> = Vec::new();
    for line in text.lines().filter(|line| !line.is_empty()) {
        if let Some(name) = line.strip_prefix("# ") {
            read.push((name.to_string(), Ok(Vec::new())));
        } else if !line.starts_with(';') {
            let (_, outcome) = read.last_mut().context("a result before any case")?;
            match (line.strip_prefix("! "), outcome) {
                (Some(why), outcome) => *outcome = Err(why.to_string()),
                (None, Ok(given)) => given.push(form(line)?),
                (None, Err(why)) => anyhow::bail!("{line} after a refusal, {why}"),
            }
        }
    }
    Ok(read)
}
