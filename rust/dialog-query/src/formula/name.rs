//! The names of formulas, in the three places one is written.
//!
//! A name with no slash is short for the same name under `dialog/`. An author
//! writes `math-sum`, or `dialog/math-sum`, which says the same. A
//! [`Definition`](crate::definition::Definition) holds the full name. The
//! engine's own spelling, `math/sum`, is what `assert` holds in the JSON form
//! of a premise and in the rules a release before this one stored.
//!
//! | the engine's | full | short |
//! |---|---|---|
//! | `math/sum` | `dialog/math-sum` | `math-sum` |
//! | `dialog/position` | `dialog/position` | `position` |
//! | `coalesce` | `dialog/coalesce` | `coalesce` |
//!
//! The resolvers (`tree/node`) are named the same way. A formula an
//! application registered ([`registered`](super::registered)) has one name,
//! `shop/kind`, in all three places.

use super::query::FormulaQuery;
use super::registered::registered_name;
use crate::resolver::ResolverQuery;
use crate::supplied::{EXPAND, READ};
use std::sync::LazyLock;

/// What a name with no slash is short for a name under.
pub const NAMESPACE: &str = "dialog/";

/// The engine's name of a source and its fallback, which it holds as a
/// constraint.
const COALESCE: &str = "coalesce";

/// The engine's name of the partition of a list or a set, a constraint too.
const PARTITION: &str = "collection/partition";

/// Every name of the engine's, each beside its short one.
static NAMES: LazyLock<Vec<(&'static str, String)>> = LazyLock::new(|| {
    FormulaQuery::NAMES
        .iter()
        .chain(ResolverQuery::NAMES.iter())
        .chain([READ, EXPAND, COALESCE, PARTITION].iter())
        .map(|name| (*name, short_of(name)))
        .collect()
});

/// The short name of the engine's `engine`: `math-sum` of `math/sum`.
pub fn short_of(engine: &str) -> String {
    if let Some(name) = registered_name(engine) {
        return name.to_string();
    }
    short(engine).replacen('/', "-", 1)
}

/// The full name of the engine's `engine`: `dialog/math-sum` of `math/sum`.
pub fn full_of(engine: &str) -> String {
    if let Some(name) = registered_name(engine) {
        return name.to_string();
    }
    format!("{NAMESPACE}{}", short_of(engine))
}

/// `name` without the namespace it may leave out: `math-sum` of
/// `dialog/math-sum`, and of itself.
pub fn short(name: &str) -> &str {
    name.strip_prefix(NAMESPACE).unwrap_or(name)
}

/// The engine's name of what is written `name`, short or full. `None` where it
/// has nothing of the name, the engine's own spelling among them.
pub fn engine(name: &str) -> Option<&'static str> {
    let name = short(name);
    NAMES
        .iter()
        .find_map(|(engine, short)| (short == name).then_some(*engine))
        .or_else(|| registered_name(name))
}

/// The short name of what was written `name` before a formula had one:
/// `math-sum` of `math/sum`. `None` where it was the name of nothing.
pub fn renamed(name: &str) -> Option<&'static str> {
    NAMES.iter().find_map(|(engine, short)| {
        (*engine == name && !engine.starts_with(NAMESPACE) && short != name)
            .then_some(short.as_str())
    })
}

/// `message` of the engine's, with each formula it names written short.
pub fn respelled(message: &str) -> String {
    let mut said = message.to_string();
    for (engine, short) in NAMES.iter().filter(|(engine, short)| engine != short) {
        let mut from = 0;
        while let Some(at) = said[from..].find(engine).map(|at| from + at) {
            let end = at + engine.len();
            let is_part = |c: char| c.is_alphanumeric() || matches!(c, '-' | '/' | '.' | ':' | '_');
            // A sentence may end with the name, and a `:` after it says more.
            let after = said[end..].chars().next();
            let whole = !said[..at].ends_with(is_part)
                && !after.is_some_and(|c| c.is_alphanumeric() || matches!(c, '-' | '/' | '_'));
            from = match whole {
                true => {
                    said.replace_range(at..end, short);
                    at + short.len()
                }
                false => end,
            };
        }
    }
    said
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// No two of the engine's names come to one short name, none of which is
    /// under a slash, and each leads back.
    #[dialog_common::test]
    fn it_names_each_formula_once() {
        let mut seen = BTreeSet::new();
        for (engine, short) in NAMES.iter() {
            assert!(seen.insert(short), "{short} is two formulas");
            assert!(!short.contains('/'), "{short}");
            assert_eq!(super::engine(short), Some(*engine));
            assert_eq!(super::engine(&full_of(engine)), Some(*engine));
        }
    }

    #[dialog_common::test]
    fn it_takes_the_engines_spelling_for_no_name() {
        assert_eq!(engine("math-sum"), Some("math/sum"));
        assert_eq!(engine("dialog/math-sum"), Some("math/sum"));
        assert_eq!(engine("position"), Some("dialog/position"));
        assert_eq!(engine("math/sum"), None);
        assert_eq!(engine("math-add"), None);
        assert_eq!(renamed("math/sum"), Some("math-sum"));
        assert_eq!(renamed("math/add"), None);
        assert_eq!(renamed("dialog/position"), None);
        assert_eq!(renamed("coalesce"), None);
    }

    #[dialog_common::test]
    fn it_respells_whole_names_alone() {
        assert_eq!(
            respelled("math/sum: use math/floor, or `text/from`. app.math/sum math/sums :math/sum"),
            "math-sum: use math-floor, or `text-from`. app.math/sum math/sums :math/sum"
        );
    }
}
