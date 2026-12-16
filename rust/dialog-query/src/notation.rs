//! The relations the notation names for itself, under `dialog.n`, by
//! whether a stored rule may conclude them.
//!
//! The notation keeps two families of its own relations as any rule's
//! conclusions are kept: a concept's derived fields, `dialog.n.c.<hash>`,
//! and a fold's count, `dialog.n.f.<hash>`, each concluded by a rule it
//! stores on the branch. Every other relation under `dialog.n` is laid:
//! concluded only by a rule laid over one query or on a session overlay
//! (a select's report, `dialog.n.report.q<site>`), or not concluded by a
//! rule at all (what the notation writes on the overlay, the words of its
//! expansions). A stored rule concluding one of those would change what
//! the notation's own answers say, so it is no rule there: the repository
//! refuses one a commit writes and sets aside one a peer stored
//! ([`is_laid_only`]). The notation checks that every family it names is
//! one of these ([`STORED`], [`LAID`]).

/// The namespace the notation names its own relations under.
pub const NAMESPACE: &str = "dialog.n";

/// The families of the notation's relations a stored rule concludes:
/// `c`, a concept's derived fields, and `f`, a fold's count. A relation
/// of one is `dialog.n.<family>.<hash>/<name>`.
pub const STORED: &[&str] = &["c", "f"];

/// The families of the notation's relations no stored rule concludes, as
/// the notation names them, each under [`NAMESPACE`]: a select's report
/// (`report.q<site>`) and row (`query.row`), what a write that runs once
/// reads (`once.write`), a view layer's rows (`view.layer`), what `Live`
/// writes on the session overlay (`live/…`), and the words of its
/// expansions (`unrule`, `several`, `all`). A family not in [`STORED`] is
/// laid whether listed here or not: the list says what the notation
/// names today, and is checked against it.
pub const LAID: &[&str] = &[
    "report.q",
    "query.row",
    "once.write",
    "view.layer",
    "live",
    "unrule",
    "several",
    "all",
];

/// Whether `attribute`, a relation as `domain/name`, is one of the
/// notation's that no stored rule may conclude: its domain is
/// [`NAMESPACE`] or under it, and of no family in [`STORED`].
pub fn is_laid_only(attribute: &str) -> bool {
    let domain = attribute
        .split_once('/')
        .map_or(attribute, |(domain, _)| domain);
    let Some(rest) = domain.strip_prefix(NAMESPACE) else {
        return false;
    };
    let Some(family) = (match rest {
        "" => Some(""),
        rest => rest.strip_prefix('.'),
    }) else {
        return false;
    };
    !STORED.iter().any(|stored| {
        family
            .strip_prefix(stored)
            .is_some_and(|hash| hash.starts_with('.'))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[dialog_common::test]
    fn it_tells_the_notations_laid_relations_from_its_stored_ones() {
        for laid in [
            "dialog.n.report.qe4f4398bcd3a/c1",
            "dialog.n.query.row/r0",
            "dialog.n.once.write/is",
            "dialog.n.view.layer/row",
            "dialog.n.live/holder",
            "dialog.n.live/laid",
            "dialog.n.unrule/x",
            "dialog.n/x",
            "dialog.n.c/list/label",
            "dialog.n.cx.abc/y",
            "dialog.n.anything.new/y",
        ] {
            assert!(is_laid_only(laid), "{laid}");
        }
        for not in [
            "dialog.n.c.b75rl5thnpsb33q6hfu35xk5sa/rank",
            "dialog.n.f.abc/count",
            "dialog.rule/invalid",
            "dialog.nx/y",
            "xyz.t/name",
            "dialog/position",
        ] {
            assert!(!is_laid_only(not), "{not}");
        }
        for family in LAID {
            assert!(!STORED.contains(family), "{family}");
            assert!(is_laid_only(&format!("{NAMESPACE}.{family}/x")), "{family}");
        }
    }
}
