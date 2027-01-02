//! The relations the notation names for itself, under `dialog.n`, by
//! whether a stored rule may conclude them.
//!
//! The notation keeps two families of its own relations as any rule's
//! conclusions are kept: a concept's derived fields, `dialog.n.c.<hash>`,
//! and a fold's count, `dialog.n.f.<hash>`, each concluded by a rule it
//! stores on the branch. Every other relation under `dialog.n` is laid:
//! concluded only by a rule laid over one query or on a session overlay
//! (a select's report, `dialog.n.report.q<site>`, a select's head fold,
//! `dialog.n.h.<hash>`), or not concluded by a
//! rule at all (what the notation writes on the overlay, the words of its
//! expansions). A stored rule concluding one of those would change what
//! the notation's own answers say, so it is no rule there: the repository
//! refuses one a commit writes and sets aside one a peer stored
//! ([`is_laid_only`]). The notation checks that every family it names is
//! one of these ([`STORED`], [`LAID`]).

pub mod fold;

/// The namespace the notation names its own relations under. Every name
/// the notation gives a relation of its own is one of the constants
/// below: the notation spells none of its own.
pub const NAMESPACE: &str = "dialog.n";

/// The prefix of a concept's derived field's domain,
/// `dialog.n.c.<hash>/<field>`: a family a stored rule concludes.
pub const DERIVED: &str = "dialog.n.c";

/// The prefix of a derived field as the analyzer names it in the trees
/// it gives, `dialog.n.c/list/count-open`: by what was written, under a
/// name no document can write. No relation is stored under it.
pub const DERIVED_READ: &str = "dialog.n.c/";

/// The prefix of the domain of a fold's count,
/// `dialog.n.f.<hash>/count`: a family a stored rule concludes.
pub const FOLDED: &str = "dialog.n.f";

/// The prefix of the domain of what a step of a rule that gathers
/// concludes, `dialog.n.g.<hash>/count`. No rule is stored under it: the
/// step is worked out of the rule that gathers
/// ([`DeductiveRule::steps`](crate::DeductiveRule::steps)).
pub const GATHERED: &str = "dialog.n.g";

/// Whether `relation` is one a step of a rule that gathers concludes.
pub fn is_gathered(relation: &str) -> bool {
    relation
        .strip_prefix(GATHERED)
        .is_some_and(|rest| rest.starts_with('.') && rest.contains('/'))
}

/// The prefix of the domain of a select's head fold,
/// `dialog.n.h.<hash>/max`: the rows the select's premises bind, which
/// it elects among by its head's `max` or `min`. Laid over its query, so
/// it answers what the laid rule derives and no stored fact.
pub const HEAD_FOLDED: &str = "dialog.n.h";

/// The prefix of the domain of what a query concludes, `(query (deduce FACT)
/// premise…)`: a rule tried once, `dialog.n.q.<hash>/is-0`. Laid over its
/// query, so it answers what the query's own rule derives and no stored fact.
pub const QUERIED: &str = "dialog.n.q";

/// The namespace of the relations a select's report derives, each named
/// by a hash of its site, `dialog.n.report.q<site>`: laid over its query.
pub const REPORTED: &str = "dialog.n.report.q";

/// The relation a select's row is reported in (a select of several
/// relations, a retired query's conditions): laid over its query.
pub const ROW: &str = "dialog.n.query.row";

/// The relation a write that runs once reads what it writes from: laid
/// over its query.
pub const ONCE_WRITE: &str = "dialog.n.once.write";

/// The relation a view layer's rows are reported in: laid over its
/// query.
pub const VIEW_LAYER: &str = "dialog.n.view.layer";

/// The domain of the facts `Live` writes on the session overlay, of the
/// rules it lays there: never concluded by a rule.
pub const LIVE: &str = "dialog.n.live";

/// The relation a selection or a view holding a rule on the overlay is
/// written in ([`LIVE`]).
pub const LIVE_HOLDER: &str = "dialog.n.live/holder";

/// The relation that says the notation laid a rule on the overlay
/// ([`LIVE`]).
pub const LIVE_LAID: &str = "dialog.n.live/laid";

/// The relation that says which site a rule the notation laid derives a
/// report relation for ([`LIVE`]).
pub const LIVE_DERIVES: &str = "dialog.n.live/derives";

/// The primitive head a stored rule's retraction expands to: a word of an
/// expansion, no relation.
pub const UNRULED: &str = "dialog.n.unrule";

/// What a step that gave several forms holds them in: a word of an
/// expansion, no relation.
pub const SEVERAL: &str = "dialog.n.several";

/// The retired `(all …)`'s word: a word of an expansion, no relation.
pub const ALL: &str = "dialog.n.all";

/// The families of the notation's relations a stored rule concludes: a
/// concept's derived fields ([`DERIVED`]) and a fold's count
/// ([`FOLDED`]). A relation of one is `<family>.<hash>/<name>`.
pub const STORED: &[&str] = &[DERIVED, FOLDED];

/// The families of the notation's relations no stored rule concludes: a
/// select's report, row and head fold, what a query concludes, what a write that runs once reads, a view
/// layer's rows, what `Live` writes on the session overlay, and the words
/// of its expansions. A family not in [`STORED`] is laid whether listed
/// here or not.
pub const LAID: &[&str] = &[
    REPORTED,
    ROW,
    HEAD_FOLDED,
    QUERIED,
    ONCE_WRITE,
    VIEW_LAYER,
    LIVE,
    UNRULED,
    SEVERAL,
    ALL,
];

/// Whether `attribute`, a relation as `domain/name`, is one of the
/// notation's own: its domain is [`NAMESPACE`] or under it. What such a
/// relation answers is derived, by a rule the notation stores or lays,
/// so no fact stored under one says anything: a commit refuses one, and
/// a read leaves out one a peer wrote.
pub fn is_own(attribute: &str) -> bool {
    attribute
        .strip_prefix(NAMESPACE)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.') || rest.starts_with('/'))
}

/// Whether `attribute`, a relation as `domain/name`, is one of the
/// notation's that no stored rule may conclude: its domain is
/// [`NAMESPACE`] or under it, and of no family in [`STORED`].
pub fn is_laid_only(attribute: &str) -> bool {
    if !is_own(attribute) {
        return false;
    }
    let domain = attribute
        .split_once('/')
        .map_or(attribute, |(domain, _)| domain);
    !STORED.iter().any(|stored| {
        domain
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
            "dialog.n.h.abc/max",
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
            assert!(family.starts_with(NAMESPACE), "{family}");
            assert!(is_laid_only(&format!("{family}/x")), "{family}");
        }
        for name in [LIVE_HOLDER, LIVE_LAID, LIVE_DERIVES, DERIVED_READ] {
            assert!(is_laid_only(name), "{name}");
        }
        for family in STORED {
            assert!(!is_laid_only(&format!("{family}.abc/x")), "{family}");
        }
    }
}
