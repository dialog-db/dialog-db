//! Every way a pattern matches a tree: one, or none.
//!
//! A rule the engine evaluates reads how a form fits a pattern as
//! facts, a row for each way. A pattern has one way to fit a tree or
//! none, a set pattern among them: it parts a set, each member in the
//! one part it fits most specifically ([`super::parts`]), and neither
//! the order its parts are written in nor the order of the members has
//! a say. So [`every`] gives what [`matches_in`] gives, as the ways a
//! caller reads, and says where the search gave up for want of budget.
//!
//! One row for each member of a run is what a rule asks of the list the
//! run's variable holds (`collection/member`), not of the pattern.

use super::{Bindings, Order, exhausted, matches_in};
use crate::syntax::Syntax;

/// Why a search gave up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GaveUp {
    /// The budget of the bounded run it was in ran out.
    Budget,
}

/// Every way `pattern` matches `tree`: the one way [`matches_in`]
/// finds, or none. `order` is the order a run's variable holds the
/// members of a set in. `Err` where the search gave up.
pub fn every<'t>(
    tree: &'t Syntax,
    pattern: &Syntax,
    order: Order,
) -> Result<Vec<Bindings<'t>>, GaveUp> {
    match matches_in(tree, pattern, Bindings::new(), order) {
        Some(way) => Ok(vec![way]),
        None if exhausted() => Err(GaveUp::Budget),
        None => Ok(Vec::new()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pattern::{Binding, bounded};

    /// The tree `text` reads as after a backtick, as a pattern of a
    /// rule about syntax is read: `...` and the form after it one node.
    fn tree(text: &str) -> Syntax {
        let forms = crate::read(&format!("`{text}")).expect("text that reads");
        let held = Syntax::try_from(forms.first().expect("one form")).expect("a tree");
        held.operand().expect("a backtick's form").items[0].clone()
    }

    /// Each way `pattern` matches `form`, as what the variables `names`
    /// took, printed.
    fn found(form: &str, pattern: &str, names: &[&str]) -> Result<Vec<Vec<String>>, GaveUp> {
        let form = tree(form);
        let ways = every(&form, &tree(pattern), Order::Ranked)?;
        Ok(ways
            .iter()
            .map(|way| {
                names
                    .iter()
                    .map(|name| match way.get(*name) {
                        Some(Binding::One(tree)) => tree.to_string(),
                        Some(Binding::Many(trees)) => format!(
                            "[{}]",
                            trees
                                .iter()
                                .map(ToString::to_string)
                                .collect::<Vec<_>>()
                                .join(" ")
                        ),
                        Some(Binding::Row(rows)) => format!("{} rows", rows.len()),
                        None => "-".to_string(),
                    })
                    .collect()
            })
            .collect())
    }

    /// Every order of `items`.
    fn orders<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
        if items.len() <= 1 {
            return vec![items.to_vec()];
        }
        let mut all = Vec::new();
        for at in 0..items.len() {
            let mut others = items.to_vec();
            let first = others.remove(at);
            for mut order in orders(&others) {
                order.insert(0, first.clone());
                all.push(order);
            }
        }
        all
    }

    /// What `pattern` binds of `form`, with the parts of the set
    /// pattern and the members of the set each written in every order:
    /// the one answer, or a panic where two orders differ.
    fn in_every_order(members: &[&str], parts: &[&str], names: &[&str]) -> Vec<Vec<String>> {
        let mut answers: Vec<Vec<Vec<String>>> = Vec::new();
        for members in orders(members) {
            for parts in orders(parts) {
                let form = format!("(app/do #{{{}}})", members.join(" "));
                let pattern = format!("(app/do #{{{}}})", parts.join(" "));
                answers.push(found(&form, &pattern, names).expect("no giving up"));
            }
        }
        let first = answers[0].clone();
        for answer in &answers {
            assert_eq!(answer, &first, "{members:?} by {parts:?}");
        }
        first
    }

    #[dialog_common::test]
    fn a_pattern_matches_in_the_one_way_the_matcher_finds() {
        for (form, pattern) in [
            ("(app/a 1 2 3)", "(app/a ?x ... ?rest)"),
            ("(app/a 1 2 3)", "(app/a ?x)"),
            ("(app/a {:k 1 :j 2})", "(app/a {:k ?k ... ?others})"),
            ("(app/a #{1 2 3})", "(app/a #{... ?all})"),
            ("(app/a #{1})", "(app/a #{?one})"),
            ("(app/a (item 1) (item 2))", "(app/a ... (item ?x))"),
            (
                "(app/a #{(assert 1) (retract 2) (assert 3)})",
                "(app/a #{... (assert ?fact) ... ?others})",
            ),
        ] {
            let form = tree(form);
            let first = matches_in(&form, &tree(pattern), Bindings::new(), Order::Ranked);
            let all = every(&form, &tree(pattern), Order::Ranked).expect("no giving up");
            assert_eq!(all, first.into_iter().collect::<Vec<_>>(), "{pattern}");
        }
    }

    /// A member is in one part only, the most specific it fits: the
    /// asserts are in the run of asserts, and the run of every pair
    /// holds the others. Written in any order, over members in any
    /// order, it is the one way.
    #[dialog_common::test]
    fn a_set_is_parted_the_same_in_every_order() {
        let members = ["(assert 1)", "(retract 2)", "(assert 3)", "(derive 4)"];
        assert_eq!(
            in_every_order(
                &members,
                &["... (assert ?a)", "... (?op ?x)"],
                &["a", "op", "x"]
            ),
            [["[1 3]", "[derive retract]", "[4 2]"]]
        );
        // With every other member let through, by a blank or by a
        // variable that holds them.
        let loose = ["(assert 1)", "(retract 2)", "(assert 3)", "loose"];
        assert_eq!(
            in_every_order(
                &loose,
                &["... (assert ?a)", "... (?op ?x)", "... _"],
                &["a", "op", "x"]
            ),
            [["[1 3]", "[retract]", "[2]"]]
        );
        assert_eq!(
            in_every_order(
                &loose,
                &["... (assert ?a)", "... (?op ?x)", "... ?other"],
                &["a", "op", "x", "other"]
            ),
            [["[1 3]", "[retract]", "[2]", "[loose]"]]
        );
        // Closed: a member no part holds is no match.
        assert!(in_every_order(&loose, &["... (assert ?a)", "... (?op ?x)"], &["a"]).is_empty());
    }

    /// A part written alone holds exactly one member: `#{?m}` is a set
    /// of one, `#{}` the empty set, and a part that fits two members
    /// of a set does not match it.
    #[dialog_common::test]
    fn a_part_written_alone_holds_exactly_one_member() {
        let ways = |form: &str, pattern: &str, names: &[&str]| {
            found(form, pattern, names).expect("no giving up")
        };
        assert_eq!(ways("(app/a #{})", "(app/a #{})", &[]).len(), 1);
        assert_eq!(ways("(app/a #{1})", "(app/a #{})", &[]).len(), 0);
        assert_eq!(ways("(app/a #{})", "(app/a #{?m})", &["m"]).len(), 0);
        assert_eq!(ways("(app/a #{1})", "(app/a #{?m})", &["m"]), [["1"]]);
        assert_eq!(ways("(app/a #{1 2})", "(app/a #{?m})", &["m"]).len(), 0);

        assert_eq!(
            in_every_order(&["(item 1)"], &["(item ?a)"], &["a"]),
            [["1"]]
        );
        assert!(in_every_order(&["(item 1)", "(item 2)"], &["(item ?a)"], &["a"]).is_empty());
        assert_eq!(
            in_every_order(
                &["(item 1)", "(other 2)"],
                &["(item ?a)", "(other ?b)"],
                &["a", "b"]
            ),
            [["1", "2"]]
        );
        assert!(
            in_every_order(
                &["(item 1)", "(other 2)", "(other 3)"],
                &["(item ?a)", "(other ?b)"],
                &["a", "b"]
            )
            .is_empty()
        );
        // Beside a run of everything else the part still holds one:
        // a set of two asserts has no one assert.
        assert_eq!(
            in_every_order(
                &["(assert 1)", "(retract 2)"],
                &["(assert ?fact)", "... ?others"],
                &["fact", "others"]
            ),
            [["1", "[(retract 2)]"]]
        );
        assert!(
            in_every_order(
                &["(assert 1)", "(retract 2)", "(assert 3)"],
                &["(assert ?fact)", "... ?others"],
                &["fact"]
            )
            .is_empty()
        );
    }

    /// What is bound already is compared after the set is parted, and
    /// one variable is one value: it never moves a member to another
    /// part.
    #[dialog_common::test]
    fn what_is_bound_moves_no_member() {
        let ways = |form: &str, pattern: &str, names: &[&str]| {
            found(form, pattern, names).expect("no giving up")
        };
        assert_eq!(
            ways(
                "(app/a 1 #{(item 1) (other 2)})",
                "(app/a ?a #{(item ?a) (other ?b)})",
                &["a", "b"]
            ),
            [["1", "2"]]
        );
        assert!(
            ways(
                "(app/a 2 #{(item 1) (other 2)})",
                "(app/a ?a #{(item ?a) (other ?b)})",
                &["a"]
            )
            .is_empty()
        );
        assert!(
            ways(
                "(app/a #{(item 1) (other 2)})",
                "(app/a #{(item ?a) (other ?a)})",
                &["a"]
            )
            .is_empty()
        );
    }

    /// A set pattern two of whose parts can hold one member, with
    /// neither the more specific, matches nothing: it is refused where
    /// a rule is defined.
    #[dialog_common::test]
    fn a_set_pattern_that_is_refused_matches_nothing() {
        for pattern in [
            "(app/a #{?first ... ?rest})",
            "(app/a #{?p ?q})",
            "(app/a #{(k ?a) ... (k ?b)})",
        ] {
            let ways = found("(app/a #{(k 1) (k 2)})", pattern, &[]).expect("no giving up");
            assert!(ways.is_empty(), "{pattern}: {ways:?}");
        }
    }

    #[dialog_common::test]
    fn a_budget_spent_is_giving_up() {
        let (found, _) = bounded(64, 0, || {
            found(
                "(app/a #{1 2 3 4 5 6 7 8 9 10 11 12})",
                "(app/a #{... (k ?a) ... ?r})",
                &["a"],
            )
        });
        assert!(matches!(found, Err(GaveUp::Budget)), "{found:?}");
    }
}
