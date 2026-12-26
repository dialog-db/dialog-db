//! Whether a tree is known to be kept as a value, told by walking it.
//!
//! The driver holds each form as a tree, and a form is refused where its
//! tree is kept as no value ([`Syntax::value`]). Writing every form as a
//! value to find that out costs more than everything else the driver
//! does with it, so [`valid`] walks the tree for what makes a tree no
//! value, and only a tree it cannot vouch for is written.
//!
//! Nothing here matches a pattern or fills a template: a form is read by
//! the notation's matcher ([`crate::pattern::every`]) and a template is
//! filled by the notation's filling ([`crate::pattern::fill_in`]).
//! [`alike`] says whether two trees are kept as one value, which is how
//! a set says a member twice; it is not what the matcher compares by.

use dialog_corpus::Value;

use crate::syntax::Syntax;
use crate::{data, select};

/// Whether two constants are one value. Every number is kept in one
/// band, so two numbers of different kinds are told by what they are
/// kept as.
fn same_constant(a: &Value, b: &Value) -> bool {
    let number = |value: &Value| {
        matches!(
            value,
            Value::UnsignedInt(_) | Value::SignedInt(_) | Value::Float(_) | Value::Decimal(_)
        )
    };
    if a == b {
        return true;
    }
    if number(a) && number(b) {
        let kept = |value: &Value| Syntax::Constant(value.clone()).value().ok();
        return matches!((kept(a), kept(b)), (Some(a), Some(b)) if a == b);
    }
    false
}

fn same_entries(a: &[(Syntax, Syntax)], b: &[(Syntax, Syntax)]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut used = vec![false; b.len()];
    a.iter().all(|(key, value)| {
        let found = b
            .iter()
            .enumerate()
            .position(|(at, (other, held))| !used[at] && alike(key, other) && alike(value, held));
        match found {
            Some(at) => {
                used[at] = true;
                true
            }
            None => false,
        }
    })
}

/// Whether two trees are kept as one value: the same but for the order
/// a set's members and a struct's entries were written in.
pub(super) fn alike(a: &Syntax, b: &Syntax) -> bool {
    match (a, b) {
        (Syntax::Application(operator, operand), Syntax::Application(other, held)) => {
            alike(operator, other)
                && operand.items.len() == held.items.len()
                && operand.terms.len() == held.terms.len()
                && operand
                    .items
                    .iter()
                    .zip(&held.items)
                    .all(|(a, b)| alike(a, b))
                && operand
                    .terms
                    .iter()
                    .zip(&held.terms)
                    .all(|(a, b)| a.0 == b.0 && alike(a.1, b.1))
        }
        (Syntax::Variable(a), Syntax::Variable(b)) => a == b,
        (Syntax::Blank, Syntax::Blank) => true,
        (Syntax::Constant(a), Syntax::Constant(b)) => same_constant(a, b),
        (Syntax::Reference(a), Syntax::Reference(b)) => a == b,
        (Syntax::Map(a), Syntax::Map(b)) => same_entries(a, b),
        (Syntax::Tuple(a), Syntax::Tuple(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| alike(a, b))
        }
        _ => false,
    }
}

/// How deep a tree may nest and still be known to be kept: a node is a
/// few composites deep, and a composite nests no deeper than
/// [`MAX_DEPTH`](dialog_corpus::MAX_DEPTH).
const DEEP: usize = 24;

/// Whether `tree` is known to be kept as a value ([`Syntax::value`]
/// gives one): every name is one a symbol keeps, no struct says a key
/// twice and no set a member twice, and it nests no deeper than
/// [`DEEP`]. A tree this does not know to be kept may still be: it is
/// for [`Syntax::value`] to say, with the refusal that names what is
/// wrong.
pub(super) fn valid(tree: &Syntax) -> bool {
    fn known(tree: &Syntax, depth: usize) -> bool {
        if depth > DEEP {
            return false;
        }
        match tree {
            Syntax::Variable(_) | Syntax::Blank => true,
            Syntax::Reference(name) => data::symbol(name).is_ok(),
            Syntax::Constant(value) => match value {
                Value::Composite(_) => false,
                Value::Float(float) => !float.is_nan(),
                _ => true,
            },
            Syntax::Application(operator, operand) => {
                known(operator, depth + 1)
                    && operand
                        .items
                        .iter()
                        .chain(operand.terms.values())
                        .all(|part| known(part, depth + 1))
            }
            Syntax::Said(..) => false,
            Syntax::Tuple(items) => items.iter().all(|item| known(item, depth + 1)),
            Syntax::Map(entries) => {
                entries
                    .iter()
                    .all(|(key, value)| known(key, depth + 1) && known(value, depth + 1))
                    && {
                        let set = select::is_set(tree);
                        !entries.iter().enumerate().any(|(at, (key, value))| {
                            entries[..at].iter().any(|(other, held)| {
                                alike(key, other) && (!set || alike(value, held))
                            })
                        })
                    }
            }
        }
    }
    known(tree, 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tree(text: &str) -> Syntax {
        Syntax::try_from(&crate::read(text).unwrap()[0]).unwrap()
    }

    #[test]
    fn trees_are_alike_where_their_values_are_one() {
        let pairs = [
            ("#{(a 1) (b 2)}", "#{(b 2) (a 1)}"),
            ("(f {:x 1 :y #{2 3}})", "(f {:y #{3 2} :x 1})"),
            ("[1 #{a b}]", "[1 #{b a}]"),
            ("#{1 2}", "#{1 3}"),
            ("[1 2]", "[2 1]"),
            ("(f 1)", "(f 1 2)"),
            ("(f ?x)", "(f ?y)"),
            ("#{}", "#{1}"),
        ];
        for (a, b) in pairs {
            let (a, b) = (tree(a), tree(b));
            assert_eq!(
                alike(&a, &b),
                a.value().unwrap() == b.value().unwrap(),
                "{a} and {b}"
            );
        }
    }

    #[test]
    fn a_tree_known_to_be_kept_is_kept() {
        for text in [
            "(app/do {:effect #{(assert (?i :a 1))} :when #{(?i :b \"t\") (?i :c 1.5)}})",
            "[1 2 #{} {:a 1 :b 2}]",
        ] {
            let tree = tree(text);
            assert!(valid(&tree), "{text}");
            assert!(tree.value().is_ok(), "{text}");
        }
        // A member twice, a key twice and a name too long are for the
        // value to refuse.
        let twice = crate::phase::set(vec![tree("(a 1)"), tree("(a 1)")]);
        assert!(!valid(&twice));
        assert!(twice.value().is_err());
        let again = crate::phase::set(vec![tree("#{1 2}"), tree("#{2 1}")]);
        assert!(!valid(&again));
        assert!(again.value().is_err());
        let key = Syntax::Map(vec![
            (Syntax::Reference("a".into()), tree("1")),
            (Syntax::Reference("a".into()), tree("2")),
        ]);
        assert!(!valid(&key));
        assert!(key.value().is_err());
        let long = Syntax::Reference("x".repeat(400));
        assert!(!valid(&long));
        assert!(long.value().is_err());
    }
}
