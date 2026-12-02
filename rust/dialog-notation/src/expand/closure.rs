//! The closure of a definition's equalities.

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::closed;
    use crate::parse;

    fn tree(text: &str) -> crate::syntax::Syntax {
        parse(text).unwrap().remove(0)
    }

    /// Closing a closed definition changes nothing.
    #[test]
    fn it_closes_a_closed_definition_to_itself() {
        let head = tree("(thing/label ?x is: ?n display: ?d)");
        let body = [
            tree("(xyz.thing/size of: ?x is: ?n as: :integer cardinality: :one)"),
            tree("(== ?d is: ?e)"),
            tree("(== ?e is: :tui)"),
            tree("(== ?m is: ?n)"),
            tree("(< ?m : 10)"),
            tree("(unless (== ?n is: 4))"),
        ];
        let none = BTreeSet::new();
        let (once_head, once_body) = closed(&head, &body, &none).unwrap();
        assert_eq!(
            once_head.to_string(),
            "(thing/label ?x is: ?n display: :tui)"
        );
        let (twice_head, twice_body) = closed(&once_head, &once_body, &none).unwrap();
        assert_eq!(twice_head, once_head);
        assert_eq!(twice_body, once_body);
    }
}
