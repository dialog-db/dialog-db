p = "rust/dialog-notation/src/view/shape.rs"
s = open(p).read()
s = s.replace("ShapeError::Shared { .. } | ShapeError::Called { .. } | ShapeError::Unrooted(_) => {",
              "ShapeError::Crossed { .. } | ShapeError::Called { .. } | ShapeError::Unrooted(_) => {")
anchor = "    /// A hole of the root that no premise of it binds.\n"
assert anchor in s
s = s.replace(anchor, """    /// A premise that joins the rows of two repeats beside each other:
    /// two of its variables are each of one of them alone.
    #[error(
        "{premise} joins the rows of two repeats beside each other: each holds its own rows, so \\
         read what joins them inside one repeat"
    )]
    Crossed {
        /// The premise.
        premise: String,
    },
""" + anchor, 1)

# Tests: replace the sibling-join acceptance with its refusal, and the
# Shared refusal with the join it now keeps; add the unkeyed example (i).
start = s.index("    #[test]\n    fn it_gives_a_premise_two_repeats_beside_each_other_read_to_each()")
end = s.index("    #[test]\n    fn it_refuses_a_repeat_no_premise_reads()")
s = s[:start] + '''    #[test]
    fn it_refuses_a_premise_that_joins_two_repeats_beside_each_other() {
        let refused = shaped(
            "{:items (... ?it key: ?i) :tags (... ?gt key: ?g)}",
            &[
                "(?b :board/name _)",
                "(?i :item/text ?it)",
                "(?g :tag/text ?gt)",
                "(?i :item/tag ?g)",
            ],
        )
        .unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Crossed { premise } if premise == "(?i :item/tag ?g)"),
            "{refused}"
        );
    }

    #[test]
    fn it_gives_each_of_two_repeats_of_the_same_rows_the_premises_of_both() {
        let shaped = shaped(
            "{:a (... ?t key: ?x) :b (... ?t key: ?x)}",
            &["(?b :board/name _)", "(?b :board/item ?x)", "(?x :item/title ?t)"],
        )
        .unwrap();
        let read = |part: usize| -> Vec<String> {
            shaped.parts[part]
                .premises
                .iter()
                .map(ToString::to_string)
                .collect()
        };
        assert_eq!(read(0), ["(?b :board/name _)"]);
        assert_eq!(read(1), ["(?b :board/item ?x)", "(?x :item/title ?t)"]);
        assert_eq!(read(2), read(1));
    }

    /// Example (i) of the design note with no `key:` anywhere: each
    /// repeat's entity is its own, found by what it shows, and its rows
    /// are told apart by its own variables, never by those of a repeat
    /// inside it.
    #[test]
    fn it_gives_out_example_i_with_no_key() {
        let shaped = shaped(
            "{:name ?bn :lists (... {:name ?ln :cards (... {:title ?ct :items (... {:text ?it :done ?id}) :tags (... {:tag ?gt})})})}",
            &[
                "(?b :board/name ?bn)",
                "(?l :list/board ?b)",
                "(?l :list/name ?ln)",
                "(?c :card/list ?l)",
                "(?c :card/title ?ct)",
                "(?i :item/card ?c)",
                "(?i :item/text ?it)",
                "(?i :item/done ?id)",
                "(?g :tag/card ?c)",
                "(?g :tag/text ?gt)",
            ],
        )
        .unwrap();
        let premises: Vec<usize> = shaped
            .parts
            .iter()
            .map(|part| part.premises.len())
            .collect();
        assert_eq!(premises, [1, 2, 2, 3, 2]);
        let identities: Vec<Vec<String>> = shaped
            .parts
            .iter()
            .map(|part| part.identity.clone())
            .collect();
        assert_eq!(
            identities,
            [
                vec!["b"],
                vec!["ln", "l"],
                vec!["ct", "c"],
                vec!["it", "id", "i"],
                vec!["gt", "g"],
            ]
        );
    }

''' + s[end:]

start = s.index("    #[test]\n    fn it_refuses_a_variable_a_repeat_and_the_premises_outside_it_join_on()")
end = s.index("    #[test]\n    fn it_refuses_a_key_that_names_no_variable()")
s = s[:start] + '''    /// A repeat joined on a variable its parent reads and does not show:
    /// the variable is the parent's, so the premise that binds it stays
    /// there, and the repeat reads it.
    #[test]
    fn it_joins_a_repeat_on_a_variable_a_row_above_it_reads() {
        let shaped = shaped(
            "{:name ?n :items (... ?it key: ?i)}",
            &[
                "(?b :board/owner ?o)",
                "(?o :user/name ?n)",
                "(?i :item/owner ?o)",
                "(?i :item/text ?it)",
            ],
        )
        .unwrap();
        let read = |part: usize| -> Vec<String> {
            shaped.parts[part]
                .premises
                .iter()
                .map(ToString::to_string)
                .collect()
        };
        assert_eq!(read(0), ["(?b :board/owner ?o)", "(?o :user/name ?n)"]);
        assert_eq!(read(1), ["(?i :item/owner ?o)", "(?i :item/text ?it)"]);
    }

    /// A premise of the variables of a row above alone stays there.
    #[test]
    fn it_keeps_a_premise_of_a_row_above_with_it() {
        let shaped = shaped(
            "{:items (... ?it key: ?i)}",
            &["(?b :board/open true)", "(?i :item/board ?b)", "(?i :item/text ?it)"],
        )
        .unwrap();
        assert_eq!(shaped.parts[0].premises.len(), 1);
        assert_eq!(shaped.parts[1].premises.len(), 2);
    }

''' + s[end:]
open(p, "w").write(s)
print("ok")
