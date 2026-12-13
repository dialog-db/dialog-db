    /// `value` of `?b` over `premises`, laid out, no relation holding one
    /// value unless its read says so.
    fn shaped(value: &str, premises: &[&str]) -> Result<Shaped, ShapeError> {
        shaped_with(value, premises, &|_| false)
    }

    /// `value` of `?b` over `premises`, laid out, with `functional` the
    /// relations that hold one value of their subject.
    fn shaped_with(
        value: &str,
        premises: &[&str],
        functional: &dyn Fn(&str) -> bool,
    ) -> Result<Shaped, ShapeError> {
        Shaped::new(
            "app.board/view",
            &Syntax::Variable("b".into()),
            &one(value),
            premises.iter().map(|premise| one(premise)).collect(),
            functional,
        )
    }

    fn identities(shaped: &Shaped) -> Vec<Vec<String>> {
        shaped
            .parts
            .iter()
            .map(|part| part.identity.clone())
            .collect()
    }

    fn read(shaped: &Shaped, part: usize) -> Vec<String> {
        shaped.parts[part]
            .premises
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    #[test]
    fn it_gives_each_repeat_the_premises_only_its_row_names() {
        let shaped = shaped(
            "{:name ?bn :lists (... {:name ?ln :cards (... {:title ?ct})})}",
            &[
                "(board ?b name: (:one ?bn))",
                "(list ?l board: (:one ?b))",
                "(list ?l name: (:one ?ln))",
                "(card ?c list: (:one ?l))",
                "(card ?c title: (:one ?ct))",
            ],
        )
        .unwrap();
        let premises: Vec<usize> = shaped
            .parts
            .iter()
            .map(|part| part.premises.len())
            .collect();
        assert_eq!(premises, [1, 2, 2]);
        // A row is told apart by its entity, which determines the rest of
        // what it shows, and no entry orders it.
        assert_eq!(identities(&shaped), [vec!["b"], vec!["l"], vec!["c"]]);
        let [(chain, _)] = shaped.chains.as_slice() else {
            panic!("one chain: {:?}", shaped.chains);
        };
        assert_eq!(chain.order, [Vec::<String>::new(), vec![], vec![]]);
    }

    /// A row is told apart by each variable, in the order the premises
    /// name them, that those before it do not determine: a read of one
    /// value of a subject told apart adds nothing, a read of many does.
    #[test]
    fn it_tells_rows_apart_by_what_their_variables_do_not_determine() {
        let shaped = shaped(
            "{:titles (... ?title)}",
            &[
                "(board ?b name: (:one _))",
                "(todo ?t board: (:one ?b))",
                "(todo ?t title: (:one ?title))",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t"]);
        let shaped = shaped_with(
            "{:titles (... ?title)}",
            &[
                "(board ?b name: (:one _))",
                "(todo ?t board: (:one ?b))",
                "(todo ?t title: (:many ?title))",
            ],
            &|_| false,
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t", "title"]);
        // A read of many of a relation that holds one, an unstarred
        // concept or claim, determines its value.
        let shaped = shaped_with(
            "{:titles (... ?title)}",
            &[
                "(board ?b name: (:one _))",
                "(todo ?t board: (:one ?b))",
                "(todo ?t title: (:many ?title))",
            ],
            &|relation| relation == "todo/title",
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t"]);
    }

    /// A formula determines its outputs once its inputs are.
    #[test]
    fn it_takes_a_formula_of_what_is_told_apart_as_determined() {
        let shaped = shaped(
            "{:todos (... {:done ?d :open ?u})}",
            &[
                "(board ?b name: (:one _))",
                "(todo ?t board: (:one ?b))",
                "(todo ?t done: (:one ?d))",
                "(:boolean/not ?d is: ?u)",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t"]);
    }

    /// The rows an entry of a keyed collection introduces stand in the
    /// order of its key, which is left out of what tells them apart: a
    /// change of key alone moves a row.
    #[test]
    fn it_orders_the_rows_an_entry_introduces_by_its_key() {
        let shaped = shaped(
            "{:items (... ?title)}",
            &[
                "(board ?b item: (:entry (:one (:entity ?t)) key: ?k))",
                "(todo ?t title: (:one ?title))",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t"]);
        assert_eq!(shaped.parts[1].order, ["k"]);
    }

    #[test]
    fn it_refuses_rows_two_entries_would_order() {
        let refused = shaped(
            "{:items (... ?title)}",
            &[
                "(board ?b item: (:entry (:one (:entity ?t)) key: ?k))",
                "(board ?b pin: (:entry (:one (:entity ?t)) key: ?p))",
                "(todo ?t title: (:one ?title))",
            ],
        )
        .unwrap_err();
        assert!(matches!(refused, ShapeError::Ordered(_)), "{refused}");
    }

    /// The root is one row, told apart by its subject: what it shows its
    /// subject must determine.
    #[test]
    fn it_refuses_a_root_hole_its_subject_does_not_determine() {
        let refused = shaped("{:name ?n}", &["(board ?b name: (:many ?n))"]).unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Undetermined(hole) if hole == "n"),
            "{refused}"
        );
        shaped_with("{:name ?n}", &["(board ?b name: (:many ?n))"], &|relation| {
            relation == "board/name"
        })
        .unwrap();
    }

    #[test]
    fn it_lays_a_chain_down_each_first_repeat_and_one_for_each_beside_it() {
        let shaped = shaped(
            "{:cards (... {:title ?ct :items (... ?it) :tags (... ?gt)})}",
            &[
                "(board ?b name: (:one _))",
                "(card ?c board: (:one ?b))",
                "(card ?c title: (:one ?ct))",
                "(item ?i card: (:one ?c))",
                "(item ?i text: (:one ?it))",
                "(tag ?g card: (:one ?c))",
                "(tag ?g text: (:one ?gt))",
            ],
        )
        .unwrap();
        let chains: Vec<(Option<String>, usize, Vec<usize>)> = shaped
            .chains
            .iter()
            .map(|(chain, line)| (chain.parent.clone(), chain.shared, line.clone()))
            .collect();
        assert_eq!(
            chains,
            [
                (None, 0, vec![0, 1, 2]),
                (Some("app.board/view#0".into()), 2, vec![0, 1, 3]),
            ]
        );
    }

    #[test]
    fn it_refuses_a_premise_that_joins_two_repeats_beside_each_other() {
        let refused = shaped(
            "{:items (... ?it) :tags (... ?gt)}",
            &[
                "(board ?b name: (:one _))",
                "(item ?i text: (:one ?it))",
                "(tag ?g text: (:one ?gt))",
                "(item ?i tag: (:one ?g))",
            ],
        )
        .unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Crossed { premise } if premise == "(item ?i tag: (:one ?g))"),
            "{refused}"
        );
    }

    #[test]
    fn it_gives_each_of_two_repeats_of_the_same_rows_the_premises_of_both() {
        let shaped = shaped(
            "{:a (... ?t) :b (... ?t)}",
            &[
                "(board ?b name: (:one _))",
                "(board ?b item: (:many ?x))",
                "(item ?x title: (:one ?t))",
            ],
        )
        .unwrap();
        assert_eq!(read(&shaped, 0), ["(board ?b name: (:one _))"]);
        assert_eq!(
            read(&shaped, 1),
            ["(board ?b item: (:many ?x))", "(item ?x title: (:one ?t))"]
        );
        assert_eq!(read(&shaped, 2), read(&shaped, 1));
        assert_eq!(shaped.parts[1].identity, ["x"]);
    }

    /// Example (i) of the design note: each repeat's entity is its own,
    /// found by what it shows, and its rows are told apart by it, never
    /// by the variables of a repeat inside it.
    #[test]
    fn it_gives_out_example_i() {
        let shaped = shaped(
            "{:name ?bn :lists (... {:name ?ln :cards (... {:title ?ct :items (... {:text ?it :done ?id}) :tags (... {:tag ?gt})})})}",
            &[
                "(board ?b name: (:one ?bn))",
                "(list ?l board: (:one ?b))",
                "(list ?l name: (:one ?ln))",
                "(card ?c list: (:one ?l))",
                "(card ?c title: (:one ?ct))",
                "(item ?i card: (:one ?c))",
                "(item ?i text: (:one ?it))",
                "(item ?i done: (:one ?id))",
                "(tag ?g card: (:one ?c))",
                "(tag ?g text: (:one ?gt))",
            ],
        )
        .unwrap();
        let premises: Vec<usize> = shaped
            .parts
            .iter()
            .map(|part| part.premises.len())
            .collect();
        assert_eq!(premises, [1, 2, 2, 3, 2]);
        assert_eq!(
            identities(&shaped),
            [vec!["b"], vec!["l"], vec!["c"], vec!["i"], vec!["g"]]
        );
    }

    #[test]
    fn it_refuses_a_repeat_no_premise_reads() {
        let refused = shaped("{:items (... ?it)}", &["(board ?b name: (:one _))"]).unwrap_err();
        assert!(matches!(refused, ShapeError::Unread(_)), "{refused}");
    }

    /// A repeat joined on a variable its parent reads and does not show:
    /// the variable is the parent's, so the premise that binds it stays
    /// there, and the repeat reads it.
    #[test]
    fn it_joins_a_repeat_on_a_variable_a_row_above_it_reads() {
        let shaped = shaped(
            "{:name ?n :items (... ?it)}",
            &[
                "(board ?b owner: (:one ?o))",
                "(user ?o name: (:one ?n))",
                "(item ?i owner: (:one ?o))",
                "(item ?i text: (:one ?it))",
            ],
        )
        .unwrap();
        assert_eq!(
            read(&shaped, 0),
            ["(board ?b owner: (:one ?o))", "(user ?o name: (:one ?n))"]
        );
        assert_eq!(
            read(&shaped, 1),
            ["(item ?i owner: (:one ?o))", "(item ?i text: (:one ?it))"]
        );
        assert_eq!(shaped.parts[1].identity, ["i"]);
    }

    /// A variable as near what the root shows as what a repeat shows is
    /// the root's: the root reads it once, and the repeat's rows take it
    /// fixed, so it does not tell them apart.
    #[test]
    fn it_gives_a_variable_shared_by_the_root_and_a_repeat_to_the_root() {
        let shaped = shaped(
            "{:owner ?n :items (... ?x)}",
            &[
                "(board ?b owner: (:one ?o))",
                "(user ?o name: (:one ?n))",
                "(user ?o item: (:many ?x))",
            ],
        )
        .unwrap();
        assert_eq!(
            read(&shaped, 0),
            ["(board ?b owner: (:one ?o))", "(user ?o name: (:one ?n))"]
        );
        assert_eq!(read(&shaped, 1), ["(user ?o item: (:many ?x))"]);
        assert_eq!(identities(&shaped), [vec!["b"], vec!["x"]]);
    }

    /// A premise of the variables of a row above alone stays there.
    #[test]
    fn it_keeps_a_premise_of_a_row_above_with_it() {
        let shaped = shaped(
            "{:items (... ?it)}",
            &[
                "(board ?b open: (:one true))",
                "(item ?i board: (:one ?b))",
                "(item ?i text: (:one ?it))",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[0].premises.len(), 1);
        assert_eq!(shaped.parts[1].premises.len(), 2);
    }

    /// A repeat takes nothing after its row: what tells its rows apart and
    /// orders them is read from its premises.
    #[test]
    fn it_refuses_a_repeat_that_names_a_key_or_an_order() {
        for value in [
            "{:items (... ?it key: ?i)}",
            "{:items (... ?it by: ?it)}",
            "{:items (... ?it key: \"a\")}",
        ] {
            let refused = shaped(
                value,
                &["(board ?b name: (:one _))", "(item ?i text: (:one ?it))"],
            )
            .unwrap_err();
            assert!(matches!(refused, ShapeError::Malformed(_)), "{value}: {refused}");
        }
    }

    #[test]
    fn it_refuses_a_root_hole_no_premise_binds() {
        let refused =
            shaped("{:name ?n :items (... ?it)}", &["(item ?i text: (:one ?it))"]).unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Unbound(hole) if hole == "n"),
            "{refused}"
        );
    }
}
