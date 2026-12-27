//! Every form of the fixture documents, and a few written for what the
//! fixtures do not say, as the trees they read as: what the tests of a
//! tree's value and of what it costs walk.

use dialog_notation::{Syntax, read};

/// One application whose value encodes in 688 bytes: the form the cost
/// of a tree's value was first measured on.
pub const RETAG: &str = r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}
         :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

/// What the fixtures have little of: numbers of each kind, text that
/// needs escaping, nested structs and sets and tuples, a struct said in
/// two orders, and a set that holds a member twice, which is refused.
const EXTRA: &str = r#"
(todo {:of ?t :state :open})
(todo {:state :open :of ?t})
(f 0 1 -1 3.5 -0.25 1e21 "text" "" "a\"b\\c\n" true false :label _ ?x)
{:b 2 :a 1}
{:a 1 :b 2}
{:a {:b {:c {:d #{1 2 3}}}} :e [1 [2 [3 [4]]]]}
#{[1 2] [2 1] {:a 1} #{1} #{}}
#{3 1 2}
#{1 2 3}
#{?x ?x}
[]
{}
#{}
(a (b (c (d (e (f (g (h ?x))))))))
"#;

/// The documents, each under the name the record names its forms by.
pub const DOCUMENTS: &[(&str, &str)] = &[
    ("retag", RETAG),
    ("extra", EXTRA),
    ("chat-list.clj", include_str!("../fixtures/chat-list.clj")),
    ("chat.clj", include_str!("../fixtures/chat.clj")),
    (
        "core-form-keys.clj",
        include_str!("../fixtures/core-form-keys.clj"),
    ),
    ("core-form.clj", include_str!("../fixtures/core-form.clj")),
    ("core.clj", include_str!("../fixtures/core.clj")),
    ("done.clj", include_str!("../fixtures/done.clj")),
    ("grocery.clj", include_str!("../fixtures/grocery.clj")),
    ("haiku-list.clj", include_str!("../fixtures/haiku-list.clj")),
    ("haiku-todo.clj", include_str!("../fixtures/haiku-todo.clj")),
    (
        "layered-todo.clj",
        include_str!("../fixtures/layered-todo.clj"),
    ),
    (
        "notebook-views.clj",
        include_str!("../fixtures/notebook-views.clj"),
    ),
    ("notebook.clj", include_str!("../fixtures/notebook.clj")),
    (
        "paged-query-lists.clj",
        include_str!("../fixtures/paged-query-lists.clj"),
    ),
    (
        "paged-query.clj",
        include_str!("../fixtures/paged-query.clj"),
    ),
    (
        "table-views.clj",
        include_str!("../fixtures/table-views.clj"),
    ),
    ("table.clj", include_str!("../fixtures/table.clj")),
    ("todo.clj", include_str!("../fixtures/todo.clj")),
];

/// Each form of each document, named `document#index`, as the tree it
/// reads as, or as why it reads as none.
pub fn trees() -> Vec<(String, Result<Syntax, String>)> {
    let mut trees = Vec::new();
    for (name, text) in DOCUMENTS {
        match read(text) {
            Ok(forms) => {
                for (index, form) in forms.iter().enumerate() {
                    trees.push((
                        format!("{name}#{index}"),
                        Syntax::try_from(form).map_err(|error| error.to_string()),
                    ));
                }
            }
            Err(error) => trees.push((format!("{name}#unread"), Err(error.to_string()))),
        }
    }
    trees
}
