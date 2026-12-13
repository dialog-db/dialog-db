p = "rust/dialog-notation/tests/conformance.rs"
s = open(p).read()
anchor = "/// A card with items and tags moved to another list in the transaction"
s = s.replace(anchor, r'''/// A structure six levels deep, the root and five repeats each inside
/// the one before: nothing caps how deep a shape nests.
const DEEP: &str = r#"
(claim (:n/name text) :app.n/name)
(claim (:n/parent entity) :app.n/parent)
(claim (:root/deep any) :app.root/deep)
(rule (?r :root/deep {:name ?rn
                      :kids (... {:name ?an
                                  :kids (... {:name ?bn
                                              :kids (... {:name ?cn
                                                          :kids (... {:name ?dn
                                                                      :kids (... {:name ?en} key: ?e by: ?en)}
                                                                     key: ?d)}
                                                         key: ?c)}
                                             key: ?b)}
                                key: ?a)})
  (?r :n/name ?rn)
  (?a :n/parent ?r) (?a :n/name ?an)
  (?b :n/parent ?a) (?b :n/name ?bn)
  (?c :n/parent ?b) (?c :n/name ?cn)
  (?d :n/parent ?c) (?d :n/name ?dn)
  (?e :n/parent ?d) (?e :n/name ?en))
"#;

/// The six levels built, changed at the deepest, and cut in the middle.
const DEEP_STEPS: [(&str, &str, &str); 4] = [
    (
        "a line six deep",
        r#"(assert (n:r :n/name "r"))
           (assert (n:a :n/parent n:r :n/name "a"))
           (assert (n:b :n/parent n:a :n/name "b"))
           (assert (n:c :n/parent n:b :n/name "c"))
           (assert (n:d :n/parent n:c :n/name "d"))
           (assert (n:e :n/parent n:d :n/name "e"))"#,
        r#"{:name "r" :kids [{:name "a" :kids [{:name "b" :kids [{:name "c" :kids [{:name "d" :kids [{:name "e"}]}]}]}]}]}"#,
    ),
    (
        "a sibling at the sixth level, before the other",
        r#"(assert (n:e2 :n/parent n:d :n/name "a e"))"#,
        r#"{:name "r" :kids [{:name "a" :kids [{:name "b" :kids [{:name "c" :kids [{:name "d" :kids [{:name "a e"} {:name "e"}]}]}]}]}]}"#,
    ),
    (
        "the deepest renamed past its sibling",
        r#"(assert (n:e :n/name "0 e"))"#,
        r#"{:name "r" :kids [{:name "a" :kids [{:name "b" :kids [{:name "c" :kids [{:name "d" :kids [{:name "0 e"} {:name "a e"}]}]}]}]}]}"#,
    ),
    (
        "the third level cut: what is under it goes",
        r#"(retract (n:c :n/parent n:b))"#,
        r#"{:name "r" :kids [{:name "a" :kids [{:name "b" :kids []}]}]}"#,
    ),
];

#[dialog_common::test]
async fn it_keeps_a_structure_six_levels_deep_as_its_rule_means_it() -> Result<()> {
    keeps(DEEP, "(select (n:r :root/deep ?v))", &DEEP_STEPS).await
}

''' + anchor, 1)
open(p, "w").write(s)
print("ok")
