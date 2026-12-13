p = "rust/dialog-notation/tests/conformance.rs"
s = open(p).read()
start = s.index("/// Two repeats beside each other that one premise joins")
s = s[:start] + r'''/// Example (i) with no `key:` and no `by:` anywhere: each repeat is
/// one row per entity it reads, found by what it shows, its rows told
/// apart, and ordered, by its own variables, what it shows first.
const UNKEYED: &str = r#"
(claim (:board/name text) :app.board/name)
(claim (:list/board entity) :app.list/board)
(claim (:list/name text) :app.list/name)
(claim (:card/list entity) :app.card/list)
(claim (:card/title text) :app.card/title)
(claim (:item/card entity) :app.item/card)
(claim (:item/text text) :app.item/text)
(claim (:tag/card entity) :app.tag/card)
(claim (:tag/text text) :app.tag/text)
(claim (:board/view any) :app.board/view)
(rule (?b :board/view {:name  ?bn
                       :lists (... {:name  ?ln
                                    :cards (... {:title ?ct
                                                 :items (... {:text ?it})
                                                 :tags  (... {:tag ?gt})})})})
  (?b :board/name ?bn)
  (?l :list/board ?b) (?l :list/name ?ln)
  (?c :card/list ?l)  (?c :card/title ?ct)
  (?i :item/card ?c)  (?i :item/text ?it)
  (?g :tag/card ?c)   (?g :tag/text ?gt))
"#;

/// Each change to the unkeyed boards, and the value the rule means after:
/// two items of one card and two tags are each two rows, never their
/// product.
const UNKEYED_STEPS: [(&str, &str, &str); 5] = [
    (
        "a board with a list and no card",
        r#"(assert (b:1 :board/name "Home"))
           (assert (l:1 :list/board b:1 :list/name "To do"))"#,
        r#"{:name "Home" :lists [{:name "To do" :cards []}]}"#,
    ),
    (
        "a card with two items and two tags",
        r#"(assert (c:1 :card/list l:1 :card/title "Milk"))
           (assert (i:1 :item/card c:1 :item/text "2 L"))
           (assert (i:2 :item/card c:1 :item/text "oat"))
           (assert (g:1 :tag/card c:1 :tag/text "shop"))
           (assert (g:2 :tag/card c:1 :tag/text "cold"))"#,
        r#"{:name "Home"
            :lists [{:name "To do"
                     :cards [{:title "Milk"
                              :items [{:text "2 L"} {:text "oat"}]
                              :tags [{:tag "cold"} {:tag "shop"}]}]}]}"#,
    ),
    (
        "a second list before the first",
        r#"(assert (l:2 :list/board b:1 :list/name "Done"))"#,
        r#"{:name "Home"
            :lists [{:name "Done" :cards []}
                    {:name "To do"
                     :cards [{:title "Milk"
                              :items [{:text "2 L"} {:text "oat"}]
                              :tags [{:tag "cold"} {:tag "shop"}]}]}]}"#,
    ),
    (
        "an item's text changed",
        r#"(assert (i:1 :item/text "3 L"))"#,
        r#"{:name "Home"
            :lists [{:name "Done" :cards []}
                    {:name "To do"
                     :cards [{:title "Milk"
                              :items [{:text "3 L"} {:text "oat"}]
                              :tags [{:tag "cold"} {:tag "shop"}]}]}]}"#,
    ),
    (
        "a tag removed",
        r#"(retract (g:2 :tag/card c:1))"#,
        r#"{:name "Home"
            :lists [{:name "Done" :cards []}
                    {:name "To do"
                     :cards [{:title "Milk"
                              :items [{:text "3 L"} {:text "oat"}]
                              :tags [{:tag "shop"}]}]}]}"#,
    ),
];

#[dialog_common::test]
async fn it_keeps_a_structure_with_no_key_as_its_rule_means_it() -> Result<()> {
    keeps(UNKEYED, "(select (b:1 :board/view ?v))", &UNKEYED_STEPS).await
}

/// A repeat joined on a variable the root reads and does not show: the
/// board's owner is read at the root, so a board with no items has its
/// value, and an item is the board's where it has the board's owner.
const OWNED: &str = r#"
(claim (:board/owner entity) :app.board/owner)
(claim (:user/name text) :app.user/name)
(claim (:item/owner entity) :app.item/owner)
(claim (:item/text text) :app.item/text)
(claim (:board/mine any) :app.board/mine)
(rule (?b :board/mine {:owner ?n :items (... {:text ?it} key: ?i by: ?it)})
  (?b :board/owner ?o) (?o :user/name ?n)
  (?i :item/owner ?o) (?i :item/text ?it))
"#;

/// Each change to the owned board, and the value the rule means after.
const OWNED_STEPS: [(&str, &str, Option<&str>); 4] = [
    (
        "a board whose owner has no item",
        r#"(assert (u:1 :user/name "Ann"))
           (assert (b:1 :board/owner u:1))"#,
        Some(r#"{:owner "Ann" :items []}"#),
    ),
    (
        "an item of the owner and one of another",
        r#"(assert (u:2 :user/name "Bob"))
           (assert (i:1 :item/owner u:1 :item/text "milk"))
           (assert (i:2 :item/owner u:2 :item/text "tea"))"#,
        Some(r#"{:owner "Ann" :items [{:text "milk"}]}"#),
    ),
    (
        "the board given to the other",
        r#"(assert (b:1 :board/owner u:2))"#,
        Some(r#"{:owner "Bob" :items [{:text "tea"}]}"#),
    ),
    (
        "the board owned by no one: no value",
        r#"(retract (b:1 :board/owner u:2))"#,
        None,
    ),
];

#[dialog_common::test]
async fn it_keeps_a_repeat_joined_on_a_variable_the_root_reads() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut kept = Kept::open(stack, OWNED, "(select (b:1 :board/mine ?v))", &env).await?;
    kept.poll().await?;
    kept.agree("nothing yet", None).await?;
    for (step, text, expected) in OWNED_STEPS {
        kept.change(text).await?;
        kept.agree(step, expected).await?;
    }
    Ok(())
}

/// `notebook`'s `select` kept from no data over `steps`, each with the
/// value the rule means after it, written by hand.
async fn keeps(notebook: &str, select: &str, steps: &[(&str, &str, &str)]) -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut kept = Kept::open(stack, notebook, select, &env).await?;
    kept.poll().await?;
    kept.agree("nothing yet", None).await?;
    for (step, text, expected) in steps {
        kept.change(text).await?;
        kept.agree(step, Some(expected)).await?;
    }
    Ok(())
}
'''
open(p, "w").write(s)
print("ok")
