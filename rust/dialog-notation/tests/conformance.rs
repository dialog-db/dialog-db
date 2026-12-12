//! The conformance of a structured value's two readings
//! (`design/views/differential-subscriptions.md`): the value a select of
//! a shaped rule answers, and the fold of the edits a subscription of it
//! makes as the data changes. After every change, every fixture, the
//! value the edits fold to is the one the rule means, written out by
//! hand where the fixture is small, the one a subscription opened then
//! folds its first frame to, the one the select answers, and the one an
//! oracle puts together from the answers of plain rules, one per part of
//! the shape, with no level, mount or host of the fold in it (`Oracle`).
//! A select of a shaped rule is answered by the fold, so it is the
//! oracle that checks the fold against something else.
//!
//! A view is such a rule, its value markup: it is drawn on a page by the
//! same edits, and after every change the page drawn from them is the
//! page drawn from nothing.

use anyhow::{Context, Result, bail};
use dialog_html::{HtmlMount, StringHost};
use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::{Edit, Mount, RowKey};
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::{Shape, Subscription, ValueHost};
use dialog_notation::{Analyzer, Checked, Step, Syntax, check, parse, stage};
use dialog_repository::Stack;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn checked(analyzer: &mut Analyzer, text: &str) -> Result<Checked> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {} {:?}", refused.message, refused.path);
    }
    Ok(checked)
}

/// `notebook`'s view `relation` of `subject` kept from no data over the
/// steps, each a `(label, notation)`, and drawn: before the first and
/// after each, its value is what a fresh subscription folds to and what
/// the select answers, and the page drawn from the edits is the page
/// drawn from nothing.
async fn conforms(
    notebook: &str,
    relation: &str,
    subject: &str,
    steps: &[(&str, &str)],
) -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let select = format!("(select ({subject} {relation} {{:html ?html}}))");
    let mut kept = Kept::open(stack, notebook, &select, &env).await?.drawn()?;
    kept.poll().await?;
    kept.conforms("drawn first").await?;
    for (step, text) in steps {
        kept.change(text).await?;
        kept.conforms(step).await?;
    }
    Ok(())
}

/// Items with a title, listed.
const ITEMS: &str = r#"
(claim (:app/name text) :app.app/name)
(claim (:item/title text) :app.item/title)
(assert (app:main :app/name "main"))
(view (app:main :app/list {:html ?html})
  (app:main :app/name _)
  (?item :item/title ?title)
  (?html = [:ul {:class "items"}
             (... [:li {:data-item ?item} [:span {:class "title"} ?title]])]))
"#;

/// No rows, one, several; a row changed, one removed, down to none.
const ITEM_STEPS: [(&str, &str); 6] = [
    ("one row", r#"(assert (item:a :item/title "Milk"))"#),
    (
        "several rows",
        r#"(assert (item:b :item/title "Bread")) (assert (item:c :item/title "Tea"))"#,
    ),
    ("a row changed", r#"(assert (item:b :item/title "Rye"))"#),
    ("a row removed", r#"(retract (item:a :item/title "Milk"))"#),
    ("down to one", r#"(retract (item:c :item/title "Tea"))"#),
    ("no rows", r#"(retract (item:b :item/title "Rye"))"#),
];

#[dialog_common::test]
async fn it_keeps_a_list_as_its_rule_derives_it() -> Result<()> {
    conforms(ITEMS, ":app/list", "app:main", &ITEM_STEPS).await
}

/// The rows of a repeat with no `key:` are told apart, and ordered, by
/// every variable they range over, the item before its title: `item:a`'s
/// row, Milk, stands before `item:b`'s, Bread, though Bread sorts first,
/// on the page drawn from the edits as on the one drawn from nothing.
#[dialog_common::test]
async fn it_orders_rows_of_no_key_by_what_they_range_over() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let select = "(select (app:main :app/list {:html ?html}))";
    let mut kept = Kept::open(stack, ITEMS, select, &env).await?.drawn()?;
    kept.poll().await?;
    kept.change(ITEM_STEPS[0].1).await?;
    kept.change(ITEM_STEPS[1].1).await?;
    kept.conforms("several rows").await?;
    let page = kept.page()?;
    let at = |title: &str| {
        page.find(title)
            .with_context(|| format!("{title} in {page}"))
    };
    assert!(
        at("Milk")? < at("Bread")? && at("Bread")? < at("Tea")?,
        "{page}"
    );
    Ok(())
}

/// Two ordered repeats side by side in one element: a row the first
/// adds at its end stands before the first row the second shows, which
/// is not the first of its keys.
const SIDE_BY_SIDE: &str = r#"
(claim (:app/name text) :app.app/name)
(claim (:a/text text) :app.a/text)
(claim (:b/text text) :app.b/text)
(assert (app:main :app/name "main"))
(view (app:main :app/two {:html ?html})
  (app:main :app/name _)
  (?x :a/text ?a)
  (?y :b/text ?b)
  (?html = [:div (... [:p ?a] key: ?x by: ?a) (... [:i ?b] key: ?y by: ?b)]))
"#;

/// The second repeat shown against the order of its keys, then rows of
/// the first added after it, and moved to its end.
const SIDE_BY_SIDE_STEPS: [(&str, &str); 4] = [
    (
        "the second repeat's rows, y:2 shown first",
        r#"(assert (y:1 :b/text "z")) (assert (y:2 :b/text "m"))"#,
    ),
    ("a row of the first", r#"(assert (x:1 :a/text "a"))"#),
    ("a row at the first's end", r#"(assert (x:2 :a/text "b"))"#),
    (
        "a row moved to the first's end",
        r#"(assert (x:1 :a/text "c"))"#,
    ),
];

#[dialog_common::test]
async fn it_stands_a_row_at_a_repeats_end_before_the_next_repeats_first_shown() -> Result<()> {
    conforms(SIDE_BY_SIDE, ":app/two", "app:main", &SIDE_BY_SIDE_STEPS).await
}

const LAYERED: &str = include_str!("fixtures/layered-todo.clj");

/// The steps of the layered todo notebook every one of its views is kept
/// over: todos added, layers created and selected, a layer hidden and
/// shown, lowered and raised (a reorder), hidden and shown again.
const LAYERED_STEPS: [(&str, &str); 11] = [
    ("add", r#"(:todo/add! {:title "Milk" :at 1})"#),
    ("add another", r#"(:todo/add! {:title "Bread" :at 2})"#),
    ("create draft", r#"(:todo/create-layer! {:name "draft"})"#),
    ("create review", r#"(:todo/create-layer! {:name "review"})"#),
    (
        "select review",
        "(:todo/select-layer! {:layer memory:review})",
    ),
    (
        "hide draft",
        "(:todo/hide-layer! {:layer memory:draft :hidden true})",
    ),
    (
        "show draft",
        "(:todo/hide-layer! {:layer memory:draft :hidden false})",
    ),
    (
        "lower review",
        "(:todo/lower-layer! {:layer memory:review})",
    ),
    (
        "raise review",
        "(:todo/raise-layer! {:layer memory:review})",
    ),
    (
        "hide review",
        "(:todo/hide-layer! {:layer memory:review :hidden true})",
    ),
    (
        "show review",
        "(:todo/hide-layer! {:layer memory:review :hidden false})",
    ),
];

/// The sidebar's rows are told apart by their layer and stand in the
/// order of its rank: a reorder moves a row, on the page as in the value.
#[dialog_common::test]
async fn it_keeps_the_layered_sidebar_as_its_rule_derives_it() -> Result<()> {
    conforms(LAYERED, ":todo/sidebar", "cfg:sidebar", &LAYERED_STEPS).await
}

#[dialog_common::test]
async fn it_keeps_the_layered_list_as_its_rule_derives_it() -> Result<()> {
    conforms(LAYERED, ":todo/list", "cfg:sidebar", &LAYERED_STEPS).await
}

#[dialog_common::test]
async fn it_keeps_the_layered_page_as_its_rule_derives_it() -> Result<()> {
    conforms(LAYERED, ":todo/page", "cfg:sidebar", &LAYERED_STEPS).await
}

/// Boards hold lists, lists hold cards, and a card holds its checklist
/// items and, beside them, its tags: example (i) of the design note, a
/// value that is no markup, four levels deep, with two repeats side by
/// side under a card.
const BOARDS: &str = r#"
(claim (:board/name text) :app.board/name)
(claim (:list/board entity) :app.list/board)
(claim (:list/name text) :app.list/name)
(claim (:card/list entity) :app.card/list)
(claim (:card/title text) :app.card/title)
(claim (:item/card entity) :app.item/card)
(claim (:item/text text) :app.item/text)
(claim (:item/done boolean) :app.item/done)
(claim (:tag/card entity) :app.tag/card)
(claim (:tag/text text) :app.tag/text)
(claim (:board/view any) :app.board/view)
(rule (?b :board/view {:name  ?bn
                           :lists (... {:name  ?ln
                                        :cards (... {:title ?ct
                                                     :items (... {:text ?it :done ?id} key: ?i by: ?it)
                                                     :tags  (... {:tag ?gt} key: ?g)}
                                                    key: ?c by: ?ct)}
                                       key: ?l by: ?ln)})
  (?b :board/name ?bn)
  (?l :list/board ?b) (?l :list/name ?ln)
  (?c :card/list ?l)  (?c :card/title ?ct)
  (?i :item/card ?c)  (?i :item/text ?it) (?i :item/done ?id)
  (?g :tag/card ?c)   (?g :tag/text ?gt))
"#;

/// Each change to the boards, as `(label, notation, the value after)`:
/// the value is what the rule means, written by hand.
const BOARD_STEPS: [(&str, &str, &str); 10] = [
    (
        "a board",
        r#"(assert (b:1 :board/name "Home"))
           (assert (l:todo :list/board b:1 :list/name "To do"))
           (assert (c:1 :card/list l:todo :card/title "Milk"))
           (assert (i:1 :item/card c:1 :item/text "2 L" :item/done false))
           (assert (g:1 :tag/card c:1 :tag/text "shop"))"#,
        r#"{:name "Home"
            :lists [{:name "To do"
                     :cards [{:title "Milk"
                              :items [{:text "2 L" :done false}]
                              :tags [{:tag "shop"}]}]}]}"#,
    ),
    (
        "an item added",
        r#"(assert (i:2 :item/card c:1 :item/text "eggs" :item/done false))"#,
        r#"{:name "Home"
            :lists [{:name "To do"
                     :cards [{:title "Milk"
                              :items [{:text "2 L" :done false} {:text "eggs" :done false}]
                              :tags [{:tag "shop"}]}]}]}"#,
    ),
    (
        ITEM_REORDERED,
        r#"(assert (i:1 :item/text "milk 2 L"))"#,
        r#"{:name "Home"
            :lists [{:name "To do"
                     :cards [{:title "Milk"
                              :items [{:text "eggs" :done false} {:text "milk 2 L" :done false}]
                              :tags [{:tag "shop"}]}]}]}"#,
    ),
    (
        "an item ticked",
        r#"(assert (i:1 :item/done true))"#,
        r#"{:name "Home"
            :lists [{:name "To do"
                     :cards [{:title "Milk"
                              :items [{:text "eggs" :done false} {:text "milk 2 L" :done true}]
                              :tags [{:tag "shop"}]}]}]}"#,
    ),
    (
        "two items swap, and a third goes between them",
        r#"(assert (i:1 :item/text "a milk"))
           (assert (i:2 :item/text "z eggs"))
           (assert (i:3 :item/card c:1 :item/text "m tea" :item/done false))"#,
        r#"{:name "Home"
            :lists [{:name "To do"
                     :cards [{:title "Milk"
                              :items [{:text "a milk" :done true} {:text "m tea" :done false} {:text "z eggs" :done false}]
                              :tags [{:tag "shop"}]}]}]}"#,
    ),
    (
        "a tag removed beside the items",
        r#"(retract (g:1 :tag/card c:1))"#,
        r#"{:name "Home"
            :lists [{:name "To do"
                     :cards [{:title "Milk"
                              :items [{:text "a milk" :done true} {:text "m tea" :done false} {:text "z eggs" :done false}]
                              :tags []}]}]}"#,
    ),
    (
        "a list added before the other",
        r#"(assert (l:done :list/board b:1 :list/name "Done"))"#,
        r#"{:name "Home"
            :lists [{:name "Done" :cards []}
                    {:name "To do"
                     :cards [{:title "Milk"
                              :items [{:text "a milk" :done true} {:text "m tea" :done false} {:text "z eggs" :done false}]
                              :tags []}]}]}"#,
    ),
    (
        CARD_MOVED,
        r#"(assert (c:1 :card/list l:done))"#,
        r#"{:name "Home"
            :lists [{:name "Done"
                     :cards [{:title "Milk"
                              :items [{:text "a milk" :done true} {:text "m tea" :done false} {:text "z eggs" :done false}]
                              :tags []}]}
                    {:name "To do" :cards []}]}"#,
    ),
    (
        CARD_REMOVED,
        r#"(retract (c:1 :card/list l:done))"#,
        r#"{:name "Home"
            :lists [{:name "Done" :cards []} {:name "To do" :cards []}]}"#,
    ),
    (
        "the board renamed",
        r#"(assert (b:1 :board/name "Work"))"#,
        r#"{:name "Work"
            :lists [{:name "Done" :cards []} {:name "To do" :cards []}]}"#,
    ),
];

/// The step of [`BOARD_STEPS`] that removes a card with its items.
const CARD_REMOVED: &str = "a card removed with what is under it";

/// The edits of each step of [`BOARD_STEPS`], in the change notation
/// (`Shaped::said`): a change touches the rows it changes and no other;
/// a reorder moves a row and sets what changed in it; a card that goes,
/// or moves, takes what is under it with it in one edit.
const BOARD_EDITS: [&[&str]; 10] = [
    &[
        r#"(set [:name] "Home")"#,
        r#"(add [:lists (... l:todo)] {:name "To do"} :after nil)"#,
        r#"(add [:lists (... l:todo) :cards (... c:1)] {:title "Milk"} :after nil)"#,
        r#"(add [:lists (... l:todo) :cards (... c:1) :items (... i:1)] {:text "2 L" :done false} :after nil)"#,
        r#"(add [:lists (... l:todo) :cards (... c:1) :tags (... g:1)] {:tag "shop"} :after nil)"#,
    ],
    &[
        r#"(add [:lists (... l:todo) :cards (... c:1) :items (... i:2)] {:text "eggs" :done false} :after i:1)"#,
    ],
    &[
        r#"(move [:lists (... l:todo) :cards (... c:1) :items (... i:1)] :after i:2)"#,
        r#"(set [:lists (... l:todo) :cards (... c:1) :items (... i:1) :text] "milk 2 L")"#,
    ],
    &[r#"(set [:lists (... l:todo) :cards (... c:1) :items (... i:1) :done] true)"#],
    &[
        r#"(move [:lists (... l:todo) :cards (... c:1) :items (... i:1)] :after nil)"#,
        r#"(move [:lists (... l:todo) :cards (... c:1) :items (... i:2)] :after i:1)"#,
        r#"(add [:lists (... l:todo) :cards (... c:1) :items (... i:3)] {:text "m tea" :done false} :after i:1)"#,
        r#"(set [:lists (... l:todo) :cards (... c:1) :items (... i:1) :text] "a milk")"#,
        r#"(set [:lists (... l:todo) :cards (... c:1) :items (... i:2) :text] "z eggs")"#,
    ],
    &["(remove [:lists (... l:todo) :cards (... c:1) :tags (... g:1)])"],
    &[r#"(add [:lists (... l:done)] {:name "Done"} :after nil)"#],
    &[
        "(move [:lists (... l:todo) :cards (... c:1)] [:lists (... l:done) :cards (... c:1)] :after nil)",
    ],
    &["(remove [:lists (... l:done) :cards (... c:1)])"],
    &[r#"(set [:name] "Work")"#],
];

/// The value `text` writes, as the notation reads it.
fn written(text: &str) -> Result<Syntax> {
    let [value] = <[Syntax; 1]>::try_from(parse(text)?)
        .map_err(|trees| anyhow::anyhow!("{text} is {} values", trees.len()))?;
    Ok(value)
}

/// What a value prints as, or `nothing`.
fn shown(value: Option<&Syntax>) -> String {
    value.map_or("nothing".into(), ToString::to_string)
}

/// The rows of one part of a shape: its relation's field for each
/// variable its rows bind, or `None` for a part with no premise, which
/// is one row that binds nothing.
type Read = Option<Vec<(String, String)>>;

/// What a shaped rule means for one subject, read without its levels,
/// its mount or its host: each part's rows are the answers of a plain
/// rule, `(rule (b:1 :oracle/p2* {:v0 ?v0 …}) …)`, over the premises of
/// the part and of the parts above it, and the value is put together
/// here: each repeat's rows those that agree with the row it stands in,
/// told apart by their identity, and ordered by `by:`, then by it.
struct Oracle {
    shaped: dialog_notation::view::shape::Shaped,
    subject: Syntax,
    reads: Vec<Read>,
    rules: String,
}

impl Oracle {
    fn of(subscription: &Subscription) -> Result<Self> {
        let shaped = subscription.shaped.clone();
        let subject = subscription.subject.clone();
        if matches!(subject, Syntax::Variable(_)) {
            bail!("the oracle reads the value of one subject, and {subject} is any");
        }
        let mut rules = String::new();
        let mut reads = Vec::new();
        for (at, part) in shaped.parts.iter().enumerate() {
            let mut line = vec![at];
            while let Some(parent) = shaped.parts[*line.last().expect("a line")].parent {
                line.push(parent);
            }
            line.reverse();
            let mut wanted: Vec<String> = Vec::new();
            for name in line
                .iter()
                .flat_map(|above| &shaped.parts[*above].identity)
                .chain(&part.holes)
                .chain(&part.by)
            {
                if *name != shaped.entity && !wanted.contains(name) {
                    wanted.push(name.clone());
                }
            }
            let mut renamed = std::collections::BTreeMap::new();
            let premises: Vec<(bool, String)> = line
                .iter()
                .flat_map(|above| &shaped.parts[*above].premises)
                .map(|premise| primitive(&rename(premise, &shaped.entity, &subject, &mut renamed)))
                .collect();
            let said = |unless: bool| {
                premises
                    .iter()
                    .filter(|(held, _)| *held == unless)
                    .map(|(_, premise)| premise.as_str())
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            if premises.is_empty() {
                reads.push(None);
                continue;
            }
            let fields: Vec<(String, String)> = wanted
                .iter()
                .filter_map(|name| Some((name.clone(), renamed.get(name)?.clone())))
                .collect();
            let head: Vec<String> = fields
                .iter()
                .map(|(_, field)| format!(":{field} ?{field}"))
                .collect();
            let unless = match said(true) {
                none if none.is_empty() => none,
                some => format!(":unless #{{{some}}}"),
            };
            rules.push_str(&format!(
                "(claim (:oracle/p{at}* any) :app.oracle/p{at})\n\
                 (deduce {{:when #{{{}}} {unless} :assert #{{(_ claim/many {{:the :app.oracle/p{at} \
                 :of {subject} :is {{:at true {}}}}})}}}})\n",
                said(false),
                head.join(" "),
            ));
            reads.push(Some(fields));
        }
        Ok(Self {
            shaped,
            subject,
            reads,
            rules,
        })
    }

    /// The claims and rules it reads by.
    fn rules(&self) -> String {
        self.rules.clone()
    }

    /// The value the rule means for its subject as `stack` stands, or
    /// nothing for none.
    async fn meant<E: dialog_notation::apply::Writer>(
        &self,
        analyzer: &Analyzer,
        stack: &Stack,
        env: &E,
    ) -> Result<Option<Syntax>> {
        let mut rows: Vec<Vec<Binding>> = Vec::new();
        for (at, read) in self.reads.iter().enumerate() {
            let Some(fields) = read else {
                rows.push(vec![Binding::new()]);
                continue;
            };
            let select = format!("(select ({} :oracle/p{at}* ?r))", self.subject);
            let checked = checked(&mut analyzer.clone(), &select)?;
            let mut part = Vec::new();
            for form in dialog_notation::answer(stack, &checked, env).await.forms {
                let dialog_notation::Answer::Rows(answers) = form.answered? else {
                    bail!("{select} answers no rows");
                };
                for answer in answers {
                    let Some(Syntax::Map(entries)) = answer
                        .operand()
                        .and_then(|operand| operand.terms.get(&format!("p{at}")))
                    else {
                        bail!("{answer} holds no record");
                    };
                    let mut binding = Binding::new();
                    for (name, field) in fields {
                        let key = format!(":{field}");
                        let (_, value) = entries
                            .iter()
                            .find(|(held, _)| held.to_string().trim_matches(':') == field)
                            .with_context(|| format!("{answer} holds no {key}"))?;
                        binding.insert(name.clone(), value.clone());
                    }
                    part.push(binding);
                }
            }
            rows.push(part);
        }
        let roots = self.distinct(0, rows[0].iter().collect());
        Ok(roots
            .first()
            .map(|root| self.render(&self.shaped.parts[0].row, &rows, &[*root])))
    }

    /// `rows` of `part` told apart by its identity, in its order.
    fn distinct<'r>(&self, part: usize, rows: Vec<&'r Binding>) -> Vec<&'r Binding> {
        let part = &self.shaped.parts[part];
        let key = |names: &[String], row: &Binding| {
            RowKey::new(names.iter().map(|name| {
                (
                    name.as_str(),
                    match row.get(name) {
                        Some(Syntax::Constant(value)) => Some(value.clone()),
                        _ => None,
                    },
                )
            }))
        };
        let mut seen = std::collections::BTreeSet::new();
        let mut kept: Vec<&Binding> = rows
            .into_iter()
            .filter(|row| seen.insert(key(&part.identity, row)))
            .collect();
        kept.sort_by_key(|row| (key(&part.by, row), key(&part.identity, row)));
        kept
    }

    /// `shape` with its holes put in from `within`, the innermost last.
    fn render(&self, shape: &Shape, rows: &[Vec<Binding>], within: &[&Binding]) -> Syntax {
        let spliced = |items: &[Shape]| {
            let mut out = Vec::new();
            for item in items {
                match item {
                    Shape::Repeat(part) => out.extend(self.repeat(*part, rows, within)),
                    other => out.push(self.render(other, rows, within)),
                }
            }
            out
        };
        match shape {
            Shape::Literal(literal) => literal.clone(),
            Shape::Hole(name) => within
                .iter()
                .rev()
                .find_map(|row| row.get(name).cloned())
                .unwrap_or_else(|| match *name == self.shaped.entity {
                    true => self.subject.clone(),
                    false => Syntax::Blank,
                }),
            Shape::Record(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| (key.clone(), self.render(value, rows, within)))
                    .collect(),
            ),
            Shape::Tuple(items) => Syntax::Tuple(spliced(items)),
            Shape::Apply(operator, items, terms) => Syntax::Application(
                operator.clone(),
                dialog_notation::Parameters {
                    items: spliced(items),
                    terms: terms
                        .iter()
                        .map(|(term, value)| (term.clone(), self.render(value, rows, within)))
                        .collect(),
                },
            ),
            Shape::Repeat(part) => Syntax::Tuple(self.repeat(*part, rows, within)),
        }
    }

    /// The rows of repeat `part` that agree with every row of `within`.
    fn repeat(&self, part: usize, rows: &[Vec<Binding>], within: &[&Binding]) -> Vec<Syntax> {
        let agree = |row: &Binding| {
            row.iter().all(|(name, value)| {
                within
                    .iter()
                    .all(|outer| outer.get(name).is_none_or(|held| held == value))
            })
        };
        self.distinct(part, rows[part].iter().filter(|row| agree(row)).collect())
            .into_iter()
            .map(|row| {
                let mut inner = within.to_vec();
                inner.push(row);
                self.render(&self.shaped.parts[part].row, rows, &inner)
            })
            .collect()
    }
}

/// The premise as the primitive rule writes it, and whether it is one
/// the rule holds `:unless`: the read `(app.board ?b name: (:one (:text
/// ?n)))`, as the shape keeps one, is `(_ claim/one {:the
/// :app.board/name :of ?b :is (text ?n)})`; any other premise is as it
/// is.
fn primitive(premise: &Syntax) -> (bool, String) {
    if let Syntax::Application(operator, operand) = premise
        && matches!(&**operator, Syntax::Reference(word) if word == "unless")
        && let [read] = operand.items.as_slice()
    {
        return (true, primitive(read).1);
    }
    let Syntax::Application(operator, operand) = premise else {
        return (false, premise.to_string());
    };
    // A formula, `(:boolean/not ?d is: ?f)`, is `(?d boolean/not ?f)`.
    if let (Some(formula), [input], Some(output), 1) = (
        operator.to_string().strip_prefix(':'),
        operand.items.as_slice(),
        operand.terms.get("is"),
        operand.terms.len(),
    ) {
        return (false, format!("({input} {formula} {output})"));
    }
    let (Syntax::Reference(domain), [subject], Some((name, term)), 1) = (
        &**operator,
        operand.items.as_slice(),
        operand.terms.iter().next(),
        operand.terms.len(),
    ) else {
        return (false, premise.to_string());
    };
    // A read in a layer, `(:in X at: :memory)`, is of that layer.
    let (layer, term) = match term {
        Syntax::Application(wrapper, inner)
            if wrapper.to_string() == ":in"
                && let ([read], Some(at)) = (inner.items.as_slice(), inner.terms.get("at")) =>
        {
            (at.to_string(), read)
        }
        _ => ("_".to_string(), term),
    };
    // `(:one X)` or `(:many X)`, then a type, `(:text X)`, or none.
    let unwrap = |term: &Syntax| match term {
        Syntax::Application(wrapper, inner) if inner.terms.is_empty() => {
            match (
                wrapper.to_string().strip_prefix(':'),
                inner.items.as_slice(),
            ) {
                (Some(said), [one]) => Some((said.to_string(), one.clone())),
                _ => None,
            }
        }
        _ => None,
    };
    let (selector, term) = match unwrap(term) {
        Some((cardinality, inner)) => (cardinality, inner),
        None => ("one".into(), term.clone()),
    };
    let is = match unwrap(&term) {
        Some((kind, inner @ Syntax::Variable(_))) => format!("({kind} {inner})"),
        Some((_, constant)) => constant.to_string(),
        None => term.to_string(),
    };
    (
        false,
        format!("({layer} claim/{selector} {{:the :{domain}/{name} :of {subject} :is {is}}})"),
    )
}

/// The value of each variable one row binds.
type Binding = std::collections::BTreeMap<String, Syntax>;

/// `tree` with `entity` put as `subject`, and every other variable
/// renamed to one an author can write, `?v0`, `?v1`, …, by `renamed`.
fn rename(
    tree: &Syntax,
    entity: &str,
    subject: &Syntax,
    renamed: &mut std::collections::BTreeMap<String, String>,
) -> Syntax {
    match tree {
        Syntax::Variable(name) if name == entity => subject.clone(),
        Syntax::Variable(name) => {
            let next = format!("v{}", renamed.len());
            Syntax::Variable(renamed.entry(name.clone()).or_insert(next).clone())
        }
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(rename(operator, entity, subject, renamed)),
            dialog_notation::Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| rename(item, entity, subject, renamed))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(term, value)| (term.clone(), rename(value, entity, subject, renamed)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| {
                    (
                        rename(key, entity, subject, renamed),
                        rename(value, entity, subject, renamed),
                    )
                })
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(
            items
                .iter()
                .map(|item| rename(item, entity, subject, renamed))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// A select of a shaped rule's value, subscribed on one stack, its edits
/// folded into a value.
struct Kept<'a, E> {
    stack: Stack,
    /// What the rule means, read without its levels.
    oracle: Oracle,
    analyzer: Analyzer,
    /// The select, as written.
    select: String,
    subscription: Subscription,
    leveled: Leveled,
    mount: Mount,
    host: ValueHost,
    /// The page the edits draw, where its value is markup.
    page: Option<HtmlMount<StringHost>>,
    env: &'a E,
}

impl<'a, E: dialog_notation::apply::Writer> Kept<'a, E> {
    /// `notebook` installed on `stack`, and `select`, a select of the
    /// value of one subject of its shaped rule, subscribed.
    async fn open(stack: Stack, notebook: &str, select: &str, env: &'a E) -> Result<Self> {
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let installed = checked(&mut analyzer, notebook)?;
        let (transaction, _) = stage(stack.transaction(), &installed, env).await?;
        transaction.commit().publish().perform(env).await?;
        let subscription = checked(&mut analyzer.clone(), select)?
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Subscribed(subscription) => Some((**subscription).clone()),
                _ => None,
            })
            .with_context(|| format!("{select} is kept by a subscription"))?;
        let (leveled, mount, host) = Self::subscribe(&stack, &subscription)?;
        let oracle = Oracle::of(&subscription)?;
        let rules = checked(&mut analyzer, &oracle.rules()).with_context(|| oracle.rules())?;
        let (transaction, _) = stage(stack.transaction(), &rules, env).await?;
        transaction.commit().publish().perform(env).await?;
        Ok(Self {
            stack,
            oracle,
            analyzer,
            select: select.to_string(),
            subscription,
            leveled,
            mount,
            host,
            page: None,
            env,
        })
    }

    /// It, its edits drawn on a page too.
    fn drawn(mut self) -> Result<Self> {
        self.page = Some(Self::page_of(&self.subscription)?);
        Ok(self)
    }

    /// A page that holds nothing, of `subscription`'s markup.
    fn page_of(subscription: &Subscription) -> Result<HtmlMount<StringHost>> {
        let places = Places::shaped(&subscription.shaped, &dialog_html::policies())?;
        Ok(HtmlMount::new(StringHost::default(), places)?)
    }

    /// The page the edits drew.
    fn page(&self) -> Result<String> {
        Ok(self.page.as_ref().context("a page is drawn")?.host().html())
    }

    /// What a subscription opened now draws from nothing.
    async fn fresh_page(&self) -> Result<String> {
        let (mut leveled, mut mount, _) = Self::subscribe(&self.stack, &self.subscription)?;
        let mut page = Self::page_of(&self.subscription)?;
        page.apply(&mount.apply(leveled.poll(self.env).await?)?)?;
        Ok(page.host().html())
    }

    /// The value held agrees with what a fresh subscription folds its
    /// first frame to and with what the select answers, and the page the
    /// edits drew with the page drawn from nothing.
    async fn conforms(&self, step: &str) -> Result<()> {
        self.agree_now(step).await?;
        let (page, fresh) = (self.page()?, self.fresh_page().await?);
        if page != fresh {
            bail!("{step}: the edits draw\n  {page}\nand a fresh subscription\n  {fresh}");
        }
        Ok(())
    }

    /// A new subscription of `subscription`, holding nothing.
    fn subscribe(
        stack: &Stack,
        subscription: &Subscription,
    ) -> Result<(Leveled, Mount, ValueHost)> {
        let leveled = subscription.leveled(&Live::over(stack.clone()))?;
        let mount = Mount::new(leveled.chains().to_vec())?;
        Ok((leveled, mount, subscription.shaped.host()))
    }

    /// The edits of what changed since the last poll, folded in.
    async fn poll(&mut self) -> Result<Vec<Edit>> {
        let frame = self.leveled.poll(self.env).await?;
        let edits = self.mount.apply(frame)?;
        self.host.apply(&edits)?;
        if let Some(page) = &mut self.page {
            page.apply(&edits)?;
        }
        Ok(edits)
    }

    /// What a subscription opened now folds its first frame to.
    async fn fresh(&self) -> Result<Option<Syntax>> {
        let (mut leveled, mut mount, mut host) = Self::subscribe(&self.stack, &self.subscription)?;
        host.apply(&mount.apply(leveled.poll(self.env).await?)?)?;
        Ok(host.value())
    }

    /// The value held agrees with `expected`, with what a fresh
    /// subscription folds its first frame to, and with what the select
    /// answers.
    async fn agree(&self, step: &str, expected: Option<&str>) -> Result<()> {
        let held = self.host.value();
        let expected = expected.map(written).transpose()?;
        if held != expected {
            bail!(
                "{step}: the rule means\n  {}\nand the edits fold to\n  {}",
                shown(expected.as_ref()),
                shown(held.as_ref())
            );
        }
        self.agree_now(step).await
    }

    /// The value held agrees with what a fresh subscription folds its
    /// first frame to, with what the select answers, and with what the
    /// [`Oracle`] reads the rule to mean without its levels.
    async fn agree_now(&self, step: &str) -> Result<()> {
        let held = self.host.value();
        let fresh = self.fresh().await?;
        if held != fresh {
            bail!(
                "{step}: the edits fold to\n  {}\nand a fresh subscription to\n  {}",
                shown(held.as_ref()),
                shown(fresh.as_ref())
            );
        }
        let selected = self.selected().await?;
        if held != selected {
            bail!(
                "{step}: the edits fold to\n  {}\nand the select answers\n  {}",
                shown(held.as_ref()),
                shown(selected.as_ref())
            );
        }
        let meant = self
            .oracle
            .meant(&self.analyzer, &self.stack, self.env)
            .await?;
        if held != meant {
            bail!(
                "{step}: the edits fold to\n  {}\nand the rule, read row by row, means\n  {}",
                shown(held.as_ref()),
                shown(meant.as_ref())
            );
        }
        Ok(())
    }

    /// What the select answers: the value of its one row, or nothing for
    /// no row.
    async fn selected(&self) -> Result<Option<Syntax>> {
        let name = self
            .subscription
            .shaped
            .name
            .split_once('/')
            .map(|(_, name)| name)
            .context("a relation is domain/name")?;
        let checked = checked(&mut self.analyzer.clone(), &self.select)?;
        let mut values = Vec::new();
        for form in dialog_notation::answer(&self.stack, &checked, self.env)
            .await
            .forms
        {
            let dialog_notation::Answer::Rows(rows) = form.answered? else {
                bail!("{} answers no rows", self.select);
            };
            for row in rows {
                let value = row
                    .operand()
                    .and_then(|operand| operand.terms.get(name))
                    .with_context(|| format!("{row} holds no {name}"))?;
                values.push(value.clone());
            }
        }
        match <[Syntax; 1]>::try_from(values) {
            Ok([value]) => Ok(Some(value)),
            Err(values) if values.is_empty() => Ok(None),
            Err(values) => bail!("{} answers {} rows", self.select, values.len()),
        }
    }

    /// Send `text`, and fold the edits of what it changed.
    async fn change(&mut self, text: &str) -> Result<Vec<Edit>> {
        let checked = checked(&mut self.analyzer, text)?;
        let (transaction, _) = stage(self.stack.transaction(), &checked, self.env).await?;
        transaction.commit().publish().perform(self.env).await?;
        self.poll().await
    }
}

#[dialog_common::test]
async fn it_keeps_a_structure_four_levels_deep_as_its_rule_means_it() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut kept = Kept::open(stack, BOARDS, "(select (b:1 :board/view ?v))", &env).await?;
    kept.poll().await?;
    kept.agree("nothing yet", None).await?;
    for ((step, text, expected), said) in BOARD_STEPS.into_iter().zip(BOARD_EDITS) {
        let edits = kept.change(text).await?;
        kept.agree(step, Some(expected)).await?;
        let written: Vec<String> = edits
            .iter()
            .flat_map(|edit| kept.subscription.shaped.said(edit))
            .collect();
        assert_eq!(written, said, "{step}: the edits are {edits:?}");
    }
    Ok(())
}

/// The step of [`BOARD_STEPS`] whose rename reorders an item.
const ITEM_REORDERED: &str = "an item renamed past another, which by: orders";

/// The step of [`BOARD_STEPS`] that moves a card to another list.
const CARD_MOVED: &str = "a card moved to another list";

/// A structure six levels deep, the root and five repeats each inside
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

/// A card with items and tags moved to another list in the transaction
/// that renames one of its items past another: the card moves with what
/// is under it, and the item it carries stands where `by:` puts it now,
/// on a host that applied the edits as in a fresh subscription.
const CARRIED_STEPS: [(&str, &str, &str); 2] = [
    (
        "a card with two items and a tag, and another list",
        r#"(assert (b:1 :board/name "Home"))
           (assert (l:todo :list/board b:1 :list/name "To do"))
           (assert (l:done :list/board b:1 :list/name "Done"))
           (assert (c:1 :card/list l:todo :card/title "Milk"))
           (assert (i:1 :item/card c:1 :item/text "a 2 L" :item/done false))
           (assert (i:2 :item/card c:1 :item/text "m eggs" :item/done false))
           (assert (g:1 :tag/card c:1 :tag/text "shop"))"#,
        r#"{:name "Home"
            :lists [{:name "Done" :cards []}
                    {:name "To do"
                     :cards [{:title "Milk"
                              :items [{:text "a 2 L" :done false} {:text "m eggs" :done false}]
                              :tags [{:tag "shop"}]}]}]}"#,
    ),
    (
        "the card moved and an item it holds renamed past the other",
        r#"(assert (c:1 :card/list l:done))
           (assert (i:1 :item/text "z 2 L"))"#,
        r#"{:name "Home"
            :lists [{:name "Done"
                     :cards [{:title "Milk"
                              :items [{:text "m eggs" :done false} {:text "z 2 L" :done false}]
                              :tags [{:tag "shop"}]}]}
                    {:name "To do" :cards []}]}"#,
    ),
];

#[dialog_common::test]
async fn it_orders_what_a_moved_row_carries_as_its_rule_means_it() -> Result<()> {
    keeps(BOARDS, "(select (b:1 :board/view ?v))", &CARRIED_STEPS).await
}

/// A page that places the value of another shaped rule, a call: the
/// callee's lists stand in the page, kept by the page's levels.
const CALLED: &str = r#"
(claim (:board/name text) :app.board/name)
(claim (:board/open boolean) :app.board/open)
(claim (:list/board entity) :app.list/board)
(claim (:list/name text) :app.list/name)
(claim (:board/lists any) :app.board/lists)
(claim (:board/page any) :app.board/page)
(rule (?b :board/lists {:lists (... {:name ?ln} key: ?l by: ?ln)})
  (?b :board/open true)
  (?l :list/board ?b) (?l :list/name ?ln))
(rule (?b :board/page {:title ?bn :lists ?lists})
  (?b :board/name ?bn)
  (?b :board/lists {:lists ?lists}))
"#;

/// The page through its callee's answer and its absence: a part with no
/// answer leaves the page with none (§3.4), and a part with no rows
/// leaves it with an empty one.
const CALLED_STEPS: [(&str, &str, Option<&str>); 5] = [
    (
        "named and not open: the part has no answer, nor has the page",
        r#"(assert (b:1 :board/name "Home"))"#,
        None,
    ),
    (
        "opened with no lists",
        r#"(assert (b:1 :board/open true))"#,
        Some(r#"{:title "Home" :lists []}"#),
    ),
    (
        "a list",
        r#"(assert (l:1 :list/board b:1 :list/name "To do"))"#,
        Some(r#"{:title "Home" :lists [{:name "To do"}]}"#),
    ),
    (
        "renamed",
        r#"(assert (b:1 :board/name "Work"))"#,
        Some(r#"{:title "Work" :lists [{:name "To do"}]}"#),
    ),
    (
        "closed: the part goes, and the page with it",
        r#"(assert (b:1 :board/open false))"#,
        None,
    ),
];

#[dialog_common::test]
async fn it_keeps_a_page_that_calls_another_rule_as_its_rule_means_it() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut kept = Kept::open(stack, CALLED, "(select (b:1 :board/page ?v))", &env).await?;
    kept.poll().await?;
    kept.agree("nothing yet", None).await?;
    for (step, text, expected) in CALLED_STEPS {
        kept.change(text).await?;
        kept.agree(step, expected).await?;
    }
    Ok(())
}

/// Example (i) with no `key:` and no `by:` anywhere: each repeat is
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
/// product. A row written as a record alone, `(... {:name ?ln …})`, is
/// read as the repeat's terms, so its fields stand in the order of their
/// names.
const UNKEYED_STEPS: [(&str, &str, &str); 5] = [
    (
        "a board with a list and no card",
        r#"(assert (b:1 :board/name "Home"))
           (assert (l:1 :list/board b:1 :list/name "To do"))"#,
        r#"{:name "Home" :lists [{:cards [] :name "To do"}]}"#,
    ),
    (
        "a card with two items and two tags",
        r#"(assert (c:1 :card/list l:1 :card/title "Milk"))
           (assert (i:1 :item/card c:1 :item/text "2 L"))
           (assert (i:2 :item/card c:1 :item/text "oat"))
           (assert (g:1 :tag/card c:1 :tag/text "shop"))
           (assert (g:2 :tag/card c:1 :tag/text "cold"))"#,
        r#"{:name "Home"
            :lists [{:cards [{:items [{:text "2 L"} {:text "oat"}] :tags [{:tag "cold"} {:tag "shop"}] :title "Milk"}]
                     :name "To do"}]}"#,
    ),
    (
        "a second list before the first",
        r#"(assert (l:2 :list/board b:1 :list/name "Done"))"#,
        r#"{:name "Home"
            :lists [{:cards [] :name "Done"}
                    {:cards [{:items [{:text "2 L"} {:text "oat"}] :tags [{:tag "cold"} {:tag "shop"}] :title "Milk"}]
                     :name "To do"}]}"#,
    ),
    (
        "an item's text changed",
        r#"(assert (i:1 :item/text "3 L"))"#,
        r#"{:name "Home"
            :lists [{:cards [] :name "Done"}
                    {:cards [{:items [{:text "3 L"} {:text "oat"}] :tags [{:tag "cold"} {:tag "shop"}] :title "Milk"}]
                     :name "To do"}]}"#,
    ),
    (
        "a tag removed",
        r#"(retract (g:2 :tag/card c:1))"#,
        r#"{:name "Home"
            :lists [{:cards [] :name "Done"}
                    {:cards [{:items [{:text "3 L"} {:text "oat"}] :tags [{:tag "shop"}] :title "Milk"}]
                     :name "To do"}]}"#,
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

/// Rows ordered by a `by:` that two of them share: the tie is broken by
/// the key, and a row that joins, leaves or changes the tie moves as
/// that order says.
const TIED: &str = r#"
(claim (:app/name text) :app.app/name)
(claim (:item/title text) :app.item/title)
(claim (:item/rank integer) :app.item/rank)
(claim (:app/ranked any) :app.app/ranked)
(rule (?a :app/ranked {:items (... {:title ?t} key: ?i by: ?r)})
  (?a :app/name _)
  (?i :item/title ?t) (?i :item/rank ?r))
"#;

const TIED_STEPS: [(&str, &str, &str); 5] = [
    (
        "two rows of one rank: the key breaks the tie",
        r#"(assert (app:main :app/name "main"))
           (assert (i:2 :item/title "b" :item/rank 1))
           (assert (i:1 :item/title "a" :item/rank 1))"#,
        r#"{:items [{:title "a"} {:title "b"}]}"#,
    ),
    (
        "a row ranked before the tie",
        r#"(assert (i:3 :item/title "c" :item/rank 0))"#,
        r#"{:items [{:title "c"} {:title "a"} {:title "b"}]}"#,
    ),
    (
        "a row leaves the tie for after it",
        r#"(assert (i:1 :item/rank 2))"#,
        r#"{:items [{:title "c"} {:title "b"} {:title "a"}]}"#,
    ),
    (
        "it comes back into the tie, before the row of a later key",
        r#"(assert (i:1 :item/rank 1))"#,
        r#"{:items [{:title "c"} {:title "a"} {:title "b"}]}"#,
    ),
    (
        "a third row joins the tie at its key's place",
        r#"(assert (i:3 :item/rank 1))"#,
        r#"{:items [{:title "a"} {:title "b"} {:title "c"}]}"#,
    ),
];

#[dialog_common::test]
async fn it_breaks_a_tie_in_by_with_the_key() -> Result<()> {
    keeps(TIED, "(select (app:main :app/ranked ?v))", &TIED_STEPS).await
}
