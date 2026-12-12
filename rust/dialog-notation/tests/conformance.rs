//! The conformance of a view's two readings: the value its rule derives,
//! `(?s :rel {:html ?h})` selected through an analyzer that keeps no
//! view as a plan, drawn whole, and the view kept by its plan, mounted
//! and drawn from the edits of each change. After every change the two
//! draw the same HTML. Handlers are left out of the HTML both ways
//! (`dialog_html::StringHost` writes no listener): the value path binds
//! no handler that reads its event, so the two are not compared yet.
//!
//! This is the conformance test of `design/views/differential-
//! subscriptions.md`: a select's value and a subscription's changes to it
//! are two readings of one thing, and stay equal across adds, changes,
//! removals and reorders.

use anyhow::{Context, Result, bail};
use dialog_html::StringHost;
use dialog_html::markup::Markup;
use dialog_notation::live::{Live, Watched};
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::{Edit, Mount};
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::{Subscription, ValueHost};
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

/// `html`, as `StringHost` writes it, with each start tag's attributes
/// sorted by name. A value is quoted and escaped, so it holds no `"`.
fn sorted(html: &str) -> String {
    let mut out = String::with_capacity(html.len());
    let mut rest = html;
    while let Some(open) = rest.find('<') {
        out.push_str(&rest[..open]);
        let Some(close) = rest[open..].find('>') else {
            break;
        };
        let tag = &rest[open + 1..open + close];
        if tag.starts_with('/') {
            out.push_str(&rest[open..=open + close]);
        } else {
            let (name, attributes) = tag.split_once(' ').unwrap_or((tag, ""));
            let mut parts: Vec<&str> = Vec::new();
            let mut at = attributes;
            while !at.trim().is_empty() {
                at = at.trim_start();
                let end = match at.find('"') {
                    Some(quote) => at[quote + 1..]
                        .find('"')
                        .map(|end| quote + end + 2)
                        .unwrap_or(at.len()),
                    None => at.len(),
                };
                parts.push(&at[..end]);
                at = &at[end..];
            }
            parts.sort();
            out.push('<');
            out.push_str(name);
            for part in parts {
                out.push(' ');
                out.push_str(part);
            }
            out.push('>');
        }
        rest = &rest[open + close + 1..];
    }
    out.push_str(rest);
    out
}

/// `html`, attributes sorted ([`sorted`]), with the children of each
/// element whose start tag is `rows` in one order, so two drawings that
/// hold that repeat's rows in another order are equal. Every other
/// element's children keep their order. Void elements (`input`) hold
/// nothing.
fn unordered(html: &str, rows: &str) -> String {
    fn node(rest: &mut &str, rows: &str) -> Option<String> {
        if rest.is_empty() || rest.starts_with("</") {
            return None;
        }
        if !rest.starts_with('<') {
            let end = rest.find('<').unwrap_or(rest.len());
            let text = rest[..end].to_string();
            *rest = &rest[end..];
            return Some(text);
        }
        let close = rest.find('>')?;
        let open = rest[..=close].to_string();
        let name = rest[1..close].split(' ').next()?.to_string();
        *rest = &rest[close + 1..];
        if matches!(
            name.as_str(),
            "input" | "br" | "img" | "hr" | "meta" | "link"
        ) {
            return Some(open);
        }
        let mut children = Vec::new();
        while let Some(child) = node(rest, rows) {
            children.push(child);
        }
        if open == rows {
            children.sort();
        }
        let end = format!("</{name}>");
        if rest.starts_with(&end) {
            *rest = &rest[end.len()..];
        }
        Some(format!("{open}{}{end}", children.concat()))
    }
    let sorted = sorted(html);
    let mut rest = sorted.as_str();
    let mut all = Vec::new();
    while let Some(one) = node(&mut rest, rows) {
        all.push(one);
    }
    all.concat()
}

/// The markup values among `row`, an answered row: each value under
/// `:html`.
fn markups(row: &Syntax, into: &mut Vec<Syntax>) {
    match row {
        Syntax::Map(entries)
            if entries
                .iter()
                .any(|(key, _)| matches!(key, Syntax::Reference(name) if name == "html")) =>
        {
            for (key, value) in entries {
                if matches!(key, Syntax::Reference(name) if name == "html") {
                    into.push(value.clone());
                }
            }
        }
        Syntax::Application(_, operand) => {
            for item in &operand.items {
                markups(item, into);
            }
            for term in operand.terms.values() {
                markups(term, into);
            }
        }
        Syntax::Map(entries) => {
            for (_, value) in entries {
                markups(value, into);
            }
        }
        Syntax::Tuple(items) => {
            for item in items {
                markups(item, into);
            }
        }
        _ => {}
    }
}

/// A view kept both ways on one stack.
struct Both<'a, E> {
    stack: Stack,
    analyzer: Analyzer,
    /// The notebook read by an analyzer that keeps no view as a plan: its
    /// select of the view reads the value the rule derives.
    rules: Analyzer,
    /// The select of the view's value, read by [`Both::rules`].
    value: String,
    watched: Watched,
    mount: Mount,
    html: dialog_html::HtmlMount<StringHost>,
    env: &'a E,
}

impl<'a, E: dialog_notation::apply::Writer> Both<'a, E> {
    /// `notebook` installed on a fresh branch, and the view `relation` of
    /// `subject` kept both ways.
    async fn open(
        stack: Stack,
        notebook: &str,
        relation: &str,
        subject: &str,
        env: &'a E,
    ) -> Result<Self> {
        let mut analyzer = Analyzer::new()?
            .with_policies(dialog_html::policies())
            .with_view_plans();
        let installed = checked(&mut analyzer, notebook)?;
        let mut rules = Analyzer::new()?.with_policies(dialog_html::policies());
        checked(&mut rules, notebook)?;
        let (transaction, _) = stage(stack.transaction(), &installed, env).await?;
        transaction.commit().publish().perform(env).await?;
        let selected = checked(
            &mut analyzer,
            &format!("(select ({subject} {relation} {{:html ?html}}))"),
        )?;
        let plan = selected
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::View(plan) => Some((**plan).clone()),
                _ => None,
            })
            .with_context(|| format!("{relation} plans"))?;
        let places = Places::of(&plan)?;
        let given = plan.given.clone();
        let mut watched = Live::over(stack.clone()).watch(plan, given)?;
        let mount = Mount::new(watched.chains()?.to_vec())?;
        let html = dialog_html::HtmlMount::new(StringHost::default(), places)?;
        Ok(Self {
            stack,
            analyzer,
            rules,
            value: format!("(select ({subject} {relation} {{:html ?html}}))"),
            watched,
            mount,
            html,
            env,
        })
    }

    /// What the rule derives, drawn whole: one HTML text per answer.
    async fn derived(&mut self) -> Result<Vec<String>> {
        let checked = checked(&mut self.rules, &self.value)?;
        let mut drawn = Vec::new();
        for form in dialog_notation::answer(&self.stack, &checked, self.env)
            .await
            .forms
        {
            if let dialog_notation::Answer::Rows(rows) = form.answered? {
                for row in rows {
                    let mut found = Vec::new();
                    markups(&row, &mut found);
                    for markup in found {
                        let mut page = Markup::new(StringHost::default());
                        page.draw(&markup)?;
                        drawn.push(page.host().html());
                    }
                }
            }
        }
        // Every drawing the rule derives, none merged: a page derived
        // twice is two, and the plan draws one.
        drawn.sort();
        Ok(drawn)
    }

    /// What the plan's mount draws after the edits of what changed.
    async fn mounted(&mut self) -> Result<Vec<String>> {
        let frame = self.watched.frame(self.env).await?;
        let edits = self.mount.apply(frame)?;
        self.html.apply(&edits)?;
        let html = self.html.host().html();
        Ok(match html.is_empty() {
            true => Vec::new(),
            false => vec![html],
        })
    }

    /// Both drawings agree, now, each with every element's attributes in
    /// one order (a record's members have none, and the value path writes
    /// them sorted), and where `order` is [`Order::Free`], the rows of the
    /// one repeat it names in one order too.
    async fn agree(&mut self, step: &str, order: Order) -> Result<()> {
        let shape = |html: &String| match order {
            Order::Kept => sorted(html),
            Order::Free(rows) => unordered(html, rows),
        };
        let mounted: Vec<String> = self.mounted().await?.iter().map(shape).collect();
        let derived: Vec<String> = self.derived().await?.iter().map(shape).collect();
        if mounted != derived {
            bail!("{step}: the rule derives\n  {derived:?}\nand the plan draws\n  {mounted:?}");
        }
        Ok(())
    }

    /// Send `text`, and check both still agree.
    async fn change(&mut self, step: &str, text: &str, order: Order) -> Result<()> {
        let checked = checked(&mut self.analyzer, text)?;
        let (transaction, _) = stage(self.stack.transaction(), &checked, self.env).await?;
        transaction.commit().publish().perform(self.env).await?;
        self.agree(step, order).await
    }
}

/// Whether the two drawings must hold their rows in one order.
#[derive(Clone, Copy)]
enum Order {
    /// They must: the rows are known by a keyed read, which orders them
    /// both ways.
    Kept,
    /// The rows of the repeat under the element whose start tag is this,
    /// attributes sorted, need not. The rule orders rows of no keyed read
    /// by the row's markup value and the plan by the row's entity: a
    /// known disagreement (`it_orders_unkeyed_rows_apart`), which the
    /// general design closes with an order value apart from identity
    /// (`design/views/differential-subscriptions.md`). Everything else
    /// keeps its order.
    Free(&'static str),
}

/// The start tag of the todo list's rows.
const TODO_ROWS: &str = r#"<ul class="todo-list">"#;

/// The start tag of the item list's rows.
const ITEM_ROWS: &str = r#"<ul class="items">"#;

/// `notebook`'s view `relation` of `subject`, kept both ways from no
/// data over the steps, each a `(label, notation)`: the two agree before
/// the first and after each.
async fn conforms(
    notebook: &str,
    relation: &str,
    subject: &str,
    steps: &[(&str, &str)],
    order: Order,
) -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut both = Both::open(stack, notebook, relation, subject, &env).await?;
    both.agree("drawn first", order).await?;
    for (step, text) in steps {
        both.change(step, text, order).await?;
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
    conforms(
        ITEMS,
        ":app/list",
        "app:main",
        &ITEM_STEPS,
        Order::Free(ITEM_ROWS),
    )
    .await
}

/// Rows of no keyed read are ordered apart: by the row's markup value in
/// the rule (`Tea`'s row before `Milk`'s here), by the row's entity in the
/// plan. Pinned as it stands, to change with the order value of the
/// general design.
#[dialog_common::test]
async fn it_orders_unkeyed_rows_apart() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut both = Both::open(stack, ITEMS, ":app/list", "app:main", &env).await?;
    both.change("several rows", ITEM_STEPS[0].1, Order::Free(ITEM_ROWS))
        .await?;
    both.change("several rows", ITEM_STEPS[1].1, Order::Free(ITEM_ROWS))
        .await?;
    let mounted = both.mounted().await?;
    let derived = both.derived().await?;
    assert_ne!(
        mounted.iter().map(|h| sorted(h)).collect::<Vec<_>>(),
        derived.iter().map(|h| sorted(h)).collect::<Vec<_>>(),
        "the two order the rows apart"
    );
    Ok(())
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

/// The sidebar's rows are keyed, so its two readings agree in order too,
/// across the reorder.
#[dialog_common::test]
async fn it_keeps_the_layered_sidebar_as_its_rule_derives_it() -> Result<()> {
    conforms(
        LAYERED,
        ":todo/sidebar",
        "cfg:sidebar",
        &LAYERED_STEPS,
        Order::Kept,
    )
    .await
}

#[dialog_common::test]
async fn it_keeps_the_layered_list_as_its_rule_derives_it() -> Result<()> {
    conforms(
        LAYERED,
        ":todo/list",
        "cfg:sidebar",
        &LAYERED_STEPS,
        Order::Free(TODO_ROWS),
    )
    .await
}

#[dialog_common::test]
async fn it_keeps_the_layered_page_as_its_rule_derives_it() -> Result<()> {
    conforms(
        LAYERED,
        ":todo/page",
        "cfg:sidebar",
        &LAYERED_STEPS,
        Order::Free(TODO_ROWS),
    )
    .await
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

/// A select of a shaped rule's value, subscribed on one stack, its edits
/// folded into a value.
struct Kept<'a, E> {
    stack: Stack,
    analyzer: Analyzer,
    /// The select, as written.
    select: String,
    subscription: Subscription,
    leveled: Leveled,
    mount: Mount,
    host: ValueHost,
    env: &'a E,
}

impl<'a, E: dialog_notation::apply::Writer> Kept<'a, E> {
    /// `notebook` installed on `stack`, and `select`, a select of the
    /// value of one subject of its shaped rule, subscribed.
    async fn open(stack: Stack, notebook: &str, select: &str, env: &'a E) -> Result<Self> {
        let mut analyzer = Analyzer::new()?;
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
        Ok(Self {
            stack,
            analyzer,
            select: select.to_string(),
            subscription,
            leveled,
            mount,
            host,
            env,
        })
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
    for (step, text, expected) in BOARD_STEPS {
        let edits = kept.change(text).await?;
        kept.agree(step, Some(expected)).await?;
        // A card that goes takes its items and tags with it: one edit.
        if step == CARD_REMOVED {
            let [Edit::Remove { path }] = edits.as_slice() else {
                bail!("{step}: a card removed is one remove, and the edits are {edits:?}");
            };
            assert_eq!(
                path.len(),
                3,
                "the card's path is the board, its list and the card"
            );
        }
        // A rename past a sibling changes the order alone: the item is
        // set and moved, and stays the row it was.
        if step == ITEM_REORDERED {
            let [Edit::Move { from, to, after }, Edit::Set { path, .. }] = edits.as_slice() else {
                bail!("{step}: a reorder is a move and a set, and the edits are {edits:?}");
            };
            assert_eq!(from, to, "the item stays where its parents are");
            assert_eq!(from, path, "the item moved is the item set");
            assert!(after.is_some(), "the item goes after its sibling");
        }
        // A card moved to another list goes with its items and tags.
        if step == CARD_MOVED {
            let [Edit::Move { from, to, .. }] = edits.as_slice() else {
                bail!("{step}: a card moved is one move, and the edits are {edits:?}");
            };
            assert_ne!(from, to, "the card moves to another list");
        }
    }
    Ok(())
}

/// The step of [`BOARD_STEPS`] whose rename reorders an item.
const ITEM_REORDERED: &str = "an item renamed past another, which by: orders";

/// The step of [`BOARD_STEPS`] that moves a card to another list.
const CARD_MOVED: &str = "a card moved to another list";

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
