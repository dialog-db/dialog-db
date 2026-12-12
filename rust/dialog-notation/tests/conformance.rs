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
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::{Analyzer, Checked, Step, Syntax, check, stage};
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
