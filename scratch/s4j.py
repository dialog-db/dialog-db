p='rust/dialog-notation/tests/conformance.rs'
s=open(p).read()
head_end=s.index('/// A view kept both ways on one stack.')
items_start=s.index('/// Items with a title, listed.')
layered_start=s.index('const LAYERED: &str')
boards_start=s.index('/// Boards hold lists, lists hold cards')

header='''//! The conformance of a structured value's two readings
//! (`design/views/differential-subscriptions.md`): the value a select of
//! a shaped rule answers, and the fold of the edits a subscription of it
//! makes as the data changes. After every change, every fixture, the
//! value the edits fold to is the one the rule means, written out by
//! hand where the fixture is small, the one a subscription opened then
//! folds its first frame to, and the one the select answers.
//!
//! A view is such a rule, its value markup: it is drawn on a page by the
//! same edits, and after every change the page drawn from them is the
//! page drawn from nothing.

use anyhow::{Context, Result, bail};
use dialog_html::{HtmlMount, StringHost};
use dialog_notation::live::Live;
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

'''

views='''/// `notebook`'s view `relation` of `subject` kept from no data over the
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

'''

items_end=s.index('const LAYERED: &str')
items=s[items_start:items_end]
# drop the old order test and the Order argument
start=items.index('/// Rows of no keyed read are ordered apart')
items=items[:start]+'''/// The rows of a repeat with no `key:` are told apart, and ordered, by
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
    let at = |title: &str| page.find(title).with_context(|| format!("{title} in {page}"));
    assert!(at("Milk")? < at("Bread")? && at("Bread")? < at("Tea")?, "{page}");
    Ok(())
}

'''
items=items.replace('''        &ITEM_STEPS,
        Order::Free(ITEM_ROWS),
    )''','''        &ITEM_STEPS,
    )''')

layered=s[layered_start:boards_start]
layered=layered.replace('''        &LAYERED_STEPS,
        Order::Kept,
    )''','''        &LAYERED_STEPS,
    )''')
layered=layered.replace('''        &LAYERED_STEPS,
        Order::Free(TODO_ROWS),
    )''','''        &LAYERED_STEPS,
    )''')
layered=layered.replace('''/// The sidebar's rows are keyed, so its two readings agree in order too,
/// across the reorder.
''','''/// The sidebar's rows are told apart by their layer and stand in the
/// order of its rank: a reorder moves a row, on the page as in the value.
''')
assert 'Order::' not in layered, layered

rest=s[boards_start:]
s=header+views+items+layered+rest

# Kept gains a page
def rep(a,b):
    global s
    assert s.count(a)==1, a
    s=s.replace(a,b)
rep('''    mount: Mount,
    host: ValueHost,
    env: &'a E,
}
''','''    mount: Mount,
    host: ValueHost,
    /// The page the edits draw, where its value is markup.
    page: Option<HtmlMount<StringHost>>,
    env: &'a E,
}
''')
rep('''        let mut analyzer = Analyzer::new()?;
        let installed = checked(&mut analyzer, notebook)?;''','''        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let installed = checked(&mut analyzer, notebook)?;''')
rep('''            mount,
            host,
            env,
        })
    }
''','''            mount,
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
            bail!("{step}: the edits draw\\n  {page}\\nand a fresh subscription\\n  {fresh}");
        }
        Ok(())
    }
''')
rep('''        let edits = self.mount.apply(frame)?;
        self.host.apply(&edits)?;
        Ok(edits)''','''        let edits = self.mount.apply(frame)?;
        self.host.apply(&edits)?;
        if let Some(page) = &mut self.page {
            page.apply(&edits)?;
        }
        Ok(edits)''')
rep('''                shown(held.as_ref())
            );
        }
        let fresh = self.fresh().await?;''','''                shown(held.as_ref())
            );
        }
        self.agree_now(step).await
    }

    /// The value held agrees with what a fresh subscription folds its
    /// first frame to, and with what the select answers.
    async fn agree_now(&self, step: &str) -> Result<()> {
        let held = self.host.value();
        let fresh = self.fresh().await?;''')
open(p,'w').write(s)
