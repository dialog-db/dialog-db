//! Opening a page of a view: from the text of the view to the page.

use std::future::Future;
use std::pin::Pin;

use anyhow::{Result, anyhow, bail};
use dialog_corpus::{Cardinality, Value};
use dialog_html::{HtmlMount, StringHost, policies};
use dialog_notation::live::Live;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::{Analyzer, Step, check};

use super::{Outcome, Prepared};
use crate::env::{Env, assert_all, entity, fact, text};

/// A page with a list in a list: the items of a page, and in each the
/// messages of the page that name it. Six premises, two joined both ways.
const VIEW: &str = r#"
    (claim :s/title :the xyz.s/title :as text)
    (claim :s/name :the xyz.s/name :as text)
    (claim :s/has :the xyz.s/has :as entity)
    (claim :s/to :the xyz.s/to :as entity)
    (claim :s/block :the xyz.s/block :as entity)
    (claim :s/view :the xyz.s/view :as {:html any})
    (view/html (?p :s/view ?view)
      (?p :s/title ?t)
      (?p :s/has* ?r)
      (?p :s/to* ?m)
      (?m :s/block* ?r)
      (?m :s/name ?x)
      (?view = [:main [:h1 ?t] [:div ... (distinct [:p {:of ?r} [:div ... (distinct [:p ?x])]])]]))
    (select (id:page-0 :s/view {:html ?view}))"#;

struct Open {
    env: Env,
}

impl Prepared for Open {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            let analyzer = Analyzer::new()?.with_policies(policies());
            let checked = check(&analyzer, &self.env.branch, VIEW, &self.env.operator).await?;
            if let Some(refused) = checked.refusals().next() {
                bail!("{}", refused.message);
            }
            let subscription = checked
                .steps()
                .iter()
                .find_map(|step| match step {
                    Step::Subscribed(subscription) => Some(subscription),
                    _ => None,
                })
                .ok_or_else(|| anyhow!("the select of a view is kept"))?;
            let mut levels = Live::new(self.env.branch.clone()).watch(subscription)?;
            let mut mount = Mount::new(levels.chains().to_vec())?;
            let places = Places::shaped(&subscription.shaped, &policies())?;
            let mut page = HtmlMount::new(StringHost::default(), places)?;
            let edits = mount.apply(levels.poll(&self.env.operator).await?)?;
            page.apply(&edits)?;
            Ok(Outcome::from([("edits".into(), edits.len() as u64)]))
        })
    }
}

/// `view-open`: a page of `size` items, then the page opened from the text
/// of its view: checked, made into the rules it is kept by, read and drawn.
pub async fn open(size: usize) -> Result<Box<dyn Prepared>> {
    let env = Env::open().await?;
    let page = entity("page", 0);
    let mut facts = vec![fact(&page, "xyz.s/title", text("Home"))];
    for index in 0..size {
        let (item, message) = (entity("item", index), entity("message", index));
        facts.extend([
            fact(&page, "xyz.s/has", Value::Entity(item.clone())),
            fact(&page, "xyz.s/to", Value::Entity(message.clone())),
            fact(&message, "xyz.s/block", Value::Entity(item)),
            fact(&message, "xyz.s/name", text(format!("name-{index}"))),
        ]);
    }
    env.commit(assert_all(facts, Cardinality::Many)).await?;
    Ok(Box::new(Open { env }))
}
