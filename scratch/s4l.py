p='rust/dialog-html/tests/pages.rs'
s=open(p).read()
def rep(a,b):
    global s
    assert s.count(a)==1, a
    s=s.replace(a,b)
rep('''//! An agreed page, kept as a plan, drawn from a real branch on a wire
//! host:''','''//! An agreed page, kept as the subscription of its shape, drawn from a
//! real branch on a wire host:''')
rep('''use dialog_notation::live::{Live, Watched};
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::{Analyzer, Checked, Plan, Step, check, parse, stage};''','''use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Checked, Step, check, parse, stage};''')
rep('''                    [:input {:onchange (:item/rename! {:item ?item :title .target.value})}]])]))''','''                    [:input {:onchange (:item/rename! {:item ?item :title .target.value})}]]
                  key: ?item)]))''')
rep('''             (... [:li {:data-item ?item} ?title])]))''','''             (... [:li {:data-item ?item} ?title] key: ?item)]))''')
rep('''    watched: Watched,
    mount: Mount,''','''    leveled: Leveled,
    mount: Mount,''')
rep('''        let mut analyzer = Analyzer::new()?
            .with_policies(dialog_html::policies())
            .with_view_plans();''','''        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());''')
rep('''        let plan: Plan = select
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::View(plan) => Some((**plan).clone()),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("no view: {:?}", select.steps()))?;
        let places = Places::of(&plan)?;
        let stack = branch.stack().perform(&operator).await?;
        let given = plan.given.clone();
        let mut watched = Live::over(stack).watch(plan, given)?;
        let mount = Mount::new(watched.chains()?.to_vec())?;''','''        let subscription: Subscription = select
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Subscribed(subscription) => Some((**subscription).clone()),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("no view: {:?}", select.steps()))?;
        let places = Places::shaped(&subscription.shaped, &dialog_html::policies())?;
        let stack = branch.stack().perform(&operator).await?;
        let leveled = subscription.leveled(&Live::over(stack))?;
        let mount = Mount::new(leveled.chains().to_vec())?;''')
rep('''            branch,
            watched,
            mount,''','''            branch,
            leveled,
            mount,''')
rep('''            .apply(self.watched.frame(&self.operator).await?)?;''','''            .apply(self.leveled.poll(&self.operator).await?)?;''')
open(p,'w').write(s)
