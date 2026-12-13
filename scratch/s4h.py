p='rust/dialog-notation/examples/layered_todo/host.rs'
s=open(p).read()
def rep(a,b,count=1):
    global s
    assert s.count(a)==count, (a, s.count(a))
    s=s.replace(a,b)
rep('''//! The view is kept as `design/views/direction.md` decided: the engine
//! folds its rows ([`Live::watch`]), the mount layer turns each frame into
//! edits addressed by key path ([`Mount`]), and `dialog-html` applies the
//! edits to a [`WireHost`] ([`HtmlMount`]), which records them as
//! [`WireOp`]s.''','''//! The view is kept as `design/views/differential-subscriptions.md`
//! says: the select of the page is a subscription of the shape of its
//! value, whose levels the engine keeps ([`Leveled`]), the mount layer
//! turns each frame into edits addressed by key path ([`Mount`]), and
//! `dialog-html` applies the edits to a [`WireHost`] ([`HtmlMount`]),
//! which records them as [`WireOp`]s.''')
rep('''use dialog_notation::live::{Live, Watched};
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;''','''use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::Subscription;''')
rep('''/// The view a page is, kept: the engine's maintenance of it, its mount,
/// and the nodes it is drawn as.
struct Kept {
    watched: Watched,
    mount: Mount,
    html: HtmlMount<WireHost>,
}

impl Kept {
    /// The view of `plan`, kept on `stack`, drawn from nothing.
    fn new(stack: &Stack, plan: dialog_notation::Plan) -> Result<Self> {
        let places = Places::of(&plan)?;
        let given = plan.given.clone();
        let mut watched = Live::over(stack.clone()).watch(plan, given)?;
        let mount = Mount::new(watched.chains()?.to_vec())?;
        Ok(Self {
            watched,
            mount,
            html: HtmlMount::new(WireHost::new(), places)?,
        })
    }

    /// The ops of what changed since the last step.
    async fn step<E: Writer>(&mut self, env: &E) -> Result<Vec<WireOp>> {
        let frame = self.watched.frame(env).await?;''','''/// The view a page is, kept: the engine's maintenance of it, its mount,
/// and the nodes it is drawn as.
struct Kept {
    leveled: Leveled,
    mount: Mount,
    html: HtmlMount<WireHost>,
}

impl Kept {
    /// The view `subscription` selects, kept on `stack`, drawn from
    /// nothing.
    fn new(stack: &Stack, subscription: &Subscription) -> Result<Self> {
        let places = Places::shaped(&subscription.shaped, &dialog_html::policies())?;
        let leveled = subscription.leveled(&Live::over(stack.clone()))?;
        let mount = Mount::new(leveled.chains().to_vec())?;
        Ok(Self {
            leveled,
            mount,
            html: HtmlMount::new(WireHost::new(), places)?,
        })
    }

    /// The ops of what changed since the last step.
    async fn step<E: Writer>(&mut self, env: &E) -> Result<Vec<WireOp>> {
        let frame = self.leveled.poll(env).await?;''')
rep('''    analyzer: Analyzer,
    plan: dialog_notation::Plan,
    kept: Kept,''','''    analyzer: Analyzer,
    subscription: Subscription,
    kept: Kept,''')
rep('''        let mut analyzer = Analyzer::new()?
            .with_policies(dialog_html::policies())
            .with_view_plans();''','''        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());''')
rep('''        let plans: Vec<dialog_notation::Plan> = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::View(plan) => Some((**plan).clone()),
                _ => None,
            })
            .collect();
        let [plan] = <[dialog_notation::Plan; 1]>::try_from(plans)
            .map_err(|plans| HostError::Views(plans.len()))?;
        let mut kept = Kept::new(&stack, plan.clone())?;''','''        let selected: Vec<Subscription> = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Subscribed(subscription) => Some((**subscription).clone()),
                _ => None,
            })
            .collect();
        let [subscription] = <[Subscription; 1]>::try_from(selected)
            .map_err(|selected| HostError::Views(selected.len()))?;
        let mut kept = Kept::new(&stack, &subscription)?;''')
rep('''            analyzer,
            plan,
            kept,''','''            analyzer,
            subscription,
            kept,''')
rep('''        let mut kept = Kept::new(&self.stack, self.plan.clone())?;''','''        let mut kept = Kept::new(&self.stack, &self.subscription)?;''')
open(p,'w').write(s)
