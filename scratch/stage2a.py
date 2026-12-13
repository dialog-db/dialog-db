import os
os.chdir(os.path.join(os.path.dirname(__file__), "..", "rust", "dialog-notation"))

p = 'src/view/shape.rs'
s = open(p).read()
anchor = "/// Give out `pool` among part `at` and the parts below it: each repeat"
new = open(os.path.join(os.path.dirname(__file__), "subscription.rs.txt")).read()
assert anchor in s
s = s.replace(anchor, new + anchor, 1)
s = s.replace("#[cfg(feature = \"repository\")]\nuse dialog_corpus::Value;\n", "use dialog_corpus::Value;\n")
open(p, 'w').write(s)

p = 'src/live.rs'
s = open(p).read()
old = '''    #[error(transparent)]
    Lower(#[from] crate::view::lower::LowerError),'''
new = '''    #[error(transparent)]
    Lower(#[from] crate::view::lower::LowerError),
    /// A frame the mount did not take.
    #[error(transparent)]
    Mount(#[from] crate::view::mount::MountError),
    /// Edits a value host did not take.
    #[error(transparent)]
    Host(#[from] crate::view::shape::HostError),'''
assert old in s
s = s.replace(old, new, 1)
open(p, 'w').write(s)

p = 'src/compile.rs'
s = open(p).read()
old = '''    Shaped(Box<crate::view::shape::Shaped>),
'''
new = '''    Shaped(Box<crate::view::shape::Shaped>),
    /// A select of a shaped rule's value: answered by folding the first
    /// frame of its subscription, and kept by the same levels. Nothing of
    /// it is written.
    Subscribed(Box<crate::view::shape::Subscription>),
'''
assert old in s
s = s.replace(old, new, 1)
open(p, 'w').write(s)

p = 'src/apply.rs'
s = open(p).read()
old = '''            Step::Query(_) | Step::Select(_) | Step::View(_) => {'''
new = '''            Step::Query(_) | Step::Select(_) | Step::View(_) | Step::Subscribed(_) => {'''
assert old in s
s = s.replace(old, new, 1)
old = '''            Step::View(plan) => match live.rendered(plan, plan.given.as_ref(), env).await {'''
new = '''            Step::Subscribed(subscription) => match subscription.answer(&live, env).await {
                Ok(rows) => (Ok(Answer::Rows(rows)), Vec::new(), &no_names),
                Err(error) => (Err(error), Vec::new(), &no_names),
            },
            Step::View(plan) => match live.rendered(plan, plan.given.as_ref(), env).await {'''
assert old in s
s = s.replace(old, new, 1)
open(p, 'w').write(s)
print("ok")
