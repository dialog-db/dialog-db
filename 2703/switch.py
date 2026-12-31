p='rust/dialog-query/src/concept/query/fixpoint/reused.rs'
s=open(p).read()
def r(a,b):
    global s
    assert a in s,a
    s=s.replace(a,b,1)
r('const ASKED: usize = 1;','fn zb(name: &str, or: usize) -> usize { std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or) }')
r('const AGAIN: usize = 512;','fn _again() {}')
r('if self.asked < ASKED {','if self.asked < zb("ZASKED", 1) {')
r('again: AGAIN,','again: zb("ZAGAIN", 512),')
r('            rows: joined,','            rows: zb("ZROOM", joined),')
r('        let mut left = plan.steps.iter().map(','        if super::super::ZB_OFF.load(std::sync::atomic::Ordering::SeqCst) { return None; }\n        let mut left = plan.steps.iter().map(')
r('''                Box::pin(self.choose(split, plan, &partial, room, env, descent)).await?;''','''                Box::pin(self.choose(split, plan, &partial, room, env, descent)).await?;
                let way = match &self.way { Way::Planned => 0, Way::AsPlanned => 1, Way::Tied(..) => 2, Way::Among(..) => 3 };
                if way > 0 { super::super::ZB_WAYS[way].fetch_add(1, std::sync::atomic::Ordering::SeqCst); }''')
open(p,'w').write(s)
p='rust/dialog-query/src/concept/query.rs'
s=open(p).read()
s+='''
/// Scratch: true turns the change off.
pub static ZB_OFF: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// Scratch: how many stages chose each way.
pub static ZB_WAYS: [std::sync::atomic::AtomicUsize; 5] = [const { std::sync::atomic::AtomicUsize::new(0) }; 5];
'''
open(p,'w').write(s)
