p = "rust/dialog-repository/src/repository/branch/subscription/fold/deep.rs"
s = open(p).read()
def rep(a, b, n=1):
    global s
    assert a in s, a[:70]
    s = s.replace(a, b, n)
rep("    One(FoldSubscription<Q, Q, Subscription<Q>>),", "    One(Box<FoldSubscription<Q, Q, Subscription<Q>>>),")
rep("DeepSubscription::One(level) => FoldInput::", "DeepSubscription::One(level) => FoldInput::", 1)
s = s.replace("DeepSubscription::One(level) => FoldInput::recomputes(level)", "DeepSubscription::One(level) => FoldInput::recomputes(&**level)")
s = s.replace("DeepSubscription::One(level) => FoldInput::maintenances(level)", "DeepSubscription::One(level) => FoldInput::maintenances(&**level)")
s = s.replace("DeepSubscription::One(level) => FoldInput::projection(level)", "DeepSubscription::One(level) => FoldInput::projection(&**level)")
rep("DeepSubscription::One(level) => DeepSubscription::One(level.lay(laid)),",
    "DeepSubscription::One(level) => DeepSubscription::One(Box::new((*level).lay(laid))),")
rep("DeepSubscription::More(level) => DeepSubscription::More(Box::new(level.lay(laid))),",
    "DeepSubscription::More(level) => DeepSubscription::More(Box::new((*level).lay(laid))),")
rep("Deep::One(fold) => DeepSubscription::One(fold.stand_over_branch(branch)),",
    "Deep::One(fold) => DeepSubscription::One(Box::new(fold.stand_over_branch(branch))),")
rep("Deep::One(fold) => DeepSubscription::One(fold.stand_over_stack(stack)),",
    "Deep::One(fold) => DeepSubscription::One(Box::new(fold.stand_over_stack(stack))),")
open(p, "w").write(s)
print("ok")
