p = "rust/dialog-notation/src/view/leveled.rs"
s = open(p).read()
def rep(a, b):
    global s
    assert a in s, a[:80]
    s = s.replace(a, b, 1)
rep("""/// A level subscription of a chain's nested fold, by its depth.
enum Standing {
    One(Box<LevelSubscription<PremiseQuery, PremiseQuery>>),
    Two(Box<LevelSubscription<PremiseQuery, Fold<PremiseQuery, PremiseQuery>>>),
    Three(Box<LevelSubscription<PremiseQuery, lower::Two<PremiseQuery>>>),
    Four(Box<LevelSubscription<PremiseQuery, lower::Three<PremiseQuery>>>),
}""", """/// A level subscription of a chain's nested fold: one level, or a level
/// over the levels below it, to any depth.
enum Standing {
    One(Box<LevelSubscription<PremiseQuery, PremiseQuery>>),
    Deep(Box<LevelSubscription<PremiseQuery, Deep<PremiseQuery>>>),
}""")
rep("""            Standing::One($subscription) => $then,
            Standing::Two($subscription) => $then,
            Standing::Three($subscription) => $then,
            Standing::Four($subscription) => $then,""", """            Standing::One($subscription) => $then,
            Standing::Deep($subscription) => $then,""")
rep("""                Nested::One(fold) => Standing::One(Box::new(levels!(live, fold))),
                Nested::Two(fold) => Standing::Two(Box::new(levels!(live, fold))),
                Nested::Three(fold) => Standing::Three(Box::new(levels!(live, fold))),
                Nested::Four(fold) => Standing::Four(Box::new(levels!(live, fold))),""",
"""                Nested::One(fold) => Standing::One(Box::new(levels!(live, fold))),
                Nested::Deep(fold) => Standing::Deep(Box::new(levels!(live, fold))),""")
rep("use dialog_query::Fold;\n", "use dialog_query::query::Deep;\n")
rep("use super::lower::{self, Level,", "use super::lower::{Level,")
open(p, "w").write(s)
print("ok")
