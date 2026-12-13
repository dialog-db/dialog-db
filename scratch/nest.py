p = "rust/dialog-notation/src/view/lower.rs"
s = open(p).read()
def rep(a, b):
    global s
    assert a in s, a[:80]
    s = s.replace(a, b, 1)

rep("""//! A fold's depth is its type, so a line is built by [`nest`] into one of
//! [`DEPTH`] concrete types and a deeper view is refused with
//! [`LowerError::Deep`]. The cap is temporary: it goes when the engine
//! has a level type whose depth is set at run time, and `nest` is then
//! the one function to replace.
""", """//! A line of any depth is built by [`nest`]: one level is a [`Fold`] of
//! its rows' query over itself, and a deeper line a fold over a [`Deep`],
//! the engine's nested fold whose depth is set at run time.
""")
rep("""/// The deepest line [`nest`] builds: the number of fold types it knows.
pub const DEPTH: usize = 4;

""", "")
start = s.index("    /// A chain is deeper than [`nest`] builds.\n")
end = s.index("    /// A chain's levels and the queries of their rows differ in number")
s = s[:start] + s[end:]

start = s.index("/// A fold of one level over `I`, its rows' query `Q`.")
end = s.index("/// The level at `depth` of `levels`, folding `inputs` under the rows of")
s = s[:start] + """/// A chain's nested fold: one level, or a level over the levels below
/// it, to any depth.
#[derive(Clone, Debug)]
pub enum Nested<Q> {
    /// One level.
    One(Fold<Q, Q>),
    /// A level over the levels below it.
    Deep(Fold<Q, Deep<Q>>),
}

impl<Q> Nested<Q> {
    /// How many levels it folds.
    pub fn depth(&self) -> usize {
        match self {
            Nested::One(_) => 1,
            Nested::Deep(fold) => 1 + fold.inputs().depth(),
        }
    }
}

""" + s[end:]

start = s.index("pub fn nest<Q: Application + Clone>(")
end = s.index("\n}\n", start) + 3
s = s[:start] + """pub fn nest<Q: Application + Clone>(
    view: &str,
    levels: &[Level],
    queries: &[Q],
) -> Result<Nested<Q>, LowerError> {
    if levels.len() != queries.len() {
        return Err(LowerError::Mismatched {
            view: view.to_string(),
            levels: levels.len(),
            queries: queries.len(),
        });
    }
    let at = |depth: usize| queries[depth].clone();
    let Some(last) = levels.len().checked_sub(1) else {
        return Err(LowerError::Empty {
            view: view.to_string(),
        });
    };
    let leaf = level(view, levels, last, at(last), at(last))?;
    if last == 0 {
        return Ok(Nested::One(leaf));
    }
    // From the innermost level out: each a fold over the ones below.
    let mut below = Deep::One(leaf);
    for depth in (1..last).rev() {
        below = Deep::More(Box::new(level(view, levels, depth, at(depth), below)?));
    }
    Ok(Nested::Deep(level(view, levels, 0, at(0), below)?))
}
""" + s[end:]
s = s.replace("use dialog_query::{\n    Application, Constraint, Fold,", "use dialog_query::query::Deep;\nuse dialog_query::{\n    Application, Constraint, Fold,", 1)
open(p, "w").write(s)
print("ok")
