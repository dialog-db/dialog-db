p = 'rust/dialog-notation/src/view/shape.rs'
s = open(p).read()

def rep(old, new, count=1):
    global s
    assert s.count(old) >= 1, old
    s = s.replace(old, new, count)

rep('''//! ```clj
//! (rule (?b :app.board/view {:name  ?bn
//!                            :lists (... {:name ?ln} key: ?l by: ?ln)})
//!   (?b :board/name ?bn)
//!   (?l :list/board ?b) (?l :list/name ?ln))
//! ```
//!
//! has a value that changes as its shape says: a hole is replaced whole,
//! a record field by field, a tuple position by position, and a repeat,
//! `(... ROW key: ?k by: ?o)`, row by row. The value is a tree of
//! **parts**: the root, one per subject, and a repeat under it, each a
//! level of the engine's leveled subscriptions ([`super::leveled`]),
//! whose rows are told apart by its key. The premises a part reads are
//! the ones only its row names, found transitively: a premise belongs to
//! the innermost part whose row is the first to name one of its
//! variables.
//!
//! A part's rows stand in the order of `by:` and then of their key. A
//! row is told apart by `key:`, or else by every variable the part
//! ranges over. Its order is no part of its key: a change of `by:` alone
//! moves the row, which stays the row it was (`Edit::Move`).''', '''//! ```clj
//! (rule (?b :app.board/view {:name  ?bn
//!                            :lists (... {:name ?ln})})
//!   (?b :board/name ?bn)
//!   (?l :list/board ?b) (?l :list/name ?ln))
//! ```
//!
//! has a value that changes as its shape says: a hole is replaced whole,
//! a record field by field, a tuple position by position, and a repeat,
//! `(... ROW)`, row by row. The value is a tree of **parts**: the root,
//! one per subject, and a repeat under it, each a level of the engine's
//! leveled subscriptions ([`super::leveled`]). The premises a part reads
//! are the ones only its row names, found transitively.
//!
//! A row's identity is natural, never written
//! (`design/views/differential-subscriptions.md`, §3.1): the variables
//! of its part that nothing above it determines, `?l` here, since a
//! list has one name. Its rows stand in the order of the keyed
//! collection or positional relation whose entry introduces them, and a
//! change of the entry's key alone moves the row, which stays the row it
//! was (`Edit::Move`); with no such entry, in the order of their
//! identity.''')

rep('''    /// The variables `key:` names, empty where it names none.
    pub key: Vec<String>,
    /// The variables `by:` names, empty where it names none.
    pub by: Vec<String>,
    /// What tells its rows apart, a row's key: `key:`, or else every
    /// variable it ranges over. Its rows stand in the order of `by:`,
    /// then of this.
    pub identity: Vec<String>,''', '''    /// The key of the entry of the keyed collection or positional
    /// relation that introduces its rows, `?k` of `(?l :list/item {?k
    /// ?t})`: what its rows stand in the order of. Empty where no entry
    /// introduces them, and they stand in the order of their identity.
    pub order: Vec<String>,
    /// What tells its rows apart, a row's key: its own variables that
    /// nothing above it determines, its order's left out. The root's is
    /// its subject.
    pub identity: Vec<String>,''')

rep('''    /// What is worth saying of the shape without refusing it: each
    /// repeat with no `key:` whose rows a change of a value would
    /// replace (`design/views/differential-subscriptions.md`, §3.1).
    pub warnings: Vec<String>,''', '''    /// What is worth saying of the shape without refusing it.
    pub warnings: Vec<String>,''')

rep('''    /// A repeat says what it repeats wrongly.
    #[error("{0}: a repeat holds the row it repeats, `(... {{:title ?t}} key: ?t by: ?t)`")]
    Malformed(String),''', '''    /// A repeat says what it repeats wrongly.
    #[error(
        "{0}: a repeat holds the row it repeats alone, `(... [:li ?title])` or `(... {{:title \\
         ?t}})`. A row is told apart by what it reads, and stands in the order of the keyed \\
         collection or positional relation it comes from, so a repeat takes no `key:` or `by:`"
    )]
    Malformed(String),
    /// A value the root shows that its subject does not determine: one
    /// subject would have several.
    #[error(
        "the value is one of each subject, and shows ?{0}, which its subject does not determine: \\
         read it of a relation that holds one value a subject, or show it in a repeat, one row \\
         of each"
    )]
    Undetermined(String),
    /// A repeat whose rows two collections introduce, each a candidate
    /// for their order.
    #[error(
        "{0}: its rows come from two keyed collections or positional relations, and either could \\
         order them: read the entries of one"
    )]
    Ordered(String),''')

rep('''            ShapeError::Malformed(repeat) => ShapeError::Malformed(say(&repeat)),''', '''            ShapeError::Malformed(repeat) => ShapeError::Malformed(say(&repeat)),
            ShapeError::Ordered(repeat) => ShapeError::Ordered(say(&repeat)),''')
rep('''            other @ (ShapeError::Unbound(_)
            | ShapeError::Unrooted(_)''', '''            other @ (ShapeError::Unbound(_)
            | ShapeError::Undetermined(_)
            | ShapeError::Unrooted(_)''')

rep('''                    operand
                        .terms
                        .iter()
                        .filter(|(term, _)| *term != "key" && *term != "by")
                        .map(|(term, value)| (field(term), unrepeated(value)))
                        .collect(),''', '''                    operand
                        .terms
                        .iter()
                        .map(|(term, value)| (field(term), unrepeated(value)))
                        .collect(),''')

rep('''/// The variables a `key:` or `by:` names: one, or a tuple of them.
fn named(tree: Option<&Syntax>, repeat: &Syntax) -> Result<Vec<String>, ShapeError> {
    match tree {
        None => Ok(Vec::new()),
        Some(Syntax::Variable(name)) => Ok(vec![name.clone()]),
        Some(Syntax::Tuple(items)) => items
            .iter()
            .map(|item| match item {
                Syntax::Variable(name) => Ok(name.clone()),
                _ => Err(ShapeError::Malformed(repeat.to_string())),
            })
            .collect(),
        Some(_) => Err(ShapeError::Malformed(repeat.to_string())),
    }
}

''', '')

rep('''                let fields: Vec<(Syntax, Syntax)> = operand
                    .terms
                    .iter()
                    .filter(|(term, _)| *term != "key" && *term != "by")
                    .map(|(term, value)| (field(term), value.clone()))
                    .collect();''', '''                let fields: Vec<(Syntax, Syntax)> = operand
                    .terms
                    .iter()
                    .map(|(term, value)| (field(term), value.clone()))
                    .collect();''')

rep('''                    children: Vec::new(),
                    key: named(operand.terms.get("key"), tree)?,
                    by: named(operand.terms.get("by"), tree)?,
                    identity: Vec::new(),''', '''                    children: Vec::new(),
                    order: Vec::new(),
                    identity: Vec::new(),''')
rep('''                children: Vec::new(),
                key: Vec::new(),
                by: Vec::new(),
                identity: Vec::new(),''', '''                children: Vec::new(),
                order: Vec::new(),
                identity: Vec::new(),''')

rep('''    /// The rule `name` of `subject` whose value is `value`, over
    /// `premises`, each as the engine reads one.
    pub fn new(
        name: &str,
        subject: &Syntax,
        value: &Syntax,
        premises: Vec<Syntax>,
    ) -> Result<Self, ShapeError> {''', '''    /// The rule `name` of `subject` whose value is `value`, over
    /// `premises`, each as the engine reads one. `functional` says of a
    /// relation read `(:many …)`, a concept or a claim of a record,
    /// whether it holds one value a subject: whether its name has no
    /// star (§3.1).
    pub fn new(
        name: &str,
        subject: &Syntax,
        value: &Syntax,
        premises: Vec<Syntax>,
        functional: &dyn Fn(&str) -> bool,
    ) -> Result<Self, ShapeError> {''')
rep('''        assign(&mut parts, &reading.written, subject, &premises)?;
        // The root is one per subject.
        parts[0].identity = match entity.is_empty() {
            true => Vec::new(),
            false => vec![entity.clone()],
        };''', '''        assign(&mut parts, &reading.written, subject, &premises, functional)?;''')
rep('''            for name in parts[index].holes.iter().chain(&parts[index].by) {''', '''            for name in parts[index].holes.iter().chain(&parts[index].order) {''')
rep('''        let warnings = unkeyed(&parts, &reading.written);
        Ok(Self {''', '''        Ok(Self {''')
rep('''            chains,
            warnings,
        })''', '''            chains,
            warnings: Vec::new(),
        })''')
rep('''                                self.parts[*at]
                                    .by
                                    .iter()
                                    .filter(|by| !self.parts[*at].holes.contains(by)),''', '''                                self.parts[*at]
                                    .order
                                    .iter()
                                    .filter(|order| !self.parts[*at].holes.contains(order)),''')
rep('''    into[index].0.order = line.iter().map(|at| parts[*at].by.clone()).collect();''', '''    into[index].0.order = line.iter().map(|at| parts[*at].order.clone()).collect();''')

# remove unkeyed
start = s.index('/// What to say of each repeat of `parts` that has no `key:` and ranges')
end = s.index('/// Lay the chains from `line`')
s = s[:start] + s[end:]
open(p, 'w').write(s)
