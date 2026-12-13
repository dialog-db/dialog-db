import os

here = os.path.dirname(os.path.abspath(__file__))
os.chdir(os.path.join(here, "..", "rust", "dialog-notation"))


def edit(path, old, new, count=1):
    s = open(path).read()
    assert s.count(old) >= 1, (path, old[:100])
    s = s.replace(old, new, count)
    open(path, "w").write(s)


P = "src/view/shape.rs"
edit(P, """        let mut identity = parts[child].by.clone();
        for name in key {
            if !identity.contains(&name) {
                identity.push(name);
            }
        }
        parts[child].identity = identity;""", """        let mut identity: Vec<String> = Vec::new();
        for name in key {
            if !identity.contains(&name) {
                identity.push(name);
            }
        }
        parts[child].identity = identity;""")
edit(P, """            for name in &parts[index].holes {
                if !row.contains(name) {
                    row.push(name.clone());
                }
            }""", """            for name in parts[index].holes.iter().chain(&parts[index].by) {
                if !row.contains(name) {
                    row.push(name.clone());
                }
            }""")
edit(P, """                        holes: self.parts[*at]
                            .holes
                            .iter()
                            .map(|field| Hole {""", """                        holes: self.parts[*at]
                            .holes
                            .iter()
                            .chain(self.parts[*at].by.iter().filter(|by| {
                                !self.parts[*at].holes.contains(by)
                            }))
                            .map(|field| Hole {""")
edit(P, """    into[index].1 = line;""", """    into[index].0.order = line.iter().map(|at| parts[*at].by.clone()).collect();
    into[index].1 = line;""")
edit(P, """            shared: parent.as_ref().map_or(0, |(_, shared)| *shared),
        },""", """            shared: parent.as_ref().map_or(0, |(_, shared)| *shared),
            order: Vec::new(),
        },""")
edit(P, """    /// What tells its rows apart and orders them, as a row's key: the
    /// order first, then the identity.
    pub identity: Vec<String>,""", """    /// What tells its rows apart, a row's key: `key:`, or else every
    /// variable it ranges over. Its rows stand in the order of `by:`,
    /// then of this.
    pub identity: Vec<String>,""")
edit(P, """//! A part's rows stand in the order of `by:` and then of their key. A
//! row is told apart by `key:`, or else by every variable the part
//! ranges over. Until order is kept apart from identity, the order
//! value is part of a row's key: a change of `by:` alone removes the row
//! and adds it again where it now stands.""", """//! A part's rows stand in the order of `by:` and then of their key. A
//! row is told apart by `key:`, or else by every variable the part
//! ranges over. Its order is no part of its key: a change of `by:` alone
//! moves the row, which stays the row it was (`Edit::Move`).""")
print("ok")
