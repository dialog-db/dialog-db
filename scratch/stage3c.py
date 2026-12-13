import os

here = os.path.dirname(os.path.abspath(__file__))
os.chdir(os.path.join(here, "..", "rust", "dialog-notation"))


def edit(path, old, new):
    s = open(path).read()
    assert s.count(old) == 1, (path, s.count(old), old[:120])
    s = s.replace(old, new, 1)
    open(path, "w").write(s)


P = "src/view/shape.rs"
edit(P, """    /// The chains, each the parts down one line, as the mount takes
    /// them.
    chains: Vec<(Chain, Vec<usize>)>,
}
""", """    /// The chains, each the parts down one line, as the mount takes
    /// them.
    chains: Vec<(Chain, Vec<usize>)>,
    /// What is worth saying of the shape without refusing it: each
    /// repeat with no `key:` whose rows a change of a value would
    /// replace (`design/views/differential-subscriptions.md`, §3.1).
    pub warnings: Vec<String>,
}
""")
edit(P, """        let mut chains = Vec::new();
        lay(name, &parts, vec![0], None, &mut chains);
        Ok(Self {
            name: name.to_string(),
            entity,
            subject: subject.clone(),
            value: value.clone(),
            premises,
            parts,
            layers,
            chains,
        })
    }
""", """        let mut chains = Vec::new();
        lay(name, &parts, vec![0], None, &mut chains);
        let warnings = unkeyed(&parts, &reading.written);
        Ok(Self {
            name: name.to_string(),
            entity,
            subject: subject.clone(),
            value: value.clone(),
            premises,
            parts,
            layers,
            chains,
            warnings,
        })
    }
""")
edit(P, """/// Lay the chains from `line`, a chain hanging from `parent` where it""", """/// What to say of each repeat of `parts` that has no `key:` and ranges
/// over an entity and a value read of it: each row is told apart by the
/// value too, so a change of the value removes the row and adds another,
/// and a page loses the focus of an input in it. A repeat over values
/// alone means its implicit key, and is said nothing of.
fn unkeyed(parts: &[Part], written: &[Syntax]) -> Vec<String> {
    let mut said = Vec::new();
    for (part, repeat) in parts.iter().zip(written).skip(1) {
        if !part.key.is_empty() {
            continue;
        }
        let found = part.premises.iter().find_map(|premise| {
            let (_, Syntax::Variable(entity), term) = read_of(premise)? else {
                return None;
            };
            if !part.identity.contains(entity) {
                return None;
            }
            let value = names(term)
                .into_iter()
                .find(|name| name != entity && part.identity.contains(name))?;
            Some((entity.clone(), value))
        });
        let Some((entity, value)) = found else {
            continue;
        };
        let ranged = part
            .identity
            .iter()
            .map(|name| format!("?{name}"))
            .collect::<Vec<_>>()
            .join(" ");
        said.push(format!(
            "{repeat}: this repeat has no key:, so each row is told apart by every variable it \\
             ranges over ({ranged}). A change of ?{value} removes the row and adds another, and \\
             a page loses the focus of an input in it. Write `key: ?{entity}` to keep the row \\
             through the change."
        ));
    }
    said
}

/// Lay the chains from `line`, a chain hanging from `parent` where it""")

P = "src/check.rs"
edit(P, """        match compiled {
            Ok(compiled) => {
                forms.extend(std::iter::repeat_n(*origin, compiled.len()));
                steps.extend(compiled);
            }""", """        match compiled {
            Ok(compiled) => {
                checked
                    .diagnostics
                    .extend(warned(&compiled, &trees, *origin));
                forms.extend(std::iter::repeat_n(*origin, compiled.len()));
                steps.extend(compiled);
            }""")
edit(P, """        match compiled_under(&tree, analyzer) {
            Ok(steps) => compiled.push((*origin, tree, steps)),""", """        match compiled_under(&tree, analyzer) {
            Ok(steps) => {
                checked
                    .diagnostics
                    .extend(warned(&steps, &trees, *origin));
                compiled.push((*origin, tree, steps));
            }""")
edit(P, """/// The steps `tree` compiles to under `analyzer`.""", """/// What the steps a form at `origin` of `trees` compiled to say of it
/// without refusing it: a shape's warnings.
fn warned(steps: &[Step], trees: &[Syntax], origin: usize) -> Vec<Diagnostic> {
    steps
        .iter()
        .filter_map(|step| match step {
            Step::Shaped(shaped) => Some(&shaped.warnings),
            _ => None,
        })
        .flatten()
        .map(|warning| {
            Diagnostic::warned(
                trees.get(origin).cloned(),
                vec![Segment::Item(origin)],
                warning.clone(),
            )
        })
        .collect()
}

/// The steps `tree` compiles to under `analyzer`.""")
print("ok")
