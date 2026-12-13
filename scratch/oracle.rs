/// One part of a shaped rule's value as the test means it, written by
/// hand and never taken from the shape: the premises its rows read,
/// beside those of the parts above it, its subject written as the
/// constant the select names; the variables that tell its rows apart;
/// and the key of the entry its rows stand in the order of, if any.
struct Level {
    reads: &'static str,
    identity: &'static [&'static str],
    order: &'static [&'static str],
}

/// The root of one subject, which reads `reads` and is one row.
const fn root(reads: &'static str) -> Level {
    Level {
        reads,
        identity: &[],
        order: &[],
    }
}

/// A repeat's rows, which read `reads`, told apart by `identity`, in the
/// order of their identity.
const fn rows(reads: &'static str, identity: &'static [&'static str]) -> Level {
    Level {
        reads,
        identity,
        order: &[],
    }
}

/// A repeat's rows, which read `reads`, told apart by `identity`, in the
/// order of `order`, the key of the entry that introduces them.
const fn ordered(
    reads: &'static str,
    identity: &'static [&'static str],
    order: &'static [&'static str],
) -> Level {
    Level {
        reads,
        identity,
        order,
    }
}

/// The variables `trees` name, each once, in the order they are named.
fn variables(trees: &[Syntax], into: &mut Vec<String>) {
    for tree in trees {
        match tree {
            Syntax::Variable(name) => {
                if !into.contains(name) {
                    into.push(name.clone());
                }
            }
            Syntax::Application(operator, operand) => {
                variables(std::slice::from_ref(&**operator), into);
                variables(&operand.items, into);
                for value in operand.terms.values() {
                    variables(std::slice::from_ref(value), into);
                }
            }
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    variables(&[key.clone(), value.clone()], into);
                }
            }
            Syntax::Tuple(items) => variables(items, into),
            _ => {}
        }
    }
}

/// What a shaped rule means for one subject, read without its levels,
/// its mount, its host or the shape's own reading of its premises: each
/// part's rows are the answers of a plain rule, `(rule (b:1 :oracle/p2*
/// {:bn ?bn …}) …)`, over the premises the test writes for that part and
/// the parts above it ([`Level`]), and the value is put together here:
/// each repeat's rows those that agree with the row it stands in, told
/// apart by the identity the test writes, and ordered by the key it
/// writes, then by that identity. Only the value as written, its holes
/// and its repeats, is taken from the shape.
struct Oracle {
    shaped: dialog_notation::view::shape::Shaped,
    subject: Syntax,
    levels: &'static [Level],
    /// The variables each part's rule binds, its fields.
    fields: Vec<Vec<String>>,
    rules: String,
}

impl Oracle {
    fn of(subscription: &Subscription, levels: &'static [Level]) -> Result<Self> {
        let shaped = subscription.shaped.clone();
        let subject = subscription.subject.clone();
        if matches!(subject, Syntax::Variable(_)) {
            bail!("the oracle reads the value of one subject, and {subject} is any");
        }
        if levels.len() != shaped.parts.len() {
            bail!(
                "{} levels written for a shape of {} parts",
                levels.len(),
                shaped.parts.len()
            );
        }
        let mut rules = String::new();
        let mut fields = Vec::new();
        for at in 0..shaped.parts.len() {
            let mut line = vec![at];
            while let Some(parent) = shaped.parts[*line.last().expect("a line")].parent {
                line.push(parent);
            }
            line.reverse();
            let reads: Vec<&str> = line.iter().map(|above| levels[*above].reads).collect();
            let reads = reads.join("\n  ");
            let mut names = Vec::new();
            variables(&parse(&reads)?, &mut names);
            let head: Vec<String> = names.iter().map(|name| format!(":{name} ?{name}")).collect();
            rules.push_str(&format!(
                "(claim (:oracle/p{at}* any) :app.oracle/p{at})\n\
                 (rule ({subject} :oracle/p{at}* {{:at true {}}})\n  {reads})\n",
                head.join(" "),
            ));
            fields.push(names);
        }
        Ok(Self {
            shaped,
            subject,
            levels,
            fields,
            rules,
        })
    }

    /// The claims and rules it reads by.
    fn rules(&self) -> String {
        self.rules.clone()
    }

    /// The value the rule means for its subject as `stack` stands, or
    /// nothing for none.
    async fn meant<E: dialog_notation::apply::Writer>(
        &self,
        analyzer: &Analyzer,
        stack: &Stack,
        env: &E,
    ) -> Result<Option<Syntax>> {
        let mut rows: Vec<Vec<Binding>> = Vec::new();
        for (at, fields) in self.fields.iter().enumerate() {
            let select = format!("(select ({} :oracle/p{at}* ?r))", self.subject);
            let checked = checked(&mut analyzer.clone(), &select)?;
            let mut part = Vec::new();
            for form in dialog_notation::answer(stack, &checked, env).await.forms {
                let dialog_notation::Answer::Rows(answers) = form.answered? else {
                    bail!("{select} answers no rows");
                };
                for answer in answers {
                    let Some(Syntax::Map(entries)) = answer
                        .operand()
                        .and_then(|operand| operand.terms.get(&format!("p{at}")))
                    else {
                        bail!("{answer} holds no record");
                    };
                    let mut binding = Binding::new();
                    for name in fields {
                        let (_, value) = entries
                            .iter()
                            .find(|(held, _)| held.to_string().trim_matches(':') == name)
                            .with_context(|| format!("{answer} holds no :{name}"))?;
                        binding.insert(name.clone(), value.clone());
                    }
                    part.push(binding);
                }
            }
            rows.push(part);
        }
        let roots = self.distinct(0, rows[0].iter().collect());
        Ok(roots
            .first()
            .map(|root| self.render(&self.shaped.parts[0].row, &rows, &[*root])))
    }

    /// `rows` of `part` told apart by its identity, in its order.
    fn distinct<'r>(&self, part: usize, rows: Vec<&'r Binding>) -> Vec<&'r Binding> {
        let level = &self.levels[part];
        let key = |names: &[&str], row: &Binding| {
            RowKey::new(names.iter().map(|name| {
                (
                    *name,
                    match row.get(*name) {
                        Some(Syntax::Constant(value)) => Some(value.clone()),
                        _ => None,
                    },
                )
            }))
        };
        let mut seen = std::collections::BTreeSet::new();
        let mut kept: Vec<&Binding> = rows
            .into_iter()
            .filter(|row| seen.insert(key(level.identity, row)))
            .collect();
        kept.sort_by_key(|row| (key(level.order, row), key(level.identity, row)));
        kept
    }

    /// `shape` with its holes put in from `within`, the innermost last. A
    /// hole of a call is named as the callee wrote it, `?todo`, where the
    /// shape names it apart, `?todo[call2]`.
    fn render(&self, shape: &Shape, rows: &[Vec<Binding>], within: &[&Binding]) -> Syntax {
        let spliced = |items: &[Shape]| {
            let mut out = Vec::new();
            for item in items {
                match item {
                    Shape::Repeat(part) => out.extend(self.repeat(*part, rows, within)),
                    other => out.push(self.render(other, rows, within)),
                }
            }
            out
        };
        match shape {
            Shape::Literal(literal) => literal.clone(),
            Shape::Hole(name) => {
                let written = name.split('[').next().unwrap_or(name);
                within
                    .iter()
                    .rev()
                    .find_map(|row| row.get(written).cloned())
                    .unwrap_or_else(|| match *name == self.shaped.entity {
                        true => self.subject.clone(),
                        false => Syntax::Blank,
                    })
            }
            Shape::Record(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| (key.clone(), self.render(value, rows, within)))
                    .collect(),
            ),
            Shape::Tuple(items) => Syntax::Tuple(spliced(items)),
            Shape::Apply(operator, items, terms) => Syntax::Application(
                operator.clone(),
                dialog_notation::Parameters {
                    items: spliced(items),
                    terms: terms
                        .iter()
                        .map(|(term, value)| (term.clone(), self.render(value, rows, within)))
                        .collect(),
                },
            ),
            Shape::Repeat(part) => Syntax::Tuple(self.repeat(*part, rows, within)),
        }
    }

    /// The rows of repeat `part` that agree with every row of `within`.
    fn repeat(&self, part: usize, rows: &[Vec<Binding>], within: &[&Binding]) -> Vec<Syntax> {
        let agree = |row: &Binding| {
            row.iter().all(|(name, value)| {
                within
                    .iter()
                    .all(|outer| outer.get(name).is_none_or(|held| held == value))
            })
        };
        self.distinct(part, rows[part].iter().filter(|row| agree(row)).collect())
            .into_iter()
            .map(|row| {
                let mut inner = within.to_vec();
                inner.push(row);
                self.render(&self.shaped.parts[part].row, rows, &inner)
            })
            .collect()
    }
}

/// The value of each variable one row binds.
type Binding = std::collections::BTreeMap<String, Syntax>;
