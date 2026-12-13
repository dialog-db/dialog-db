from pathlib import Path

p = Path("rust/dialog-query/src/formula/entity.rs")
s = p.read_text()


def swap(old, new):
    global s
    assert old in s, old
    s = s.replace(old, new, 1)


swap(
    """//! `(:id entity.from …)` is `entity/from` of that record.
""",
    """//! `(:id entity.from …)` is `entity/from` of that record.
//!
//! `layer/memory` derives nothing: it names the durable memory layer of
//! a name, `memory:<name>`, where the name is one a layer can be given,
//! so a rule can create a layer whose name a person typed.
""",
)
swap(
    """#[cfg(test)]
mod tests {""",
    """/// The scheme every durable memory layer is named under.
const MEMORY: &str = "memory:";

/// The durable memory layer of a name: `layer/memory`.
///
/// `memory:<name>`, where `name` is one a durable layer can be given, a
/// branch name ([`dialog_effects::branch::invalid_name`]): one path
/// segment of letters, digits, `.`, `_` and `-`, not empty and not
/// starting with `.`. Any other name, `../x`, `a/b`, `my list` or the
/// empty one (Base's, `memory:` itself), is no row, so a rule that
/// declares the layer it names declares only one the stack can build.
#[derive(Debug, Clone, Formula)]
pub struct MemoryLayer {
    /// The layer's name: `draft`.
    pub name: String,
    /// The layer, `memory:draft`.
    #[output(cost = 2)]
    pub is: Entity,
}

impl MemoryLayer {
    /// The layer `name` names; no row where it names none.
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        if dialog_effects::branch::invalid_name(&input.name).is_some() {
            return vec![];
        }
        match format!("{MEMORY}{}", input.name).parse::<Entity>() {
            Ok(is) => vec![MemoryLayer {
                name: input.name,
                is,
            }],
            Err(_) => vec![],
        }
    }
}

#[cfg(test)]
mod tests {""",
)
s = s.rstrip()
assert s.endswith("}")
s = (
    s[:-1]
    + """
    #[dialog_common::test]
    fn it_names_the_memory_layer_of_a_name_a_layer_can_have() {
        for name in ["draft", "Review-2", "q3_notes", "v1.0"] {
            let computed = MemoryLayer::compute(MemoryLayerInput { name: name.into() });
            assert_eq!(computed.len(), 1, "{name}");
            assert_eq!(
                computed[0].is,
                format!("memory:{name}").parse::<Entity>().expect("an entity")
            );
        }
    }

    #[dialog_common::test]
    fn it_names_no_layer_of_a_name_a_layer_cannot_have() {
        for name in [
            "", ".", "..", "../x", "a/b", "a\\\\b", ".hidden", "my draft", "a:b", "caf\\u{e9}",
        ] {
            assert!(
                MemoryLayer::compute(MemoryLayerInput { name: name.into() }).is_empty(),
                "{name:?} names no layer"
            );
        }
        let long = "a".repeat(256);
        assert!(MemoryLayer::compute(MemoryLayerInput { name: long }).is_empty());
    }
}
"""
)
p.write_text(s)

q = Path("rust/dialog-query/src/formula/query.rs")
s = q.read_text()
swap(
    '''    "entity/parse"            => ParseEntity(super::entity::Parse, super::entity::ParseQuery),
''',
    '''    "layer/memory"            => MemoryLayer(super::entity::MemoryLayer, super::entity::MemoryLayerQuery),
''',
)
swap(
    """    use crate::formula::entity::Parse as ParseEntity;
""",
    """    use crate::formula::entity::MemoryLayer;
""",
)
swap(
    """    fn it_serializes_parse_entity_formula() {
        let fq = FormulaQuery::ParseEntity(Query::<ParseEntity> {
            text: Term::var("text"),
            is: Term::var("entity"),
        });
        assert_round_trip(fq, "entity/parse", &["text", "is"]);""",
    """    fn it_serializes_memory_layer_formula() {
        let fq = FormulaQuery::MemoryLayer(Query::<MemoryLayer> {
            name: Term::var("name"),
            is: Term::var("layer"),
        });
        assert_round_trip(fq, "layer/memory", &["name", "is"]);""",
)
q.write_text(s)

c = Path("rust/dialog-notation/src/compile.rs")
s = c.read_text()
swap('    ("entity/parse", &["text"]),\n', '    ("layer/memory", &["name"]),\n')
c.write_text(s)

f = Path("rust/dialog-notation/tests/fixtures/layered-todo.clj")
s = f.read_text()
swap(
    """; A new layer is the memory layer of the name typed, `memory:<name>`,
; labelled with it, declared, so the engine builds it, and placed on top.
; A name that is a layer already, Base's empty one included, creates
; nothing, and one that spells no entity, with a space in it, neither.
""",
    """; A new layer is the memory layer of the name typed, `memory:<name>`,
; labelled with it, declared, so the engine builds it, and placed on top.
; A name that is a layer already creates nothing, and neither does one no
; layer can have (`layer/memory`): empty, which is Base's, with a space,
; or shaped like a path.
""",
)
swap(
    """  ({:first "memory:" :second ?name} text/concatenate ?spelled)
  ({:text ?spelled} entity/parse ?layer)
""",
    """  ({:name ?name} layer/memory ?layer)
""",
)
f.write_text(s)
