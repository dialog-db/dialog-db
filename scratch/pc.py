p = 'rust/dialog-notation/src/phase/compile.rs'
s = open(p).read()
old = '''/// Compile `definition`.
pub fn compile(definition: &Definition) -> Result<Compiled, Error> {
    compile_with(definition, &Shapes::new(), &std::collections::BTreeSet::new())
}
'''
new = '''/// Compile `definition`, knowing of no relation: a shape's read `(:many
/// …)` holds many values a subject, as no claim says otherwise. A view
/// that shows a value of an unstarred concept or record claim at its
/// root is compiled by [`compile_declared`].
pub fn compile(definition: &Definition) -> Result<Compiled, Error> {
    compile_with(definition, &Shapes::new(), &std::collections::BTreeSet::new())
}

/// Compile `definition` over what `relations` declare: a shape's read of
/// an unstarred concept or record claim holds one value a subject
/// (`design/views/differential-subscriptions.md`, §3.1).
pub fn compile_declared(
    definition: &Definition,
    relations: &super::claim::Relations,
) -> Result<Compiled, Error> {
    compile_with(definition, &Shapes::new(), &relations.functional())
}
'''
assert old in s
s = s.replace(old, new)
open(p, 'w').write(s)
p = 'rust/dialog-notation/src/phase.rs'
s = open(p).read()
s = s.replace('pub use self::compile::{Compiled, compile};', 'pub use self::compile::{Compiled, compile, compile_declared};')
open(p, 'w').write(s)
p = 'rust/dialog-notation/tests/round_trip.rs'
s = open(p).read()
old = 'phase::compile(&definition).map_err(|error| anyhow!("{tree}: {error}"))?;'
assert old in s
s = s.replace(old, 'phase::compile_declared(&definition, &relations)\n                    .map_err(|error| anyhow!("{tree}: {error}"))?;')
open(p, 'w').write(s)
