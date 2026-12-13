import re
p = 'rust/dialog-repository/src/placement.rs'
s = open(p).read()
start = s.index('/// Refuse a write among `writes` that declares a durable layer')
end = s.index('/// Check that `layer`, a channel, is not named under')
s = s[:start] + '''/// Refuse a write among `writes` that declares a layer no stack can
/// build ([`declaration`]): a type this release does not know, an alias,
/// a layer named under `active:`, a channel under `memory:`, `session:`
/// or `active:`, a durable layer outside `memory:<name>`. Refused with
/// [`CommitError::InvalidPlacement`] before anything is settled: nothing
/// is written. What this release writes, a stack can build; a
/// declaration that arrives already written, by a pull or from another
/// release, is set aside by the stack instead ([`SetAsideLayer`]).
pub(crate) fn refuse_unbuildable_layers<'a>(
    writes: impl Iterator<Item = (&'a Entity, &'a Relation, &'a Change)>,
) -> Result<(), CommitError> {
    let declares = layer_type_attr();
    for (of, the, change) in writes {
        if *the == declares
            && let Change::Assert(value, _) = change
        {
            declaration(of, value)?;
        }
    }
    Ok(())
}

''' + s[end:]
old = '''/// Read `value`, the `dialog.layer/type` of `layer` in the primary's
/// tree or its session store, as a layer a stack builds, or as one it
/// sets aside.
pub(crate) fn declared(layer: &Entity, value: &Value) -> Result<LayerType, SetAsideLayer> {
    scheme(layer, value)
        .and_then(|kind| buildable(layer, kind).map(|()| kind))
        .map_err(|error| SetAsideLayer {'''
new = '''/// Read `value`, the `dialog.layer/type` of `layer`, as a layer a stack
/// can build, or refuse it with [`CommitError::InvalidPlacement`].
pub(crate) fn declaration(layer: &Entity, value: &Value) -> Result<LayerType, CommitError> {
    scheme(layer, value).and_then(|kind| buildable(layer, kind).map(|()| kind))
}

/// Read `value`, the `dialog.layer/type` of `layer` in the primary's
/// tree or its session store, as a layer a stack builds, or as one it
/// sets aside.
pub(crate) fn declared(layer: &Entity, value: &Value) -> Result<LayerType, SetAsideLayer> {
    declaration(layer, value)
        .map_err(|error| SetAsideLayer {'''
assert old in s
s = s.replace(old, new)
open(p, 'w').write(s)

p = 'rust/dialog-repository/src/repository/branch/transaction/batch.rs'
s = open(p).read()
s = s.replace('refuse_misnamed_durables', 'refuse_unbuildable_layers')
open(p, 'w').write(s)
