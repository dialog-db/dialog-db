async (self, subject, name, type, value) => {
  await window.tonk.ready;
  await window.tonk.transact({ claims: [{ op: 'assert', application: {
    predicate: { kind: 'durable', concept: { with: {
      value: { the: 'xyz.tonk.hub/' + name, as: type, cardinality: 'one' },
    } } }, parameters: { this: subject, value },
  } }] }, { with: 'main@profile:tonk' });
}
