async (self, said, id, branch) => {
  // Watch this run's invocation until it ends. A newer run takes over
  // the line, and stops this one.
  if (self.__following) self.__following.cancel().catch(() => {});
  const field = (name, as, optional) => ({
    the: `xyz.tonk.invocation/${name}`, as, cardinality: 'one', in: 'session:',
    ...(optional ? { optional: true } : {}) });
  // The words for the state a provider last reported, when it has any.
  const status = async (state) => {
    if (!state) return '';
    const found = await window.tonk.query({
      predicate: { with: { status: { the: 'xyz.tonk.state/status', as: 'Text', cardinality: 'one', in: 'session:' } } },
      terms: { this: state, status: { '?': { name: 'status' } } },
    }, { with: branch }).catch(() => null);
    const row = (Array.isArray(found) ? found : (found && found.rows) || [])[0];
    return (row && (row.fields || {}).status) || '';
  };
  // Where an invocation got to. A failure says so whatever else came;
  // an answer or an output (a command a rule handled has only that)
  // is done; dialog's unhandled is last, since a rule-handled command
  // is unhandled too.
  const caseOf = (fields) => {
    if (fields.failed) return 'case:failed';
    if (fields.answered || fields.output) return 'case:done';
    if (fields.unhandled) return 'case:unhandled';
    return 'case:active';
  };
  let reader;
  try {
    reader = window.tonk.subscribe({
      predicate: { with: {
        invoked: field('invoked', 'Float'),
        answered: field('answered', 'Entity', true),
        failed: field('failed', 'Text', true),
        unhandled: field('unhandled', 'Boolean', true),
        state: field('state', 'Entity', true),
        output: field('output', 'Entity', true),
      } },
      terms: { this: id, invoked: { '?': { name: 'invoked' } },
        ...Object.fromEntries(['answered', 'failed', 'unhandled', 'state', 'output']
          .map((name) => [name, { '?': { name } }])) },
    }, { with: branch }).getReader();
    self.__following = reader;
    self.report(said, { case: 'case:active' });
    while (self.__following === reader) {
      const { value, done } = await reader.read();
      if (done) return;
      const row = (value || []).find((found) => found.this === id) || (value || [])[0];
      if (!row) continue;
      const fields = row.fields || {};
      const now = caseOf(fields);
      if (now === 'case:active') {
        self.report(said, { case: now, why: await status(fields.state) });
        continue;
      }
      self.report(said, { case: now, why: now === 'case:failed' ? String(fields.failed) : '' });
      return;
    }
  } catch (error) {
    console.warn('<command-palette> not followed', error);
  } finally {
    if (reader) reader.cancel().catch(() => {});
    if (self.__following === reader) self.__following = null;
  }
}
