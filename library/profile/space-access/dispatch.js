async (self, session, verb) => {
  const tool = verb === 'agent-handoff';
  const before = tool && await session.invitation();
  const run = tool && 'urn:uuid:' + crypto.randomUUID();
  let busy = false;
  if (session !== self._session) return;
  const prefix = 'xyz.tonk.' + verb;
  await window.tonk.transact({ claims: [{ op: 'assert', application: {
    predicate: { kind: 'transient', concept: { with: {
      space: { the: prefix + '/space', as: 'Entity' },
      time: { the: verb === 'enable-sync' ? 'xyz.tonk.command.enable-sync/time' : prefix + '/time', as: 'float:64' },
      ...(tool ? {
        fresh: { the: prefix + '/fresh', as: 'Text' },
        'invoked-at': { the: 'xyz.tonk.command/invoked-at', as: 'Float' },
        'invoked-concept': { the: 'xyz.tonk.command/concept', as: 'Entity' }
      } : {})
    } } },
    parameters: { space: session.subject, time: Date.now(), ...(tool ? {
        this: run, fresh: 'new', 'invoked-at': Date.now(), 'invoked-concept': 'tonk:new-agent-invite'
      } : {}) }
  } }] });
  const deadline = Date.now() + 60000;
  while (session === self._session && Date.now() < deadline) {
    if (tool) {
      const current = await session.invitation();
      if (session !== self._session) return;
      if (current?.status === 'ready' && current.link && current.link !== before?.link) {
        // Element wrappers contain synchronous exceptions. Require an
        // affirmative validation result before exposing either copy.
        const prompt = self.toolPrompt(current.link);
        if (!prompt) throw new Error('Unexpected invitation');
        session.invite = {link: current.link, prompt, receipt: current.receipt};
        self.followInvite(session.subject, session.links);
        return;
      }
      if (current?.mode === 'busy') busy = true;
      else if (current?.status && current.status !== 'ready') {
        if (busy || current.status !== before?.status) session.refusal = current.status;
        else {
          // A retry can fail with the very same words. Distinguish
          // this run's refusal from the last attempt's stale overlay.
          const result = await window.tonk.query({
            predicate: { with: { failed: { the: 'xyz.tonk.invocation/failed', as: 'Text', cardinality: 'one', in: 'session:' } } },
            terms: { this: run, failed: { '?': { name: 'failed' } } }
          });
          session.refusal = (result.rows ?? result)[0]?.fields.failed;
        }
        if (session.refusal) throw new Error('Invitation refused');
      }
    } else if (verb === 'enable-sync') {
      if (await session.remote()) return;
    } else if (await session.published() === (verb === 'publish')) return;
    await new Promise(resolve => setTimeout(resolve, 500));
  }
  throw new Error('No confirmation');
}
