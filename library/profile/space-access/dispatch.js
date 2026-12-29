async (self, session, verb) => {
  const tool = verb === 'agent-handoff';
  const before = tool && await session.invitation();
  const run = tool && 'urn:uuid:' + crypto.randomUUID();
  let busy = false;
  if (session !== self._session) return;
  const command = { publish: ':space/publish', unpublish: ':space/unpublish',
    'enable-sync': ':tonk/enable-sync', 'agent-handoff': ':space/new-agent-invite' }[verb];
  await window.tonk.invoke(command, { space: session.subject, time: Date.now() }, tool ? { this: run, follow: true } : {});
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
