(self, state, detail) => {
  if (!self._agentAsked || self._agentAsked !== self.agentRequest()) return;
  if (state === 'done' && detail !== self._agentAsked) return;
  // Working names the request and the phase it is in.
  if (state === 'working') {
    let progress;
    try { progress = JSON.parse(detail); } catch { return; }
    if (progress?.request !== self._agentAsked) return;
    if (progress.phase === 'saving') self._agentSpaces = progress.spaces ?? 0;
    self.agentStep('working');
    self.agentPhase(progress.phase, self._agentSpaces);
  }
  // Done waits here: the worker answers the top page's passkey
  // handoff with the app's callback, and this page goes with it.
  else if (state === 'done') self.agentStep('done');
  else if (state === 'refused') {
    self._agentAsked = null;
    self.agentStep('spaces');
    self.querySelector('[data-agent-cancelled]').hidden = false;
  }
  else if (state === 'failed') {
    if (/expired|another browser/i.test(detail)) self.agentError('Nothing was granted. Start connecting again from your app.', 'this request expired');
    else self.agentError(`Connecting the agent did not finish: ${detail}`);
  }
}
