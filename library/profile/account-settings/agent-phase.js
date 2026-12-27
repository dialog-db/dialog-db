(self, phase, spaces = 0) => {
  clearInterval(self._agentTick);
  self._agentTick = null;
  if (!phase) return;
  const order = ['passkey', 'agent', 'access', 'saving', 'app'];
  const at = order.indexOf(phase);
  if (at < 0) return;
  if (self._agentPhase !== phase) { self._agentPhase = phase; self._agentPhaseAt = Date.now(); }
  const reusing = Boolean(self._agentReusing);
  const client = self._agentClient ?? 'the app';
  const rows = self.querySelectorAll('[data-agent-phase]');
  for (const row of rows) {
    const index = order.indexOf(row.dataset.agentPhase);
    row.dataset.step = index < at ? 'done' : index === at ? 'now' : 'todo';
    if (index === at) row.setAttribute('aria-current', 'step');
    else row.removeAttribute('aria-current');
    let label;
    if (row.dataset.agentPhase === 'access') label =
      !reusing && !spaces ? 'making the agent’s own space' : 'giving it access';
    if (row.dataset.agentPhase === 'app') label = `taking you back to ${client}`;
    if (label && row.textContent !== label) row.textContent = label;
  }
  const show = () => {
    const seconds = Math.floor((Date.now() - self._agentPhaseAt) / 1000);
    const wait = self.querySelector('[data-agent-wait]');
    const slow = seconds >= 60;
    if (wait && wait.dataset.slow !== String(slow)) {
      wait.dataset.slow = String(slow);
      if (slow) {
        const strong = document.createElement('strong');
        strong.textContent = 'This is taking longer than usual.';
        wait.replaceChildren(strong, ' Your connection to Tonk may be slow. It will finish on its own; if it fails, this page says why.');
      } else {
        wait.textContent = 'Keep this page open. It usually takes 10 to 30 seconds.';
      }
    }
  };
  show();
  self._agentTick = setInterval(show, 1000);
}
