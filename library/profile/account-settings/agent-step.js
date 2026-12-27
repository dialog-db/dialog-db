(self, step) => {
  const pane = self.querySelector('[data-agent-approval]');
  if (!pane) return;
  if (pane.dataset.agentStep !== step) {
    pane.dataset.agentStep = step;
    const working = step === 'working';
    const actions = pane.querySelector('[data-agent-actions]');
    if (actions) {
      actions.hidden = !working && step !== 'spaces';
      actions.querySelector('[data-agent-back]').hidden = working;
      const approve = actions.querySelector('[data-agent-approve]');
      approve.disabled = working;
      if (working) {
        approve.setAttribute('aria-busy', 'true');
        self.text('[data-agent-approve]', 'Connecting…');
      } else {
        approve.removeAttribute('aria-busy');
        if (step === 'spaces') self.agentCount();
      }
    }
  }
  for (const panel of pane.querySelectorAll('[data-agent-panel]')) panel.hidden = panel.dataset.agentPanel !== step;
  const client = self._agentClient ?? 'an app';
  const counter = pane.querySelector('[data-agent-counter]');
  counter.hidden = !['agent', 'spaces'].includes(step);
  // The settings observer calls describe again for every replaced text node.
  self.text('[data-agent-counter]', step === 'spaces' ? '2 of 2' : '1 of 2');
  const title = {
    agent: `connect ${client}`,
    spaces: `what ${client} can reach`,
    working: `connecting ${client}`,
    done: `${client} connected`,
    error: `connect ${client}`,
  }[step];
  if (title) self.text('[data-agent-title]', title);
  if (step !== 'working') self.agentPhase(null);
}
