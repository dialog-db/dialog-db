(self) => {
  const fresh = !self.agentChosen();
  const field = self.querySelector('[data-agent-name-field]');
  if (field) field.hidden = !fresh;
  self.querySelector('[data-agent-intro]').hidden = fresh;
}
