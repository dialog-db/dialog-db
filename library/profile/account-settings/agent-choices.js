(self, agents) => {
  const options = self.querySelector('[data-agent-options]');
  options.querySelectorAll('label').forEach(label => label.remove());
  const choices = [...agents.map(agent => ({ key: agent.key, text: agent.name || 'Unnamed agent' })), { key: '', text: 'a new agent' }];
  for (const [index, choice] of choices.entries()) {
    const label = document.createElement('label');
    label.className = 'fabb-choice';
    const radio = document.createElement('input');
    radio.type = 'radio';
    radio.name = 'connect-agent';
    radio.dataset.agentKey = choice.key;
    radio.checked = index === 0;
    const name = document.createElement('span');
    name.textContent = choice.text;
    if (choice.key) {
      const tag = document.createElement('span');
      tag.className = 'fabb-bot';
      tag.textContent = 'bot';
      name.append(tag);
    }
    label.append(radio, name);
    options.append(label);
  }
  options.hidden = agents.length === 0;
  self.agentPick();
}
