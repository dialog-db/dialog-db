(self, key) => {
  const agent = self._agents.find(a => a.key === key);
  const card = document.querySelector('[data-contacts-list] .agent-detail');
  if (!agent || !card) return;
  const available = [...self.querySelectorAll('.space-card:not([data-agent-home])')].filter(row =>
    row.querySelector('.hub-disc')?.dataset.sync === 'synced' &&
    !agent.spaces.some(space => space.key === row.dataset.spaceSubject || space.subject === row.dataset.spaceSubject));
  card.replaceChildren();
  const form = document.createElement('form');
  form.className = 'agent-grant';
  form.innerHTML = `
    <strong></strong>
    <div><label for="grant-space">Space</label><select id="grant-space" class="hub-search" required></select></div>
    <fieldset>
      <legend>Access for 90 days</legend>
      <label><input type="radio" name="access" value="read" checked>Read</label>
      <label><input type="radio" name="access" value="write">Read and write</label>
      <label><input type="radio" name="access" value="share">Read, write and share</label>
      <p class="hub-note" data-grant-warning hidden>This agent can invite others and manage access to the space.</p>
    </fieldset>
    <div class="hub-start-acts">
      <button type="button" class="hub-btn">Cancel</button>
      <button type="submit" class="hub-btn hub-btn--main">Give access</button>
    </div>`;
  form.querySelector('strong').textContent = available.length
    ? 'Give ' + (agent.name || 'this agent') + ' access' : 'No other synced spaces available.';
  const cancel = form.querySelector('[type=button]');
  cancel.onclick = () => {
    self.agentsRender(self._agents);
    document.querySelector('[data-give-access]')?.focus();
  };
  card.append(form);
  const select = form.querySelector('select');
  if (!available.length) {
    select.parentElement.remove();
    form.querySelector('fieldset').remove();
    form.querySelector('[type=submit]').remove();
    cancel.focus();
    return;
  }
  if (available.length > 1) select.add(new Option('Choose a space', ''));
  for (const row of available) select.add(new Option(row.querySelector('.hub-name').textContent, row.dataset.spaceSubject));
  form.onchange = () => {
    form.querySelector('[data-grant-warning]').hidden = form.elements.access.value !== 'share';
  };
  form.onsubmit = event => {
    event.preventDefault();
    if (select.value) self.giveSpace(agent, select.value, select.selectedOptions[0].textContent, form.elements.access.value);
  };
  select.focus();
}
