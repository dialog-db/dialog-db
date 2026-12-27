(self, group) => {
  const el = (tag, className, text, parent) => {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text) node.textContent = text;
    parent?.append(node);
    return node;
  };
  const apps = (group.installations ?? []).map((installation) => installation.name);
  const count = group.targets.filter((target) => target.acknowledged).length;
  const all = group.targets.length > 0 && count === group.targets.length;
  const retry = !all && (group.status === 'partial' || count > 0 || group.targets.some((target) => target.error));
  const date = new Date(group.expiresAt * 1000);
  const until = Number.isFinite(date.getTime()) ? date.toLocaleDateString(undefined, { day: 'numeric', month: 'short' }) : '';
  // Named by the clients that connected through it; the label it
  // was issued under can be stale, so it never names the row.
  const name = apps.join(', ') || 'Name unavailable';
  const space = group.spaceName || 'a space';
  const row = el('li', 'hub-item connection-record');
  row.dataset.connectionId = group.id;
  const title = el('span', 'hub-item-name', name, row);
  title.append(' ');
  el('span', 'hub-bot', 'bot', title);
  el('span', 'hub-item-meta', [space, until && `until ${until}`].filter(Boolean).join(' · '), row);
  const button = el('button', 'hub-btn', all ? 'removed' : retry ? 'try again' : 'remove', row);
  button.type = 'button';
  button.disabled = all;
  button.dataset.connectionAsk = group.id;
  button.setAttribute('aria-label', `remove ${name} bot from ${space}`);
  const ask = el('div', 'hub-ask', '', row);
  ask.hidden = true;
  ask.setAttribute('role', 'group');
  ask.dataset.connectionAskFor = group.id;
  const sentence = `Remove ${name} bot? It loses its access to ${space} at once.`;
  ask.setAttribute('aria-label', sentence);
  el('p', '', sentence, ask);
  const acts = el('div', 'hub-ask-acts', '', ask);
  const keep = el('button', 'hub-btn', 'keep connection', acts);
  keep.type = 'button';
  keep.dataset.askKeep = '';
  const go = el('button', 'hub-btn hub-btn--ring', 'remove connection', acts);
  go.type = 'button';
  go.dataset.connectionRevoke = group.id;
  if (retry) el('p', 'hub-note', `Removal incomplete · ${count} of ${group.targets.length} permissions confirmed`, row);
  return row;
}
