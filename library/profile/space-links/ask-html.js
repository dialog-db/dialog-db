(self, row) => {
  const name = self.esc(self.dataset.name || 'this space');
  let [sentence, safe, yes, main] = self._ask.what === 'reset'
    ? [`Reset the default passlink of ${name}? Anyone holding the old one can’t join with it any more. People who rely on the old link will lose sync. They keep downloaded copies. The change may take a moment.`, 'keep the link', 'reset passlink', true]
    : row.kind === 'agent'
      ? [`Remove the agent link? ${self.esc(row.who)} will lose access to ${name}. This may take a moment.`, 'keep the link', 'remove link', false]
      : [`Remove this passlink? Anyone holding it can’t join ${name} with it any more. People who rely on this link will lose sync. They keep downloaded copies. The change may take a moment.`, 'keep the link', 'remove link', false];
  if (row.kind === 'scoped') {
    sentence = 'Revoke the invitation for ' + self.esc(row.who) + '? Anyone relying on this grant will lose sync. Downloaded copies remain.';
    safe = 'Cancel';
    yes = 'Revoke invitation';
  }
  if (row.kind !== 'agent') {
    sentence += row.used?.length ? ' Listed as having joined here — ' + self.esc(row.used.join(', ')) + '. Other grants may preserve access.'
      : ' The full effect on members is unknown.';
  }
  if (self._ask.failed) { sentence = self.esc(self._ask.failed); yes = 'try again'; }
  return `<div class="hub-ask" role="group" aria-label="${sentence}"><p>${sentence}</p><div class="hub-ask-acts">`
    + `<button type="button" class="hub-btn" data-link-keep>${safe}</button>`
    + `<button type="button" class="hub-btn ${main ? 'hub-btn--main' : 'hub-btn--ring'}" data-link-do data-wait="${self._ask.what === 'reset' ? 'resetting' : 'removing'}">${yes}</button></div></div>`;
}
