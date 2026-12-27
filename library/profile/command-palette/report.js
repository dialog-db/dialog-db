(self, said, { case: now, why = '' }) => {
  // One line in the bar for the latest run: what was said and where it
  // got to. A success clears itself shortly after; anything else stays
  // until it is clicked or the next run replaces it.
  const panel = self.closest('.space-commands');
  if (!panel) return;
  let line = self.__status;
  if (!line || !line.isConnected) {
    line = document.createElement('p');
    line.className = 'command-status-line';
    line.setAttribute('role', 'status');
    line.setAttribute('aria-live', 'polite');
    line.addEventListener('click', () => self.clear());
    panel.append(line);
    self.__status = line;
  }
  const words = {
    'case:sent': 'sending…',
    'case:active': 'working…',
    'case:done': 'done',
    'case:failed': 'failed',
    'case:aborted': 'stopped before it finished',
    'case:unhandled': 'nothing handled it',
  };
  line.dataset.case = now.replace(/^case:/, '');
  line.textContent = '';
  const verb = document.createElement('span');
  verb.className = 'said';
  verb.textContent = said;
  const where = document.createElement('span');
  where.className = 'case';
  where.textContent = why && now !== 'case:done' ? (now === 'case:active' ? why : `${words[now]}: ${why}`) : words[now] || now;
  line.append(verb, where);
  panel.setAttribute('data-command-status', line.dataset.case);
  clearTimeout(self.__clearing);
  if (now === 'case:done') self.__clearing = setTimeout(() => self.clear(), 2500);
}
