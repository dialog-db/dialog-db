(self) => {
  if (!self.__wired) {
    self.__wired = true;
    self.addEventListener('input', event => {
      if (!event.target.matches('[data-member-search]')) return;
      self._session.search = event.target.value;
      self.filterMembers();
    });
    self.addEventListener('submit', event => {
      if (!event.target.matches('[data-email-invite]')) return;
      event.preventDefault();
      self.act('send-invite');
    });
    self.addEventListener('click', event => {
      const button = event.target.closest('[data-access]');
      if (!button || self._busy) return;
      if (button.dataset.member) self._session.target = button.dataset.member;
      self.act(button.dataset.access);
    });
  }
  if (self.closest('.hub-row')?.hasAttribute('data-open')) self.expandRow(true);
}
