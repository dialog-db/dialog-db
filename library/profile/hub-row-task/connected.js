(self) => {
  if (self.__wired) return;
  self.__wired = true;
  self.addEventListener('click', event => {
    if (event.target.closest('[data-row-cancel]') && !self.closest('[busy]')) self.close();
  });
  self.addEventListener('keydown', event => {
    if (event.key !== 'Escape') return;
    event.preventDefault();
    if (!event.repeat && !self.closest('[busy]')) self.close();
  });
}
