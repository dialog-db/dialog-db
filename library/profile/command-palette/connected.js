(self) => {
  if (self.__keys) return;
  self.build();
  self.__keys = (event) => {
    // A chord something on the page already took is theirs.
    if (event.defaultPrevented || event.repeat || event.isComposing) return;
    const key = (event.key || '').toLowerCase();
    const chord = (event.metaKey || event.ctrlKey)
      && (key === 'k' || (event.shiftKey && key === 'p'));
    if (chord) {
      event.preventDefault();
      self.summon();
    }
  };
  document.addEventListener('keydown', self.__keys);
}
