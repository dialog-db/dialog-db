(self, reason) => {
  self.setAttribute('data-linking', 'true');
  self._shown = 'show';
  self._linking = reason;
  self.place(reason);
}
