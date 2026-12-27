(self) => {
  const detail = self.location();
  self.__href = detail.href;
  self.dispatchEvent(new CustomEvent('mount', { bubbles: true, detail }));
}
