(self) => {
  if (self.__wired) return;
  self.__wired = true;
  self.addEventListener('click', () => {
    window.tonk?.register?.('{"reason":"space-login"}');
  });
}
