(self) => {
  self.__change ??= () => self.sync();
  self.addEventListener('change', self.__change);
  self.sync();
}
