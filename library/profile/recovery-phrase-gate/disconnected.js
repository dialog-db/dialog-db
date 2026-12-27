(self) => {
  if (self.__change) self.removeEventListener('change', self.__change);
}
