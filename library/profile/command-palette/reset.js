(self) => {
  self.__typed = '';
  if (self.__input) self.__input.value = '';
  self.update();
}
