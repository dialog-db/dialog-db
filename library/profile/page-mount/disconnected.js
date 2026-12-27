(self) => {
  self.__bound?.disconnect();
  self.__bound = null;
  if (self.__moved) window.removeEventListener('tonk:context', self.__moved);
  self.__moved = null;
}
