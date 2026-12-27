(self) => {
  document.removeEventListener('keydown', self.__keys);
  self.__keys = null;
  self.__asked = null;
  self.__list?.remove();
  self.__heading?.remove();
  if (self.__following) self.__following.cancel().catch(() => {});
  self.__following = null;
  self.clear();
}
