(self) => {
  self.__renameReader?.cancel().catch(() => {});
  self.__renameReader = null;
}
