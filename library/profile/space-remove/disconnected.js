(self) => {
  self.__reader?.cancel().catch(() => {});
  self.__reader = null;
}
