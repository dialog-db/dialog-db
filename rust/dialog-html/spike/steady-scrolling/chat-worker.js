import start from "/pkg/steady_chat.js";
const ready = start();
onmessage = async ({ data }) => {
  try {
    await ready;
    postMessage({ id: data.id, answer: await self.dialogChat(data.request) });
  } catch (error) {
    postMessage({ id: data.id, error: String(error) });
  }
};
