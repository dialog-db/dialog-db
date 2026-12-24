// The database of the chat, off the page's thread.
import start from "./pkg/steady_chat.js";
const ready = start().then(
  () => postMessage({ ready: true }),
  (error) => { postMessage({ broken: String(error) }); throw error; },
);
onmessage = async ({ data }) => {
  try {
    await ready;
    postMessage({ id: data.id, answer: await self.dialogChat(data.request) });
  } catch (error) {
    postMessage({ id: data.id, error: String(error) });
  }
};
