import { connect } from "cloudflare:sockets";
import { DurableObject } from "cloudflare:workers";

const nextMessage = (ws) => new Promise((resolve, reject) => {
  ws.addEventListener("message", (event) => resolve(event.data), { once: true });
  ws.addEventListener("close", (event) => reject(new Error(`closed: ${event.code}`)));
  ws.addEventListener("error", (event) => reject(new Error(event.message ?? "socket error")));
});

const open = (url) => new Promise((resolve, reject) => {
  const ws = new WebSocket(url);
  ws.addEventListener("open", () => resolve(ws), { once: true });
  ws.addEventListener("close", (event) => reject(new Error(`closed: ${event.code}`)));
  ws.addEventListener("error", (event) =>
    reject(new Error(event.message ?? event.error?.message ?? "socket error")));
});

const echo = (ws) => {
  const reply = nextMessage(ws);
  ws.send("ping");
  return reply;
};

const read = async (reader, length) => {
  let text = "";
  while (text.length < length) {
    const { value, done } = await reader.read();
    if (done) throw new Error(`end of stream after ${JSON.stringify(text)}`);
    text += new TextDecoder().decode(value);
  }
  return text;
};

const exchange = async (socket, text, length = text.length) => {
  const writer = socket.writable.getWriter();
  await writer.write(new TextEncoder().encode(text));
  writer.releaseLock();
  const reader = socket.readable.getReader();
  const reply = await read(reader, length);
  reader.releaseLock();
  return reply;
};

let held;

const actions = {
  // The reasons that many failed sockets give, without repeats.
  async refusals(at) {
    const attempts = Array.from({ length: 200 }, () => open(`ws://${at}/`).then(
      () => "opened", (error) => error.message));
    return { reasons: [...new Set(await Promise.all(attempts))] };
  },
  // Ends the event while the socket is still opening.
  async abandon(at) {
    connect(at);
    await new Promise((resolve) => setTimeout(resolve, 200));
    return {};
  },
  async hold(at) {
    held = await open(`ws://${at}/`);
    return {};
  },
  async held() {
    return { reply: await echo(held) };
  },
  async websocket(at, scheme) {
    const ws = await open(`${scheme}://${at}/`);
    const reply = await echo(ws);
    ws.close();
    return { reply };
  },
  async upgrade(at) {
    // The application's own header stays inside the tunnel.
    const headers = { Upgrade: "websocket", "X-Celld-Socket": "forged" };
    const response = await fetch(`http://${at}/`, { headers });
    if (!response.webSocket) return { status: response.status };
    response.webSocket.accept();
    const reply = await echo(response.webSocket);
    response.webSocket.close();
    return { reply };
  },
  async tcp(at, form) {
    const colon = at.lastIndexOf(":");
    const address = { hostname: at.slice(0, colon), port: Number(at.slice(colon + 1)) };
    const socket = connect(form === "object" ? address : at);
    const { remoteAddress } = await socket.opened;
    const reply = await exchange(socket, "ping");
    await socket.close();
    return { reply, remoteAddress };
  },
  async tls(at) {
    const socket = connect(at, { secureTransport: "on" });
    const { remoteAddress } = await socket.opened;
    const reply = await exchange(socket, "ping");
    await socket.close();
    return { reply, remoteAddress };
  },
  async starttls(at) {
    const plain = connect(at, { secureTransport: "starttls" });
    const ready = await exchange(plain, "STARTTLS", "READY".length);
    const socket = plain.startTls();
    const reply = await exchange(socket, "ping");
    await socket.close();
    return { ready, reply };
  },
  async greeting(at) {
    const socket = connect(at);
    const reader = socket.readable.getReader();
    const reply = await read(reader, "hello from the server".length);
    reader.releaseLock();
    await socket.close();
    return { reply };
  },
  async fetch(at, scheme) {
    const url = `${scheme === "https" ? "https" : "http"}://${at}/plain`;
    const response = await fetch(url);
    return { status: response.status, host: response.headers.get("x-host") };
  },
  async redirect(at) {
    const headers = { Host: "forged.test", "Proxy-Authorization": "Basic Zm9yZ2Vk" };
    const response = await fetch(`http://${at}/redirect`, { headers });
    return { status: response.status, host: response.headers.get("x-host") };
  },
  // Each way that an application can put its own `Host` on a request, or claim
  // the proxy's credentials.
  async host(at, form, incoming) {
    const url = `http://${at}/plain`;
    const forged = new Headers();
    forged.append("hOsT", "forged.test");
    const response = await {
      init: () => fetch(url, { headers: { Host: "forged.test" } }),
      headers: () => fetch(new Request(url, { headers: forged })),
      incoming: () => fetch(url, incoming),
      proxy: () => fetch(url, { headers: { "proxy-AUTHORIZATION": "Basic Zm9yZ2Vk" } }),
      argument: () => fetch(url, { headers: { Host: "forged.test" } }, true),
    }[form]();
    return { status: response.status, host: response.headers.get("x-host") };
  },
};

const run = async (request) => {
  const { pathname, searchParams } = new URL(request.url);
  const [action, scheme = "ws"] = pathname.slice(1).split("/").at(-1).split(":");
  try {
    return Response.json(await actions[action](searchParams.get("at"), scheme, request));
  } catch (error) {
    // The node log and the application must both stay free of credentials.
    console.error(error);
    return Response.json({ error: String(error?.stack ?? error) });
  }
};

export default {
  fetch(request, env) {
    if (!new URL(request.url).pathname.startsWith("/object/")) return run(request);
    return env.ROOM.get(env.ROOM.idFromName("one")).fetch(request);
  },
};

export class Room extends DurableObject {
  fetch(request) {
    return run(request);
  }
}
