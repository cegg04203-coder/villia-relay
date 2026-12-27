// villia-relay — shared WebSocket room relay for the user's multiplayer games.
//
// Protocol (matches the Gemini "任务三" client spec):
//   Connect:  wss://villia-relay.cegg04203.workers.dev/ws?room=<room-id>
//             (room may also be ?roomId= / ?code=, or the path /ws/<room-id>;
//              no room means the shared "default" room)
//   Heartbeat: client sends {"type":"__ping", ...} and gets
//              {"type":"__pong", ...} back on the same socket only.
//              Any t/ts field on the ping is echoed so the client can
//              compute RTT.
//   Relay:     every other message (text or binary) is forwarded verbatim
//              to every other socket in the same room. The relay does not
//              parse, wrap, or acknowledge game messages — sender ids,
//              qos/msgId ACK and de-duplication stay in the client.
//
// One Durable Object instance per room id, so all peers in a room meet in
// the same place regardless of which Cloudflare edge they connected to.

const MAX_MESSAGE_BYTES = 1024 * 1024; // 1 MiB, generous for state sync
const MAX_PEERS_PER_ROOM = 16;
const MAX_ROOM_ID_LENGTH = 128;

export class RelayRoom {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }

  async fetch(request) {
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return new Response("Expected a WebSocket upgrade.", { status: 426 });
    }
    if (this.ctx.getWebSockets().length >= MAX_PEERS_PER_ROOM) {
      return new Response("Room is full.", { status: 503 });
    }
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    // Hibernation API: the room costs nothing while sockets are idle.
    this.ctx.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: client });
  }

  webSocketMessage(ws, message) {
    const size =
      typeof message === "string"
        ? message.length
        : message.byteLength ?? 0;
    if (size > MAX_MESSAGE_BYTES) {
      ws.close(1009, "Message too large.");
      return;
    }

    if (typeof message === "string") {
      let parsed = null;
      try {
        parsed = JSON.parse(message);
      } catch {
        parsed = null;
      }
      if (parsed && parsed.type === "__ping") {
        const pong = { type: "__pong" };
        if (parsed.t !== undefined) pong.t = parsed.t;
        if (parsed.ts !== undefined) pong.ts = parsed.ts;
        try {
          ws.send(JSON.stringify(pong));
        } catch {
          // Socket already gone; close handler cleans up.
        }
        return;
      }
    }

    for (const peer of this.ctx.getWebSockets()) {
      if (peer === ws) continue;
      try {
        peer.send(message);
      } catch {
        // Dead socket; Cloudflare will fire its close event.
      }
    }
  }

  webSocketClose(ws, code, reason) {
    try {
      ws.close(code, reason);
    } catch {
      // Already closed.
    }
  }

  webSocketError(ws) {
    try {
      ws.close(1011, "WebSocket error.");
    } catch {
      // Already closed.
    }
  }
}

function roomIdFrom(url) {
  const fromQuery =
    url.searchParams.get("room") ||
    url.searchParams.get("roomId") ||
    url.searchParams.get("code");
  const fromPath = url.pathname.startsWith("/ws/")
    ? decodeURIComponent(url.pathname.slice("/ws/".length))
    : "";
  const room = (fromQuery || fromPath || "default").trim();
  return room.slice(0, MAX_ROOM_ID_LENGTH) || "default";
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/" || url.pathname === "/health") {
      return Response.json({
        ok: true,
        service: "villia-relay",
        websocket: "/ws?room=<room-id>",
      });
    }

    if (url.pathname === "/ws" || url.pathname.startsWith("/ws/")) {
      const room = roomIdFrom(url);
      const id = env.RELAY_ROOM.idFromName(room);
      return env.RELAY_ROOM.get(id).fetch(request);
    }

    return new Response("Not found.", { status: 404 });
  },
};
