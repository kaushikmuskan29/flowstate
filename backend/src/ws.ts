import type { Server } from "node:http";
import { WebSocketServer, WebSocket } from "ws";
import { logger } from "./logger.js";

export class WsHub {
  private wss: WebSocketServer;

  constructor(server: Server, path = "/ws") {
    this.wss = new WebSocketServer({ server, path });
    this.wss.on("connection", (ws) => {
      logger.debug("ws client connected", { clients: this.wss.clients.size });
      ws.send(JSON.stringify({ type: "connected", ts: Date.now() }));
      ws.on("error", (err) => {
        logger.debug("ws client error", { err: err.message });
      });
    });
  }

  broadcast(event: string, data: unknown): void {
    const msg = JSON.stringify({ type: event, data, ts: Date.now() });
    for (const client of this.wss.clients) {
      if (client.readyState === WebSocket.OPEN) {
        client.send(msg);
      }
    }
  }

  close(): void {
    this.wss.close();
  }
}
