import * as crypto from "node:crypto";
import * as net from "node:net";
import mqtt from "mqtt";
import type { IClientOptions, IConnackPacket, IPublishPacket, MqttClient } from "mqtt";
import * as savescum from "@jakubsokolowski/savescum";

const BROKER1_HOST = process.env.BROKER1_HOST ?? "broker1";
const BROKER2_HOST = process.env.BROKER2_HOST ?? "broker2";

const ADMIN_USER = "admin";
const ADMIN_PASS = "adminpass";
const WORKER_USER = "worker";
const WORKER_PASS = "workerpass";
const RESTRICTED_USER = "restricted";
const RESTRICTED_PASS = "restrictedpass";

interface PayloadEnvelope {
  id: string;
  path: string;
  sender: string;
  seq: number;
  epoch?: number;
  crc: string;
}

function computeCrc(id: string, path: string, sender: string, seq: number, epoch?: number): string {
  const raw = `${id}|${path}|${sender}|${seq}|${epoch ?? 0}`;
  return crypto.createHash("sha256").update(raw).digest("hex").slice(0, 12);
}

function makePayload(id: string, path: string, sender: string, seq: number, epoch?: number): string {
  const env: PayloadEnvelope = {
    id,
    path,
    sender,
    seq,
    ...(epoch !== undefined ? { epoch } : {}),
    crc: computeCrc(id, path, sender, seq, epoch),
  };
  return JSON.stringify(env);
}

function verifyPayload(
  raw: Buffer,
  expectedPathPrefix: string,
  sig: string,
  topic: string
): PayloadEnvelope | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw.toString("utf8"));
  } catch (err) {
    savescum.always(
      "payload_integrity",
      false,
      { topic, reason: "invalid_json", raw: raw.toString("utf8").slice(0, 120), error: String(err) },
      { signature: `${sig}_invalid_json` }
    );
    return null;
  }
  const env = parsed as Partial<PayloadEnvelope>;
  if (
    typeof env.id !== "string" ||
    typeof env.path !== "string" ||
    typeof env.sender !== "string" ||
    typeof env.seq !== "number" ||
    typeof env.crc !== "string"
  ) {
    savescum.always(
      "payload_integrity",
      false,
      { topic, reason: "missing_fields", parsed },
      { signature: `${sig}_missing_fields` }
    );
    return null;
  }
  const expectedCrc = computeCrc(env.id, env.path, env.sender, env.seq, env.epoch);
  if (env.crc !== expectedCrc || !env.path.startsWith(expectedPathPrefix)) {
    savescum.always(
      "payload_integrity",
      false,
      { topic, reason: "crc_or_path_mismatch", expectedCrc, got: env },
      { signature: `${sig}_crc_mismatch` }
    );
    return null;
  }
  savescum.always("payload_integrity", true);
  return env as PayloadEnvelope;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function withTimeout<T>(promise: Promise<T>, ms: number, label: string): Promise<T> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout:${label}:${ms}ms`)), ms);
    promise.then(
      (val) => {
        clearTimeout(timer);
        resolve(val);
      },
      (err) => {
        clearTimeout(timer);
        reject(err);
      }
    );
  });
}

function connectClient(
  url: string,
  opts: IClientOptions,
  timeoutMs = 2000
): Promise<{ client: MqttClient; connack: IConnackPacket }> {
  return new Promise((resolve, reject) => {
    let settled = false;
    const client = mqtt.connect(url, {
      protocolVersion: 5,
      connectTimeout: timeoutMs,
      keepalive: 5,
      reconnectPeriod: 0,
      ...opts,
    });
    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        client.end(true);
        reject(new Error(`connect_timeout:${opts.clientId ?? url}`));
      }
    }, timeoutMs + 250);
    client.on("error", (err) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        client.end(true);
        reject(err);
      }
    });
    client.once("connect", (connack) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        resolve({ client, connack });
      }
    });
  });
}

function connectPersistent(url: string, opts: IClientOptions): MqttClient {
  const client = mqtt.connect(url, {
    protocolVersion: 5,
    clean: false,
    resubscribe: false,
    keepalive: 4,
    reconnectPeriod: 350,
    connectTimeout: 2000,
    properties: {
      sessionExpiryInterval: 300,
      receiveMaximum: 8,
    },
    ...opts,
  });
  client.on("error", () => {
    // Transient errors during injected faults are expected.
  });
  return client;
}

function waitForConnected(client: MqttClient, timeoutMs = 10000): Promise<void> {
  if (client.connected) return Promise.resolve();
  return withTimeout(
    new Promise<void>((resolve) => {
      client.once("connect", () => resolve());
    }),
    timeoutMs,
    "waitForConnected"
  );
}

function subscribeAsync(
  client: MqttClient,
  topics: Record<string, { qos: 0 | 1 | 2; nl?: boolean }>,
  timeoutMs = 2000
): Promise<mqtt.ISubscriptionGrant[]> {
  return withTimeout(
    new Promise((resolve, reject) => {
      client.subscribe(topics, (err, granted) => {
        if (err) reject(err);
        else resolve(granted ?? []);
      });
    }),
    timeoutMs,
    "subscribe"
  );
}

function publishAsync(
  client: MqttClient,
  topic: string,
  payload: string | Buffer,
  opts: mqtt.IClientPublishOptions,
  timeoutMs = 1500
): Promise<void> {
  return withTimeout(
    new Promise<void>((resolve, reject) => {
      client.publish(topic, payload, opts, (err) => {
        if (err) reject(err);
        else resolve();
      });
    }),
    timeoutMs,
    `publish:${topic}`
  );
}

function endCleanAsync(client: MqttClient, timeoutMs = 1200): Promise<void> {
  return withTimeout(
    new Promise<void>((resolve) => {
      client.end(false, {}, () => resolve());
    }),
    timeoutMs,
    "endClean"
  ).catch(() => {
    client.end(true);
  });
}

// =========================================================================
// Raw RFC 6455 WebSocket + MQTT 5.0 Fragmented Frame Stress Client
// =========================================================================

function encodeMqttRemainingLength(len: number): Buffer {
  const out: number[] = [];
  let x = len;
  do {
    let encodedByte = x % 128;
    x = Math.floor(x / 128);
    if (x > 0) encodedByte |= 128;
    out.push(encodedByte);
  } while (x > 0);
  return Buffer.from(out);
}

function encodeUtf8String(s: string): Buffer {
  const buf = Buffer.from(s, "utf8");
  const len = Buffer.alloc(2);
  len.writeUInt16BE(buf.length, 0);
  return Buffer.concat([len, buf]);
}

function buildMqtt5ConnectPacket(clientId: string, username?: string, password?: string): Buffer {
  const protocolName = encodeUtf8String("MQTT");
  const protocolLevel = Buffer.from([5]);
  let flags = 0x02; // Clean Start
  if (username) flags |= 0x80;
  if (password) flags |= 0x40;
  const connectFlags = Buffer.from([flags]);
  const keepAlive = Buffer.from([0, 15]);
  const propsLen = Buffer.from([0]); // 0 properties

  const parts: Buffer[] = [encodeUtf8String(clientId)];
  if (username) parts.push(encodeUtf8String(username));
  if (password) parts.push(encodeUtf8String(password));
  const payload = Buffer.concat(parts);

  const varHeader = Buffer.concat([protocolName, protocolLevel, connectFlags, keepAlive, propsLen]);
  const body = Buffer.concat([varHeader, payload]);
  return Buffer.concat([Buffer.from([0x10]), encodeMqttRemainingLength(body.length), body]);
}

function buildMqtt5PublishQos1(topic: string, payload: string, packetId: number): Buffer {
  const topicBuf = encodeUtf8String(topic);
  const pidBuf = Buffer.alloc(2);
  pidBuf.writeUInt16BE(packetId, 0);
  const propsLen = Buffer.from([0]);
  const payloadBuf = Buffer.from(payload, "utf8");
  const body = Buffer.concat([topicBuf, pidBuf, propsLen, payloadBuf]);
  return Buffer.concat([Buffer.from([0x32]), encodeMqttRemainingLength(body.length), body]);
}

function buildMqtt5Disconnect(): Buffer {
  return Buffer.from([0xe0, 0x00]);
}

function buildMaskedWsFrame(fin: boolean, opcode: number, payload: Buffer, maskKey: Buffer): Buffer {
  const b0 = (fin ? 0x80 : 0x00) | (opcode & 0x0f);
  let header: Buffer;
  if (payload.length < 126) {
    header = Buffer.from([b0, 0x80 | payload.length]);
  } else if (payload.length < 65536) {
    header = Buffer.alloc(4);
    header[0] = b0;
    header[1] = 0x80 | 126;
    header.writeUInt16BE(payload.length, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = b0;
    header[1] = 0x80 | 127;
    header.writeBigUInt64BE(BigInt(payload.length), 2);
  }
  const masked = Buffer.alloc(payload.length);
  for (let i = 0; i < payload.length; i++) {
    masked[i] = payload[i]! ^ maskKey[i % 4]!;
  }
  return Buffer.concat([header, maskKey, masked]);
}

async function runRawFragmentedWsPublish(
  host: string,
  port: number,
  clientId: string,
  topic: string,
  payload: string,
  username?: string,
  password?: string
): Promise<boolean> {
  return new Promise((resolve) => {
    let done = false;
    const finish = (ok: boolean) => {
      if (!done) {
        done = true;
        socket.destroy();
        resolve(ok);
      }
    };
    const socket = net.createConnection({ host, port });
    socket.setTimeout(1500);
    socket.on("timeout", () => finish(false));
    socket.on("error", () => finish(false));
    socket.on("close", () => finish(false));

    let upgraded = false;
    let rxBuf = Buffer.alloc(0);
    const mask = Buffer.from([0x37, 0xfa, 0x21, 0x3d]);

    socket.on("connect", () => {
      const req =
        `GET /mqtt HTTP/1.1\r\n` +
        `Host: ${host}:${port}\r\n` +
        `Upgrade: websocket\r\n` +
        `Connection: Upgrade\r\n` +
        `Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n` +
        `Sec-WebSocket-Protocol: mqtt\r\n` +
        `Sec-WebSocket-Version: 13\r\n\r\n`;
      // Split HTTP upgrade across two TCP writes to stress header parsing too.
      const splitAt = Math.min(28, req.length);
      socket.write(req.slice(0, splitAt));
      setTimeout(() => {
        if (!socket.destroyed) socket.write(req.slice(splitAt));
      }, 5);
    });

    socket.on("data", (chunk: Buffer) => {
      rxBuf = Buffer.concat([rxBuf, chunk]);
      if (!upgraded) {
        const idx = rxBuf.indexOf("\r\n\r\n");
        if (idx === -1) return;
        const headers = rxBuf.subarray(0, idx).toString("utf8");
        if (!headers.includes("101 ")) {
          finish(false);
          return;
        }
        upgraded = true;
        rxBuf = rxBuf.subarray(idx + 4);

        // Send CONNECT split into 1-byte + empty + interleaved WS PING + remainder frames!
        const connectPkt = buildMqtt5ConnectPacket(clientId, username, password);
        const pubPkt = buildMqtt5PublishQos1(topic, payload, 1);
        const discPkt = buildMqtt5Disconnect();
        const combined = Buffer.concat([connectPkt, pubPkt, discPkt]);

        const frames: Buffer[] = [];
        // Fragment 1: first 1 byte (binary, FIN=0)
        frames.push(buildMaskedWsFrame(false, 0x02, combined.subarray(0, 1), mask));
        // Interleaved control PING frame (RFC 6455 allows control frames between fragments!)
        frames.push(buildMaskedWsFrame(true, 0x09, Buffer.from("hi"), mask));
        // Zero-length continuation frame (FIN=0, opcode=0, len=0)
        frames.push(buildMaskedWsFrame(false, 0x00, Buffer.alloc(0), mask));
        // Odd 3-byte continuation chunk
        const mid = Math.min(4, combined.length);
        frames.push(buildMaskedWsFrame(false, 0x00, combined.subarray(1, mid), mask));
        // Second chunk up to half
        const half = Math.min(Math.max(mid + 1, Math.floor(combined.length / 2)), combined.length);
        frames.push(buildMaskedWsFrame(false, 0x00, combined.subarray(mid, half), mask));
        // Another interleaved WS PING with empty payload
        frames.push(buildMaskedWsFrame(true, 0x09, Buffer.alloc(0), mask));
        // Final continuation frame (FIN=1, opcode=0)
        frames.push(buildMaskedWsFrame(true, 0x00, combined.subarray(half), mask));
        // Clean WS Close frame
        frames.push(buildMaskedWsFrame(true, 0x08, Buffer.from([0x03, 0xe8]), mask));

        const wire = Buffer.concat(frames);
        // Trickle across TCP segments to stress partial-frame reassembly
        const cut = Math.floor(wire.length / 3);
        socket.write(wire.subarray(0, cut));
        setTimeout(() => {
          if (!socket.destroyed) socket.write(wire.subarray(cut, cut * 2));
        }, 5);
        setTimeout(() => {
          if (!socket.destroyed) socket.write(wire.subarray(cut * 2));
        }, 10);
        setTimeout(() => finish(true), 250);
      } else if (rxBuf.length >= 4) {
        // Broker responded with WS frames (PONG / CONNACK / PUBACK)
        // Wait briefly for PUBLISH processing before closing.
      }
    });
  });
}

// =========================================================================
// Dynamic Security Controller Helper
// =========================================================================

class DynSecController {
  private client: MqttClient;
  private pending: Array<{
    correlationData: string;
    resolve: (resp: Record<string, unknown>) => void;
    reject: (err: Error) => void;
    timer: ReturnType<typeof setTimeout>;
  }> = [];
  private reqCounter = 0;

  constructor(client: MqttClient) {
    this.client = client;
    this.client.on("message", (topic, payload, packet: IPublishPacket) => {
      if (topic !== "$CONTROL/dynamic-security/v1/response") return;
      let parsed: Record<string, unknown>;
      try {
        parsed = JSON.parse(payload.toString("utf8")) as Record<string, unknown>;
      } catch {
        return;
      }
      const corr = packet.properties?.correlationData?.toString("utf8");
      let idx = -1;
      if (corr) {
        idx = this.pending.findIndex((p) => p.correlationData === corr);
      }
      if (idx === -1 && this.pending.length > 0) {
        idx = 0;
      }
      if (idx >= 0) {
        const entry = this.pending.splice(idx, 1)[0]!;
        clearTimeout(entry.timer);
        entry.resolve(parsed);
      }
    });
  }

  async sendCommands(
    commands: Array<Record<string, unknown>>,
    timeoutMs = 1500
  ): Promise<Array<{ command: string; error?: string; data?: unknown }>> {
    if (!this.client.connected) {
      throw new Error("admin_not_connected");
    }
    const corr = `ds_${++this.reqCounter}`;
    let pendingEntry: {
      correlationData: string;
      resolve: (resp: Record<string, unknown>) => void;
      reject: (err: Error) => void;
      timer: ReturnType<typeof setTimeout>;
    } | null = null;
    const respPromise = new Promise<Record<string, unknown>>((resolve, reject) => {
      const timer = setTimeout(() => {
        const idx = this.pending.findIndex((p) => p.correlationData === corr);
        if (idx >= 0) this.pending.splice(idx, 1);
        reject(new Error(`dynsec_timeout:${corr}`));
      }, timeoutMs);
      pendingEntry = { correlationData: corr, resolve, reject, timer };
      this.pending.push(pendingEntry);
    });
    // Prevent unhandled rejection if publishAsync fails before respPromise is awaited.
    respPromise.catch(() => {});

    try {
      await publishAsync(
        this.client,
        "$CONTROL/dynamic-security/v1",
        JSON.stringify({ commands }),
        {
          qos: 1,
          properties: {
            correlationData: Buffer.from(corr, "utf8"),
            responseTopic: "$CONTROL/dynamic-security/v1/response",
          },
        },
        timeoutMs
      );
    } catch (err) {
      if (pendingEntry) {
        clearTimeout(pendingEntry.timer);
        const idx = this.pending.indexOf(pendingEntry);
        if (idx >= 0) this.pending.splice(idx, 1);
      }
      throw err;
    }

    const resp = await respPromise;
    const responses = resp.responses;
    if (!Array.isArray(responses)) {
      return [];
    }
    return responses as Array<{ command: string; error?: string; data?: unknown }>;
  }
}

// =========================================================================
// Main Evaluation Driver
// =========================================================================

async function main(): Promise<void> {
  const features = savescum.swarmFeatures(
    [
      "local_qos2",
      "bridge_qos2",
      "retained",
      "session_resurrection",
      "dynsec",
      "shared_sub",
      "lwt",
      "ws_fragmented",
      "ws_mqtt",
    ] as const,
    { minActive: 5, defaultProbability: 0.85, allOnProbability: 0.4 }
  );

  // Tracking state for invariants
  const seenQos2 = new Map<string, { firstTopic: string; firstAt: number }>();
  const seenSharedQos2 = new Map<string, string>(); // id -> client ("share_a" | "share_b")
  const lwtCleanClients = new Set<string>();
  const lwtDelayedClients = new Map<string, { createdAt: number; delaySec: number }>();
  const publishedFromB1Bridge = new Set<string>();
  const publishedFromB2Bridge = new Set<string>();
  const confirmedPubComp = new Set<string>();
  const retainedLatestEpoch = new Map<string, number>();

  let seq = 0;
  let totalQos2Delivered = 0;
  let totalBridgeDelivered = 0;
  let totalDynsecOps = 0;
  let totalWsFragSent = 0;
  let totalSessionProbesCompleted = 0;

  // Persistent admin client connects FIRST to bootstrap Dynamic Security users/roles.
  const adminClient = connectPersistent(`mqtt://${BROKER1_HOST}:1883`, {
    clientId: "admin_ctrl",
    username: ADMIN_USER,
    password: ADMIN_PASS,
  });
  const dynsec = new DynSecController(adminClient);

  await waitForConnected(adminClient, 15000);
  await subscribeAsync(adminClient, { "$CONTROL/dynamic-security/v1/response": { qos: 1 } }, 5000);

  // Bootstrap Dynamic Security roles, groups, and users on broker1.
  await dynsec.sendCommands(
    [
      {
        command: "setDefaultACLAccess",
        acls: [
          { acltype: "publishClientSend", allow: false },
          { acltype: "publishClientReceive", allow: true },
          { acltype: "subscribe", allow: false },
          { acltype: "unsubscribe", allow: true },
        ],
      },
      {
        command: "createRole",
        rolename: "worker_role",
        acls: [
          { acltype: "publishClientSend", topic: "#", allow: true },
          { acltype: "publishClientReceive", topic: "#", allow: true },
          { acltype: "subscribePattern", topic: "#", allow: true },
          { acltype: "unsubscribePattern", topic: "#", allow: true },
          { acltype: "subscribePattern", topic: "$share/#", allow: true },
          { acltype: "unsubscribePattern", topic: "$share/#", allow: true },
        ],
      },
      {
        command: "createRole",
        rolename: "restricted_role",
        acls: [
          { acltype: "publishClientSend", topic: "pub/#", allow: true },
          { acltype: "publishClientReceive", topic: "pub/#", allow: true },
          { acltype: "subscribePattern", topic: "pub/#", allow: true },
          { acltype: "publishClientSend", topic: "secret/#", allow: false },
          { acltype: "publishClientReceive", topic: "secret/#", allow: false },
          { acltype: "subscribePattern", topic: "secret/#", allow: false },
        ],
      },
      {
        command: "createClient",
        username: WORKER_USER,
        password: WORKER_PASS,
        roles: [{ rolename: "worker_role", priority: 1 }],
      },
      {
        command: "createClient",
        username: RESTRICTED_USER,
        password: RESTRICTED_PASS,
        roles: [{ rolename: "restricted_role", priority: 1 }],
      },
      {
        command: "createGroup",
        groupname: "dyn_group_0",
      },
      {
        command: "addClientRole",
        username: ADMIN_USER,
        rolename: "worker_role",
        priority: 1,
      },
    ],
    5000
  );

  // Now connect all worker persistent clients after dynamic-security bootstrap.
  const pubB1 = connectPersistent(`mqtt://${BROKER1_HOST}:1883`, {
    clientId: "pub_b1",
    username: WORKER_USER,
    password: WORKER_PASS,
  });
  const pubB2 = connectPersistent(`mqtt://${BROKER2_HOST}:1883`, {
    clientId: "pub_b2",
  });

  const subB1 = connectPersistent(`mqtt://${BROKER1_HOST}:1883`, {
    clientId: "sub_b1_persistent",
    username: WORKER_USER,
    password: WORKER_PASS,
  });
  const subB2 = connectPersistent(`mqtt://${BROKER2_HOST}:1883`, {
    clientId: "sub_b2_persistent",
  });

  const shareA = connectPersistent(`mqtt://${BROKER1_HOST}:1883`, {
    clientId: "share_a",
    username: WORKER_USER,
    password: WORKER_PASS,
  });
  const shareB = connectPersistent(`mqtt://${BROKER1_HOST}:1883`, {
    clientId: "share_b",
    username: WORKER_USER,
    password: WORKER_PASS,
  });

  const wsB1 = connectPersistent(`ws://${BROKER1_HOST}:9001`, {
    clientId: "ws_b1_persistent",
    username: WORKER_USER,
    password: WORKER_PASS,
  });
  const wsB2 = connectPersistent(`ws://${BROKER2_HOST}:9001`, {
    clientId: "ws_b2_persistent",
  });

  // Track bridge smoke delivery during setup
  let bridgeInitReceived = false;

  // Message handlers
  subB1.on("message", (topic, payload, packet) => {
    if (topic.startsWith("lwt/delayed/")) {
      const id = topic.slice("lwt/delayed/".length);
      const entry = lwtDelayedClients.get(id);
      if (entry) {
        const elapsedMs = Date.now() - entry.createdAt;
        if (elapsedMs < entry.delaySec * 1000 - 2000) {
          savescum.always(
            "lwt_will_delay_honored_on_shutdown",
            false,
            { broker: "broker1", topic, clientId: id, elapsedMs, delaySec: entry.delaySec },
            { signature: "broker1_premature_will" }
          );
        }
      }
      return;
    }
    if (topic.startsWith("lwt/clean/")) {
      const id = topic.slice("lwt/clean/".length);
      if (lwtCleanClients.has(id)) {
        savescum.always(
          "lwt_no_false_fire_on_clean_disconnect",
          false,
          { broker: "broker1", topic, clientId: id },
          { signature: "broker1" }
        );
      }
      return;
    }
    if (topic.startsWith("lwt/abrupt/")) {
      savescum.reachable("lwt_abrupt_delivered_b1");
      savescum.sometimes("lwt_abrupt_delivered", true);
      return;
    }
    if (topic.startsWith("local/b1/qos2/")) {
      const env = verifyPayload(payload, "local_b1", "local_b1", topic);
      if (!env) return;
      const key = `local_b1:${env.id}`;
      if (seenQos2.has(key)) {
        savescum.always(
          "qos2_no_duplicate_delivery",
          false,
          { path: "local_b1", id: env.id, topic, dup: packet.dup, mid: packet.messageId },
          { signature: "local_b1_sqlite" }
        );
      } else {
        seenQos2.set(key, { firstTopic: topic, firstAt: Date.now() });
        savescum.always("qos2_no_duplicate_delivery", true);
        totalQos2Delivered++;
        savescum.reachable("local_b1_qos2_delivered");
        savescum.maximize("qos2_total_delivered", totalQos2Delivered);
      }
      return;
    }
    if (topic.startsWith("bridge/both/b1/")) {
      // Loop detection: a message originally published to broker1 on bridge/both/b1/#
      // MUST NOT be echoed back to broker1 by the bridge!
      const env = verifyPayload(payload, "bridge", "bridge_b1_sub", topic);
      if (!env) return;
      if (publishedFromB1Bridge.has(env.id)) {
        const key = `b1_self:${env.id}`;
        if (seenQos2.has(key)) {
          const sig = confirmedPubComp.has(env.id) ? "b1_echo_post_pubcomp" : "b1_dup_inflight";
          savescum.always(
            "bridge_no_loop",
            false,
            { broker: "broker1", id: env.id, topic, confirmedPubComp: confirmedPubComp.has(env.id) },
            { signature: sig }
          );
        } else {
          // First delivery is the local delivery on broker1 itself; second would be a bridge echo!
          seenQos2.set(key, { firstTopic: topic, firstAt: Date.now() });
        }
      }
      return;
    }
    if (topic.startsWith("bridge/both/b2/")) {
      const env = verifyPayload(payload, "bridge", "bridge_b2_to_b1", topic);
      if (!env) return;
      const key = `bridge_b2_to_b1:${env.id}`;
      if (seenQos2.has(key)) {
        savescum.always(
          "qos2_no_duplicate_delivery",
          false,
          { path: "bridge_b2_to_b1", id: env.id, topic, dup: packet.dup, mid: packet.messageId },
          { signature: "bridge_b2_to_b1" }
        );
      } else {
        seenQos2.set(key, { firstTopic: topic, firstAt: Date.now() });
        savescum.always("qos2_no_duplicate_delivery", true);
        totalBridgeDelivered++;
        savescum.reachable("bridge_b2_to_b1_qos2_delivered");
        savescum.sometimes("bridge_qos2_delivered", true);
        savescum.maximize("bridge_total_delivered", totalBridgeDelivered);
      }
      return;
    }
    if (topic.startsWith("bridge/out/")) {
      const env = verifyPayload(payload, "bridge_out", "bridge_out", topic);
      if (env) {
        totalBridgeDelivered++;
        savescum.reachable("bridge_out_qos1_delivered");
        savescum.maximize("bridge_total_delivered", totalBridgeDelivered);
      }
      return;
    }
    if (topic.startsWith("bridge/ret/")) {
      if (payload.length > 0) {
        verifyPayload(payload, "retained", "retained_b1", topic);
      }
      return;
    }
  });

  subB2.on("message", (topic, payload, packet) => {
    if (topic === "bridge/both/init") {
      bridgeInitReceived = true;
      return;
    }
    if (topic.startsWith("lwt/delayed/")) {
      const id = topic.slice("lwt/delayed/".length);
      const entry = lwtDelayedClients.get(id);
      if (entry) {
        const elapsedMs = Date.now() - entry.createdAt;
        if (elapsedMs < entry.delaySec * 1000 - 2000) {
          savescum.always(
            "lwt_will_delay_honored_on_shutdown",
            false,
            { broker: "broker2", topic, clientId: id, elapsedMs, delaySec: entry.delaySec },
            { signature: "broker2_premature_will" }
          );
        }
      }
      return;
    }
    if (topic.startsWith("lwt/clean/")) {
      const id = topic.slice("lwt/clean/".length);
      if (lwtCleanClients.has(id)) {
        savescum.always(
          "lwt_no_false_fire_on_clean_disconnect",
          false,
          { broker: "broker2", topic, clientId: id },
          { signature: "broker2" }
        );
      }
      return;
    }
    if (topic.startsWith("lwt/abrupt/")) {
      savescum.reachable("lwt_abrupt_delivered_b2");
      savescum.sometimes("lwt_abrupt_delivered", true);
      return;
    }
    if (topic.startsWith("local/b2/qos2/")) {
      const env = verifyPayload(payload, "local_b2", "local_b2", topic);
      if (!env) return;
      const key = `local_b2:${env.id}`;
      if (seenQos2.has(key)) {
        savescum.always(
          "qos2_no_duplicate_delivery",
          false,
          { path: "local_b2", id: env.id, topic, dup: packet.dup, mid: packet.messageId },
          { signature: "local_b2_file" }
        );
      } else {
        seenQos2.set(key, { firstTopic: topic, firstAt: Date.now() });
        savescum.always("qos2_no_duplicate_delivery", true);
        totalQos2Delivered++;
        savescum.reachable("local_b2_qos2_delivered");
        savescum.maximize("qos2_total_delivered", totalQos2Delivered);
      }
      return;
    }
    if (topic.startsWith("bridge/both/b1/") || topic.startsWith("bridge/in/")) {
      const env = verifyPayload(payload, "bridge", "bridge_b1_to_b2", topic);
      if (!env) return;
      const sig = topic.startsWith("bridge/in/") ? "bridge_in_b1_to_b2" : "bridge_b1_to_b2";
      const key = `${sig}:${env.id}`;
      if (seenQos2.has(key)) {
        savescum.always(
          "qos2_no_duplicate_delivery",
          false,
          { path: sig, id: env.id, topic, dup: packet.dup, mid: packet.messageId },
          { signature: sig }
        );
      } else {
        seenQos2.set(key, { firstTopic: topic, firstAt: Date.now() });
        savescum.always("qos2_no_duplicate_delivery", true);
        totalBridgeDelivered++;
        savescum.reachable(`${sig}_qos2_delivered`);
        savescum.sometimes("bridge_qos2_delivered", true);
        savescum.maximize("bridge_total_delivered", totalBridgeDelivered);
      }
      return;
    }
    if (topic.startsWith("bridge/both/b2/")) {
      const env = verifyPayload(payload, "bridge", "bridge_b2_sub", topic);
      if (!env) return;
      if (publishedFromB2Bridge.has(env.id)) {
        const key = `b2_self:${env.id}`;
        if (seenQos2.has(key)) {
          const sig = confirmedPubComp.has(env.id) ? "b2_echo_post_pubcomp" : "b2_dup_inflight";
          savescum.always(
            "bridge_no_loop",
            false,
            { broker: "broker2", id: env.id, topic, confirmedPubComp: confirmedPubComp.has(env.id) },
            { signature: sig }
          );
        } else {
          seenQos2.set(key, { firstTopic: topic, firstAt: Date.now() });
        }
      }
      return;
    }
    if (topic.startsWith("bridge/ret/")) {
      if (payload.length > 0) {
        verifyPayload(payload, "retained", "retained_b2", topic);
      }
      return;
    }
  });

  const handleSharedMsg = (who: "share_a" | "share_b") => (topic: string, payload: Buffer, packet: IPublishPacket) => {
    const env = verifyPayload(payload, "shared", "shared", topic);
    if (!env) return;
    const prev = seenSharedQos2.get(env.id);
    if (prev !== undefined) {
      savescum.always(
        "shared_sub_no_duplicate_delivery",
        false,
        { id: env.id, topic, first: prev, second: who, dup: packet.dup, mid: packet.messageId },
        { signature: prev === who ? "same_client" : "cross_client" }
      );
    } else {
      seenSharedQos2.set(env.id, who);
      savescum.always("shared_sub_no_duplicate_delivery", true);
      savescum.reachable(`shared_sub_delivered_${who}`);
      savescum.sometimes("shared_sub_delivered", true);
    }
  };
  shareA.on("message", handleSharedMsg("share_a"));
  shareB.on("message", handleSharedMsg("share_b"));

  const handleWsMsg = (brokerTag: "ws_b1" | "ws_b2") => (topic: string, payload: Buffer, packet: IPublishPacket) => {
    if (topic.includes("/frag/")) {
      const env = verifyPayload(payload, "ws_frag", `${brokerTag}_frag`, topic);
      if (env) {
        savescum.reachable(`${brokerTag}_fragmented_delivered`);
        savescum.sometimes("ws_fragmented_delivered", true);
      }
      return;
    }
    const env = verifyPayload(payload, brokerTag, brokerTag, topic);
    if (!env) return;
    const key = `${brokerTag}:${env.id}`;
    if (seenQos2.has(key)) {
      savescum.always(
        "qos2_no_duplicate_delivery",
        false,
        { path: brokerTag, id: env.id, topic, dup: packet.dup, mid: packet.messageId },
        { signature: brokerTag }
      );
    } else {
      seenQos2.set(key, { firstTopic: topic, firstAt: Date.now() });
      savescum.always("qos2_no_duplicate_delivery", true);
      totalQos2Delivered++;
      savescum.reachable(`${brokerTag}_qos2_delivered`);
    }
  };
  wsB1.on("message", handleWsMsg("ws_b1"));
  wsB2.on("message", handleWsMsg("ws_b2"));

  // =========================================================================
  // Setup Phase (runs deterministically before fault injection starts)
  // =========================================================================

  await Promise.all([
    waitForConnected(pubB1, 15000),
    waitForConnected(pubB2, 15000),
    waitForConnected(subB1, 15000),
    waitForConnected(subB2, 15000),
    waitForConnected(shareA, 15000),
    waitForConnected(shareB, 15000),
    waitForConnected(wsB1, 15000),
    waitForConnected(wsB2, 15000),
  ]);

  await Promise.all([
    subscribeAsync(
      subB1,
      {
        "local/b1/qos2/#": { qos: 2 },
        "bridge/both/#": { qos: 2 },
        "bridge/out/#": { qos: 1 },
        "bridge/ret/#": { qos: 1 },
        "lwt/#": { qos: 1 },
      },
      5000
    ),
    subscribeAsync(
      subB2,
      {
        "local/b2/qos2/#": { qos: 2 },
        "bridge/both/#": { qos: 2 },
        "bridge/in/#": { qos: 2 },
        "bridge/ret/#": { qos: 1 },
        "lwt/#": { qos: 1 },
      },
      5000
    ),
    subscribeAsync(shareA, { "$share/pool/shared/#": { qos: 2 } }, 5000),
    subscribeAsync(shareB, { "$share/pool/shared/#": { qos: 2 } }, 5000),
    subscribeAsync(wsB1, { "ws/b1/#": { qos: 2 } }, 5000),
    subscribeAsync(wsB2, { "ws/b2/#": { qos: 2 } }, 5000),
  ]);

  // Wait briefly for broker2's bridge to connect to broker1 and relay an init ping
  for (let attempt = 0; attempt < 25 && !bridgeInitReceived; attempt++) {
    try {
      await publishAsync(pubB1, "bridge/both/init", "init", { qos: 1 }, 1000);
    } catch {
      // retry
    }
    await sleep(150);
  }
  savescum.reachable("setup_ready");
  if (bridgeInitReceived) {
    savescum.reachable("bridge_active_at_setup");
  }

  // Signal Savescum that setup is complete; snapshot & fault injection start here!
  savescum.setupComplete();

  // =========================================================================
  // Session Resurrection Probe State Machine (one per broker)
  // =========================================================================
  interface ResurrectionProbe {
    broker: "b1_sqlite" | "b2_file";
    url: string;
    auth?: { username: string; password: string };
    slot: number;
    phase: 0 | 1 | 2 | 3;
    topic: string;
    clientId: string;
    sentinelId: string;
  }

  const probes: ResurrectionProbe[] = [
    {
      broker: "b1_sqlite",
      url: `mqtt://${BROKER1_HOST}:1883`,
      auth: { username: WORKER_USER, password: WORKER_PASS },
      slot: 0,
      phase: 0,
      topic: "sess/probe/b1_sqlite/0",
      clientId: "resurrect_b1_0",
      sentinelId: "",
    },
    {
      broker: "b2_file",
      url: `mqtt://${BROKER2_HOST}:1883`,
      slot: 0,
      phase: 0,
      topic: "sess/probe/b2_file/0",
      clientId: "resurrect_b2_0",
      sentinelId: "",
    },
  ];

  async function stepResurrectionProbe(probe: ResurrectionProbe): Promise<void> {
    if (probe.phase === 0) {
      // Create persistent session and subscribe at QoS 1, then disconnect cleanly.
      probe.topic = `sess/probe/${probe.broker}/${probe.slot}`;
      probe.clientId = `resurrect_${probe.broker}_${probe.slot}`;
      const { client } = await connectClient(probe.url, {
        clientId: probe.clientId,
        clean: false,
        properties: { sessionExpiryInterval: 180 },
        ...probe.auth,
      });
      try {
        await subscribeAsync(client, { [probe.topic]: { qos: 1 } }, 1200);
      } finally {
        await endCleanAsync(client);
      }
      probe.phase = 1;
      savescum.reachable(`resurrect_created_${probe.broker}`);
    } else if (probe.phase === 1) {
      // Explicitly end the session (MQTT 5.0 cleanStart=true, sessionExpiryInterval=0).
      const { client } = await connectClient(probe.url, {
        clientId: probe.clientId,
        clean: true,
        properties: { sessionExpiryInterval: 0 },
        ...probe.auth,
      });
      await endCleanAsync(client);
      probe.phase = 2;
      savescum.reachable(`resurrect_ended_${probe.broker}`);
    } else if (probe.phase === 2) {
      // Publish a sentinel QoS 1 message to the topic AFTER the session was ended.
      const pub = probe.broker === "b1_sqlite" ? pubB1 : pubB2;
      if (!pub.connected) return;
      probe.sentinelId = `sent_${probe.broker}_${probe.slot}_${++seq}`;
      const body = makePayload(probe.sentinelId, "resurrect_sentinel", probe.broker, seq);
      await publishAsync(pub, probe.topic, body, { qos: 1 }, 1200);
      probe.phase = 3;
      savescum.reachable(`resurrect_sentinel_published_${probe.broker}`);
    } else if (probe.phase === 3) {
      // Reconnect with cleanStart=false WITHOUT subscribing and sessionExpiryInterval=0.
      // Because the session was ended in phase 1, sessionPresent MUST be false
      // and the sentinel message published in phase 2 MUST NOT be delivered!
      // Using sessionExpiryInterval=0 ensures a transient disconnect/reset during
      // this probe cannot create a brand-new persistent session that causes a
      // subsequent retry of phase 3 to falsely observe sessionPresent=true.
      const { client, connack } = await connectClient(probe.url, {
        clientId: probe.clientId,
        clean: false,
        properties: { sessionExpiryInterval: 0 },
        ...probe.auth,
      });
      let resurrectedMsg = false;
      client.on("message", (t, p) => {
        if (t === probe.topic) {
          resurrectedMsg = true;
          savescum.always(
            "session_ended_never_resurrected",
            false,
            {
              broker: probe.broker,
              clientId: probe.clientId,
              topic: t,
              payload: p.toString("utf8").slice(0, 160),
              sessionPresent: connack.sessionPresent,
            },
            { signature: `${probe.broker}_msg_delivered` }
          );
        }
      });
      if (connack.sessionPresent) {
        savescum.always(
          "session_ended_never_resurrected",
          false,
          {
            broker: probe.broker,
            clientId: probe.clientId,
            topic: probe.topic,
            sessionPresent: true,
          },
          { signature: `${probe.broker}_session_present` }
        );
      }
      await sleep(140);
      await endCleanAsync(client);
      // Clean up the fresh session we just opened in phase 3.
      try {
        const cleanup = await connectClient(probe.url, {
          clientId: probe.clientId,
          clean: true,
          properties: { sessionExpiryInterval: 0 },
          ...probe.auth,
        });
        await endCleanAsync(cleanup.client);
      } catch {
        // best effort
      }
      if (!connack.sessionPresent && !resurrectedMsg) {
        savescum.always("session_ended_never_resurrected", true);
      }
      totalSessionProbesCompleted++;
      savescum.reachable(`resurrect_checked_${probe.broker}`);
      savescum.maximize("session_probes_completed", totalSessionProbesCompleted);
      probe.slot = (probe.slot + 1) % 6;
      probe.phase = 0;
    }
  }

  // =========================================================================
  // Dynamic Security Live Mutation & ACL Enforcement State
  // =========================================================================
  let dynUserIdx = 0;
  let dynRoleRevoked = false;

  async function stepDynsecOperation(): Promise<void> {
    const action = savescum.drawInt(0, 4);
    if (action === 0) {
      // Create ephemeral role + client + add to group + connect & publish!
      const slot = dynUserIdx++ % 3;
      const username = `dyn_user_${slot}`;
      const rolename = `dyn_role_${slot}`;
      savescum.op("dynsec_create_cycle", { username, rolename });
      const resps = await dynsec.sendCommands([
        {
          command: "createRole",
          rolename,
          acls: [
            { acltype: "publishClientSend", topic: `dyn/${slot}/#`, allow: true },
            { acltype: "subscribePattern", topic: `dyn/${slot}/#`, allow: true },
            { acltype: "publishClientSend", topic: "secret/#", allow: false },
          ],
        },
        {
          command: "createClient",
          username,
          password: `pass_${slot}`,
          roles: [{ rolename, priority: 1 }],
          groups: [{ groupname: "dyn_group_0", priority: 1 }],
        },
      ]);
      totalDynsecOps++;
      savescum.reachable("dynsec_created_user");
      savescum.sometimes("dynsec_mutation_succeeded", resps.length > 0);
      savescum.maximize("dynsec_ops", totalDynsecOps);

      // Connect as the newly created dynamic user and exercise a publish/subscribe
      try {
        const { client } = await connectClient(`mqtt://${BROKER1_HOST}:1883`, {
          clientId: `cid_${username}_${seq}`,
          username,
          password: `pass_${slot}`,
          clean: true,
        });
        try {
          await subscribeAsync(client, { [`dyn/${slot}/#`]: { qos: 1 } }, 1000);
          await publishAsync(client, `dyn/${slot}/ping`, `ok_${++seq}`, { qos: 1 }, 1000);
          savescum.reachable("dynsec_ephemeral_user_published");
        } finally {
          await endCleanAsync(client);
        }
      } catch {
        // transient fault or role already existed
      }
    } else if (action === 1) {
      // Modify role ACLs & group membership (exercises role-array mutation paths!)
      const slot = savescum.drawInt(0, 2);
      const rolename = `dyn_role_${slot}`;
      const username = `dyn_user_${slot}`;
      dynRoleRevoked = !dynRoleRevoked;
      savescum.op("dynsec_modify_role", { rolename, allow: !dynRoleRevoked });
      await dynsec.sendCommands([
        {
          command: "modifyRole",
          rolename,
          acls: [
            { acltype: "publishClientSend", topic: `dyn/${slot}/#`, allow: !dynRoleRevoked },
            { acltype: "subscribePattern", topic: `dyn/${slot}/#`, allow: !dynRoleRevoked },
          ],
        },
        {
          command: "modifyGroup",
          groupname: "dyn_group_0",
          roles: [{ rolename, priority: 2 }],
        },
        {
          command: "listClients",
          verbose: true,
          count: 10,
          offset: 0,
        },
        {
          command: "getClient",
          username,
        },
      ]);
      totalDynsecOps++;
      savescum.reachable("dynsec_modified_role");
      savescum.maximize("dynsec_ops", totalDynsecOps);
    } else if (action === 2) {
      // Delete dynamic client & role, then verify deleted client CANNOT connect!
      const slot = savescum.drawInt(0, 2);
      const username = `dyn_user_${slot}`;
      const rolename = `dyn_role_${slot}`;
      savescum.op("dynsec_delete_and_verify", { username, rolename });
      const resps = await dynsec.sendCommands([
        { command: "deleteClient", username },
        { command: "deleteRole", rolename },
      ]);
      totalDynsecOps++;
      savescum.reachable("dynsec_deleted_user");
      const deletedOk = resps[0] && !resps[0].error;
      if (deletedOk) {
        let unexpectedlyConnected = false;
        try {
          const { client, connack } = await connectClient(
            `mqtt://${BROKER1_HOST}:1883`,
            {
              clientId: `deleted_probe_${slot}_${++seq}`,
              username,
              password: `pass_${slot}`,
              clean: true,
            },
            1000
          );
          if (connack.returnCode === 0) {
            unexpectedlyConnected = true;
          }
          await endCleanAsync(client);
        } catch {
          // Expected: Not Authorized / Bad username or password
        }
        savescum.always(
          "dynsec_acl_enforced",
          !unexpectedlyConnected,
          { reason: "deleted_client_connected", username },
          { signature: "deleted_client_connect" }
        );
      }
    } else {
      // Verify restricted user CANNOT subscribe or publish to secret/#
      savescum.op("dynsec_acl_check", { user: RESTRICTED_USER });
      const { client } = await connectClient(
        `mqtt://${BROKER1_HOST}:1883`,
        {
          clientId: `restricted_probe_${++seq}`,
          username: RESTRICTED_USER,
          password: RESTRICTED_PASS,
          clean: true,
        },
        1200
      );
      try {
        client.on("message", (t) => {
          if (t.startsWith("secret/")) {
            savescum.always(
              "dynsec_acl_enforced",
              false,
              { reason: "restricted_received_secret", topic: t },
              { signature: "receive_bypass" }
            );
          }
        });
        let subAllowed = false;
        let granted: mqtt.ISubscriptionGrant[] = [];
        try {
          granted = await subscribeAsync(client, { "secret/forbidden": { qos: 1 } }, 1000);
          subAllowed = granted.some((g) => g.qos === 0 || g.qos === 1 || g.qos === 2);
        } catch {
          // Expected in mqtt@5: broker returns SUBACK 0x87 (Not authorized)
          subAllowed = false;
        }
        savescum.always(
          "dynsec_acl_enforced",
          !subAllowed,
          { reason: "restricted_subscribe_granted", granted },
          { signature: "subscribe_bypass" }
        );
        // Also try publishing to secret/forbidden with QoS 1 — broker must reject (PUBACK >= 0x80)
        let pubAllowed = false;
        try {
          await publishAsync(client, "secret/forbidden", "leak", { qos: 1 }, 1000);
          pubAllowed = true;
        } catch {
          // Expected: mqtt.js rejects QoS 1 publish on non-zero PUBACK reason code
        }
        // Note: verify broker also did not allow publish (only fail if PUBACK returned 0)
        if (pubAllowed) {
          savescum.always(
            "dynsec_acl_enforced",
            false,
            { reason: "restricted_publish_accepted", topic: "secret/forbidden" },
            { signature: "publish_bypass" }
          );
        }
        savescum.reachable("dynsec_acl_denied_secret");
      } finally {
        await endCleanAsync(client);
      }
    }
  }

  // =========================================================================
  // Main Deterministic Exploration Loop
  // =========================================================================
  let tick = 0;
  const opWeights: Array<readonly [number, string]> = [];
  if (features.local_qos2) opWeights.push([20, "local_qos2"]);
  if (features.bridge_qos2) opWeights.push([25, "bridge_qos2"]);
  if (features.retained) opWeights.push([12, "retained"]);
  if (features.session_resurrection) opWeights.push([16, "session_resurrection"]);
  if (features.dynsec) opWeights.push([18, "dynsec"]);
  if (features.shared_sub) opWeights.push([12, "shared_sub"]);
  if (features.lwt) opWeights.push([10, "lwt"]);
  if (features.ws_fragmented) opWeights.push([12, "ws_fragmented"]);
  if (features.ws_mqtt) opWeights.push([12, "ws_mqtt"]);
  if (opWeights.length === 0) opWeights.push([1, "local_qos2"]);

  while (true) {
    tick++;
    const connState = `${pubB1.connected ? 1 : 0}${pubB2.connected ? 1 : 0}${subB1.connected ? 1 : 0}${subB2.connected ? 1 : 0}`;
    savescum.explore("conn_state", connState);

    const chosen = savescum.drawWeighted(opWeights);
    try {
      if (chosen === "local_qos2") {
        const useB1 = savescum.drawBool(0.5);
        const pub = useB1 ? pubB1 : pubB2;
        if (pub.connected) {
          const id = `loc_${useB1 ? "b1" : "b2"}_${++seq}`;
          const topic = `local/${useB1 ? "b1" : "b2"}/qos2/${seq % 8}`;
          const body = makePayload(id, useB1 ? "local_b1" : "local_b2", pub.options.clientId ?? "pub", seq);
          const expiry = savescum.drawBool(0.3) ? 2 : 60;
          savescum.op("local_qos2", { broker: useB1 ? "b1" : "b2", seq, expiry });
          await publishAsync(pub, topic, body, { qos: 2, properties: { messageExpiryInterval: expiry } });
        }
      } else if (chosen === "bridge_qos2") {
        const dir = savescum.drawInt(0, 3);
        if (dir === 0 && pubB1.connected) {
          const id = `br_b1_both_${++seq}`;
          publishedFromB1Bridge.add(id);
          const body = makePayload(id, "bridge_b1_to_b2", "pub_b1", seq);
          savescum.op("bridge_both_b1_to_b2", { seq });
          await publishAsync(pubB1, `bridge/both/b1/${seq % 6}`, body, { qos: 2 });
          confirmedPubComp.add(id);
        } else if (dir === 1 && pubB2.connected) {
          const id = `br_b2_both_${++seq}`;
          publishedFromB2Bridge.add(id);
          const body = makePayload(id, "bridge_b2_to_b1", "pub_b2", seq);
          savescum.op("bridge_both_b2_to_b1", { seq });
          await publishAsync(pubB2, `bridge/both/b2/${seq % 6}`, body, { qos: 2 });
          confirmedPubComp.add(id);
        } else if (dir === 2 && pubB1.connected) {
          const id = `br_in_${++seq}`;
          const body = makePayload(id, "bridge_in", "pub_b1", seq);
          savescum.op("bridge_in_qos2", { seq });
          await publishAsync(pubB1, `bridge/in/${seq % 6}`, body, { qos: 2 });
        } else if (pubB2.connected) {
          const id = `br_out_${++seq}`;
          const body = makePayload(id, "bridge_out", "pub_b2", seq);
          savescum.op("bridge_out_qos1", { seq });
          await publishAsync(pubB2, `bridge/out/${seq % 6}`, body, { qos: 1 });
        }
      } else if (chosen === "retained") {
        const slot = savescum.drawInt(0, 3);
        const topic = `bridge/ret/slot_${slot}`;
        const clearIt = savescum.drawBool(0.25);
        const useB1 = savescum.drawBool(0.5);
        const pub = useB1 ? pubB1 : pubB2;
        if (pub.connected) {
          if (clearIt) {
            savescum.op("retained_clear", { broker: useB1 ? "b1" : "b2", topic });
            await publishAsync(pub, topic, "", { qos: 1, retain: true });
          } else {
            const nextEpoch = (retainedLatestEpoch.get(topic) ?? 0) + 1;
            retainedLatestEpoch.set(topic, nextEpoch);
            const id = `ret_${slot}_${++seq}`;
            const body = makePayload(id, "retained", useB1 ? "pub_b1" : "pub_b2", seq, nextEpoch);
            const expiry = savescum.drawBool(0.25) ? 2 : 120;
            savescum.op("retained_set", { broker: useB1 ? "b1" : "b2", topic, epoch: nextEpoch });
            await publishAsync(pub, topic, body, {
              qos: 1,
              retain: true,
              properties: { messageExpiryInterval: expiry },
            });
          }
          // Periodically connect a fresh clean subscriber to exercise retained delivery from storage.
          if (savescum.drawBool(0.35)) {
            const url = useB1 ? `mqtt://${BROKER1_HOST}:1883` : `mqtt://${BROKER2_HOST}:1883`;
            const auth = useB1 ? { username: WORKER_USER, password: WORKER_PASS } : {};
            const { client } = await connectClient(url, {
              clientId: `ret_reader_${++seq}`,
              clean: true,
              ...auth,
            });
            try {
              client.on("message", (t, p) => {
                if (p.length > 0) {
                  verifyPayload(p, "retained", "retained_fresh_reader", t);
                  savescum.reachable("retained_fresh_delivered");
                }
              });
              await subscribeAsync(client, { "bridge/ret/#": { qos: 1 } }, 1000);
              await sleep(60);
            } finally {
              await endCleanAsync(client);
            }
          }
        }
      } else if (chosen === "session_resurrection") {
        const probe = probes[savescum.drawInt(0, 1)]!;
        savescum.op("session_resurrection_step", { broker: probe.broker, phase: probe.phase, slot: probe.slot });
        await stepResurrectionProbe(probe);
      } else if (chosen === "dynsec") {
        await stepDynsecOperation();
      } else if (chosen === "shared_sub") {
        if (pubB1.connected) {
          const id = `sh_${++seq}`;
          const body = makePayload(id, "shared", "pub_b1", seq);
          savescum.op("shared_sub_publish", { seq });
          await publishAsync(pubB1, `shared/${seq % 6}`, body, { qos: 2 });
        }
      } else if (chosen === "lwt") {
        const mode = savescum.drawInt(0, 2); // 0=clean, 1=abrupt, 2=delayed_will_on_shutdown
        const useB1 = savescum.drawBool(0.5);
        const url = useB1 ? `mqtt://${BROKER1_HOST}:1883` : `mqtt://${BROKER2_HOST}:1883`;
        const auth = useB1 ? { username: WORKER_USER, password: WORKER_PASS } : {};
        if (mode === 2) {
          const cid = `lwt_delayed_${++seq}`;
          const willTopic = `lwt/delayed/${cid}`;
          lwtDelayedClients.set(cid, { createdAt: Date.now(), delaySec: 60 });
          savescum.op("lwt_delayed_connect", { broker: useB1 ? "b1" : "b2", delaySec: 60 });
          const { client } = await connectClient(url, {
            clientId: cid,
            clean: false,
            properties: { sessionExpiryInterval: 120 },
            will: {
              topic: willTopic,
              payload: Buffer.from(`delayed_will:${cid}`),
              qos: 1,
              retain: false,
              properties: { willDelayInterval: 60 },
            },
            ...auth,
          });
          // Stay connected briefly (so SIGTERM during this window tests willDelayInterval persistence)
          await sleep(180);
          await endCleanAsync(client);
          savescum.always("lwt_will_delay_honored_on_shutdown", true);
          savescum.reachable("lwt_delayed_cycle_done");
        } else {
          const abrupt = mode === 1;
          const cid = `lwt_${abrupt ? "abrupt" : "clean"}_${++seq}`;
          const willTopic = abrupt ? `lwt/abrupt/${cid}` : `lwt/clean/${cid}`;
          savescum.op("lwt_cycle", { broker: useB1 ? "b1" : "b2", abrupt });
          const { client } = await connectClient(url, {
            clientId: cid,
            clean: true,
            will: {
              topic: willTopic,
              payload: Buffer.from(`will:${cid}`),
              qos: 1,
              retain: false,
              properties: { willDelayInterval: abrupt ? 1 : 0 },
            },
            ...auth,
          });
          if (abrupt) {
            const stream = (client as unknown as { stream?: { destroy?: () => void } }).stream;
            if (stream?.destroy) {
              stream.destroy();
            }
            client.end(true);
            savescum.reachable("lwt_abrupt_socket_destroyed");
          } else {
            if (client.connected) {
              lwtCleanClients.add(cid);
              await endCleanAsync(client);
              savescum.always("lwt_no_false_fire_on_clean_disconnect", true);
              savescum.reachable("lwt_clean_disconnected");
            } else {
              client.end(true);
            }
          }
        }
      } else if (chosen === "ws_fragmented") {
        const useB1 = savescum.drawBool(0.5);
        const host = useB1 ? BROKER1_HOST : BROKER2_HOST;
        const id = `wsf_${++seq}`;
        const topic = `ws/${useB1 ? "b1" : "b2"}/frag/${seq % 4}`;
        const body = makePayload(id, "ws_frag", "raw_ws", seq);
        savescum.op("ws_fragmented_publish", { broker: useB1 ? "b1" : "b2", seq });
        const ok = await runRawFragmentedWsPublish(
          host,
          9001,
          `raw_ws_${seq}`,
          topic,
          body,
          useB1 ? WORKER_USER : undefined,
          useB1 ? WORKER_PASS : undefined
        );
        if (ok) {
          totalWsFragSent++;
          savescum.reachable("ws_fragmented_sent");
          savescum.maximize("ws_fragmented_sent_count", totalWsFragSent);
        }
      } else if (chosen === "ws_mqtt") {
        const useB1 = savescum.drawBool(0.5);
        const client = useB1 ? wsB1 : wsB2;
        if (client.connected) {
          const tag = useB1 ? "ws_b1" : "ws_b2";
          const id = `${tag}_${++seq}`;
          const body = makePayload(id, tag, tag, seq);
          savescum.op("ws_mqtt_qos2", { broker: tag, seq });
          await publishAsync(client, `ws/${useB1 ? "b1" : "b2"}/qos2/${seq % 6}`, body, { qos: 2 });
        }
      }
    } catch {
      // Transient transport / disconnect / timeout errors under injected faults are expected.
      savescum.reachable("transient_op_error");
    }

    await sleep(savescum.drawInt(30, 90));
  }
}

main().catch((err) => {
  savescum.always("driver_no_uncaught_error", false, { error: String(err) }, { signature: "driver_fatal" });
  console.error("driver fatal:", err);
  process.exit(1);
});
