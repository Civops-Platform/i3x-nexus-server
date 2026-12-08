// Kafka source: Apache Kafka, Confluent Platform and Confluent Cloud (profile §4, NX-1…3).
//
// An address is a topic, optionally narrowed to one record key and one field:
//
//   plant.line2.filler                       record value is the value itself, or JSON
//   plant.line2.filler#speed                 JSON (or decoded Avro) record, take field `speed`
//   plant.assets@key=filler-2#state.mode     only records whose key is `filler-2`; dotted path
//
// A record may carry { value, timestamp, quality } like an MQTT payload. Without its own
// timestamp the record's Kafka timestamp is used and the reading is Good, because Kafka
// stamps every record at creation; the MQTT driver has no such time and says Uncertain.
//
// Confluent Schema Registry framing (magic byte 0, then a 4-byte schema id) is decoded:
// JSON Schema by stripping the frame, Avro with the writer's schema fetched by id from the
// registry. Protobuf framing is refused, and the attributes that topic feeds go Bad with the
// reason, rather than guessing at bytes. A framed record with no registry configured is
// refused the same way.
//
// Each nexus process consumes as its own consumer group (a fresh id per start unless
// `groupId` is set), because a last-value cache needs every record, not a share of them.
// `fromBeginning: true` replays the retained log on start, for compacted state topics.
// Broker loss marks every attribute Bad; kafkajs reconnects and the values resume.
//
// Read-only: the nexus never produces to Kafka from a driver.

import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { Kafka, logLevel, type Consumer, type SASLOptions } from "kafkajs";
import avro from "avsc";
import type { Binding, SourceDef } from "../model/config";
import type { Quality } from "../core/cache";
import type { Driver, DriverSink } from "./driver";

export interface KafkaOptions {
  /** true, or the CA to trust (PEM file) for a private cluster. Confluent Cloud: true. */
  ssl?: boolean | { caFile?: string };
  /** Confluent Cloud: mechanism "plain", username = API key, passwordEnv names the variable holding the secret. */
  sasl?: { mechanism: "plain" | "scram-sha-256" | "scram-sha-512"; username: string; passwordEnv: string };
  /** Confluent Schema Registry; userInfoEnv names a variable holding "key:secret". */
  schemaRegistry?: { url: string; userInfoEnv?: string };
  groupId?: string;
  fromBeginning?: boolean;
  clientId?: string;
}

const QUALITIES = new Set(["Good", "Uncertain", "Bad", "GoodNoData"]);

export interface ParsedAddress { topic: string; key: string | null; path: string[] | null }

export function parseAddress(address: string): ParsedAddress {
  const [head, field] = address.split("#");
  const [topic, filter] = head.split("@");
  if (!topic) throw new Error(`Kafka address needs a topic: ${address}`);
  let key: string | null = null;
  if (filter !== undefined) {
    if (!filter.startsWith("key=")) throw new Error(`Kafka address filter must be @key=<key>: ${address}`);
    key = filter.slice(4);
  }
  return { topic, key, path: field ? field.split(".") : null };
}

/** One decoded record → the bound value, or null when the record does not carry it. */
export function pick(doc: unknown, path: string[] | null, recordTime: string): { value: unknown; quality: Quality; timestamp: string } | null {
  const own = (d: Record<string, unknown>) => ({
    ts: typeof d.timestamp === "string" && !Number.isNaN(Date.parse(d.timestamp)) ? new Date(d.timestamp).toISOString() : null,
    q: typeof d.quality === "string" && QUALITIES.has(d.quality) ? (d.quality as Quality) : null,
  });
  if (!path) {
    if (doc && typeof doc === "object" && !Array.isArray(doc) && "value" in doc) return pick(doc, ["value"], recordTime);
    return { value: doc, quality: "Good", timestamp: recordTime };
  }
  if (!doc || typeof doc !== "object") return null;
  let cur: unknown = doc;
  for (const p of path) {
    if (!cur || typeof cur !== "object" || !(p in (cur as object))) return null;
    cur = (cur as Record<string, unknown>)[p];
  }
  const { ts, q } = own(doc as Record<string, unknown>);
  return { value: cur, quality: q ?? "Good", timestamp: ts ?? recordTime };
}

/** Avro decodes bytes to Buffers and maps; i3X values are JSON. */
function jsonSafe(v: unknown): unknown {
  if (Buffer.isBuffer(v)) return v.toString("base64");
  if (Array.isArray(v)) return v.map(jsonSafe);
  if (v && typeof v === "object") return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, jsonSafe(x)]));
  return v;
}

/** Decodes Confluent Schema Registry framing; plain records pass through as JSON or text. */
export class RecordDecoder {
  private types = new Map<number, Promise<{ kind: string; type?: avro.Type }>>();
  constructor(private registry?: { url: string; userInfo?: string }) {}

  async decode(buf: Buffer | null): Promise<unknown> {
    if (!buf) return null;
    if (buf.length >= 5 && buf[0] === 0) {
      const id = buf.readUInt32BE(1);
      const body = buf.subarray(5);
      const s = await this.schema(id);
      if (s.kind === "JSON") return JSON.parse(body.toString("utf8"));
      if (s.kind === "AVRO") return jsonSafe(s.type!.fromBuffer(body));
      throw new Error(`schema ${id} is ${s.kind}; this driver decodes Avro and JSON Schema only`);
    }
    const text = buf.toString("utf8").trim();
    try { return JSON.parse(text); } catch { return text; }
  }

  private schema(id: number) {
    let p = this.types.get(id);
    if (!p) {
      p = (async () => {
        if (!this.registry) throw new Error(`record framed with schema id ${id}, but no schemaRegistry is configured`);
        const r = await fetch(`${this.registry.url.replace(/\/+$/, "")}/schemas/ids/${id}`, {
          signal: AbortSignal.timeout(10_000),
          headers: this.registry.userInfo ? { authorization: `Basic ${Buffer.from(this.registry.userInfo).toString("base64")}` } : {},
        });
        if (!r.ok) throw new Error(`schema registry: schema ${id}: HTTP ${r.status}`);
        const j = (await r.json()) as { schema: string; schemaType?: string };
        const kind = (j.schemaType ?? "AVRO").toUpperCase();
        return kind === "AVRO" ? { kind, type: avro.Type.forSchema(JSON.parse(j.schema)) } : { kind };
      })();
      // A failed lookup is retried on the next record, not cached forever.
      p.catch(() => this.types.delete(id));
      this.types.set(id, p);
    }
    return p;
  }
}

export class KafkaDriver implements Driver {
  private consumer: Consumer | null = null;
  private connected = false;
  private everConnected = false;
  private detail = "not started";
  constructor(readonly source: SourceDef) {}

  async start(points: Array<{ attributeId: string; binding: Binding }>, sink: DriverSink) {
    const o = (this.source.options ?? {}) as KafkaOptions;
    const byTopic = new Map<string, Array<{ attributeId: string; addr: ParsedAddress }>>();
    for (const { attributeId, binding } of points) {
      const addr = parseAddress(binding.address);
      byTopic.set(addr.topic, [...(byTopic.get(addr.topic) ?? []), { attributeId, addr }]);
    }
    const env = (name: string, what: string) => {
      const v = process.env[name];
      if (v === undefined) throw new Error(`Kafka ${what}: environment variable ${name} is not set`);
      return v;
    };
    const sasl: SASLOptions | undefined = o.sasl
      ? ({ mechanism: o.sasl.mechanism, username: o.sasl.username, password: env(o.sasl.passwordEnv, "SASL password") } as SASLOptions)
      : undefined;
    const ssl = o.ssl === undefined ? !!sasl : typeof o.ssl === "object" ? { ca: o.ssl.caFile ? [readFileSync(o.ssl.caFile, "utf8")] : undefined } : o.ssl;
    const decoder = new RecordDecoder(o.schemaRegistry && {
      url: o.schemaRegistry.url,
      userInfo: o.schemaRegistry.userInfoEnv ? env(o.schemaRegistry.userInfoEnv, "schema registry credentials") : undefined,
    });

    const kafka = new Kafka({
      clientId: o.clientId ?? "i3x-nexus",
      brokers: this.source.endpoint!.split(",").map((b) => b.trim()).filter(Boolean),
      ssl, sasl,
      connectionTimeout: 5000,
      retry: { initialRetryTime: 500, retries: Number.MAX_SAFE_INTEGER, maxRetryTime: 10_000 },
      logLevel: logLevel.NOTHING,
    });
    const consumer = kafka.consumer({ groupId: o.groupId ?? `i3x-nexus-${this.source.id}-${randomUUID()}`, retry: { retries: Number.MAX_SAFE_INTEGER, maxRetryTime: 10_000 } });
    this.consumer = consumer;

    const down = (why: string) => {
      if (this.connected) sink.lost(why);
      this.connected = false;
      this.detail = why;
    };
    const up = () => {
      if (this.connected) return;
      this.connected = true;
      this.everConnected = true;
      this.detail = "connected";
      sink.restored();
    };
    consumer.on(consumer.events.GROUP_JOIN, up);
    consumer.on(consumer.events.FETCH, up);
    consumer.on(consumer.events.DISCONNECT, () => down("Kafka consumer disconnected"));
    consumer.on(consumer.events.CRASH, (e) => down(`Kafka consumer crashed: ${e.payload.error.message}`));
    consumer.on(consumer.events.REQUEST_TIMEOUT, () => down("Kafka broker request timed out"));

    const run = async () => {
      await consumer.connect();
      await consumer.subscribe({ topics: [...byTopic.keys()], fromBeginning: o.fromBeginning ?? false });
      await consumer.run({
        eachMessage: async ({ topic, message }) => {
          if (this.consumer !== consumer) return;
          const items = byTopic.get(topic) ?? [];
          const key = message.key?.toString("utf8") ?? null;
          const recordTime = new Date(Number(message.timestamp)).toISOString();
          let doc: unknown;
          try {
            doc = await decoder.decode(message.value);
          } catch (e) {
            // An undecodable record is not a reading: the attributes it would feed go Bad with the reason.
            this.detail = `${topic}: ${(e as Error).message}`;
            for (const it of items) if (it.addr.key === null || it.addr.key === key) sink.value(it.attributeId, null, "Bad", recordTime);
            return;
          }
          for (const it of items) {
            if (it.addr.key !== null && it.addr.key !== key) continue;
            const v = pick(doc, it.addr.path, recordTime);
            if (v) sink.value(it.attributeId, v.value as never, v.quality, v.timestamp);
          }
        },
      });
    };
    // A failure kafkajs gives up on (bad credentials, an ACL refusal) is final: report it now and
    // do not keep re-authenticating, which can lock an account on some brokers.
    run().catch((e) => {
      this.connected = false;
      this.detail = `Kafka: ${(e as Error).message}`;
      sink.lost(this.detail);
    });
    // A source that never connects must still read Bad, not GoodNoData forever.
    setTimeout(() => { if (!this.everConnected) sink.lost(`no Kafka connection to ${this.source.endpoint} after 10 s`); }, 10_000).unref();
  }

  async stop() {
    const c = this.consumer;
    this.consumer = null;
    if (c) await Promise.race([c.disconnect().catch(() => {}), new Promise((r) => setTimeout(r, 3000))]);
  }

  status() { return { connected: this.connected, detail: this.detail }; }
}
