// Kafka source (Apache Kafka, Confluent Platform, Confluent Cloud): addressing, decoding of
// Schema Registry framing, and a live run against a broker when NEXUS_TEST_KAFKA is set
// ("host:port"; NEXUS_TEST_KAFKA_SR for the registry URL; user `nexus`, password in
// KAFKA_TEST_PASSWORD, SASL SCRAM-SHA-256).

import { test } from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import avro from "avsc";
import { Kafka, logLevel } from "kafkajs";
import { parseAddress, pick, RecordDecoder } from "../src/drivers/kafka";
import { startNexus, until, exampleConfig } from "./helpers";

const frame = (id: number, body: Buffer) => { const h = Buffer.alloc(5); h[0] = 0; h.writeUInt32BE(id, 1); return Buffer.concat([h, body]); };
const AVRO_SCHEMA = { type: "record", name: "Reading", fields: [{ name: "speed", type: "double" }, { name: "state", type: "string" }, { name: "raw", type: "bytes" }] };

test("kafka addressing: topic, @key filter, dotted field path", () => {
  assert.deepEqual(parseAddress("plant.line2"), { topic: "plant.line2", key: null, path: null });
  assert.deepEqual(parseAddress("plant.assets@key=filler-2#state.mode"), { topic: "plant.assets", key: "filler-2", path: ["state", "mode"] });
  assert.throws(() => parseAddress("t@partition=1#x"), /@key=/);
  const t = "2026-12-08T10:00:00.000Z";
  assert.deepEqual(pick({ state: { mode: "Run" } }, ["state", "mode"], t), { value: "Run", quality: "Good", timestamp: t });
  assert.equal(pick({ state: {} }, ["state", "mode"], t), null, "a record without the field leaves the value alone");
  assert.deepEqual(pick({ value: 4, quality: "Uncertain", timestamp: "2026-12-08T09:00:00Z" }, null, t), { value: 4, quality: "Uncertain", timestamp: "2026-12-08T09:00:00.000Z" });
  assert.deepEqual(pick(12.5, null, t), { value: 12.5, quality: "Good", timestamp: t }, "a bare value takes the record's Kafka timestamp");
});

test("kafka decoding: Confluent framing for Avro and JSON Schema; Protobuf and unregistered framing refused", async () => {
  let auth = "";
  const srv = createServer((req, res) => {
    auth = req.headers.authorization ?? "";
    const id = Number(req.url!.split("/").pop());
    const body = id === 1 ? { schema: JSON.stringify(AVRO_SCHEMA) }
      : id === 2 ? { schemaType: "JSON", schema: "{}" }
      : id === 3 ? { schemaType: "PROTOBUF", schema: "syntax = \"proto3\";" } : null;
    res.writeHead(body ? 200 : 404, { "content-type": "application/json" }).end(JSON.stringify(body ?? { error_code: 40403 }));
  });
  await new Promise<void>((r) => srv.listen(0, "127.0.0.1", r));
  const url = `http://127.0.0.1:${(srv.address() as AddressInfo).port}`;
  try {
    const d = new RecordDecoder({ url, userInfo: "key:secret" });
    const avroBody = avro.Type.forSchema(AVRO_SCHEMA as never).toBuffer({ speed: 401.5, state: "Running", raw: Buffer.from([1, 2]) });
    assert.deepEqual(await d.decode(frame(1, avroBody)), { speed: 401.5, state: "Running", raw: "AQI=" });
    assert.equal(auth, `Basic ${Buffer.from("key:secret").toString("base64")}`, "registry basic auth (Confluent Cloud API key)");
    assert.deepEqual(await d.decode(frame(2, Buffer.from(JSON.stringify({ speed: 3 })))), { speed: 3 });
    await assert.rejects(d.decode(frame(3, Buffer.from([8, 1]))), /PROTOBUF/);
    await assert.rejects(d.decode(frame(9, Buffer.from("{}"))), /HTTP 404/);
    assert.deepEqual(await d.decode(Buffer.from('{"a":1}')), { a: 1 }, "unframed JSON");
    assert.equal(await d.decode(Buffer.from("Running")), "Running", "unframed text");
    await assert.rejects(new RecordDecoder().decode(frame(1, avroBody)), /no schemaRegistry/);
  } finally { srv.close(); }
});

const broker = process.env.NEXUS_TEST_KAFKA;
test("kafka live: SASL, JSON and Avro records into the cache, key filter, bad credential → Bad", { skip: !broker && "no NEXUS_TEST_KAFKA" }, async () => {
  const sr = process.env.NEXUS_TEST_KAFKA_SR!;
  const sasl = { mechanism: "scram-sha-256" as const, username: "nexus", password: process.env.KAFKA_TEST_PASSWORD! };
  const kafka = new Kafka({ clientId: "nexus-test", brokers: [broker!], sasl, logLevel: logLevel.NOTHING });
  const run = Date.now().toString(36);
  const jsonTopic = `nexus-test-json-${run}`, avroTopic = `nexus-test-avro-${run}`;
  const admin = kafka.admin();
  await admin.connect();
  await admin.createTopics({ topics: [{ topic: jsonTopic }, { topic: avroTopic }], waitForLeaders: true });
  await admin.disconnect();
  const reg = await fetch(`${sr}/subjects/${avroTopic}-value/versions`, {
    method: "POST", headers: { "content-type": "application/vnd.schemaregistry.v1+json", authorization: `Basic ${Buffer.from(`nexus:${sasl.password}`).toString("base64")}` },
    body: JSON.stringify({ schema: JSON.stringify(AVRO_SCHEMA) }),
  });
  assert.equal(reg.status, 200, "schema registered");
  const { id } = (await reg.json()) as { id: number };

  process.env.TEST_KAFKA_PW = sasl.password;
  process.env.TEST_KAFKA_BAD_PW = "wrong";
  process.env.TEST_KAFKA_SR_USERINFO = `nexus:${sasl.password}`;
  const cfg = exampleConfig();
  cfg.types.push({ id: "KafkaLine", name: "Kafka line", namespaceUri: cfg.namespaces[1].uri, kind: "realtime",
    attributes: [{ name: "speed", dataType: "number" }, { name: "state", dataType: "string" }] });
  const options = { sasl: { mechanism: "scram-sha-256", username: "nexus", passwordEnv: "TEST_KAFKA_PW" }, ssl: false, schemaRegistry: { url: sr, userInfoEnv: "TEST_KAFKA_SR_USERINFO" }, fromBeginning: true };
  cfg.sources.push({ id: "kafka", driver: "kafka", endpoint: broker, options });
  cfg.sources.push({ id: "kafka-bad", driver: "kafka", endpoint: broker, options: { ...options, sasl: { ...options.sasl, passwordEnv: "TEST_KAFKA_BAD_PW" } } });
  cfg.objects.push(
    { id: "k:line-a", name: "Line A", typeId: "KafkaLine", parentId: null,
      bindings: { speed: { source: "kafka", address: `${jsonTopic}@key=line-a#speed` }, state: { source: "kafka", address: `${jsonTopic}@key=line-a#status.mode` } } },
    { id: "k:line-b", name: "Line B (Avro)", typeId: "KafkaLine", parentId: null,
      bindings: { speed: { source: "kafka", address: `${avroTopic}#speed` }, state: { source: "kafka", address: `${avroTopic}#state` } } },
    { id: "k:line-c", name: "Line C (bad credential)", typeId: "KafkaLine", parentId: null,
      bindings: { speed: { source: "kafka-bad", address: `${jsonTopic}#speed` }, state: { source: "kafka-bad", address: `${jsonTopic}#status.mode` } } },
  );
  const n = await startNexus(cfg);
  const producer = kafka.producer();
  await producer.connect();
  try {
    const t0 = Date.parse("2026-12-08T12:00:00Z");
    await producer.send({ topic: jsonTopic, messages: [
      { key: "line-b", value: JSON.stringify({ speed: 999, status: { mode: "Wrong" } }), timestamp: String(t0) },
      { key: "line-a", value: JSON.stringify({ speed: 412.5, status: { mode: "Running" } }), timestamp: String(t0 + 1000) },
    ] });
    const avroBody = avro.Type.forSchema(AVRO_SCHEMA as never).toBuffer({ speed: 377.25, state: "Starved", raw: Buffer.from([7]) });
    await producer.send({ topic: avroTopic, messages: [{ value: frame(id, avroBody), timestamp: String(t0 + 2000) }] });

    const a = await until(async () => { const r = (await n.value("k:line-a")).result; return r.quality === "Good" && r; }, 20_000);
    assert.deepEqual(a.value, { speed: 412.5, state: "Running" }, "only records keyed line-a");
    assert.equal(a.timestamp, new Date(t0 + 1000).toISOString(), "the record's Kafka timestamp");
    const b = await until(async () => { const r = (await n.value("k:line-b")).result; return r.quality === "Good" && r; }, 20_000)
      .catch(async (e) => { console.log("line-b", JSON.stringify((await n.value("k:line-b")).result), JSON.stringify(n.nexus.driverStatus())); throw e; });
    assert.deepEqual(b.value, { speed: 377.25, state: "Starved" }, "Avro decoded with the registry's schema");
    const c = await until(async () => { const r = (await n.value("k:line-c")).result; return r.quality === "Bad" && r; }, 20_000)
      .catch(async (e) => { console.log("line-c", JSON.stringify((await n.value("k:line-c")).result), JSON.stringify(n.nexus.driverStatus())); throw e; });
    assert.equal(c.value, null, "a source that cannot authenticate reads Bad, never a value");
  } finally {
    await producer.disconnect();
    await n.stop();
  }
});
