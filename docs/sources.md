# Source drivers: configuration examples

Each source is one entry in the site config's `sources`; each realtime attribute binds to a source
with an `address`. Secrets never go in the site file: a source names the environment variable that
holds its password (`passwordEnv`, `userInfoEnv`), and the nexus refuses to start if it is unset.

## OPC UA

Anonymous, no security (a lab server):

```json
{ "id": "plc", "driver": "opcua", "endpoint": "opc.tcp://plc.example:4840" }
```

A gateway that requires a trusted client certificate and a user login, for example Ignition with
Basic256Sha256 and SignAndEncrypt. The certificate's subjectAltName URI must equal `applicationUri`,
and the gateway must already trust that certificate:

```json
{ "id": "gateway", "driver": "opcua", "endpoint": "opc.tcp://gateway.example:62541",
  "options": {
    "securityMode": "SignAndEncrypt", "securityPolicy": "Basic256Sha256",
    "certificateFile": "/etc/i3x-nexus/opcua/client-cert.pem",
    "privateKeyFile": "/etc/i3x-nexus/opcua/client-key.pem",
    "applicationUri": "urn:example:i3x-nexus",
    "username": "nexus-reader", "passwordEnv": "OPCUA_PASSWORD" } }
```

Address: a NodeId, e.g. `ns=1;s=[Plant]Area/Line1/Coater/LineSpeed`. A failed login is not retried,
so a wrong password cannot lock the account out; fix it and restart.

## MQTT (UNS)

```json
{ "id": "uns", "driver": "mqtt", "endpoint": "mqtts://broker.example:8883",
  "options": { "username": "nexus", "passwordEnv": "MQTT_PASSWORD" } }
```

Address: `site/line2/filler/speed`, or `site/line2/filler/state#value` for one field of a JSON payload.

## Sparkplug B

```json
{ "id": "spb", "driver": "sparkplug", "endpoint": "mqtts://broker.example:8883",
  "options": { "username": "nexus", "passwordEnv": "MQTT_PASSWORD", "requestRebirth": false } }
```

Address: `<group>/<edge node>[/<device>]#<metric name>`, e.g. `Plant/line2#Filler/Speed`. Values arrive
after a BIRTH. `requestRebirth: true` lets the nexus ask a node to re-announce when it joins late; that
publishes an NCMD to the plant network, so it is off unless the site allows it.

## Kafka (Apache Kafka, Confluent Platform, Confluent Cloud)

Confluent Cloud: SASL PLAIN over TLS with an API key, and Schema Registry with its own API key:

```json
{ "id": "events", "driver": "kafka", "endpoint": "pkc-xxxxx.us-east-1.aws.confluent.cloud:9092",
  "options": {
    "ssl": true,
    "sasl": { "mechanism": "plain", "username": "<cluster API key>", "passwordEnv": "KAFKA_API_SECRET" },
    "schemaRegistry": { "url": "https://psrc-xxxxx.us-east-1.aws.confluent.cloud", "userInfoEnv": "SR_KEY_AND_SECRET" },
    "fromBeginning": false } }
```

A private cluster: `"ssl": { "caFile": "/etc/i3x-nexus/kafka-ca.pem" }` and `"mechanism": "scram-sha-512"`
as the cluster requires. `SR_KEY_AND_SECRET` holds `key:secret`.

Address: `topic[@key=<record key>][#field.path]`:

| Address | Reads |
|---|---|
| `plant.line2.filler` | the record value itself, or its `value` field |
| `plant.line2.filler#speed` | field `speed` of a JSON or Avro record |
| `plant.assets@key=filler-2#state.mode` | only records keyed `filler-2`, nested field `state.mode` |

Records framed by Confluent Schema Registry (Avro, JSON Schema) are decoded with the writer's schema;
Protobuf framing is refused and the attributes go Bad with the reason. A record's own `timestamp` and
`quality` fields are used when present; otherwise the Kafka record timestamp, Good. Each nexus process
reads as its own consumer group, because a last-value cache needs every record; set `groupId` to fix
the name. Use `fromBeginning: true` for a compacted topic that holds current state.

## History from a plant historian

```json
"historians": [ { "id": "plant-historian", "kind": "ignition-sql", "urlEnv": "HISTORIAN_URL", "provider": "default" } ]
```

and on a binding: `"history": { "historian": "plant-historian", "address": "[default]area/line1/coater/linespeed" }`.
`dialect` is `postgres` (default), `mysql` or `mssql`.

## Other i3X servers (federation)

```json
"upstreams": [
  { "id": "site-a", "url": "https://site-a.example/v1", "tokenEnv": "SITE_A_TOKEN" },
  { "id": "site-b", "url": "https://site-b.example/v1", "tokenEnv": "SITE_B_TOKEN" }
]
```

Any i3X 1.0 server can be mounted. Order is precedence: when two upstreams serve the same element id,
the first listed owns it (NX-48a). See `config/example-federated.json`.
