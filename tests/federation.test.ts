// Federation across several upstreams (NX-4, NX-48): a diamond, where two mounted servers
// serve the same element ids, and history of mounted elements read from the owning site.

import { test } from "node:test";
import assert from "node:assert/strict";
import { startNexus, until, TOKENS } from "./helpers";
import type { SiteConfig } from "../src/model/config";

test("federation: overlapping upstreams serve each id once, owned by the first listed; mounted history comes from the site", async () => {
  const a = await startNexus();
  const b = await startNexus();
  process.env.TEST_SITE_A_TOKEN = TOKENS.reader;
  process.env.TEST_SITE_B_TOKEN = TOKENS.reader;
  // Old history at site A, from before the enterprise mirror existed.
  const old = new Date(Date.now() - 6 * 3600_000).toISOString();
  (a.nexus as any).history.append([{ attributeId: "eq:line2-filler/speed", value: 123.5, quality: "Good", timestamp: old }]);
  for (const [site, order] of [[a, "SO-FROM-A"], [b, "SO-FROM-B"]] as const) {
    const w = await site.call("PUT", "/objects/value", { updates: [{ elementId: "signal:ship-eta", value: { value: { order } } }] }, TOKENS.publisher);
    assert.equal(w.body.success, true);
  }
  const entCfg: SiteConfig = {
    site: { id: "enterprise", name: "Enterprise view (synthetic)" },
    namespaces: [], types: [], objects: [], sources: [],
    upstreams: [
      { id: "site-a", url: a.base, tokenEnv: "TEST_SITE_A_TOKEN" },
      { id: "site-b", url: b.base, tokenEnv: "TEST_SITE_B_TOKEN" },
    ],
  };
  const ent = await startNexus(entCfg);
  const ma = ent.nexus.mirrors.get("site-a")!, mb = ent.nexus.mirrors.get("site-b")!;
  try {
    await until(async () => ma.connected && mb.connected, 8000);
    const ids: string[] = (await ent.call("GET", "/objects")).body.result.map((o: any) => o.elementId);
    assert.equal(new Set(ids).size, ids.length, "no element id is listed twice");
    assert.equal(ent.nexus.fabric.mountOf("signal:ship-eta"), "site-a", "the first listed upstream owns a shared id");
    assert.equal((await ent.value("signal:ship-eta")).result.value.order, "SO-FROM-A");
    const rels = (await ent.call("GET", "/relationshiptypes")).body.result.map((r: any) => r.elementId);
    for (const r of ["Monitors", "MonitoredBy", "Observes", "ObservedBy"]) assert.ok(rels.includes(r), `site relationship type ${r} registered`);

    const ups = (await (await fetch(`${ent.base}/info`)).json() as any).result["x-nexus"].upstreams;
    assert.ok(ups[0].objects > 0, "site-a serves its elements");
    assert.equal(ups[0].shadowedObjects, 5, "only the nexus built-ins (intakes, folders), which the enterprise owns itself");
    assert.ok(ups[1].shadowedObjects > 0 && ups[1].objects === 0, "site-b's duplicates are reported, not served");

    // The shadowed source never writes into the owner's values.
    const w = await b.call("PUT", "/objects/value", { updates: [{ elementId: "signal:ship-eta", value: { value: { order: "SO-B-CHANGED" } } }] }, TOKENS.publisher);
    assert.equal(w.body.success, true);
    await new Promise((r) => setTimeout(r, 1000));
    assert.equal((await ent.value("signal:ship-eta")).result.value.order, "SO-FROM-A");
    // Nor does losing the owner hand the element to the other site.
    ma.pause();
    await until(async () => (await ent.value("signal:ship-eta")).result.quality === "Uncertain", 5000);
    assert.equal((await ent.value("signal:ship-eta")).result.value.order, "SO-FROM-A");
    ma.resume();
    await until(async () => ma.connected, 8000);

    // History older than the mirror comes from the site, not the mirror's own short window.
    const q = { elementIds: ["eq:line2-filler"], startTime: new Date(Date.parse(old) - 60_000).toISOString(), endTime: new Date(Date.parse(old) + 60_000).toISOString() };
    const h = await ent.call("POST", "/objects/history", q);
    assert.equal(h.status, 200, JSON.stringify(h.body));
    assert.ok(h.body.results[0].result.values.some((v: any) => v.value?.speed === 123.5), "pre-mirror history read through to the site");

    // A site that cannot answer fails the read; it never answers with an empty series.
    ma.pause();
    const down = await ent.call("POST", "/objects/history", q);
    assert.equal(down.status, 503);
    assert.match(down.body.responseDetail.detail, /site-a/);
  } finally {
    await ent.stop(); await a.stop(); await b.stop();
  }
});
