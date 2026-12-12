import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { consume, encodeFrame, FRAME_BUDGET, FrameStream } from "../src/stream/framing.js";
import { scanDifferences } from "../src/stream/provenance.js";
import { openProgram } from "../src/program/intake.js";
import { SOURCE_BUDGET, readSource, streamFiles } from "../src/program/files.js";
import { assembleBoard } from "../src/signs/boards.js";
import { area, layout, parts, program, project, window } from "../examples/fixtures.js";

test("intake accepts at most sixteen sources over a shared sixteen MiB ceiling", () => {
  const packet = (tag: string) => ({ id: tag, data: consume(tag, [encodeFrame({ note: tag })]) });
  const sixteen = Array.from({ length: SOURCE_BUDGET.sources }, (_, i) => packet("src" + i.toString(16).padStart(2, "0")));
  assert.doesNotThrow(() => openProgram(sixteen));
  assert.throws(() => openProgram([...sixteen, packet("src10")]), /budget exceeded/);
  const oversized = sixteen.slice(0, 2).map(row => ({ id: row.id, data: { ...row.data, bytes: FRAME_BUDGET.bytes } }));
  assert.throws(() => openProgram(oversized), /budget exceeded/);
});

test("a halted source keeps its complete frames and is marked without consuming another route", async t => {
  const root = await mkdtemp(join(tmpdir(), "route-stall-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const fixture = project();
  const stalled = join(root, "stalled");
  const overflow = Buffer.concat([encodeFrame({ early: true }), Buffer.alloc(64, 32)]);
  await writeFile(stalled, overflow);
  const good = join(root, "route");
  await writeFile(good, fixture.routeSource);
  const editors = join(root, "editors");
  await writeFile(editors, fixture.captionSource);

  const cut = await readSource({ id: "stalled", path: stalled }, 16, 32, true);
  assert.equal(cut.data.frames.length, 1);
  assert.deepEqual((cut.data.frames[0].value as { early: string }).early, true);
  assert.deepEqual(cut.data.issues.map(row => row.kind), ["unframed", "budget"]);
  assert.equal(cut.data.bytes, overflow.length);
  await assert.rejects(readSource({ id: "stalled", path: stalled }, 16, 32), /outside read cap/);

  const delivered = await streamFiles(["route=" + good, "editors=" + editors, "stalled=" + stalled], 65536);
  const board = assembleBoard(delivered, area, 1, ...window, ["zh", "en"]);
  assert.equal(board.notices.length, 2);
  assert.deepEqual(board.issues, []);
  const stalledProfile = delivered.sources.find(row => row.id === "stalled");
  assert.equal(stalledProfile?.bytes, overflow.length);
  assert.ok((stalledProfile?.malformed ?? 0) >= 1);
  assert.ok(delivered.notes.some(note => note.source === "stalled" && note.kind === "unframed"));
});

test("a source that ends mid-frame still lets complete later sources deliver independently", async t => {
  const root = await mkdtemp(join(tmpdir(), "route-partial-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const fixture = project();
  const partial = encodeFrame({ will: "not finish" }).subarray(0, 4);
  const broken = join(root, "broken");
  const good = join(root, "route");
  const editors = join(root, "editors");
  await writeFile(broken, partial);
  await writeFile(good, fixture.routeSource);
  await writeFile(editors, fixture.captionSource);
  const delivered = await streamFiles(["broken=" + broken, "route=" + good, "editors=" + editors], 7);
  const board = assembleBoard(delivered, area, 1, ...window, ["zh"]);
  assert.equal(board.notices.length, 1);
  assert.deepEqual(delivered.notes.filter(note => note.source === "broken").map(note => note.kind), ["truncated"]);
});

test("asynchronous short fragments and late confirmation reconcile into the same programme", async t => {
  const fixture = project();
  const early = openProgram([
    { id: "route", data: consume("route", parts(fixture.routeSource, 3)) },
    { id: "editors", data: consume("editors", parts(layout([fixture.first, fixture.second]), 1)) },
  ]);
  const waiting = assembleBoard(early, area, 1, ...window, ["zh", "en"]);
  assert.deepEqual(waiting.unavailable.map(row => row.cause), ["caption pending", "caption pending"]);
  assert.equal(waiting.notices.length, 0);
  const complete = fixture.programs(1);
  const confirmed = assembleBoard(complete, area, 1, ...window, ["zh", "en"]);
  assert.equal(confirmed.notices.length, 2);
});

test("equal ordinals under different authorities stay distinct instead of cross-matching", () => {
  const left = consume("alpha", [layout([{ station: "a-1" }, { station: "a-2" }])]);
  const right = consume("beta", [layout([{ station: "b-1" }, { station: "b-2" }, { station: "b-3" }])]);
  const delta = scanDifferences(left, right, 200);
  assert.deepEqual(delta.totals, { same: 0, moved: 0, different: 0, missing: 2, new: 3 });
  assert.deepEqual(delta.changes.map(row => row.source + ":" + row.ordinal + ":" + row.label).sort(),
    ["alpha:1:missing", "alpha:2:missing", "beta:1:new", "beta:2:new", "beta:3:new"]);
});

test("identical material from two sources gives each display item both source fragments as witnesses", () => {
  const fixture = project();
  const data = program([fixture.route, fixture.event], [fixture.first, fixture.second, fixture.c1, fixture.c2, fixture.route]);
  const board = assembleBoard(data, area, 1, ...window, ["zh"]);
  const notice = board.notices.find(row => row.requested === "zh");
  const witnessSources = new Set(notice!.witnesses.map(proof => proof.source));
  assert.ok(witnessSources.has("route"));
  assert.ok(witnessSources.has("editors"));
  for (const proof of notice!.witnesses) {
    assert.match(proof.payloadHash, /^[a-f0-9]{64}$/);
    assert.ok(proof.to > proof.from);
  }
});

test("an explicit halt records a precise budget marker and leaves a reusable stream state", () => {
  const reader = new FrameStream("flow");
  reader.feed(encodeFrame({ ok: true }));
  reader.halt(128);
  const result = reader.finish();
  assert.deepEqual(result.issues.map(row => row.kind), ["budget"]);
  assert.equal(result.issues[0].offset, 128);
  assert.equal(result.frames.length, 1);
  assert.throws(() => reader.halt(129), /already closed/);
  const quiet = new FrameStream("calm");
  quiet.feed(Buffer.from("noise"));
  quiet.halt(64);
  const marked = quiet.finish();
  assert.deepEqual(marked.issues.map(row => row.kind), ["unframed", "budget"]);
  assert.equal(marked.bytes, 64);
});
