import { writeFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { code, count } from "./observations/schema.js";
import { locateOrigin, provenanceDiff } from "./observations/reconcile.js";
import { sourceStatus } from "./observations/archive.js";
import { instructorWindows, learnerHistory, sourceDependencies } from "./lesson/explain.js";
import { assess } from "./lesson/review.js";
import { classReport, differences, instrumentReport } from "./lesson/registry.js";
import { loadBytes, loadReceipt, scanFile, workspace } from "./custody/read-files.js";
import { issue, proofReport, verify } from "./custody/snapshot.js";
import { certifyPacket, studyPacket } from "./custody/transcript.js";
import { Journal, intakeBatchLimit } from "./intake/journal.js";
import { TimedStore } from "./intake/timed.js";
import { arrivalSummary, participation, recheckReceipt, reviewAt } from "./intake/review.js";
import { limits } from "./xml/tokenizer.js";

const help = [
  "intake CHUNK LIMIT STATION=FILE...",
  "locate CHUNK ORIGIN ORDINAL STATION=FILE...",
  "changes CHUNK MAX PREVIOUS... -- CURRENT...",
  "review CHUNK SESSION AT STATION=FILE...",
  "dependencies CHUNK SESSION AT MAX STATION=FILE...",
  "learner CHUNK CLASS LEARNER AT MAX STATION=FILE...",
  "credential CHUNK CLASS INSTRUCTOR LEVEL LOW HIGH MAX STATION=FILE...",
  "class CHUNK CLASS AT LIMIT STATION=FILE...",
  "instrument CHUNK SCOPE FIRST LAST MAX STATION=FILE...",
  "save CHUNK SESSION AT RECEIPT STATION=FILE...",
  "verify CHUNK RECEIPT STATION=FILE...",
  "evidence CHUNK RECEIPT MAX STATION=FILE...",
  "send CHUNK RECEIPT BYTES STATION=FILE...",
  "check RECEIPT TRANSCRIPT",
  "compare CHUNK SESSION AT MAX PREVIOUS... -- CURRENT...",
  "arrive CHUNK STORE SOURCE ARRIVAL STATION=FILE",
  "arrivals STORE",
  "fetch STORE ORIGIN ORDINAL",
  "timed-review STORE SESSION ARRIVAL-CUTOFF BUSINESS-AT",
  "timed-recheck STORE RECEIPT ARRIVAL-CUTOFF BUSINESS-AT",
  "timed-participation STORE RECEIPT ARRIVAL-CUTOFF BUSINESS-AT MAX",
].join("\n");

function num(raw: string, label: string, lo = 0, hi = 1_000_000) {
  if (!/^(0|[1-9][0-9]{0,8})$/.test(raw)) {
    throw new RangeError("invalid " + label);
  }
  return count(Number(raw), lo, hi, label);
}

function argument(values: string[], at: number) {
  if (!values[at]) {
    throw new RangeError("missing argument at " + (at + 1));
  }
  return values[at];
}

export async function command(params: string[]) {
  const [action, n, ...args] = params;
  if (!action || action === "--help") {
    return help;
  }
  if (action === "check") {
    return certifyPacket(await loadBytes(argument(args, 0), limits.stream), await loadReceipt(n));
  }
  if (action === "arrivals") {
    const store = await TimedStore.open(argument(params, 1));
    try {
      return arrivalSummary(store);
    } finally {
      await store.close();
    }
  }
  if (action === "arrive") {
    const size = num(n, "byte chunk", 1, 131072);
    const storeDir = argument(args, 0);
    const source = code(argument(args, 1));
    const arrival = num(argument(args, 2), "arrival time");
    const assignment = argument(args, 3);
    if (!assignment.includes("=")) {
      throw new RangeError("arrival source must be written id=path");
    }
    const split = assignment.indexOf("=");
    if (assignment.slice(0, split) !== source) {
      throw new RangeError("arrival source id must match its file assignment");
    }
    const journal = await Journal.open(storeDir);
    const parts: Buffer[] = [];
    await scanFile(assignment.slice(split + 1), limits.stream, chunk => parts.push(Buffer.from(chunk)), size);
    const result = await journal.ingest(source, assignment.slice(split + 1), arrival, parts);
    return { ...result, batchLimit: intakeBatchLimit };
  }
  if (action === "fetch") {
    const store = await TimedStore.open(argument(params, 1));
    try {
      return await store.fetch(code(argument(params, 2)), num(argument(params, 3), "ordinal", 1, limits.elements));
    } finally {
      await store.close();
    }
  }
  if (action === "timed-review") {
    const store = await TimedStore.open(argument(params, 1));
    try {
      return await reviewAt(store, code(argument(params, 2)),
        num(argument(params, 3), "arrival cutoff"), num(argument(params, 4), "business time"));
    } finally {
      await store.close();
    }
  }
  if (action === "timed-recheck" || action === "timed-participation") {
    const store = await TimedStore.open(argument(params, 1));
    const receipt = await loadReceipt(argument(params, 2));
    const cutoff = num(argument(params, 3), "arrival cutoff");
    const business = num(argument(params, 4), "business time");
    try {
      if (action === "timed-recheck") {
        return await recheckReceipt(store, receipt, cutoff, business);
      }
      return await participation(store, receipt, cutoff, business, num(argument(params, 5), "limit", 1, 200));
    } finally {
      await store.close();
    }
  }
  const size = num(n, "byte chunk", 1, 131072);
  const read = (files: string[]) => workspace(files, size);
  if (action === "locate") {
    return locateOrigin(await read(args.slice(2)), code(args[0]), num(args[1], "ordinal", 1, 8192));
  }
  if (action === "changes") {
    const divider = args.indexOf("--", 1);
    if (divider <= 1 || divider + 1 >= args.length || args.indexOf("--", divider + 1) !== -1) {
      throw new RangeError("separate original stations from current stations with --");
    }
    return provenanceDiff(await read(args.slice(1, divider)), await read(args.slice(divider + 1)), num(args[0], "limit", 1, 200));
  }
  if (action === "intake") {
    return sourceStatus(await read(args.slice(1)), num(args[0], "limit", 1, 200));
  }
  if (action === "verify" || action === "evidence" || action === "send") {
    const input = await loadReceipt(argument(args, 0));
    const archive = await read(args.slice(action === "verify" ? 1 : 2));
    if (action === "verify") {
      return verify(archive, input);
    }
    return action === "send" ? studyPacket(archive, input, num(args[1], "transfer access", 1, limits.stream))
      : proofReport(archive, input, num(args[1], "limit", 1, 200));
  }
  if (action === "learner") {
    return learnerHistory(await read(args.slice(4)), code(args[0]), code(args[1]), num(args[2], "time"), num(args[3], "limit", 1, 200));
  }
  if (action === "credential") {
    const level = args[2];
    if (level !== "capture" && level !== "session") {
      throw new RangeError("unknown approval scope");
    }
    return instructorWindows(await read(args.slice(6)), code(args[0]), code(args[1]), level,
      num(args[3], "start"), num(args[4], "end"), num(args[5], "limit", 1, 200));
  }
  const subject = code(args[0]);
  const at = num(args[1], "time");
  if (action === "review" || action === "save") {
    const table = await read(args.slice(action === "save" ? 3 : 2));
    if (action === "review") {
      return assess(table, subject, at);
    }
    const saved = issue(table, subject, at);
    if (!saved) {
      return { saved: false, review: assess(table, subject, at) };
    }
    await writeFile(argument(args, 2), JSON.stringify(saved) + "\n", { flag: "wx" });
    return { saved: true, certificate: saved };
  }
  if (action === "dependencies") {
    return sourceDependencies(await read(args.slice(3)), subject, at, num(args[2], "limit", 1, 200));
  }
  if (action === "class") {
    return classReport(await read(args.slice(3)), subject, at, num(args[2], "limit", 1, 200));
  }
  if (action === "instrument") {
    return instrumentReport(await read(args.slice(4)), subject, at, num(args[2], "last"), num(args[3], "limit", 1, 200));
  }
  if (action === "compare") {
    const delimiter = args.indexOf("--", 3);
    if (delimiter <= 3 || delimiter + 1 >= args.length || args.indexOf("--", delimiter + 1) !== -1) {
      throw new RangeError("separate original stations from current stations with --");
    }
    const before = await read(args.slice(3, delimiter));
    const after = await read(args.slice(delimiter + 1));
    return differences(before, after, subject, at, num(args[2], "limit", 1, 200));
  }
  throw new RangeError(help);
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  try {
    const result = await command(process.argv.slice(2));
    process.stdout.write((typeof result === "string" ? result : JSON.stringify(result, null, 2)) + "\n");
  } catch (error) {
    process.exitCode = 1;
    process.stderr.write((error instanceof Error ? error.message : String(error)) + "\n");
  }
}
