import { open, type FileHandle } from "node:fs/promises";
import { code, count, fingerprint, type Original, type SignedItem } from "../observations/schema.js";
import { limits } from "../xml/tokenizer.js";
import { readLog, type ParsedLog } from "../xml/ledger-reader.js";
import { archive, type Collection } from "../observations/archive.js";
import { Journal, type IndexLine } from "./journal.js";

/**
 * 双时态存储：到达日志记录每份材料何时进入掌握范围，索引保存真实字节区间。
 * 任何历史时点都只按区间取回参与判断的片段，从不为某个观测片段重读整份来源。
 */
export class TimedStore {
  private readonly handles = new Map<string, FileHandle>();

  private constructor(readonly journal: Journal) {}

  static async open(directory: string) {
    return new TimedStore(await Journal.open(directory));
  }

  async close() {
    for (const handle of this.handles.values()) {
      await handle.close();
    }
    this.handles.clear();
  }

  private async handle(path: string) {
    const existing = this.handles.get(path);
    if (existing) {
      return existing;
    }
    const opened = await open(path, "r");
    this.handles.set(path, opened);
    return opened;
  }

  private async readRange(row: IndexLine) {
    const file = await this.handle(row.path);
    const bytes = Buffer.alloc(row.localTo - row.localFrom);
    await pread(file, bytes, row.localFrom);
    return bytes;
  }

  /** 按索引字节区间取回单条来源片段，并核对它与归档摘要仍一致。 */
  async fetch(source: string, ordinal: number): Promise<{ status: "found"; item: SignedItem }
    | { status: "not-arrived-yet"; arrivedAt: number | null } | { status: "unknown-source" }> {
    code(source);
    count(ordinal, 1, limits.elements, "ordinal");
    const row = this.journal.index(source).find(item => item.ordinal === ordinal);
    if (!row) {
      const arrival = this.journal.arrivals().find(item => item.source === source)?.arrival ?? null;
      return arrival === null ? { status: "unknown-source" } : { status: "not-arrived-yet", arrivedAt: arrival };
    }
    const bytes = await this.readRange(row);
    // 索引区间只覆盖单个记录标签，重放时补回 log 外壳；外壳不属于记录摘要。
    const parsed = readLog(source, [Buffer.from("<log>"), bytes, Buffer.from("</log>")]);
    if (parsed.rejected || parsed.entries.length !== 1) {
      throw new RangeError("indexed range no longer parses to a single record");
    }
    const item = parsed.entries[0];
    if (fingerprint(item.record) !== row.canonical) {
      throw new RangeError("origin bytes no longer match the indexed record");
    }
    const witness: Original = { origin: source, ordinal, from: row.from, to: row.to, canonical: row.canonical };
    return { status: "found", item: { record: item.record, witnesses: [witness] } };
  }

  /** 只重建到达时间不晚于 cutoff 的材料；迟到批次整体不参与该时点的判断。 */
  async collectionAsOf(cutoff: number): Promise<Collection> {
    count(cutoff, 0, 1_000_000, "arrival cutoff");
    const visible = this.journal.batches().filter(batch => batch.arrival <= cutoff);
    // 每个可见来源允许的全局序号区间集合（批次按来源内连续序号排列）。
    const allowed = new Map<string, Array<{ first: number; last: number }>>();
    for (const batch of visible) {
      const ranges = allowed.get(batch.source) ?? [];
      ranges.push({ first: batch.ordinals.first, last: batch.ordinals.last });
      allowed.set(batch.source, ranges);
    }
    const grouped = new Map<string, IndexLine[]>();
    for (const row of this.journal.index()) {
      const ranges = allowed.get(row.origin);
      if (ranges?.some(range => row.ordinal >= range.first && row.ordinal <= range.last)) {
        const list = grouped.get(row.origin) ?? [];
        list.push(row);
        grouped.set(row.origin, list);
      }
    }
    const logs: ParsedLog[] = [];
    for (const source of Array.from(grouped.keys()).sort((a, b) => a.localeCompare(b, "en"))) {
      const ordered = grouped.get(source)!.toSorted((a, b) => a.ordinal - b.ordinal);
      const parts: Buffer[] = [Buffer.from("<log>")];
      let bytes = 0;
      for (const row of ordered) {
        const chunk = await this.readRange(row);
        parts.push(chunk);
        bytes += chunk.length;
      }
      parts.push(Buffer.from("</log>"));
      const parsed = readLog(source, parts);
      const expected = new Map(ordered.map(row => [row.ordinal, row]));
      if (parsed.entries.length !== ordered.length
        || parsed.entries.some((entry, i) => fingerprint(entry.record) !== expected.get(ordered[i]!.ordinal)?.canonical)) {
        throw new RangeError("origin bytes no longer match the indexed arrival");
      }
      // 片段按各批次自己文件的局部区间取回，证据坐标还原为来源全局偏移与全局序号。
      const entries = parsed.entries.map((entry, i) => {
        const indexed = expected.get(ordered[i]!.ordinal)!;
        return { record: entry.record, witnesses: [{ origin: source, ordinal: indexed.ordinal,
          from: indexed.from, to: indexed.to, canonical: indexed.canonical } satisfies Original] };
      });
      logs.push({ source, entries, bytes, issues: parsed.issues, rejected: parsed.rejected });
    }
    return archive(logs);
  }
}

async function pread(file: FileHandle, buffer: Buffer, offset: number) {
  const { bytesRead } = await file.read(buffer, 0, buffer.length, offset);
  if (bytesRead !== buffer.length) {
    throw new RangeError("origin was truncated while reading an indexed range");
  }
}
