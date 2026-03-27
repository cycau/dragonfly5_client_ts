// Copyright 2025 kg.sai. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import Decimal from "decimal.js";
import {
  ColumnMeta,
  QueryResponse,
  Record,
  Records,
  ResponseResult,
  HaveError,
  BIN_PROTO_VERSION,
  BIN_END_OF_ROWS,
  BIN_TRAILER_ERROR,
  WireNULL,
  WireBOOL0,
  WireBOOL1,
  WireINT8,
  WireINT16,
  WireINT32,
  WireINT64,
  WireUINT8,
  WireUINT16,
  WireUINT32,
  WireUINT64,
  WireFLOAT32,
  WireFLOAT64,
  WireDATETIME,
  WireSTRING,
  WireBYTES,
} from "./types";

export function parseQueryResult(
  resp: ResponseResult
): [Records | null, HaveError | null] {
  const result: QueryResponse = { meta: [], rows: [], totalCount: 0, elapsedTimeUs: 0 };

  if (resp.contentType.includes("octet")) {
    const err = parseBinaryQueryResult(resp.body, result);
    if (err) return [null, err];
  } else if (resp.contentType.includes("json")) {
    const err = parseJsonQueryResult(resp.body, result);
    if (err) return [null, err];
  } else {
    return [
      null,
      new HaveError(
        "UnsupportedContentType",
        `unsupported content type: ${resp.contentType}`
      ),
    ];
  }

  return makeRecords(result);
}

function parseJsonQueryResult(
  data: Buffer,
  result: QueryResponse
): HaveError | null {
  try {
    const parsed = JSON.parse(data.toString());
    result.meta = parsed.meta || [];
    result.rows = parsed.rows || [];
    result.totalCount = parsed.totalCount || 0;
    result.elapsedTimeUs = parsed.elapsedTimeUs || 0;
  } catch (e) {
    return new HaveError(
      "ResponseBodyJSONDecodeError",
      (e as Error).message
    );
  }

  const restoreFns = result.meta.map((col) => restoreJsonTypeFn(col.wireType));

  for (let i = 0; i < result.rows.length; i++) {
    const row = result.rows[i];
    for (let j = 0; j < row.length; j++) {
      if (row[j] == null) continue;
      const err = restoreFns[j](row, j);
      if (err) return err;
    }
  }

  return null;
}

type RestoreFn = (row: any[], idx: number) => HaveError | null;

function restoreJsonTypeFn(wireType: number): RestoreFn {
  switch (wireType) {
    case WireNULL:
      return () => null;
    case WireBOOL0:
    case WireBOOL1:
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "boolean") return null;
        if (typeof val === "string") {
          switch (val) {
            case "true":
            case "TRUE":
            case "1":
              row[idx] = true;
              return null;
            case "false":
            case "FALSE":
            case "0":
              row[idx] = false;
              return null;
          }
        }
        return new HaveError("RestoreJsonTypeError", `Invalid bool value: ${val}`);
      };
    case WireINT8:
    case WireINT16:
    case WireINT32:
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "number") {
          row[idx] = val | 0; // ensure int32
          return null;
        }
        if (typeof val === "string") {
          const n = parseInt(val, 10);
          if (!isNaN(n)) { row[idx] = n; return null; }
        }
        return new HaveError("RestoreJsonTypeError", `Invalid int32 value: ${val}`);
      };
    case WireINT64:
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "number") {
          row[idx] = BigInt(Math.trunc(val));
          return null;
        }
        if (typeof val === "string") {
          try { row[idx] = BigInt(val); return null; } catch {}
        }
        return new HaveError("RestoreJsonTypeError", `Invalid int64 value: ${val}`);
      };
    case WireUINT8:
    case WireUINT16:
    case WireUINT32:
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "number") {
          row[idx] = val >>> 0; // ensure uint32
          return null;
        }
        if (typeof val === "string") {
          const n = parseInt(val, 10);
          if (!isNaN(n)) { row[idx] = n >>> 0; return null; }
        }
        return new HaveError("RestoreJsonTypeError", `Invalid uint32 value: ${val}`);
      };
    case WireUINT64:
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "number") {
          row[idx] = BigInt(Math.trunc(val));
          return null;
        }
        if (typeof val === "string") {
          try { row[idx] = BigInt(val); return null; } catch {}
        }
        return new HaveError("RestoreJsonTypeError", `Invalid uint64 value: ${val}`);
      };
    case WireFLOAT32:
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "number") {
          row[idx] = Math.fround(val);
          return null;
        }
        if (typeof val === "string") {
          const n = parseFloat(val);
          if (!isNaN(n)) { row[idx] = Math.fround(n); return null; }
        }
        return new HaveError("RestoreJsonTypeError", `Invalid float32 value: ${val}`);
      };
    case WireFLOAT64:
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "number") return null;
        if (typeof val === "string") {
          const n = parseFloat(val);
          if (!isNaN(n)) { row[idx] = n; return null; }
        }
        return new HaveError("RestoreJsonTypeError", `Invalid float64 value: ${val}`);
      };
    case WireDATETIME:
      return (row, idx) => {
        const val = row[idx];
        if (val instanceof Date) return null;
        if (typeof val === "string") {
          const d = new Date(val);
          if (!isNaN(d.getTime())) { row[idx] = d; return null; }
        }
        if (typeof val === "number") {
          row[idx] = new Date(val / 1_000_000); // nanoseconds to ms
          return null;
        }
        return new HaveError("RestoreJsonTypeError", `Invalid datetime value: ${val}`);
      };
    case WireSTRING:
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "string") return null;
        if (Buffer.isBuffer(val)) { row[idx] = val.toString(); return null; }
        return new HaveError("RestoreJsonTypeError", `Invalid string value: ${val}`);
      };
    case WireBYTES:
      return (row, idx) => {
        const val = row[idx];
        if (Buffer.isBuffer(val) || val instanceof Uint8Array) return null;
        if (typeof val === "string") {
          row[idx] = Buffer.from(val, "base64");
          return null;
        }
        return new HaveError("RestoreJsonTypeError", `Invalid bytes value: ${val}`);
      };
    default:
      return (_row, _idx) =>
        new HaveError("RestoreJsonTypeError", `unknown wire type: 0x${wireType.toString(16).padStart(2, "0")}`);
  }
}

// Binary protocol parser (v4)
function parseBinaryQueryResult(
  data: Buffer,
  result: QueryResponse
): HaveError | null {
  let offset = 0;

  // Section 1: Header + Column Metadata
  if (data.length < 1) {
    return new HaveError("BinaryProtocolError", "empty data");
  }
  const version = data[offset++];
  if (version !== BIN_PROTO_VERSION) {
    return new HaveError("BinaryProtocolError", "invalid protocol version");
  }

  if (offset + 2 > data.length) {
    return new HaveError("BinaryProtocolError", "failed to read meta count");
  }
  const metaCount = data.readUInt16BE(offset);
  offset += 2;

  const meta: ColumnMeta[] = [];
  for (let i = 0; i < metaCount; i++) {
    if (offset + 2 > data.length) {
      return new HaveError("BinaryProtocolError", "failed to read column name length");
    }
    const nameLen = data.readUInt16BE(offset);
    offset += 2;

    if (offset + nameLen > data.length) {
      return new HaveError("BinaryProtocolError", "failed to read column name");
    }
    const name = data.subarray(offset, offset + nameLen).toString("utf8");
    offset += nameLen;

    if (offset + 2 > data.length) {
      return new HaveError("BinaryProtocolError", "failed to read dbType length");
    }
    const dbTypeLen = data.readUInt16BE(offset);
    offset += 2;

    if (offset + dbTypeLen > data.length) {
      return new HaveError("BinaryProtocolError", "failed to read dbType");
    }
    const dbType = data.subarray(offset, offset + dbTypeLen).toString("utf8");
    offset += dbTypeLen;

    if (offset + 1 > data.length) {
      return new HaveError("BinaryProtocolError", "failed to read nullable");
    }
    const nullable = data[offset++] !== 0;

    meta.push({ name, dbType, wireType: 0, nullable });
  }

  // Section 2: Row Data
  const rows: any[][] = [];
  while (true) {
    if (offset + 4 > data.length) {
      return new HaveError("BinaryProtocolError", "failed to read row length");
    }
    const rowLen = data.readUInt32BE(offset);
    offset += 4;

    if (rowLen === BIN_END_OF_ROWS) break;

    if (offset + rowLen > data.length) {
      return new HaveError("BinaryProtocolError", "failed to read row data");
    }
    const rowBuf = data.subarray(offset, offset + rowLen);
    offset += rowLen;

    const [row, err] = parseBinaryRow(rowBuf, metaCount);
    if (err) return err;
    rows.push(row!);
  }

  // Section 3: Trailer
  if (offset + 1 > data.length) {
    return new HaveError("BinaryProtocolError", "failed to read trailer type");
  }
  const trailerType = data[offset++];

  if (trailerType === BIN_TRAILER_ERROR) {
    if (offset + 2 > data.length) {
      return new HaveError("BinaryProtocolError", "failed to read error message length");
    }
    const msgLen = data.readUInt16BE(offset);
    offset += 2;
    if (offset + msgLen > data.length) {
      return new HaveError("BinaryProtocolError", "failed to read error message");
    }
    const msg = data.subarray(offset, offset + msgLen).toString("utf8");
    return new HaveError("ServerStreamError", msg);
  }

  // success trailer
  if (offset + 16 > data.length) {
    return new HaveError("BinaryProtocolError", "failed to read trailer data");
  }
  const totalCount = Number(data.readBigInt64BE(offset));
  offset += 8;
  const elapsedUs = Number(data.readBigInt64BE(offset));
  offset += 8;

  result.meta = meta;
  result.rows = rows;
  result.totalCount = totalCount;
  result.elapsedTimeUs = elapsedUs;

  return null;
}

function parseBinaryRow(
  rowBuf: Buffer,
  columnCount: number
): [any[] | null, HaveError | null] {
  let offset = 0;
  const row: any[] = new Array(columnCount);

  for (let i = 0; i < columnCount; i++) {
    if (offset >= rowBuf.length) {
      return [null, new HaveError("BinaryProtocolError", "failed to read wire type")];
    }
    const wireType = rowBuf[offset++];
    const [val, newOffset, err] = parseBinaryColumn(rowBuf, offset, wireType);
    if (err) return [null, err];
    row[i] = val;
    offset = newOffset;
  }

  return [row, null];
}

function parseBinaryColumn(
  buf: Buffer,
  offset: number,
  wireType: number
): [any, number, HaveError | null] {
  switch (wireType) {
    case WireNULL:
      return [null, offset, null];
    case WireBOOL0:
      return [false, offset, null];
    case WireBOOL1:
      return [true, offset, null];
    case WireINT8:
      if (offset + 1 > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read INT8")];
      return [buf.readInt8(offset), offset + 1, null];
    case WireINT16:
      if (offset + 2 > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read INT16")];
      return [buf.readInt16BE(offset), offset + 2, null];
    case WireINT32:
      if (offset + 4 > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read INT32")];
      return [buf.readInt32BE(offset), offset + 4, null];
    case WireINT64:
      if (offset + 8 > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read INT64")];
      return [buf.readBigInt64BE(offset), offset + 8, null];
    case WireUINT8:
      if (offset + 1 > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read UINT8")];
      return [buf.readUInt8(offset), offset + 1, null];
    case WireUINT16:
      if (offset + 2 > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read UINT16")];
      return [buf.readUInt16BE(offset), offset + 2, null];
    case WireUINT32:
      if (offset + 4 > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read UINT32")];
      return [buf.readUInt32BE(offset), offset + 4, null];
    case WireUINT64:
      if (offset + 8 > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read UINT64")];
      return [buf.readBigUInt64BE(offset), offset + 8, null];
    case WireFLOAT32:
      if (offset + 4 > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read FLOAT32")];
      return [buf.readFloatBE(offset), offset + 4, null];
    case WireFLOAT64:
      if (offset + 8 > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read FLOAT64")];
      return [buf.readDoubleBE(offset), offset + 8, null];
    case WireDATETIME: {
      if (offset + 1 > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read DATETIME length")];
      const valueLen = buf.readUInt8(offset);
      offset += 1;
      if (offset + valueLen > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read DATETIME string")];
      const str = buf.subarray(offset, offset + valueLen).toString("utf8");
      const d = new Date(str);
      if (isNaN(d.getTime())) {
        return [null, offset, new HaveError("BinaryProtocolError", `Invalid DATETIME string: ${str}`)];
      }
      return [d, offset + valueLen, null];
    }
    case WireSTRING: {
      if (offset + 4 > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read STRING length")];
      const valueLen = buf.readUInt32BE(offset);
      offset += 4;
      if (offset + valueLen > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read STRING")];
      return [buf.subarray(offset, offset + valueLen).toString("utf8"), offset + valueLen, null];
    }
    case WireBYTES: {
      if (offset + 4 > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read BYTES length")];
      const valueLen = buf.readUInt32BE(offset);
      offset += 4;
      if (offset + valueLen > buf.length)
        return [null, offset, new HaveError("BinaryProtocolError", "failed to read BYTES")];
      return [Buffer.from(buf.subarray(offset, offset + valueLen)), offset + valueLen, null];
    }
    default:
      return [
        null,
        offset,
        new HaveError("BinaryProtocolError", `unknown wire type: 0x${wireType.toString(16).padStart(2, "0")}`),
      ];
  }
}

function makeRecords(
  result: QueryResponse
): [Records | null, HaveError | null] {
  const colMap = new Map<string, number>();
  const restoreDbTypeFns: RestoreFn[] = [];

  for (let i = 0; i < result.meta.length; i++) {
    colMap.set(result.meta[i].name, i);
    restoreDbTypeFns.push(restoreDbTypeFn(result.meta[i].dbType));
  }

  const records: Record[] = [];
  for (let i = 0; i < result.rows.length; i++) {
    const row = result.rows[i];
    for (let j = 0; j < row.length; j++) {
      if (row[j] == null) continue;
      const err = restoreDbTypeFns[j](row, j);
      if (err) {
        return [
          null,
          new HaveError(
            "InvalidType",
            `Failed to restore RowIndex ${i}, ColumnName ${result.meta[j].name}, DB type: ${result.meta[j].dbType}, value: ${row[j]}, error: ${err.message}`
          ),
        ];
      }
    }
    records.push(new Record(colMap, row));
  }

  return [
    new Records(
      colMap,
      result.meta,
      records,
      result.totalCount,
      result.elapsedTimeUs
    ),
    null,
  ];
}

function restoreDbTypeFn(dbType: string): RestoreFn {
  const upper = dbType.toUpperCase();

  switch (upper) {
    case "BOOL":
    case "BOOLEAN":
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "boolean") return null;
        if (typeof val === "string") {
          switch (val.toLowerCase()) {
            case "true":
            case "1":
              row[idx] = true;
              return null;
            case "false":
            case "0":
              row[idx] = false;
              return null;
          }
        }
        return new HaveError("InvalidType", `Invalid bool value: ${val}`);
      };
    case "INT":
    case "INT2":
    case "INT4":
    case "TINYINT":
    case "SMALLINT":
    case "MEDIUMINT":
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "number") {
          row[idx] = val | 0;
          return null;
        }
        if (typeof val === "bigint") {
          row[idx] = Number(val) | 0;
          return null;
        }
        if (typeof val === "string") {
          const n = parseInt(val, 10);
          if (!isNaN(n)) { row[idx] = n; return null; }
        }
        return new HaveError("InvalidType", `Invalid int32 value: ${val}`);
      };
    case "LONG":
    case "INT8":
    case "BIGINT":
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "bigint") return null;
        if (typeof val === "number") {
          row[idx] = BigInt(Math.trunc(val));
          return null;
        }
        if (typeof val === "string") {
          try { row[idx] = BigInt(val); return null; } catch {}
        }
        return new HaveError("InvalidType", `Invalid int64 value: ${val}`);
      };
    case "FLOAT":
    case "FLOAT4":
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "number") {
          row[idx] = Math.fround(val);
          return null;
        }
        if (typeof val === "string") {
          const n = parseFloat(val);
          if (!isNaN(n)) { row[idx] = Math.fround(n); return null; }
        }
        return new HaveError("InvalidType", `Invalid float32 value: ${val}`);
      };
    case "DOUBLE":
    case "FLOAT8":
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "number") return null;
        if (typeof val === "string") {
          const n = parseFloat(val);
          if (!isNaN(n)) { row[idx] = n; return null; }
        }
        return new HaveError("InvalidType", `Invalid float64 value: ${val}`);
      };
    case "NUMERIC":
    case "DECIMAL":
      return (row, idx) => {
        const val = row[idx];
        if (val instanceof Decimal) return null;
        if (typeof val === "string") {
          try {
            row[idx] = new Decimal(val);
            return null;
          } catch {}
        }
        if (Buffer.isBuffer(val)) {
          try {
            row[idx] = new Decimal(val.toString());
            return null;
          } catch {}
        }
        return new HaveError("InvalidType", `Invalid decimal value: ${val}`);
      };
    case "VARCHAR":
    case "CHAR":
    case "BPCHAR":
    case "CHARACTER":
    case "TEXT":
      return (row, idx) => {
        const val = row[idx];
        if (typeof val === "string") return null;
        if (Buffer.isBuffer(val)) { row[idx] = val.toString(); return null; }
        return new HaveError("InvalidType", `Invalid varchar value: ${val}`);
      };
    case "TIMESTAMP":
    case "TIMESTAMPTZ":
    case "DATE":
    case "DATETIME":
      return (row, idx) => {
        const val = row[idx];
        if (val instanceof Date) return null;
        if (typeof val === "bigint") {
          // nanoseconds
          row[idx] = new Date(Number(val) / 1_000_000);
          return null;
        }
        if (typeof val === "number") {
          row[idx] = new Date(val / 1_000_000);
          return null;
        }
        if (typeof val === "string") {
          const d = new Date(val);
          if (!isNaN(d.getTime())) { row[idx] = d; return null; }
        }
        return new HaveError("InvalidType", `Invalid timestamp value: ${val}`);
      };
    case "BYTEA":
      return (row, idx) => {
        const val = row[idx];
        if (Buffer.isBuffer(val) || val instanceof Uint8Array) return null;
        if (typeof val === "string") {
          row[idx] = Buffer.from(val, "base64");
          return null;
        }
        return new HaveError("InvalidType", `Invalid bytea value: ${val}`);
      };
    default:
      return () => null;
  }
}
