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

export interface NodeEntry {
  baseUrl: string;
  secretKey: string;
}

export type ValueType =
  | "NULL"
  | "BOOL"
  | "INT"
  | "LONG"
  | "FLOAT"
  | "DOUBLE"
  | "DECIMAL"
  | "DATE"
  | "DATETIME"
  | "STRING"
  | "BYTES"
  | "AS_IS";

export interface ParamValue {
  value: any;
  type: ValueType;
}

export class Params {
  readonly data: ParamValue[] = [];

  add(val: any, valType: ValueType): Params {
    if (val == null) {
      this.data.push({ value: null, type: "NULL" });
      return this;
    }
    switch (valType) {
      case "DECIMAL":
        this.data.push({ value: String(val), type: "STRING" });
        return this;
      case "BYTES":
        if (val instanceof Uint8Array || Buffer.isBuffer(val)) {
          this.data.push({
            value: Buffer.from(val).toString("base64"),
            type: "BYTES",
          });
          return this;
        }
        break;
    }
    this.data.push({ value: val, type: valType });
    return this;
  }
}

export interface QueryOptions {
  offsetRows?: number;
  limitRows?: number;
  timeoutSec?: number;
}

export interface ExecuteResult {
  effectedRows: number;
  elapsedTimeUs: number;
}

export interface TxInfo {
  txId: string;
  nodeId: string;
  expiresAt: string;
}

export type IsolationLevel =
  | "READ_UNCOMMITTED"
  | "READ_COMMITTED"
  | "REPEATABLE_READ"
  | "SERIALIZABLE";

// Endpoint types
export const enum EndpointType {
  QUERY,
  EXECUTE,
  TX_BEGIN,
  TX_QUERY,
  TX_EXECUTE,
  TX_COMMIT,
  TX_ROLLBACK,
  OTHER,
}

export function getEndpointPath(ep: EndpointType): string {
  switch (ep) {
    case EndpointType.QUERY:
      return "/query";
    case EndpointType.EXECUTE:
      return "/execute";
    case EndpointType.TX_BEGIN:
      return "/tx/begin";
    case EndpointType.TX_QUERY:
      return "/tx/query";
    case EndpointType.TX_EXECUTE:
      return "/tx/execute";
    case EndpointType.TX_COMMIT:
      return "/tx/commit";
    case EndpointType.TX_ROLLBACK:
      return "/tx/rollback";
    default:
      return "/other";
  }
}

export const HEADER_SECRET_KEY = "_cy_SecretKey";
export const HEADER_DB_NAME = "_cy_DbName";
export const HEADER_TX_ID = "_cy_TxID";
export const HEADER_REDIRECT_COUNT = "_cy_RdCount";
export const HEADER_TIMEOUT_SEC = "_cy_TimeoutSec";

export interface ClientConfig {
  maxConcurrency: number;
  defaultSecretKey: string;
  defaultDatabase: string;
  clusterNodes: NodeEntry[];
}

export interface DatasourceInfo {
  datasourceId: string;
  databaseName: string;
  active: boolean;
  maxConns: number;
  maxWriteConns: number;
  minWriteConns: number;
}

export interface NodeInfo {
  baseUrl: string;
  secretKey: string;
  nodeId: string;
  status: string;
  maxHttpQueue: number;
  checkTime: string;
  datasources: DatasourceInfo[];
  nextCheckAt: number; // epoch ms
}

export interface ResponseResult {
  statusCode: number;
  nodeIdx: number;
  contentType: string;
  body: Buffer;
}

export class HaveError {
  constructor(
    public readonly errCode: string,
    public readonly message: string
  ) {}
}

// Wire type constants for binary stream
export const WireNULL = 0x00;
export const WireBOOL1 = 0x01;
export const WireBOOL0 = 0x02;
export const WireINT8 = 0x03;
export const WireINT16 = 0x04;
export const WireINT32 = 0x05;
export const WireINT64 = 0x06;
export const WireUINT8 = 0x07;
export const WireUINT16 = 0x08;
export const WireUINT32 = 0x09;
export const WireUINT64 = 0x0a;
export const WireFLOAT32 = 0x0b;
export const WireFLOAT64 = 0x0c;
export const WireDATETIME = 0x0d;
export const WireSTRING = 0x0e;
export const WireBYTES = 0x0f;

export const BIN_PROTO_VERSION = 0x04;
export const BIN_END_OF_ROWS = 0x00000000;
export const BIN_TRAILER_ERROR = 0x01;

export interface ColumnMeta {
  name: string;
  dbType: string;
  wireType: number;
  nullable: boolean;
}

export interface QueryResponse {
  meta: ColumnMeta[];
  rows: any[][];
  totalCount: number;
  elapsedTimeUs: number;
}

export class Record {
  constructor(
    private readonly colMap: Map<string, number>,
    private readonly data: any[]
  ) {}

  get(columnName: string): any {
    const idx = this.colMap.get(columnName);
    if (idx === undefined) {
      throw new Error(`Column name ${columnName} not exist`);
    }
    return this.data[idx];
  }

  getByIdx(idx: number): any {
    return this.data[idx];
  }
}

export class Records {
  readonly colMap: Map<string, number>;
  readonly meta: ColumnMeta[];
  readonly rows: Record[];
  readonly totalCount: number;
  readonly elapsedTimeUs: number;

  constructor(
    colMap: Map<string, number>,
    meta: ColumnMeta[],
    rows: Record[],
    totalCount: number,
    elapsedTimeUs: number
  ) {
    this.colMap = colMap;
    this.meta = meta;
    this.rows = rows;
    this.totalCount = totalCount;
    this.elapsedTimeUs = elapsedTimeUs;
  }

  get(rowIndex: number): Record | null {
    if (rowIndex < 0 || rowIndex >= this.rows.length) {
      return null;
    }
    return this.rows[rowIndex];
  }

  size(): number {
    return this.rows.length;
  }
}

export const ALPHA_NUM =
  "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
