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

import { customAlphabet } from "nanoid";
import {
  Params,
  QueryOptions,
  ExecuteResult,
  Records,
  TxInfo,
  IsolationLevel,
  HaveError,
  EndpointType,
  HEADER_DB_NAME,
  HEADER_TX_ID,
  ALPHA_NUM,
} from "./types";
import { getExecutor, getDefaultDatabase } from "./client";
import { parseQueryResult } from "./parseQueryResult";

const nanoid = customAlphabet(ALPHA_NUM, 10);

export class TxClient {
  private readonly dbName: string;
  private readonly nodeIdx: number;
  private readonly orgTxId: string;
  private readonly traceId: string;
  private readonly signal: AbortSignal | undefined;
  private isClosed: boolean = false;

  private constructor(
    dbName: string,
    nodeIdx: number,
    orgTxId: string,
    traceId: string,
    signal?: AbortSignal
  ) {
    this.dbName = dbName;
    this.nodeIdx = nodeIdx;
    this.orgTxId = orgTxId;
    this.traceId = traceId;
    this.signal = signal;
  }

  static async createDefault(): Promise<[TxClient | null, HaveError | null]> {
    return TxClient.create();
  }

  static async create(
    signal?: AbortSignal,
    databaseName?: string,
    isolationLevel?: IsolationLevel,
    maxTxTimeoutSec?: number,
    traceId?: string
  ): Promise<[TxClient | null, HaveError | null]> {
    const dbName = databaseName || getDefaultDatabase();
    const tid = traceId || "d5" + nanoid();

    const [txId, nodeIdx, haveError] = await beginTx(
      tid,
      signal,
      dbName,
      isolationLevel,
      maxTxTimeoutSec || 0
    );
    if (haveError) return [null, haveError];

    return [new TxClient(dbName, nodeIdx, txId, tid, signal), null];
  }

  static restore(
    txId: string,
    signal?: AbortSignal
  ): [TxClient | null, Error | null] {
    const parts = txId.split(".");
    if (parts.length !== 3) {
      return [null, new Error("invalid txId format")];
    }
    const nodeIdx = parseInt(parts[1], 10);
    if (isNaN(nodeIdx)) {
      return [null, new Error("invalid node index in txId")];
    }
    const executor = getExecutor();
    if (nodeIdx < 0 || nodeIdx >= executor.candidates.length) {
      return [null, new Error("invalid node index in txId")];
    }

    return [
      new TxClient("", nodeIdx, parts[0], parts[2], signal),
      null,
    ];
  }

  getTxId(): string {
    return `${this.orgTxId}.${this.nodeIdx}.${this.traceId}`;
  }

  async query(
    sql: string,
    params: Params | null,
    opts?: QueryOptions
  ): Promise<[Records | null, HaveError | null]> {
    if (this.isClosed) {
      return [
        null,
        new HaveError("TxClosedError", "Transaction is already closed"),
      ];
    }

    const headers: Record<string, string> = {
      [HEADER_TX_ID]: this.orgTxId,
    };
    const paramValues = params ? params.data : [];
    const body: Record<string, any> = {
      sql,
      params: paramValues,
    };
    let timeoutSec = 0;
    if (opts) {
      if (opts.offsetRows && opts.offsetRows > 0) body.offsetRows = opts.offsetRows;
      if (opts.limitRows && opts.limitRows > 0) body.limitRows = opts.limitRows;
      if (opts.timeoutSec) timeoutSec = opts.timeoutSec;
    }

    const executor = getExecutor();
    const [resp, haveError] = await executor.requestTargetNode(
      this.traceId,
      this.signal,
      this.nodeIdx,
      EndpointType.TX_QUERY,
      "POST",
      headers,
      body,
      timeoutSec,
      2
    );
    if (haveError) return [null, haveError];

    return parseQueryResult(resp);
  }

  async execute(
    sql: string,
    params: Params | null
  ): Promise<[ExecuteResult | null, HaveError | null]> {
    if (this.isClosed) {
      return [
        null,
        new HaveError("TxClosedError", "Transaction is already closed"),
      ];
    }

    const headers: Record<string, string> = {
      [HEADER_TX_ID]: this.orgTxId,
    };
    const paramValues = params ? params.data : [];
    const body: Record<string, any> = {
      sql,
      params: paramValues,
    };

    const executor = getExecutor();
    const [resp, haveError] = await executor.requestTargetNode(
      this.traceId,
      this.signal,
      this.nodeIdx,
      EndpointType.TX_EXECUTE,
      "POST",
      headers,
      body,
      0,
      2
    );
    if (haveError) return [null, haveError];

    try {
      const result = JSON.parse(resp.body.toString()) as ExecuteResult;
      return [result, null];
    } catch (e) {
      return [
        null,
        new HaveError("ResponseBodyJSONDecodeError", (e as Error).message),
      ];
    }
  }

  async commit(): Promise<HaveError | null> {
    if (this.isClosed) {
      return new HaveError("TxClosedError", "Transaction is already closed");
    }

    const headers: Record<string, string> = {
      [HEADER_TX_ID]: this.orgTxId,
    };

    const executor = getExecutor();
    const [, haveError] = await executor.requestTargetNode(
      this.traceId,
      this.signal,
      this.nodeIdx,
      EndpointType.TX_COMMIT,
      "PUT",
      headers,
      null,
      0,
      2
    );
    if (!haveError) {
      this.isClosed = true;
    }
    return haveError;
  }

  async rollback(): Promise<HaveError | null> {
    if (this.isClosed) {
      return new HaveError("TxClosedError", "Transaction is already closed");
    }

    const headers: Record<string, string> = {
      [HEADER_TX_ID]: this.orgTxId,
    };

    const executor = getExecutor();
    const [, haveError] = await executor.requestTargetNode(
      this.traceId,
      this.signal,
      this.nodeIdx,
      EndpointType.TX_ROLLBACK,
      "PUT",
      headers,
      null,
      0,
      2
    );
    if (!haveError) {
      this.isClosed = true;
    }
    return haveError;
  }

  async bulkInsert(
    tableName: string,
    columnNames: string[],
    records: Params[]
  ): Promise<[ExecuteResult | null, HaveError | null]> {
    if (this.isClosed) {
      return [null, new HaveError("TxClosedError", "Transaction is already closed")];
    }
    if (columnNames.length === 0) {
      return [null, new HaveError("InvalidArgument", "columnNames must not be empty")];
    }
    if (records.length === 0) {
      return [null, new HaveError("InvalidArgument", "records must not be empty")];
    }

    const colCount = columnNames.length;

    // Validate all records have correct param count
    for (let i = 0; i < records.length; i++) {
      if (records[i].data.length !== colCount) {
        return [null, new HaveError("InvalidArgument",
          `record[${i}] has ${records[i].data.length} params, expected ${colCount}`)];
      }
    }

    // Build SQL prefix and row placeholder once
    const sqlPrefix = `INSERT INTO ${tableName} (${columnNames.join(", ")}) VALUES `;
    const rowPlaceholder = "(" + Array(colCount).fill("?").join(", ") + ")";

    // Chunk size: max rows per chunk based on MAX_PARAMS_PER_CHUNK
    const MAX_PARAMS_PER_CHUNK = 20_000;
    const rowsPerChunk = Math.max(1, Math.floor(MAX_PARAMS_PER_CHUNK / colCount));

    let totalEffected = 0;
    let totalElapsed = 0;

    console.log(`### ${this.traceId} BulkInsert: totalRecords=${records.length}`);
    for (let offset = 0; offset < records.length; offset += rowsPerChunk) {
      const chunk = records.slice(offset, offset + rowsPerChunk);

      // Build SQL
      const sql = sqlPrefix + chunk.map(() => rowPlaceholder).join(", ");
      const allParams: any[] = [];
      for (const rec of chunk) {
        allParams.push(...rec.data);
      }

      const [result, haveError] = await this.executeChunk(sql, allParams);
      if (haveError) return [null, haveError];

      totalEffected += result!.effectedRows;
      totalElapsed += result!.elapsedTimeUs;

      console.log(`### ${this.traceId} BulkInsert in progress: effectedRows=${totalEffected}, elapsedTimeMs=${Math.floor(totalElapsed / 1000)}`);
    }

    return [{ effectedRows: totalEffected, elapsedTimeUs: totalElapsed }, null];
  }

  private async executeChunk(
    sql: string,
    params: any[]
  ): Promise<[ExecuteResult | null, HaveError | null]> {
    const headers: Record<string, string> = {
      [HEADER_TX_ID]: this.orgTxId,
    };
    const body: Record<string, any> = { sql, params };

    const executor = getExecutor();
    const [resp, haveError] = await executor.requestTargetNode(
      this.traceId,
      this.signal,
      this.nodeIdx,
      EndpointType.TX_EXECUTE,
      "POST",
      headers,
      body,
      0,
      2
    );
    if (haveError) return [null, haveError];

    try {
      const result = JSON.parse(resp.body.toString()) as ExecuteResult;
      return [result, null];
    } catch (e) {
      return [null, new HaveError("ResponseBodyJSONDecodeError", (e as Error).message)];
    }
  }

  async close(): Promise<HaveError | null> {
    if (this.isClosed) return null;

    const headers: Record<string, string> = {
      [HEADER_TX_ID]: this.orgTxId,
    };

    const executor = getExecutor();
    const [, haveError] = await executor.requestTargetNode(
      this.traceId,
      this.signal,
      this.nodeIdx,
      EndpointType.TX_ROLLBACK,
      "PUT",
      headers,
      null,
      0,
      3
    );
    if (!haveError) {
      this.isClosed = true;
    } else {
      console.log(
        `### TxClient Close Error: traceId=${this.traceId}, txId=${this.orgTxId}, nodeIdx=${this.nodeIdx}, error=`,
        haveError
      );
    }
    return haveError;
  }
}

async function beginTx(
  traceId: string,
  signal: AbortSignal | undefined,
  databaseName: string,
  isolationLevel: IsolationLevel | undefined,
  maxTxTimeoutSec: number
): Promise<[string, number, HaveError | null]> {
  const executor = getExecutor();

  try {
    await executor.acquireTar(signal);
  } catch (e) {
    return [
      "",
      -1,
      e instanceof HaveError
        ? e
        : new HaveError("TxConcurrencyAcquireError", String(e)),
    ];
  }

  try {
    const headers: Record<string, string> = {
      [HEADER_DB_NAME]: databaseName,
    };
    const body: Record<string, any> = {};
    if (isolationLevel) body.isolationLevel = isolationLevel;
    if (maxTxTimeoutSec > 0) body.maxTxTimeoutSec = maxTxTimeoutSec;

    const [resp, haveError] = await executor.request(
      traceId,
      signal,
      databaseName,
      EndpointType.TX_BEGIN,
      "POST",
      headers,
      body,
      0,
      2
    );
    if (haveError) return ["", -1, haveError];

    try {
      const result = JSON.parse(resp.body.toString()) as TxInfo;
      return [result.txId, resp.nodeIdx, null];
    } catch (e) {
      return [
        "",
        -1,
        new HaveError("ResponseBodyJSONDecodeError", (e as Error).message),
      ];
    }
  } finally {
    executor.releaseTar();
  }
}
