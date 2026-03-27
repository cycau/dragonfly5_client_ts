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

import * as fs from "fs";
import * as yaml from "js-yaml";
import { customAlphabet } from "nanoid";
import {
  NodeEntry,
  ClientConfig,
  Params,
  QueryOptions,
  ExecuteResult,
  Records,
  HaveError,
  EndpointType,
  HEADER_DB_NAME,
  ALPHA_NUM,
} from "./types";
import { Switcher } from "./switcher";
import { parseQueryResult } from "./parseQueryResult";

const nanoid = customAlphabet(ALPHA_NUM, 10);

const executor = new Switcher();
let DEFAULT_DATABASE = "";

export async function init(
  nodes: NodeEntry[],
  defDatabase: string,
  maxConcurrency: number
): Promise<void> {
  if (nodes.length < 1) {
    throw new Error("No cluster nodes configured.");
  }

  maxConcurrency = Math.max(10, maxConcurrency);

  console.log("### [Init] maxConcurrency:", maxConcurrency);
  console.log("### [Init] entries:", nodes);

  const defaultDatabase = await executor.init(
    nodes,
    maxConcurrency,
    nodes.length
  );
  if (!defaultDatabase) {
    throw new Error("Failed to get datasource info from cluster nodes.");
  }
  DEFAULT_DATABASE = defDatabase || defaultDatabase;

  console.log("### [Init] defaultDatabase:", DEFAULT_DATABASE);
}

export async function initWithYamlFile(filePath: string): Promise<void> {
  const data = fs.readFileSync(filePath, "utf8");
  const config = yaml.load(data) as ClientConfig;

  for (const node of config.clusterNodes) {
    if (!node.secretKey) {
      node.secretKey = config.defaultSecretKey;
    }
  }

  return init(
    config.clusterNodes,
    config.defaultDatabase,
    config.maxConcurrency
  );
}

export function getExecutor(): Switcher {
  return executor;
}

export function getDefaultDatabase(): string {
  return DEFAULT_DATABASE;
}

export class RdbClient {
  private readonly dbName: string;
  private readonly traceId: string;

  constructor(databaseName?: string, traceId?: string) {
    this.dbName = databaseName || DEFAULT_DATABASE;
    this.traceId = traceId || "d5" + nanoid();
  }

  static getDefault(): RdbClient {
    return new RdbClient();
  }
  
  static get(databaseName?: string, traceId?: string): RdbClient {
    return new RdbClient(databaseName, traceId);
  }
  
  async query(
    signal: AbortSignal | undefined,
    sql: string,
    params: Params | null,
    opts?: QueryOptions
  ): Promise<[Records | null, HaveError | null]> {
    const headers: Record<string, string> = {
      [HEADER_DB_NAME]: this.dbName,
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

    const [resp, haveError] = await executor.request(
      this.traceId,
      signal,
      this.dbName,
      EndpointType.QUERY,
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
    signal: AbortSignal | undefined,
    sql: string,
    params: Params | null
  ): Promise<[ExecuteResult | null, HaveError | null]> {
    const headers: Record<string, string> = {
      [HEADER_DB_NAME]: this.dbName,
    };
    const paramValues = params ? params.data : [];
    const body: Record<string, any> = {
      sql,
      params: paramValues,
    };

    const [resp, haveError] = await executor.request(
      this.traceId,
      signal,
      this.dbName,
      EndpointType.EXECUTE,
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
}
