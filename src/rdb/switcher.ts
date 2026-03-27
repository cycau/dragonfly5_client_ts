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

import http from "http";
import https from "https";
import {
  NodeEntry,
  NodeInfo,
  EndpointType,
  getEndpointPath,
  ResponseResult,
  HaveError,
  HEADER_SECRET_KEY,
  HEADER_REDIRECT_COUNT,
  HEADER_TIMEOUT_SEC,
} from "./types";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

interface DsCandidate {
  nodeIdx: number;
  dsIdx: number;
  weight: number;
}

export class Switcher {
  candidates: NodeInfo[] = [];
  private maxConcurrency: number = 0;
  private tarConcurrency: number = 0;
  private currentConcurrency: number = 0;
  private currentTarConcurrency: number = 0;
  private concurrencyQueue: Array<() => void> = [];
  private tarConcurrencyQueue: Array<() => void> = [];

  private httpAgent: http.Agent | null = null;
  private httpsAgent: https.Agent | null = null;

  async init(
    entries: NodeEntry[],
    maxConcurrency: number,
    hosts: number
  ): Promise<string> {
    const perHost = Math.max(1, Math.floor(maxConcurrency / hosts));

    this.httpAgent = new http.Agent({
      keepAlive: true,
      maxSockets: perHost,
      maxTotalSockets: maxConcurrency,
      timeout: 999_000,
    });
    this.httpsAgent = new https.Agent({
      keepAlive: true,
      maxSockets: perHost,
      maxTotalSockets: maxConcurrency,
      timeout: 999_000,
    });

    this.candidates = entries.map((entry) => ({
      baseUrl: entry.baseUrl,
      secretKey: entry.secretKey,
      nodeId: "",
      status: "",
      maxHttpQueue: 0,
      checkTime: "",
      datasources: [],
      nextCheckAt: 0,
    }));

    this.maxConcurrency = Math.floor((maxConcurrency * 8) / 10);
    this.tarConcurrency = Math.floor((maxConcurrency * 2) / 10);

    const defaultDatabase = await this.syncAllNodeInfo();
    return defaultDatabase;
  }

  // Concurrency semaphore acquire/release
  private acquireMax(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) {
      return Promise.reject(
        new HaveError("ConcurrencyAcquireError", "aborted")
      );
    }
    if (this.currentConcurrency < this.maxConcurrency) {
      this.currentConcurrency++;
      return Promise.resolve();
    }
    return new Promise<void>((resolve, reject) => {
      const onAbort = () => {
        const idx = this.concurrencyQueue.indexOf(resolve);
        if (idx >= 0) this.concurrencyQueue.splice(idx, 1);
        reject(new HaveError("ConcurrencyAcquireError", "aborted"));
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      this.concurrencyQueue.push(() => {
        signal?.removeEventListener("abort", onAbort);
        resolve();
      });
    });
  }

  private releaseMax(): void {
    const next = this.concurrencyQueue.shift();
    if (next) {
      next();
    } else {
      this.currentConcurrency--;
    }
  }

  acquireTar(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) {
      return Promise.reject(
        new HaveError("TxConcurrencyAcquireError", "aborted")
      );
    }
    if (this.currentTarConcurrency < this.tarConcurrency) {
      this.currentTarConcurrency++;
      return Promise.resolve();
    }
    return new Promise<void>((resolve, reject) => {
      const onAbort = () => {
        const idx = this.tarConcurrencyQueue.indexOf(resolve);
        if (idx >= 0) this.tarConcurrencyQueue.splice(idx, 1);
        reject(new HaveError("TxConcurrencyAcquireError", "aborted"));
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      this.tarConcurrencyQueue.push(() => {
        signal?.removeEventListener("abort", onAbort);
        resolve();
      });
    });
  }

  releaseTar(): void {
    const next = this.tarConcurrencyQueue.shift();
    if (next) {
      next();
    } else {
      this.currentTarConcurrency--;
    }
  }

  async request(
    traceId: string,
    signal: AbortSignal | undefined,
    dbName: string,
    endpoint: EndpointType,
    method: string,
    headers: Record<string, string>,
    body: Record<string, any> | null,
    timeoutSec: number,
    retryCount: number
  ): Promise<[ResponseResult, HaveError | null]> {
    try {
      await this.acquireMax(signal);
    } catch (e) {
      return [
        { statusCode: -1, nodeIdx: -1, contentType: "", body: Buffer.alloc(0) },
        e instanceof HaveError
          ? e
          : new HaveError("ConcurrencyAcquireError", String(e)),
      ];
    }

    const [nodeIdx, selectErr] = this.selectNode(traceId, dbName, endpoint);
    if (selectErr) {
      this.releaseMax();
      return [
        { statusCode: -1, nodeIdx: -1, contentType: "", body: Buffer.alloc(0) },
        selectErr,
      ];
    }

    const node = this.candidates[nodeIdx];
    const [resp, haveError] = await this.requestHttp(
      traceId,
      signal,
      nodeIdx,
      node.baseUrl,
      node.secretKey,
      endpoint,
      method,
      headers,
      body,
      timeoutSec,
      2
    );
    this.releaseMax();

    if (resp.statusCode === 200) {
      return [resp, null];
    }

    const actualNode = this.candidates[resp.nodeIdx];
    const now = Date.now();

    switch (resp.statusCode) {
      case 999:
        actualNode.status = haveError!.errCode;
        actualNode.nextCheckAt = now + 15000;
        break;
      case 429:
        actualNode.status = haveError!.errCode;
        actualNode.nextCheckAt = now + 5000;
        break;
      case 503:
        actualNode.nextCheckAt = now + 1000;
        for (const ds of actualNode.datasources) {
          if (ds.databaseName === dbName) {
            ds.active = false;
          }
        }
        break;
      default:
        return [resp, haveError];
    }

    retryCount--;
    if (retryCount < 0) {
      console.log(
        `### ${traceId} Retry node: ${nodeIdx}, endpoint: ${endpoint}, retry exceeded, previous error:`,
        haveError
      );
      return [resp, haveError];
    }

    await sleep(300);
    console.log(
      `### ${traceId} Retry node: ${nodeIdx}, endpoint: ${endpoint}, retryCounter: ${retryCount}, previous error:`,
      haveError
    );
    return this.request(
      traceId,
      signal,
      dbName,
      endpoint,
      method,
      headers,
      body,
      timeoutSec,
      retryCount
    );
  }

  async requestTargetNode(
    traceId: string,
    signal: AbortSignal | undefined,
    nodeIdx: number,
    endpoint: EndpointType,
    method: string,
    headers: Record<string, string>,
    body: Record<string, any> | null,
    timeoutSec: number,
    retryCount: number
  ): Promise<[ResponseResult, HaveError | null]> {
    const node = this.candidates[nodeIdx];
    const [resp, haveError] = await this.requestHttp(
      traceId,
      signal,
      nodeIdx,
      node.baseUrl,
      node.secretKey,
      endpoint,
      method,
      headers,
      body,
      timeoutSec,
      0
    );

    if (resp.statusCode === 200) {
      return [resp, null];
    }

    // retry only on network error
    if (resp.statusCode !== 999) {
      return [resp, haveError];
    }

    retryCount--;
    let waitMs: number;
    switch (retryCount) {
      case 2:
        waitMs = 500;
        break;
      case 1:
        waitMs = 500;
        break;
      case 0:
        waitMs = 2500;
        break;
      default:
        return [resp, haveError];
    }

    await sleep(waitMs);
    console.log(
      `### ${traceId} Retry target node: ${nodeIdx}, endpoint: ${endpoint}, retryCounter: ${retryCount}, previous error:`,
      haveError
    );
    return this.requestTargetNode(
      traceId,
      signal,
      nodeIdx,
      endpoint,
      method,
      headers,
      body,
      timeoutSec,
      retryCount
    );
  }

  private requestHttp(
    traceId: string,
    signal: AbortSignal | undefined,
    nodeIdx: number,
    baseURL: string,
    secretKey: string,
    endpoint: EndpointType,
    method: string,
    headers: Record<string, string>,
    body: Record<string, any> | null,
    timeoutSec: number,
    redirectCount: number
  ): Promise<[ResponseResult, HaveError | null]> {
    return new Promise((resolve) => {
      const url = new URL(baseURL + "/rdb" + getEndpointPath(endpoint));
      const isHttps = url.protocol === "https:";
      const agent = isHttps ? this.httpsAgent : this.httpAgent;

      const bodyBytes = body ? Buffer.from(JSON.stringify(body)) : null;

      const reqHeaders: Record<string, string> = {
        "Content-Type": "application/json; charset=utf-8",
        "X-Trace-Id": traceId,
        [HEADER_SECRET_KEY]: secretKey,
        [HEADER_REDIRECT_COUNT]: String(redirectCount),
        [HEADER_TIMEOUT_SEC]: String(timeoutSec),
        ...headers,
      };
      if (bodyBytes) {
        reqHeaders["Content-Length"] = String(bodyBytes.length);
      }

      const options: http.RequestOptions = {
        hostname: url.hostname,
        port: url.port || (isHttps ? 443 : 80),
        path: url.pathname + url.search,
        method,
        headers: reqHeaders,
        agent: agent!,
        signal,
        timeout: 999_000,
      };

      const mod = isHttps ? https : http;
      const req = mod.request(options, (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (chunk: Buffer) => chunks.push(chunk));
        res.on("end", async () => {
          const bodyBuf = Buffer.concat(chunks);
          const statusCode = res.statusCode ?? -1;

          if (statusCode === 200) {
            resolve([
              {
                statusCode,
                nodeIdx,
                contentType: res.headers["content-type"] || "",
                body: bodyBuf,
              },
              null,
            ]);
            return;
          }

          if (statusCode !== 307) {
            // Non-redirect error
            let errResult: HaveError;
            try {
              const parsed = JSON.parse(bodyBuf.toString());
              errResult = new HaveError(
                parsed.errcode || `HTTP_${statusCode}`,
                parsed.message || bodyBuf.toString()
              );
            } catch {
              errResult = new HaveError(
                `HTTP_${statusCode}`,
                bodyBuf.toString()
              );
            }
            resolve([
              { statusCode, nodeIdx, contentType: "", body: bodyBuf },
              errResult,
            ]);
            return;
          }

          // Handle redirect (307)
          redirectCount--;
          let waitMs: number;
          switch (redirectCount) {
            case 1:
              waitMs = 300;
              break;
            case 0:
              waitMs = 900;
              break;
            default:
              resolve([
                { statusCode: -1, nodeIdx, contentType: "", body: bodyBuf },
                new HaveError(
                  "RedirectCountExceeded",
                  "Redirect count exceeded."
                ),
              ]);
              return;
          }

          await sleep(waitMs);

          const redirectNodeId = res.headers["location"] || "";
          if (!redirectNodeId) {
            resolve([
              { statusCode: -1, nodeIdx, contentType: "", body: bodyBuf },
              new HaveError(
                "RedirectLocationEmpty",
                "Redirect location is empty."
              ),
            ]);
            return;
          }

          // Find redirect target
          let targetIdx = this.candidates.findIndex(
            (c) => c.nodeId === redirectNodeId
          );
          if (targetIdx < 0) {
            console.log(
              `### ${traceId} redirect node not found, sync all nodes and try again`
            );
            await this.syncAllNodeInfo();
            targetIdx = this.candidates.findIndex(
              (c) => c.nodeId === redirectNodeId
            );
          }

          if (targetIdx < 0) {
            resolve([
              { statusCode: -1, nodeIdx, contentType: "", body: bodyBuf },
              new HaveError(
                "RedirectNodeNotFound",
                `Redirect node id not found. Node[${redirectNodeId}]`
              ),
            ]);
            return;
          }

          console.log(
            `### ${traceId} Redirect to node ${targetIdx} from ${nodeIdx}, redirectCounter: ${redirectCount}`
          );
          const redirectNode = this.candidates[targetIdx];
          const result = await this.requestHttp(
            traceId,
            signal,
            targetIdx,
            redirectNode.baseUrl,
            redirectNode.secretKey,
            endpoint,
            method,
            headers,
            body,
            timeoutSec,
            redirectCount
          );
          resolve(result);
        });
      });

      req.on("error", (err: NodeJS.ErrnoException) => {
        const errMsg = unwrapErrorMessage(err);
        const isNetworkError =
          err.code === "ECONNREFUSED" ||
          err.code === "ECONNRESET" ||
          err.code === "ETIMEDOUT" ||
          err.code === "ENOTFOUND" ||
          err.code === "EPIPE" ||
          err.code === "EAI_AGAIN" ||
          err.name === "AggregateError";

        if (isNetworkError) {
          resolve([
            { statusCode: 999, nodeIdx, contentType: "", body: Buffer.alloc(0) },
            new HaveError("NETWORK_ERROR", errMsg),
          ]);
        } else {
          resolve([
            { statusCode: -1, nodeIdx, contentType: "", body: Buffer.alloc(0) },
            new HaveError("HTTPRequestError", errMsg),
          ]);
        }
      });

      if (bodyBytes) {
        req.write(bodyBytes);
      }
      req.end();
    });
  }

  private selectNode(
    traceId: string,
    dbName: string,
    endpoint: EndpointType
  ): [number, HaveError | null] {
    const [nodeIdx, problematicNodes, err] = this.selectRandomNode(
      traceId,
      dbName,
      endpoint
    );

    if (err) {
      const syncCount = this.syncAllNodeInfoSync();
      const [retryIdx, , retryErr] = this.selectRandomNode(
        traceId,
        dbName,
        endpoint
      );
      if (syncCount > 0) {
        console.log(
          `[selectNode]: sync all nodes[${syncCount}] and try again result: nodeIdx: ${retryIdx}, err: ${retryErr}`
        );
      }
      return [retryIdx, retryErr];
    }

    // recover problematic nodes in background
    const now = Date.now();
    for (const i of problematicNodes) {
      const n = this.candidates[i];
      if (n.nextCheckAt > now) continue;
      n.nextCheckAt = now + 15000;
      this.fetchNodeInfo(n.baseUrl, n.secretKey).then(
        (info) => {
          n.nodeId = info.nodeId;
          n.status = info.status;
          n.maxHttpQueue = info.maxHttpQueue;
          n.datasources = info.datasources;
        },
        (fetchErr) => {
          console.log(
            `[selectNode] Failed to fetch node info ${n.baseUrl}: ${fetchErr}`
          );
          n.status = "HEALZERR";
        }
      );
    }

    return [nodeIdx, null];
  }

  private selectRandomNode(
    traceId: string,
    dbName: string,
    endpoint: EndpointType
  ): [number, number[], HaveError | null] {
    if (this.candidates.length === 0) {
      return [
        -1,
        [],
        new HaveError(
          "NodeSelectionError",
          "Node Candidates are not initialized yet."
        ),
      ];
    }

    const dsCandidates: DsCandidate[] = [];
    const nodeIndexes: number[] = [];
    const now = Date.now();

    for (let i = 0; i < this.candidates.length; i++) {
      const n = this.candidates[i];

      if (n.status !== "SERVING") {
        if (n.nextCheckAt < now) {
          nodeIndexes.push(i);
        }
        continue;
      }

      let problematic = false;
      for (let j = 0; j < n.datasources.length; j++) {
        const ds = n.datasources[j];
        if (ds.databaseName !== dbName) continue;
        if (!ds.active) {
          problematic = true;
          continue;
        }
        if (
          endpoint === EndpointType.QUERY &&
          ds.maxConns - ds.minWriteConns < 1
        )
          continue;
        if (endpoint === EndpointType.EXECUTE && ds.maxWriteConns < 1) continue;
        if (endpoint === EndpointType.TX_BEGIN && ds.maxWriteConns < 1)
          continue;

        let weight: number;
        switch (endpoint) {
          case EndpointType.QUERY:
            weight = ds.maxConns - ds.minWriteConns;
            break;
          case EndpointType.EXECUTE:
            weight = ds.maxWriteConns;
            break;
          case EndpointType.TX_BEGIN:
            weight = Math.floor((ds.maxWriteConns * 7) / 10);
            break;
          default:
            weight = ds.maxConns;
            break;
        }
        if (weight <= 0) continue;
        dsCandidates.push({ nodeIdx: i, dsIdx: j, weight });
      }

      if (problematic && n.nextCheckAt < now) {
        nodeIndexes.push(i);
      }
    }

    if (dsCandidates.length === 0) {
      console.log(
        `### ${traceId} [selectNode]: No available datasource for database[${dbName}] and endpoint type[${endpoint}]`
      );
      return [
        -1,
        nodeIndexes,
        new HaveError(
          "NodeSelectionError",
          `No available datasource for database[${dbName}] and endpoint type[${endpoint}]`
        ),
      ];
    }

    let total = 0;
    for (const c of dsCandidates) total += c.weight;
    let r = Math.random() * total;
    for (const cand of dsCandidates) {
      r -= cand.weight;
      if (r <= 0) {
        return [cand.nodeIdx, nodeIndexes, null];
      }
    }

    const last = dsCandidates[dsCandidates.length - 1];
    return [last.nodeIdx, nodeIndexes, null];
  }

  async syncAllNodeInfo(): Promise<string> {
    const now = Date.now();
    const tasks: Promise<void>[] = [];

    for (const n of this.candidates) {
      if (n.nextCheckAt > now) continue;
      n.nextCheckAt = now + 15000;

      tasks.push(
        this.fetchNodeInfo(n.baseUrl, n.secretKey).then(
          (info) => {
            n.nodeId = info.nodeId;
            n.status = info.status;
            n.maxHttpQueue = info.maxHttpQueue;
            n.datasources = info.datasources;
          },
          (err) => {
            console.log(
              `### [Warning] Failed to fetch node info ${n.baseUrl}: ${err}`
            );
            n.status = "HEALZERR";
          }
        )
      );
    }

    await Promise.all(tasks);

    if (
      this.candidates.length < 1 ||
      this.candidates[0].datasources.length < 1
    ) {
      return "";
    }
    return this.candidates[0].datasources[0].databaseName;
  }

  private syncAllNodeInfoSync(): number {
    const now = Date.now();
    let cnt = 0;

    for (const n of this.candidates) {
      if (n.nextCheckAt > now) continue;
      n.nextCheckAt = now + 15000;
      cnt++;

      // fire and forget (async in background)
      this.fetchNodeInfo(n.baseUrl, n.secretKey).then(
        (info) => {
          n.nodeId = info.nodeId;
          n.status = info.status;
          n.maxHttpQueue = info.maxHttpQueue;
          n.datasources = info.datasources;
        },
        (err) => {
          console.log(
            `### [Warning] Failed to fetch node info ${n.baseUrl}: ${err}`
          );
          n.status = "HEALZERR";
        }
      );
    }

    return cnt;
  }

  private fetchNodeInfo(baseURL: string, secretKey: string): Promise<NodeInfo> {
    return new Promise((resolve, reject) => {
      const url = new URL(baseURL + "/healz");
      const isHttps = url.protocol === "https:";
      const mod = isHttps ? https : http;
      const agent = isHttps ? this.httpsAgent : this.httpAgent;

      const req = mod.request(
        {
          hostname: url.hostname,
          port: url.port || (isHttps ? 443 : 80),
          path: url.pathname,
          method: "GET",
          headers: { [HEADER_SECRET_KEY]: secretKey },
          agent: agent!,
          timeout: 5000,
        },
        (res) => {
          const chunks: Buffer[] = [];
          res.on("data", (chunk: Buffer) => chunks.push(chunk));
          res.on("end", () => {
            try {
              const body = Buffer.concat(chunks).toString();
              const info = JSON.parse(body) as NodeInfo;
              resolve(info);
            } catch (e) {
              reject(e);
            }
          });
        }
      );

      req.on("error", (err) => reject(new Error(unwrapErrorMessage(err))));
      req.on("timeout", () => {
        req.destroy();
        reject(new Error("timeout"));
      });
      req.end();
    });
  }
}

function unwrapErrorMessage(err: unknown): string {
  if (
    err &&
    typeof err === "object" &&
    "name" in err &&
    (err as any).name === "AggregateError" &&
    Array.isArray((err as any).errors)
  ) {
    const inner = (err as any).errors as Error[];
    return inner.map((e) => e.message || String(e)).join("; ");
  }
  if (err instanceof Error) return err.message;
  return String(err);
}
