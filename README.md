# @cycau/dragonfly5-client

Dragonfly5 サーバーに HTTP 経由で接続し、RDB 操作（Query / Execute / Transaction）を行う TypeScript クライアントライブラリ。

配布元: [github.com/cycau/dragonfly5_client_ts](https://github.com/cycau/dragonfly5_client_ts)（`npm install` に Git リポジトリを指定して取得する）。

## 要件

- Node.js 18 以上

## インストール

```bash
npm install github:cycau/dragonfly5_client_ts
```

ブランチ・タグを指定する例:

```bash
npm install github:cycau/dragonfly5_client_ts#v1.0.0
```

パッケージ名は `@cycau/dragonfly5-client` で、コードからは `@cycau/dragonfly5-client/rdb` のように参照する。

## 初期化

### YAML ファイルから初期化

```typescript
import { initWithYamlFile } from "@cycau/dragonfly5-client/rdb";

await initWithYamlFile("config.yaml");
```

**config.yaml の例:**

```yaml
maxConcurrency: 100
defaultSecretKey: "secret-key"
defaultDatabase: "crm-system"

clusterNodes:
  - baseUrl: "http://localhost:5678"
    secretKey: "secret-key"
  - baseUrl: "http://localhost:5679"
    # secretKey 省略時は defaultSecretKey が適用される
```

| フィールド | 説明 |
|---|---|
| `maxConcurrency` | HTTP 同時リクエスト上限（最小 10） |
| `defaultSecretKey` | ノード個別の secretKey 未指定時に適用される共通キー |
| `defaultDatabase` | `RdbClient.getDefault()` 等で用いるデフォルト DB 名 |
| `clusterNodes` | 接続先ノードの一覧 |

### コードから直接初期化

```typescript
import { init, NodeEntry } from "@cycau/dragonfly5-client/rdb";

const nodes: NodeEntry[] = [
  { baseUrl: "http://localhost:5678", secretKey: "secret-key" },
  { baseUrl: "http://localhost:5679", secretKey: "secret-key" },
];
await init(nodes, "defaultDatabase", 100);
```

## 基本的な使い方

### Query（SELECT）

```typescript
import { RdbClient, Params } from "@cycau/dragonfly5-client/rdb";

const client = RdbClient.getDefault();
// または: const client = RdbClient.get("crm-system", "");

const params = new Params()
  .add("user-001", "STRING");

const [records, err] = await client.query(
  undefined,  // AbortSignal (省略可)
  "SELECT * FROM users WHERE id = $1",
  params,
);
if (err) throw err;

for (let i = 0; i < records!.size(); i++) {
  const row = records!.get(i)!;
  console.log(row.get("id"), row.get("email"));
}
```

### Query オプション（ページネーション・タイムアウト）

```typescript
const [records, err] = await client.query(
  undefined,
  "SELECT * FROM users WHERE status = $1",
  params,
  { offsetRows: 0, limitRows: 100, timeoutSec: 30 },
);
```

### Execute（INSERT / UPDATE / DELETE）

```typescript
import { RdbClient, Params } from "@cycau/dragonfly5-client/rdb";

const client = RdbClient.getDefault();

const params = new Params()
  .add("user-001", "STRING")
  .add("new@example.com", "STRING");

const [result, err] = await client.execute(
  undefined,
  "UPDATE users SET email = $2 WHERE id = $1",
  params,
);
if (err) throw err;
console.log(`affected rows: ${result!.effectedRows}`);
```

### AbortSignal によるキャンセル

Go の `context.Context` に相当する機能として、`AbortSignal` をサポートしている。

```typescript
const controller = new AbortController();
setTimeout(() => controller.abort(), 5000); // 5秒でタイムアウト

const [records, err] = await client.query(
  controller.signal,
  "SELECT * FROM users",
  null,
);
```

## トランザクション

### 基本的な使い方（createDefault）

最もシンプルな方法。デフォルト DB・デフォルト分離レベル・自動 traceId で開始する。

```typescript
import { TxClient, Params } from "@cycau/dragonfly5-client/rdb";

const [tx, txErr] = await TxClient.createDefault();
if (txErr || !tx) throw txErr;

try {
  // トランザクション内で Execute
  await tx.execute(
    "UPDATE users SET email = $2 WHERE id = $1",
    new Params()
      .add("user-001", "STRING")
      .add("tx@example.com", "STRING"),
  );

  // トランザクション内で Query
  const [records, err] = await tx.query(
    "SELECT * FROM users WHERE id = $1",
    new Params().add("user-001", "STRING"),
  );

  // Commit
  await tx.commit();
} finally {
  await tx.close(); // 未コミット時は自動で rollback
}
```

### オプション指定（create）

DB 名・分離レベル・タイムアウトを明示的に指定する場合は `create` を使う。

```typescript
const [tx, txErr] = await TxClient.create(
  undefined,             // AbortSignal（省略可）
  "crm-system",          // DB 名（省略でデフォルト）
  "READ_COMMITTED",      // 分離レベル（省略でサーバーデフォルト）
  60,                    // 最大タイムアウト秒（0 でサーバーデフォルト）
  "",                    // traceId（空文字で自動生成）
);
```

| 引数 | 型 | 説明 |
|---|---|---|
| `signal` | `AbortSignal \| undefined` | キャンセル用シグナル |
| `databaseName` | `string` | 対象 DB 名。省略で `defaultDatabase` を使用 |
| `isolationLevel` | `IsolationLevel` | トランザクション分離レベル。省略でサーバーデフォルト |
| `maxTxTimeoutSec` | `number` | トランザクションの最大有効秒数。0 でサーバーデフォルト |
| `traceId` | `string` | トレース ID。空文字で `"d5" + nanoid(10)` を自動生成 |

### TxClient のメソッド一覧

| メソッド | 説明 |
|---|---|
| `query(sql, params, opts?)` | トランザクション内で SELECT を実行 |
| `execute(sql, params)` | トランザクション内で INSERT/UPDATE/DELETE を実行 |
| `commit()` | コミット & クローズ |
| `rollback()` | ロールバック & クローズ |
| `close()` | ロールバック & クローズ（未コミット時のみ） |
| `getTxId()` | シリアライズ可能なトランザクション ID を返す |

### トランザクション ID の復元（restore）

別プロセス・別リクエストでトランザクションを引き継ぐ場合:

```typescript
// トランザクション ID を取得して保存
const txId = tx.getTxId();

// 別の場所で復元
const [restoredTx, restoreErr] = TxClient.restore(txId);
try {
  // 復元した TxClient で操作を続行
  await restoredTx!.commit();
} finally {
  await restoredTx!.close();
}
```

## パラメータの型 (ValueType)

| ValueType | TypeScript の型 | 説明 |
|---|---|---|
| `"NULL"` | `null` | NULL |
| `"BOOL"` | `boolean` | 真偽値 |
| `"INT"` | `number` | 整数 |
| `"LONG"` | `number` / `bigint` | 長整数 |
| `"FLOAT"` | `number` | 単精度浮動小数 |
| `"DOUBLE"` | `number` | 倍精度浮動小数 |
| `"DECIMAL"` | `Decimal` (decimal.js) | 任意精度小数（内部で文字列として送信） |
| `"DATE"` | `Date` | 日付 |
| `"DATETIME"` | `Date` | 日時 |
| `"STRING"` | `string` | 文字列 |
| `"BYTES"` | `Buffer` / `Uint8Array` | バイナリ（Base64 エンコードで送信） |
| `"AS_IS"` | `any` | そのまま JSON シリアライズ |

## クエリ結果の型

レスポンスは JSON またはバイナリプロトコル (v4) で返却され、DB 型に応じて TypeScript の型に自動変換される。

| DB 型 | TypeScript の型 |
|---|---|
| `BOOL`, `BOOLEAN` | `boolean` |
| `INT`, `INT2`, `INT4`, `SMALLINT`, `TINYINT`, `MEDIUMINT` | `number` (int32) |
| `BIGINT`, `INT8` | `bigint` |
| `FLOAT`, `FLOAT4` | `number` (float32) |
| `DOUBLE`, `FLOAT8` | `number` (float64) |
| `NUMERIC`, `DECIMAL` | `Decimal` (decimal.js) |
| `VARCHAR`, `CHAR`, `TEXT` 等 | `string` |
| `TIMESTAMP`, `TIMESTAMPTZ`, `DATE`, `DATETIME` | `Date` |
| `BYTEA` | `Buffer` |
| その他 (`UUID`, `INTERVAL`, `BIT` 等) | そのまま（変換なし） |

## トランザクション分離レベル

| 値 | 説明 |
|---|---|
| `"READ_UNCOMMITTED"` | 未コミット読み取り |
| `"READ_COMMITTED"` | コミット済み読み取り |
| `"REPEATABLE_READ"` | 反復読み取り |
| `"SERIALIZABLE"` | 直列化 |

## クラスタ・ノード管理

- 初期化時に `/healz` で全ノードのヘルスチェックを実行し、データソース情報を取得する
- リクエスト時は、DB 名とエンドポイント種別に基づいて重み付きランダムでノードを選択する
- ノード障害時は自動リトライ（最大 2 回）し、別ノードへフォールオーバーする
- サーバーからの `307 Temporary Redirect` に追従し、指定ノードへリクエストを転送する
- トランザクション操作は BEGIN 時に決定されたノードに固定される
- 同時実行数はセマフォで制御され、通常リクエスト 80% / トランザクション 20% で配分される

## エラーハンドリング

すべての操作は `[result, HaveError | null]` のタプルを返す。第2要素が `null` でなければエラー。

```typescript
class HaveError {
  readonly errCode: string;
  readonly message: string;
}
```

```typescript
const [records, err] = await client.query("SELECT ...", params);
if (err) {
  console.error(`${err.errCode}: ${err.message}`);
}
```

主なエラーコード:

| ErrCode | 説明 |
|---|---|
| `NETWORK_ERROR` | ネットワーク障害 |
| `NodeSelectionError` | 利用可能なノードなし |
| `RedirectCountExceeded` | リダイレクト回数超過 |
| `TxClosedError` | クローズ済みトランザクションへの操作 |


## ライセンス

Apache License 2.0
