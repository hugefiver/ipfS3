# ipfS3

[English](README.md) · **简体中文** · [Esperanto](README.eo.md)

基于 IPFS（Kubo）的 S3 兼容对象存储网关。你可以直接用标准 S3 工具（`aws cli`、各类 SDK、rclone）上传和管理文件，明文对象还能直接通过 CID 经 IPFS 访问。

[![CI](https://github.com/hugefiver/ipfS3/actions/workflows/ci.yml/badge.svg)](https://github.com/hugefiver/ipfS3/actions/workflows/ci.yml)
[![License: AAAPL](https://img.shields.io/badge/License-AAAPL-blue.svg)](LICENSE.md)

## 主要功能

- **标准 S3 接口** — 支持 Bucket/Object 增删改查、批量删除、`ListObjects` v1/v2、分片上传（Multipart Upload）、对象版本控制、对象标签、Bucket CORS，以及 SigV4 鉴权（含预签名 GET/PUT）。
- **[S3 客户端兼容性](docs/client-compatibility.md)** — 支持条件读写、HTTP 缓存和下载响应头、`GetObjectAttributes`、`UploadPartCopy`，以及按分片号读取已完成的对象。
- **IPFS 原生存储** — Kubo 保存文件内容，SQLite 或 PostgreSQL 保存元数据。对象的 `ETag` 就是 CID。在拥有或能获取相应数据块的节点上，可用 `ipfs cat <cid>` 读取明文文件。
- **可选服务端加密** — 默认明文存储；支持流式 AES-256-GCM 的 SSE-S3（`AES256`）与 SSE-C，并支持加密对象的字节范围（Range）读取。
- **权限与限流** — 支持 Bucket ACL（`private`、`authenticated-read`、`public-read`、`public-read-write`）、按用户/Bucket/匿名请求的本地策略、离线临时会话凭证、按 Bucket 存储配额，以及按调用方限流。
- **下载重定向到 IPFS 网关** — 可按 Bucket、前缀、文件名通配符、用户或匿名请求，让 `GetObject` 返回 `307 Temporary Redirect` 指向指定 IPFS HTTP 网关；客户端可通过 `X-IPFS3-Download-Gateway: prefer | require | proxy` 覆盖行为。
- **远端异步 Pinning** — 支持异步备份到 Pinata、Filebase、远端 Kubo RPC 或 IPFS Cluster，按策略或对象标签（`ipfs-s3:pin`、`ipfs-s3:duration`、`ipfs-s3:retain-until`）管理保留时长。
- **[主节点异步 Pin](docs/async-primary-pins.md)** — 可选在 Kubo 返回 CID、元数据提交后即确认上传，后台再固定最终根 CID。使用此模式时应关闭 Kubo 定时 GC，按[仓库维护指南](docs/repository-maintenance.md)协调回收。
- **生命周期与冷热分层** — 支持对象过期、未完成分片清理，以及从主 Kubo（`STANDARD`）到可选独立冷 Kubo（`STANDARD_IA`）的分层迁移。
- **导入、ZIP 解压与目录 CID** — 支持异步 CID 或白名单 HTTPS 导入、服务端 ZIP 解压（可选生成 UnixFS 目录根 CID），以及通过 `ListObjectsV2` 按前缀生成 UnixFS 目录 CID。
- **静态 Pastebin 前端** — 内置零后端静态站点 [`pastebin/`](pastebin/README.md)，支持文本/文件发布、大文件分片并发上传、浏览器端 E2EE 加密分享与 ZIP 目录发布。

## IPFS 常用操作

使用路径式请求，将完整查询参数纳入 S3 SigV4 签名。下表列出方法和请求路径，所需权限与请求体见对应指南。

| 任务 | 请求示例 |
| --- | --- |
| [查找文件、预览批量复制或移动](docs/file-management.md) | `GET /assets?ipfs3-search&prefix=site%2F&suffix=.html` |
| [将 ZIP 原包与解压内容分别存入两个桶](docs/direct-zip.md) | `PUT /archives/release.zip?decompress-zip=site%2F&ipfs3-zip-target-bucket=assets` |
| [保存、比较或恢复目录快照](docs/snapshots-and-migration.md) | `POST /assets?ipfs3-snapshot=save&prefix=site%2F` |
| [增量同步，或用 CAR 和清单迁移文件](docs/snapshots-and-migration.md#synchronize-a-manifest) | `GET /assets?ipfs3-export=manifest&prefix=site%2F` |
| [检查副本、修复对象或将冷版本回热](docs/object-recovery.md) | `GET /assets/site/index.html?ipfs3-recovery` |

也可以使用专用 Kubo 密钥[将已保存的快照发布到 IPNS](docs/snapshots-and-migration.md#publish-a-retained-site)。发布功能默认关闭。

## 快速开始

### Docker Compose（本地 / SQLite）

```bash
git clone https://github.com/hugefiver/ipfS3.git
cd ipfS3
cp .env.example .env
docker compose -f docker-compose.yml up -d --build --wait
curl -fsS http://127.0.0.1:9000/ready  # READY
```

请在隔离的开发环境运行。默认的 [`config.docker.toml`](config.docker.toml) 使用 `test` / `test`，Compose 会将 Kubo RPC 映射到宿主机 5001 端口，请勿对公网开放。要使用自己的 S3 凭证，请将 `IPFS_S3_CONFIG_FILE` 指向写有 `[[auth.credentials]]` 的自定义 TOML 文件，并在首次上传前于 `.env` 设置独立的 64 位十六进制 `IPFS_S3_MASTER_KEY`。如需 Cloudflare Tunnel，请设置 `CLOUDFLARE_TUNNEL_TOKEN` 并运行 `docker compose --profile tunnel up -d`。

生产环境可使用 [`docker-compose.postgres.yml`](docker-compose.postgres.yml)（单网关 + PostgreSQL 18 + Kubo）或 [`docker-compose.multi-gateway.yml`](docker-compose.multi-gateway.yml)（Nginx 后双网关共享 PostgreSQL 与 Kubo）。

空库在网关启动时自动初始化。已有旧版数据库时，请先按[离线升级步骤](docs/database-storage.md#upgrade-an-existing-database)处理，再启动此版本。

### 使用 AWS CLI

```bash
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=us-east-1

endpoint=http://127.0.0.1:9000
aws --endpoint-url "$endpoint" s3 mb s3://my-bucket
printf 'Hello, ipfS3!\n' | aws --endpoint-url "$endpoint" s3 cp - s3://my-bucket/hello.txt
aws --endpoint-url "$endpoint" s3 ls s3://my-bucket/
```

### 通过 IPFS 直接访问

用签名的 HEAD 请求获取 CID，再通过本地 Kubo 网关读取刚上传的文件：

```bash
cid=$(aws --endpoint-url "$endpoint" s3api head-object --bucket my-bucket --key hello.txt \
  --query ETag --output text | tr -d '"')
curl -fsS "http://127.0.0.1:8080/ipfs/$cid"
```

直接通过 IPFS 读取不经过 S3 权限检查。知道明文文件的 CID 且能获取数据块的人就能读取文件。加密对象的 CID 指向密文。

## 配置说明

配置优先从 `config.toml`（或 `IPFS_S3_CONFIG` 指定路径）加载，再由环境变量覆盖。完整配置项见 [`config.example.toml`](config.example.toml)。

| 环境变量 | 说明 | 默认值 |
| --- | --- | --- |
| `IPFS_S3_CONFIG` | TOML 配置文件路径 | `config.toml` |
| `IPFS_S3_BIND` | S3 HTTP 监听地址 | `0.0.0.0:9000` |
| `IPFS_S3_KUBO_RPC_URL` | 主 Kubo RPC 地址 | `http://127.0.0.1:5001` |
| `IPFS_S3_COLD_KUBO_RPC_URL` | 用于 `STANDARD_IA` 的独立冷 Kubo 节点 | 关闭 |
| `IPFS_S3_PRIMARY_PIN_MODE` | [主节点固定方式](docs/async-primary-pins.md)：`sync` 或 `async` | `sync` |
| `IPFS_S3_DATABASE_URL` | SQLite 或 PostgreSQL 连接串 | `sqlite::memory:` |
| `IPFS_S3_ACCESS_KEY_ID` | 静态 S3 Access Key | `test` |
| `IPFS_S3_SECRET_ACCESS_KEY` | 静态 S3 Secret Key | `test` |
| `IPFS_S3_MASTER_KEY` | 64 位十六进制主密钥（用于 SSE-S3 与 SSE-C 指纹） | 全零（仅限开发） |
| `IPFS_S3_METRICS_BIND` | 可选 Prometheus `/metrics` 监听地址 | 关闭 |
| `IPFS_S3_TRUST_PROXY_HEADERS` | 是否信任反代传递的客户端 IP 头用于限流 | `false` |

S3 端口自带健康检查接口：
- `GET /health` — 进程存活检查（`200 OK`）
- `GET /ready` — 数据库就绪检查（`200 READY` / `503 NOT READY`）

`--ready-probe` 向配置的 S3 监听地址请求 `/ready`；监听通配地址时使用相应的回环地址（默认 `127.0.0.1:9000`）。探针不使用代理或跟随重定向，仅在两秒内收到 `200` 且响应体恰为 `READY` 时成功。`--config-explain` 输出脱敏后的生效配置。

## 设计取舍

- **ETag = CID** — `ETag` 返回 IPFS CID 而非 MD5；严格校验 MD5 ETag 的客户端可能需要关闭该校验（见 [客户端兼容性](docs/client-compatibility.md)）。
- **元数据入库，文件块入 Kubo** — 用 SQLite/PostgreSQL 事务保证 S3 强一致性，用 Kubo 承载内容寻址存储。
- **主节点保留策略** — 删除对象后默认保留主节点上的 Pin。使用专用仓库的桶可以启用[批量解除固定与空闲回收](docs/repository-maintenance.md)，其他桶或版本仍在引用的 CID 会继续保留。
- **主密钥需保持不变** — 只要存在加密对象，就不要修改 `IPFS_S3_MASTER_KEY`（目前不支持主密钥轮换）。
- **分片合并** — 同步模式下，明文对象的根 CID 与整文件上传一致。[异步模式](docs/async-primary-pins.md)可直接链接明文分片 CID，无需重读内容。加密对象合并时会验证并重新加密选中的分片。

## 性能基准

### 签名读写与分片下载

本次只测 ipfS3 `0ecbb6f` 的 release 构建。Warp 1.3.1 在单机 Docker 桥接网络上通过 SigV4 签名 HTTP 串行运行，每项 15 秒，分析其中 12 秒。PostgreSQL 18.7 和 Kubo 0.43.2 从空库、空仓库开始，主节点同步 Pin。Warp 未报告错误。

[完整对照表](README.md#signed-object-io-and-part-reads)保留了旧版历史测值。相对 `bcdbc87`，STAT 吞吐高 7.7%，64 KiB PUT 低 23.5%，混合吞吐低 11.1%。各版本测试时间不同，不能单凭短测将差异归因于代码改动。

- `warp list --concurrent=1 --objects=1000 --max-keys=1000` 每次匹配 1,000 个键，测得 38,988.45 键/秒，P90 为 26.9 ms。
- `warp multipart --parts=4 --part.size=5MiB --concurrent=4` 测得 87.50 次[分片下载](docs/client-compatibility.md#reading-completed-parts)/秒，P90 为 50.0 ms。每次读取 5 MiB，该指标不代表上传吞吐。

### ipfS3 `5122970`

Warp 1.3.1 在单机 Docker 桥接网络上通过 SigV4 签名的明文 HTTP 串行测试，每种负载运行一次。网关使用 PostgreSQL 18.7、Kubo 0.43.2 和默认的同步主节点 pin（全部完成项 0 错误，网关 RSS 约 49.6 MiB）。64 KiB PUT 运行 60 秒并分析其中 57 秒，其余负载运行 30 秒并分析其中 27 秒。本轮未重测 MinIO 或 RustFS。

| 负载 | 并发 | 操作/秒 | MiB/s | 请求 P50 | 对比 `34a1f3a` |
| --- | ---: | ---: | ---: | ---: | --- |
| PUT 64 KiB | 16 | 60.14 | 3.76 | 260.3 ms | 吞吐 **2.51×**、P50 **−65.9%**（原 23.97 / 763.7 ms） |
| GET 64 KiB（256 个对象） | 16 | 644.01 | 40.25 | 16.1 ms | 恢复正常完成（原版本超时终止） |
| PUT 4 MiB | 8 | 49.36 | 197.43 | 156.2 ms | 吞吐 **1.24×**、P50 **−14.5%**（原 39.81 / 182.6 ms） |
| GET 4 MiB（64 个对象） | 8 | 87.94 | 351.77 | 82.4 ms | 吞吐 0.87×、P50 +17.4%（原 101.60 / 70.2 ms） |
| STAT（1,000 个 1 KiB 对象） | 16 | 2,831.22 | — | 6.1 ms | 吞吐 **1.14×**（原 2,480.58 / 5.2 ms） |
| 混合 256 KiB（45% GET、30% STAT、15% PUT、10% DELETE；256 个对象） | 16 | 222.23 | 33.33 | — | 吞吐 0.65×（原 341.29；非同日受控 A/B） |

**相对 `34a1f3a` 的主要改进：**

- **写入热路径优化**：普通 PUT 不再预占 `import_destinations` / `standard_mutation_leases`，改为按对象键提交发布；未配置容量配额的桶不再逐次维护用量计数；热分层和最新版状态直接收敛至 `object_versions`，并以显式事务 GC 事件替代热路径 DML 触发器。真实 Kubo 同步 pin 场景下，64 KiB PUT 从 23.97 提升至 **60.14 obj/s**（2.51×），P50 从 763.7 ms 降至 **260.3 ms**；4 MiB PUT 从 159.22 提升至 **197.43 MiB/s**（+24.0%）；STAT 提升至 **2,831.22 obj/s**（+14.1%）。
- **数据库开销对比（本地模拟 Kubo 配对实测）**：同窗口单桶 4 KiB 签名 PUT 配对基准（`8709a8c` → `d7b4437`，并发 8，512 次请求，Cargo 测试构建）中，单次成功 PUT 观测到的 SQL 条数在 SQLite 下降 **69.8%**（`52.96 → 16.01`，吞吐 `69.36 → 180.28 PUT/s`，2.60×），在 PostgreSQL 18.7 下降 **68.5%**（`53.98 → 17.01`，吞吐 `24.77 → 211.62 PUT/s`，8.54×）。接入真实 Kubo 同步 pin 后，大对象和读路径主要受 Kubo I/O 制约，本轮 4 MiB GET 与 256 KiB 混合负载低于此前独立会话中的 `34a1f3a` 测值。
- **小对象并发读恢复**：并发 16 的 64 KiB GET 已可稳定跑完，测得 **644.01 obj/s**（40.25 MiB/s，P50 16.1 ms），不再出现响应体等待卡死。

该历史版本的以下两项未取得有效吞吐结果：

- **列举 1,000 个对象（`--noprefix --max-keys 1000`）**：Warp 报告 39,298 次错误（0.00 obj/s）。
- **Multipart，4 × 5 MiB**：Warp 下载校验期待 5 MiB 分片（`5,242,880` 字节），实际收到完整 20 MiB 对象（`20,971,520` 字节），报告 499 次错误，不能代表分片上传吞吐。

### 跨存储对照

ipfS3 列使用 `0ecbb6f` 的新测值，单节点 MinIO（`RELEASE.2026-11-23`）和 RustFS（`1.0.7`）沿用 Warp 1.3.1 历史测值。倍数为 ipfS3 吞吐量除以各自的历史吞吐量。并发 8 的 LIST 把 1,000 个键分到 8 个前缀，每次请求匹配 125 个键。

![S3 性能基准对比：ipfS3 vs MinIO vs RustFS](docs/assets/benchmark-comparison.svg)

| 测试场景 | ipfS3 (PG18 + Kubo) | MinIO | RustFS | ipfS3 相对 MinIO / RustFS |
| --- | --- | --- | --- | --- |
| PUT 64 KiB（`C=16`） | 103.75 obj/s · 6.48 MiB/s（P50 149.8 ms） | 1,180.4 obj/s · 73.8 MiB/s（P50 12.6 ms） | 597.5 obj/s · 37.3 MiB/s（P50 25.6 ms） | 0.09× / 0.17× |
| GET 64 KiB（`C=16`） | 3,235.23 obj/s · 202.20 MiB/s（P50 4.9 ms） | 6,939.6 obj/s · 433.7 MiB/s（P50 2.0 ms） | 9,291.7 obj/s · 580.7 MiB/s（P50 1.6 ms） | 0.47× / 0.35× |
| PUT 4 MiB（`C=8`） | 85.23 obj/s · 340.93 MiB/s（P50 90.2 ms） | 94.7 obj/s · 378.7 MiB/s（P50 123.1 ms） | 59.4 obj/s · 237.7 MiB/s（P50 154.9 ms） | 0.90× / 1.43× |
| GET 4 MiB（`C=8`） | 189.65 obj/s · 758.59 MiB/s（P50 41.7 ms） | 701.3 obj/s · 2,805.4 MiB/s（P50 11.3 ms） | 208.7 obj/s · 834.8 MiB/s（P50 37.2 ms） | 0.27× / 0.91× |
| 分片下载（`4×5 MiB, C=8`） | 156.10 parts/s · 780.50 MiB/s（P50 51.1 ms） | 67.9 parts/s · 339.3 MiB/s（P50 66.2 ms） | 42.9 parts/s · 214.5 MiB/s（P50 113.1 ms） | 2.30× / 3.64× |
| Mixed 256 KiB（`45G/30S/15P/10D, C=16`） | 582.90 ops/s · 87.43 MiB/s | 2,183.2 ops/s · 327.5 MiB/s | 589.7 ops/s · 88.4 MiB/s | 0.27× / 0.99× |
| STAT 1K 对象（`C=16`） | 5,074.92 obj/s（P50 3.0 ms） | 9,116.6 obj/s（P50 1.5 ms） | 9,969.5 obj/s（P50 1.4 ms） | 0.56× / 0.51× |
| LIST 1K 对象（`C=8`） | 82,630.81 keys/s（P50 11.7 ms） | 32,655 keys/s（P50 29.8 ms） | 52,871 keys/s（P50 18.8 ms） | 2.53× / 1.56× |

开启 SSE-S3 后，并发 8 的 4 MiB PUT 达到 229.73 MiB/s，GET 达到 609.33 MiB/s。测试结束时网关 RSS 为 79.9 MiB，峰值为 89.2 MiB。

## 相关文档

- [完整配置参考](config.example.toml) — 带注释的完整 TOML 示例（重定向、限流、Pinning、生命周期、ZIP、导入）
- [本地策略与 Bucket ACL](docs/local-policies.md) — Bucket ACL、前缀/匿名策略、标签条件
- [临时会话凭证](docs/local-sessions.md) — 离线 STS 风格临时凭证
- [Bucket 容量配额](docs/bucket-quota.md) — 按 Bucket 限制逻辑存储容量
- [数据库与升级](docs/database-storage.md) — SQLite/PostgreSQL 配置与 Schema 迁移
- [目录 CID](docs/directory-cid.md) — 为已有 S3 前缀生成 UnixFS 目录 CID
- [文件管理](docs/file-management.md)与 [ZIP 分桶](docs/direct-zip.md) — 检索、批量复制和移动、将原包和解压结果存到不同桶
- [快照与迁移](docs/snapshots-and-migration.md) — 目录比较、恢复、增量同步、CAR 迁移和可选 IPNS 发布
- [对象恢复](docs/object-recovery.md) — 查询副本、按需修复和冷文件回热
- [远端 Pin 运维与恢复](docs/pinning-recovery.md) — 排查与恢复远端 Pin 任务
- [客户端兼容性](docs/client-compatibility.md) — AWS CLI、SDK 等客户端注意事项
- [静态 Pastebin](pastebin/README.md) — 浏览器端上传分享界面与 Cloudflare Pages 部署
- [路线图](ROADMAP.md) — 后续计划功能

## 本地开发

需要 Rust 1.92+（edition 2024）。

```bash
cargo check
cargo test --lib --test integration
cargo run   # 需要本地 Kubo 运行在 http://127.0.0.1:5001
```

更多 PostgreSQL、Docker 及端到端测试说明见 [测试指南](docs/testing.md)。

## 开源协议

Copyright (c) 2026 hugefiver. 基于 [AAAPL](LICENSE.md)（Anti American AI Public License）许可发布。
