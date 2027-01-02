# InfluxTailor

[English](README.md) | **简体中文**

单个 Go 命令行程序，面向时序数据的批处理。读取在线 InfluxDB OSS 2.x 桶、离线 TSM 快照或 Line Protocol（LP），在本地过滤和转换，输出 LP、Parquet 文件，或批量写入时序数据库和 Prometheus Remote Write 接口。不需要 Node 或本机 libflux；文件转换不需要数据库服务。不是实时同步器，也不能代替数据库备份。

## 用示例跑一遍

从项目根目录执行（Go 1.27.5 或更高版本；使用 GVM 时执行 `gvm use go1.27.5`）：

```sh
make build  # 等价于 go build -trimpath -o bin/influxtailor .
./bin/influxtailor --config examples/demo.yml --dry-run
./bin/influxtailor --config examples/demo.yml
diff -u examples/expected.lp demo.lp
```

`examples/sample.lp` 有三行。`examples/clean.js` 丢弃异常高温，把 23.5°C 转为 74.3°F，给保留的两行加上配置中的 region 标签。默认拒绝覆盖已有文件。再次运行可换输出名。`--dry-run` 执行完整读取、转换及行协议校验，不创建输出、不连接写入目标（在线源仍会查询），不能验证目标权限或可用性。

## InfluxDB OSS 2.x 直接读写

参考 `examples/influxdb2.yml`。修改源、目标的 `url`（基础地址，不含 `/api/v2`）、`org` 和 `bucket`。源和目标可在不同服务器；请提前建好目标桶。通过安全方式设置 `INFLUX_READ_TOKEN`、`INFLUX_WRITE_TOKEN`，分别授予读取源桶、写入目标桶的权限。`token_env` 指向**原始 Token**，程序自动添加 `Token ` 前缀。远程服务器请使用 HTTPS。

```sh
./bin/influxtailor --config examples/influxdb2.yml --dry-run
./bin/influxtailor --config examples/influxdb2.yml
```

- `influxdb2_source` 调用 `/api/v2/query`，使用各版共有的 Flux `from` 和 `range`，逐行读取带类型注解的 CSV。必须指定 `start` 和 `end`，单次查询含传输最长 30 分钟。大桶请按时间切分。每个字段值单独进入脚本，不要求磁盘访问。此模式 `files=0`。`--dry-run` 仍需配置完整的环境变量。
- `influxdb2_target` 使用 `/api/v2/write`，精度为纳秒。`compress` 和 `batch_size` 适用。防止意外写回完全相同的地址、组织和桶；地址别名和反向代理须自行核对。
- 可将源替换为 `data_path` 做离线 TSM 导入，也可把目标替换为 `output_path` 导出文件。在线读取不要求先导出 TSM。两种模式均迁移数据点，不迁移用户、权限、任务、仪表盘或保留策略。

### 2.x 兼容性范围

`scripts/influxdb2-versions.tsv` 记录 39 个测试版本、服务端 Git 提交及复现用镜像或归档。覆盖 2.0.0–2.0.9、2.1.0–2.1.1、2.2.0、2.3.0、2.4.0、2.5.0–2.5.1、2.6.0–2.6.1、2.7.0–2.7.12、2.8.0、2.9.0–2.9.1、2.10.0–2.10.3。测试逐版执行离线与在线两条同版本读写路径，不代表任意版本两两互迁、Cloud、预发布版或未来版本已验证。2.3.0 官方镜像报告 `2.3.0+SNAPSHOT.090f681737`，提交与 v2.3.0 标签一致。

## 自己的作业

不传 `--config` 时使用 `config.yml`（仓库中为路径占位模板）。可用 `go run ./scripts job.yml` 创建新模板。相对路径以**当前工作目录**为准。配置只接受一个 YAML 文档，未知键会报错。

```yaml
data_path: /snapshots/one-bucket
output_path: weather.lp.gz
compress: true
overwrite: false
measurements: [weather]
start: 2024-03-09T00:00:00Z
end: 2024-03-11T00:00:00Z
add_tags: {region: Shanghai}
script: examples/clean.js
```

来源选 `data_path`、`data_paths` 或 `influxdb2_source` 之一；目标选 `output_path`、`http_url`、`destination` 或 `influxdb2_target` 之一。执行顺序：测量名精确匹配 → 时间范围 `[start, end)` → 合并标签（同名覆盖）→ 脚本 → 校验 → 写入。省略过滤条件表示不限。时间建议 RFC3339 UTC。`compress` 默认 false；LP 文件开启时使用 gzip，建议使用 `.lp.gz`；Parquet 使用内部 Zstd。

- 输入可以是单个 `.tsm`、递归查找 `.tsm` 的目录，或单个 `.lp` / `.lp.gz`。不跟随符号链接。LP 必须每行一个点，显式纳秒时间戳，忽略空行和 `#` 注释。输出每行含换行符最多 8 MiB。
- TSM 基于 InfluxDB 1.8.10 的纯 Go TSM1 读取器，已用 InfluxDB OSS 2.x 系列实测。逐块校验 CRC、解码并应用对应的 tombstone 删除范围。**请使用同一个桶的一致、只读快照并保留 tombstone 文件**。不读 WAL、未刷新缓存、元数据或 InfluxDB 3 的 Parquet；不跨文件去重或合并。不要把整个多桶目录作为一个桶迁移。
- TSM 是按字段存储的，每个字段值独立进入脚本；同时间戳多个字段不会自动聚合。LP 输入则保留一行内的全部字段。因此示例 3 行写入数据库后，从 TSM 读取为 5 个字段值。脚本需要能处理缺少某个字段的情况。
- 本地输出使用同目录临时文件，成功后发布。默认使用硬链接防覆盖，需要文件系统支持；`overwrite: true` 时通过重命名替换。已有文件在读取或脚本失败时保持不变。输出请放在数据库目录外。

## 导出到 ClickHouse、TimescaleDB、IoTDB、Prometheus 和 Parquet

直接生成 Parquet 文件，无需数据库：

```yaml
data_path: examples/sample.lp
output_path: export.parquet
compress: true
```

文件名必须以 `.parquet` 结尾。`compress: true` 使用内部 Zstd。以下目标也可以直接接入 TSM 快照或在线 InfluxDB 2.x，不需要先导出 LP。这五项均为**输出**，不是新数据源。

| 目标 | 配置和准备 | 数据映射 |
|---|---|---|
| ClickHouse | [配置](examples/targets/clickhouse.yml) · [建表](examples/targets/clickhouse.sql)，`IT_AUTH` 为完整鉴权头 | HTTP JSONEachRow，可用 gzip |
| TimescaleDB | [配置](examples/targets/timescaledb.yml) · [建表](examples/targets/timescaledb.sql)，`IT_PG_DSN` 为 PostgreSQL 连接串 | 二进制 COPY，单写，支持断点；不使用 HTTP 重试与自适应 |
| Apache IoTDB | [配置](examples/targets/iotdb.yml)，开启 REST 服务并使用毫秒精度 | 树模型，标签编码到设备路径，不接受无符号整数 |
| Prometheus | [配置](examples/targets/prometheus.yml)，开启 `--web.enable-remote-write-receiver` | `measurement_field` 指标、标签和数值；按序单写，内置 Snappy |
| Parquet | [配置](examples/targets/parquet.yml) | 分行组写入、成功后原子发布 |

ClickHouse、TimescaleDB 和 Parquet 使用同一份长表结构，每个字段一行，保留整数纳秒和五种字段类型，空字符串、零、false 与 NULL 分开。IoTDB 和 Prometheus 默认拒绝未对齐毫秒的时间戳；显式设置 `destination.allow_precision_loss: true` 才允许向下取整。Prometheus 需保证跨批同序列时间递增。详见[目标限制和实测说明](docs/formats.md)。`make formats` 执行五项独立回查测试。

## 导出 LP 后导入其他数据库

导出任务使用 `output_path: export.lp`，再运行单独的导入任务。以已建好的 GreptimeDB 为例：

```yaml
data_path: export.lp
destination:
  type: greptimedb
  url: http://127.0.0.1:4000
  database: public
batch_size: 5000
```

[配置示例](examples/targets/)覆盖 InfluxDB 1.x、InfluxDB 3 Core、QuestDB、VictoriaMetrics、GreptimeDB、TDengine、CnosDB。填基础 URL，按需用 `destination.authorization_env` 指定存放完整鉴权头的环境变量。先跑 `--dry-run`。QuestDB 默认建表为微秒，VictoriaMetrics 为毫秒且只接收数值；默认拒绝精度不匹配，明确接受截断时才设置 `destination.allow_precision_loss: true`。TSM/Flux 同一时间戳的多个字段分行输出，目标库未必自动合并。详见[实测版本和限制](docs/targets.md)。`make targets` 用隔离容器写入并回查。

### 大批量任务

- `data_path: "-"` 从标准输入读未压缩 LP。多路径可改用 `data_paths: [/disk1/snapshot, /disk2/part.lp.gz]` 和 `read_workers: 2`。按配置顺序处理，目录内按词法顺序遍历。拒绝重复文件和硬链接别名。并发预读 LP、解压 gzip，或预热 TSM 文件头尾；不是同时解码多个完整 TSM 文件。快照须保持只读不变。
- `write_workers: 4` 允许同时发送四个 HTTP 批次。读写并发参数默认串行（0 或 1），上限均为 8。**并发写不保证批次到达顺序**，失败时会取消未完成的请求，但已发送的批次可能已落库。涉及覆盖顺序时保持单写。详见[性能实测和复现方法](docs/scaling.md)。

## 断点续传与失败恢复

参考 `examples/recover.yml` 和[恢复语义与故障测试](docs/recovery.md)。不可变的 LP、LP.gz、TSM 文件或快照可配置 `checkpoint_path: import-progress.json`，仅用于没有脚本的 HTTP 或 TimescaleDB COPY 导入。发生故障后先检查目标库，再用同一配置重跑。已完成的任务不会重复提交。普通 LP 按字节定位，gzip 从当前文件开头解压到断点，TSM 定位到键、块和样本。不要更换租户或修改快照。`--dry-run` 始终从头检查，不修改断点。

`max_retries: 3` 允许每批最多额外尝试三次；`adaptive: true` 在 `write_workers` 和 `batch_size` 上限内调节并发和批量。默认不开启。**断点和重试不能保证恰好一次**：应答丢失或同一并发窗口部分失败会导致重发，仅用于可接受重复写入的目标。在线查询、标准输入和有状态脚本请先导出到文件。`--runtime-stats` 每分钟及退出时报告堆内存、GC 和 HTTP 连接复用。

## 写入 HTTP

用 `http_url` **替代** `output_path`。例如 InfluxDB 2：

```yaml
data_path: examples/sample.lp
http_url: https://influx.example.org/api/v2/write?org=lab&bucket=target&precision=ns
authorization_env: INFLUX_AUTH
batch_size: 5000
compress: true
```

`authorization_env` 指定环境变量名，其值是完整 Authorization 头（例如 `Token <token>`），不要把凭据放进 URL 或仓库。使用 HTTPS，明文 HTTP 仅建议本机测试。其他接口需要自行提供正确写入 URL，并确认类型、纳秒精度和 gzip 支持。

每批最多 `batch_size` 行（默认 5000）及 8 MiB 未压缩数据；请求超时 30 秒，不跟随重定向，仅 2xx 算接收。默认失败即停止，不自动重试；无跨批事务。已接收的批次不会回滚；超时、部分写入等情形需回查目标后决定是否重跑。

退出码 0 表示完成。stderr 汇总 `files`（已完整处理文件）、`read`（进入管道）、`filtered`（规则或脚本丢弃）、`prepared`（已通过校验，不等于写入成功）、`http_accepted`（HTTP 确认的 LP 行数），TimescaleDB 另有 `copy_accepted`（COPY 确认的 LP 行数，不是展开后的字段行数）。解析错误可能包含数据内容，请保护日志。

## 自定义转换

只加载可信脚本，一个作业复用一个运行时，串行执行。两种脚本二选一；不设置时直接传递。脚本调用有 1 秒超时保护，但不是完整的资源隔离环境。

**JavaScript** 用 goja 执行同步 `function transform(p)`，返回修改后的点或 `null` 丢弃。`p.measurement` 为字符串，`p.tags` 为字符串字典，`p.fields` 为字段字典，`p.timestamp` 为纳秒 BigInt。整数字段用 BigInt（如 `p.fields.count += 1n`），原同名无符号字段保留 uint64，其余 BigInt 为 int64。JS Number 输出为浮点数。布尔和字符串直接保留。不提供 Node API。参考 `examples/clean.js`。

**WebAssembly** 使用 wazero，无 WASI 或宿主导入，线性内存上限 64 MiB。导出 `memory`、`alloc(i32 length) -> i32 offset` 和 `transform(i32 offset, i32 length) -> i64`。输入是一行不带换行的 LP，结果高 32 位为地址、低 32 位为长度，返回 0 表示丢弃。插件自行复用缓冲区。配置 `script: examples/wasm/filter.wasm` 只保留 weather。随附 C 源码，重建命令：

```sh
zig cc -target wasm32-freestanding -Os -nostdlib -Wl,--no-entry -Wl,--export-memory -Wl,--strip-all examples/wasm/filter.c -o examples/wasm/filter.wasm
```

## 验证

- `make test`：vet、竞态检测和测试，含真实 TSM 编解码、删除范围、损坏块、类型、gzip、JS/WASM、HTTP 失败和文件保护。
- `make integration`：需要本机 Docker、Bash、curl、OpenSSL、Python 3。启动隔离的 `influxdb:2.7-alpine`，仅映射本机随机端口；写入示例并复制生成的 TSM，分别从 TSM 和在线源读取，使用 JS 清洗，分两批 gzip 写入两个新桶，再通过 Flux 查询逐条比对。退出时清理容器和临时文件。
- `make matrix`：逐个测试上述 39 个服务端版本，核对实际版本和 Git 提交。可用 `VERSION=2.0.0 make matrix` 单测。需网络、磁盘空间、Docker 的 Linux amd64 和 arm64 运行能力。早期版本用 Quay，2.7.2、2.10.0、2.10.2 使用固定 SHA256 的 InfluxData 归档，其余用 Docker Hub。
- `make bench`：测试 LP/TSM 导出、时间筛选、标签修改、删除范围、脚本、gzip、本机 HTTP 和 Flux CSV 解析。详见[性能数据与复测方法](docs/performance.md)，包括 TSM 并行导出额外占用的内存。HTTP 基准不包含数据库实际写入。
