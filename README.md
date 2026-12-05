# dataflow

一个说 MySQL 协议的数据网关。客户端（`mysql` 命令行、各语言 MySQL 驱动）用普通 MySQL 连接即可，但服务端支持的 SQL 是**自定义**的：语句沿用 MySQL 的写法，语义与真正的 MySQL 不完全相同。**新增或修改任何自定义 SQL，都必须同步更新本文档。**

## 启动

```bash
go run .
```

- 配置文件 `config.yaml`（工作目录下），目前只有 `port`，读取失败或端口无效时使用默认端口 3206。
- 元数据存放在工作目录的 `meta.db`（SQLite），首次启动自动初始化。
- 默认账号：`root` / `root`，host 为 `localhost`，拥有全部权限。**请首次登录后立即修改密码。**

```bash
mysql -h 127.0.0.1 -P 3206 -u root -proot
```

## 支持的 SQL

下面列出的是网关自己处理的语句（会话选库、库/账号管理、变量、以及未选库时的无 `FROM` 表达式 `SELECT` 等）。已选库时，无 `FROM` 的 `SELECT` 与其它非网关语句会转发给后端，见 [转发](#转发)。除特别说明外，语句末尾的 `;` 可有可无，关键字不区分大小写，名称可用反引号引用。

**所有语句都支持注释**：`/* ... */`、`--`（`--` 后需要有空白或换行）、`#`、`//` 四种写法，可以出现在语句的任意位置（包括 `USE name <语句>` 的前面、中间与末尾），注释不影响结果。`USE name` 之后只有注释或 `;` 时，等同于 `USE name`。转发给 mysql / doris / clickhouse / risingwave 的语句在发送前去掉注释（注释处替换为一个空格，字符串中的注释符号不受影响），因此远端收到的语句不含注释，`/*! ... */` 也不会被执行；mongo、es 的语句只使用解析后的结构，不转发原文。例外是 redis / kafka / rabbitmq / s3：命令没有注释语法，`#` 等字符可能是参数的一部分，因此按空白与引号切分参数，不去除注释。

### 外部数据库连接

`CREATE DATABASE` / `DROP DATABASE` 管理的是**到外部数据库的连接**，不是 MySQL 语义的建库、删库。连接保存在服务内存中供后续业务使用，同时记录在 `meta.db` 的 `databases` 表里，服务重启后自动读出并重新连接。

```sql
CREATE DATABASE [IF NOT EXISTS] db WITH (
    type     = 'mysql',
    host     = '127.0.0.1',
    port     = 3306,
    user     = 'root',
    password = '123456',
    database = 'shop'
);

-- Apache Doris（MySQL 协议），默认端口 9030
CREATE DATABASE doris WITH (
    type = 'doris', host = '127.0.0.1', port = 9030, user = 'root', password = '', database = 'test'
);

-- ClickHouse（原生协议），默认端口 9000
CREATE DATABASE ch WITH (
    type = 'clickhouse', host = '127.0.0.1', port = 9000, user = 'root', password = '', database = 'default'
);

-- RisingWave（PostgreSQL 协议），默认端口 4566
CREATE DATABASE rw WITH (
    type = 'risingwave', host = '127.0.0.1', port = 4566, user = 'root', password = '', database = 'dev'
);

-- Kafka（SASL PLAIN）；host 可写多个 broker，逗号分隔，每项可带 :port
CREATE DATABASE kafka WITH (
    type = 'kafka', host = '203.0.113.10:9092,203.0.113.10:9094', user = 'root', password = 'your-kafka-password'
);

-- Kafka broker 通告内网主机名时，用 host_from -> host_to 换成可达地址（与 redis_cluster 相同）
CREATE DATABASE kafka_ext WITH (
    type = 'kafka', host = '203.0.113.10:9092', host_from = 'kafka', host_to = '203.0.113.10'
);

-- RabbitMQ（AMQP）；host 可写多个节点（逗号分隔，可带 :port），每次拨号随机顺序 failover；database 为 vhost，默认 /
-- QUEUES / EXCHANGES / SHOW TABLES / SHOW EXCHANGES 走 Management API（management_port 默认 15672，取 host 第一项的主机）
CREATE DATABASE rmq WITH (
    type = 'rabbitmq',
    host = '127.0.0.1:5672,127.0.0.1:5673,127.0.0.1:5674',
    user = 'root', password = 'your-rabbitmq-password'
);

-- RabbitMQ 节点通告内网主机名时，用 host_from -> host_to 换成可达地址（AMQP 与 Management HTTP 均替换）
CREATE DATABASE rmq_ext WITH (
    type = 'rabbitmq', host = 'rabbitmq:5672', user = 'root', password = 'your-rabbitmq-password',
    host_from = 'rabbitmq', host_to = '203.0.113.10'
);

-- AWS S3（默认端点）；user/password 为 Access Key / Secret Key
CREATE DATABASE s3 WITH (
    type = 's3', user = 'AKIA...', password = 'your-secret-key', region = 'ap-northeast-1'
);

-- S3 兼容（MinIO 等）：填 host/port，默认 path-style
CREATE DATABASE minio WITH (
    type = 's3', host = '127.0.0.1', port = 9100, user = 'root', password = 'your-minio-password', region = 'us-east-1'
);

-- redis 集群，节点返回内网 IP 时用 host_from -> host_to 换成外网 IP
CREATE DATABASE redis WITH (
    type = 'redis_cluster', host = '203.0.113.10', port = 7001, password = 'your-redis-password',
    host_from = '172.16.0.10', host_to = '203.0.113.10'
);

-- Elasticsearch，开启了安全认证时带 user / password；https 由 tls='on' 决定
CREATE DATABASE es WITH (
    type = 'elasticsearch', host = '127.0.0.1', port = 9200, user = 'elastic', password = 'your-es-password', tls = 'on'
);

-- 任意类型可开启 TLS；需要自定义 CA / 客户端证书时一并写在 WITH 里
CREATE DATABASE secure_mysql WITH (
    type = 'mysql', host = 'db.example.com', port = 3306, user = 'root', password = 'secret', database = 'shop',
    tls = 'on', tls_ca = '/etc/certs/ca.pem', tls_server_name = 'db.example.com'
);

-- MongoDB 副本集（mongo）：host 自带端口，可写多个节点逗号分隔；database 是 mongo 中的库名
-- 副本集通告 Docker 内网主机名时，用 host_from -> host_to 换成可达地址（与 redis_cluster 相同）
CREATE DATABASE mg WITH (
    type = 'mongo', host = '127.0.0.1:27017', user = 'app', password = 'your-mongo-password',
    database = 'shop', replica_set = 'rs0', host_from = 'mongodb', host_to = '127.0.0.1'
);

-- MongoDB 分片集群（mongo_shared）：连接 mongos；通告内网主机名时同样可用 host_from / host_to
CREATE DATABASE mgs WITH (
    type = 'mongo_shared', host = '10.0.0.4:27017,10.0.0.5:27017', user = 'app', password = 'your-mongo-password',
    database = 'shop', host_from = 'mongos', host_to = '10.0.0.4'
);

DROP DATABASE [IF EXISTS] db;

SHOW CREATE DATABASE db;
```

### CDC（变更捕获）

将源库变更持续写入 Kafka topic。定义保存在 `meta.db` 的 `cdcs` 表，服务重启后自动恢复 `running` 任务。

```sql
-- name：CDC 任务名；mysql / kafka 为逻辑库名（CREATE DATABASE 创建的连接）
CREATE CDC name FROM mysql TO kafka topic;
CREATE CDC name FROM mysql TO kafka topic WITH (key = '{table}_{.id}');

SHOW CDC;
SHOW CDC LIKE 'job%';
SHOW CDCS LIKE 'job%';   -- 同 SHOW CDC

PAUSE CDC name;
RESUME CDC name;
DROP CDC name;
```

- **始终由网关处理**（与 `CREATE DATABASE` 相同），不依赖会话 `USE`。`CREATE`/`DROP`/`PAUSE`/`RESUME` 需要 `ADMIN`；`SHOW CDC` 需要 `READ`。
- **SHOW CDC|CDCS [LIKE 'pattern']**：列出 CDC（列：`Name`/`Source`/`Destination`/`Topic`/`Key`/`Status`/`Active`/`Checkpoint`）。`LIKE` 按任务名过滤（写法同 `SHOW DATABASES LIKE`）；`Active` 表示后台 worker 是否在跑（`yes`/`no`）。
- **源库** `FROM`：逻辑库类型须为 `mysql`、`mongo` 或 `mongo_shared`。
  - `mysql`：复制 ROW 格式 binlog（从当前位点起，不含历史全量）；**只同步该逻辑库 `database` 选项指定的库**，其它库变更忽略；账号需具备复制权限。
  - `mongo` / `mongo_shared`：对该逻辑库 `database` 选项对应库开 change stream（从当前起订）；**只同步该库**，其它库变更忽略；跳过 `system.*` 集合。
- **目标库** `TO`：逻辑库类型须为 `kafka`；`topic` 必须已存在，否则返回 1146（不自动建 topic）。
- **key**（可选，`WITH (key = '...')`）：Kafka 消息 key 模板；省略则无 key。占位符：`{table}` 表/集合名，`{.field}` / `{.a.b}` 取行字段（优先 `a`，否则 `b`），例如 `'{table}_{.id}'` → `test_1`。
- **消息**：JSON 短字段：`o`（`c`/`u`/`d`）、`t`（表/集合）、`s`（时间戳 ms）、`b`（before）、`a`（after）。
- **PAUSE** 停止拉取并保留位点；**RESUME** 从位点继续；**DROP** 停任务并删定义。
- **停机**：`PAUSE`/`DROP`/进程退出时先优雅排空——写完当前事件并 flush Kafka，再落位点（超时 30s 后硬取消）；位点不超前于已确认写入，避免丢消息（重启可能重复，at-least-once）。
- 源或目标逻辑库被 CDC 引用时，禁止 `DROP DATABASE`（先 `DROP CDC`）。

支持的类型（`type`）与选项，没列出的选项会被拒绝（返回 1105）：

| type | 说明 | 必填 | 可选（默认值） | 业务代码获取 |
| --- | --- | --- | --- | --- |
| `mysql` | MySQL | `host`、`user`、`database` | `port`（3306）、`password`，以及下表的数值选项与 TLS 选项 | `GetDatabase(name).SQL`（`*sql.DB`） |
| `doris` | Apache Doris（MySQL 协议） | `host`、`user`、`database` | `port`（9030）、`password`，以及下表的数值选项与 TLS 选项 | `GetDatabase(name).SQL`（`*sql.DB`，与 mysql 相同驱动） |
| `clickhouse` | ClickHouse（原生协议） | `host`、`user`、`database` | `port`（9000）、`password`，以及下表的数值选项与 TLS 选项 | `GetDatabase(name).SQL`（`*sql.DB`，经 `clickhouse-go`） |
| `risingwave` | RisingWave（PostgreSQL 协议） | `host`、`user`、`database` | `port`（4566）、`password`，以及下表的数值选项与 TLS 选项 | `GetDatabase(name).SQL`（`*sql.DB`，经 `pgx`） |
| `kafka` | Kafka | `host` | `port`（9092；`host` 项已带端口时忽略）、`user`、`password`（有 `password` 时必须同时指定 `user`；指定 `user` 时启用 SASL PLAIN）、`host_from`、`host_to`，以及下表的数值选项与 TLS 选项 | `GetDatabase(name).Kafka`（`*app.KafkaClient`） |
| `rabbitmq` | RabbitMQ | `host`、`user` | `port`（5672；`host` 项已带端口时忽略）、`password`、`database`（vhost，默认 `/`）、`host_from`、`host_to`，以及下表的数值选项与 TLS 选项（`tls='on'` 时 AMQP 用 `amqps`，Management 用 `https`）。`host` 可逗号分隔多个节点（可带 `:port`），每次拨号随机顺序尝试直至成功 | `GetDatabase(name).Rabbit`（`*app.RabbitClient`） |
| `s3` | AWS S3 / S3 兼容（MinIO 等） | `user`、`password`、`region` | `host`、`port`（有 `host` 时默认 443；无 `host` 时用 AWS 默认端点）、`path_style`（`on`/`off`；有 `host` 时默认 `on`，否则默认 `off`），以及下表的数值选项与 TLS 选项（`tls='on'` 时用 https） | `GetDatabase(name).S3`（`*app.S3Client`） |
| `redis` | Redis 单机 | `host` | `port`（6379）、`user`、`password`、`database`（库序号，非负整数，默认 0），以及下表的数值选项与 TLS 选项 | `GetDatabase(name).Redis`（`redis.UniversalClient`，`redis` 实际是 `*redis.Client`） |
| `redis_cluster` | Redis Cluster | `host` | `port`（6379）、`user`、`password`、`host_from`、`host_to`，以及下表的数值选项与 TLS 选项 | `GetDatabase(name).Redis`（`redis.UniversalClient`，`redis_cluster` 实际是 `*redis.ClusterClient`） |
| `elasticsearch` | Elasticsearch | `host` | `port`（9200）、`user`、`password`（必须同时指定 `user`），以及下表的数值选项与 TLS 选项（`tls='on'` 时用 https，否则 http） | `GetDatabase(name).ES`（`*app.ESClient`，见下文） |
| `mongo` | MongoDB 副本集 | `host`、`database` | `user`、`password`（必须同时指定 `user`）、`replica_set`（副本集名称）、`auth_source`（认证库，默认 `admin`）、`read_preference`（`primary`（默认）、`primaryPreferred`、`secondary`、`secondaryPreferred`、`nearest`，不区分大小写）、`host_from`、`host_to`，以及下表的数值选项与 TLS 选项 | `GetDatabase(name).Mongo`（`*mongo.Client`，`go.mongodb.org/mongo-driver/v2`），库名为 `GetDatabase(name).Schema` |
| `mongo_shared` | MongoDB 分片集群 | `host`、`database` | 同 `mongo`，但没有 `replica_set` | 同 `mongo` |

TLS 选项（所有 type 共用，创建时选择是否开启；路径为服务端本地文件）：

| 选项 | 说明 |
| --- | --- |
| `tls` | `on` / `off`（也接受 `true`/`false`/`1`/`0`），默认 `off`。`elasticsearch` 开启后使用 `https`，关闭时使用 `http` |
| `tls_ca` | CA 证书 PEM 文件路径，用于校验服务端证书 |
| `tls_cert` / `tls_key` | 客户端证书与私钥 PEM 路径，**必须成对** |
| `tls_insecure` | `true` / `false`，跳过证书校验（仅测试环境） |
| `tls_server_name` | TLS 握手用的 ServerName（SNI / 主机名校验）；未指定时非 mongo 类型默认用 `host` |

`tls_ca` / `tls_cert` / `tls_key` / `tls_insecure` / `tls_server_name` 仅在 TLS 启用时可用，否则返回 1105。

数值选项（超时、连接池等）都是整数，时间单位为秒。未指定时使用括号中的默认值，取值超出范围返回 1105：

| 选项 | mysql / doris | clickhouse | risingwave | kafka | rabbitmq | s3 | redis / redis_cluster | elasticsearch | mongo / mongo_shared | 说明 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `connect_timeout` | 5（1–300） | 5（1–300） | 5（1–300） | 5（1–300） | 5（1–300） | 5（1–300） | 5（1–300） | 5（1–300） | 5（1–300） | 建立连接的超时（es 含 TLS 握手），也用于创建时的 ping。mongo 中同时是选择节点的超时 |
| `read_timeout` | 30（1–3600） | 30（1–3600） | — | — | — | 30（1–3600） | 3（1–300） | 30（1–3600） | — | 读超时。elasticsearch / s3 为单个请求总超时。risingwave / kafka / rabbitmq 的单次操作超时由转发 context（30 秒）控制 |
| `write_timeout` | 30（1–3600） | — | — | — | — | — | 3（1–300） | — | — | 写超时 |
| `max_open_conns` | 100（1–1000） | 100（1–1000） | 100（1–1000） | — | — | — | — | — | — | 连接池最大连接数 |
| `max_idle_conns` | 50（0–1000） | 50（0–1000） | 50（0–1000） | — | — | 50（1–1000） | — | 50（1–1000） | — | 连接池最大空闲连接数 |
| `conn_max_lifetime` | 1800（0–86400） | 1800（0–86400） | 1800（0–86400） | — | — | — | — | — | — | 连接最长存活时间，0 表示不限 |
| `conn_max_idle_time` | 300（0–86400） | 300（0–86400） | 300（0–86400） | 300（0–86400） | 300（0–86400） | 300（0–86400） | 300（1–86400） | 300（0–86400） | 300（0–86400） | 连接最长空闲时间，0 表示不限（redis 不接受 0）。kafka 为 Transport 空闲断开时间；rabbitmq / s3 为 HTTP Transport 空闲断开时间 |
| `pool_size` | — | — | — | — | — | — | 100（1–1000） | — | 100（1–1000） | 连接池大小。redis_cluster 下每个主节点各有这么多连接，mongo 下每个节点各有这么多连接 |
| `min_idle_conns` | — | — | — | — | — | — | 10（0–1000） | — | 0（0–1000） | 连接池保持的最少空闲连接数 |
| `max_retries` | — | — | — | — | — | — | 3（0–10） | — | — | 网络错误时的重试次数，0 表示不重试 |
| `management_port` | — | — | — | — | 15672（1–65535） | — | — | — | — | RabbitMQ Management HTTP 端口，供 `QUEUES` / `EXCHANGES` / `SHOW TABLES` / `SHOW EXCHANGES` 使用 |

- 数值选项未指定时不保存，也不出现在 `create_sql` 中，而是在连接时取当前版本的默认值。因此升级后，未指定这些选项的已有连接会在下次启动时使用新默认值（如 mysql 的 `max_open_conns` 从不限变为 100）。需要固定某个值时，建连时显式指定即可。
- `elasticsearch` 创建时请求 `GET /` 验证连通与认证（需返回 200），所以认证失败、TLS 与服务端不符都会创建失败。`user` 非空时使用 Basic 认证；`tls='on'` 时用 https（可用 `tls_ca` / `tls_insecure` 等），否则 http；不使用环境变量中的代理。`USE es` 之后可以用 SQL 查询，见 [转发](#转发)。业务代码用 `GetDatabase(name).ES.Do(ctx, method, path, body)` 发请求（`path` 以 `/` 开头，调用方关闭响应体）。
- `doris` 创建时 ping 验证连通与认证（MySQL 协议；默认不使用 TLS，`tls='on'` 时启用），选项、驱动与转发行为与 `mysql` 相同（默认端口 9030）。`database` 是 Doris 中的库名，转发的语句都在这个库里执行。
- `clickhouse` 创建时 ping 验证连通与认证（ClickHouse 原生协议，经 `clickhouse-go`；默认不使用 TLS，`tls='on'` 时启用），认证失败或节点不可达都会创建失败。`database` 是 ClickHouse 中的库名（默认常见为 `default`），转发的语句都在这个库里执行，网关库名与 CH 库名可以不同。`USE name` 之后用 ClickHouse SQL，网关检查权限后**原样转发**（不做 SQL 翻译）；不支持显式事务（返回 1064），见 [转发](#转发)。
- `kafka` 创建时拨号首个 broker 并拉取元数据验证连通与认证（`segmentio/kafka-go`；默认不使用 TLS，`tls='on'` 时启用）。`host` 可写多个 broker，逗号分隔，每项可以是 `host` 或 `host:port`（无端口时用 `port`，默认 9092）。指定 `user` 时启用 SASL PLAIN（`password` 可为空；有 `password` 时必须同时指定 `user`）。broker 通告的地址（集群元数据中的主机名）外网解析不了时，用 `host_from` / `host_to` 在拨号时替换主机（精确匹配，端口不变，两者必须成对出现；与 `redis_cluster` 相同，元数据、消费与生产的连接都会替换，种子地址同样生效）。`USE name` 之后可用原生命令（`TOPICS` / `PRODUCE` / `PEEK`）或 SQL（`CREATE` / `DROP` / `ALTER TOPIC|TABLE`、`INSERT`、`SELECT`、`CONSUME n FROM topic.group [COMMIT]`），见 [转发](#转发)。业务代码用 `GetDatabase(name).Kafka`（`*app.KafkaClient`）。
- `rabbitmq` 创建时建立 AMQP 连接并打开 channel 验证连通与认证（`amqp091-go`；默认不使用 TLS，`tls='on'` 时用 `amqps` / Management `https`）。`host` 可写多个节点（逗号分隔，每项可带 `:port`；无端口时用 `port` 选项，默认 5672），每次拨号随机打乱顺序再依次尝试直至成功。`database` 是 vhost（默认 `/`）。节点地址（含 Docker 内网主机名）外网解析不了时，用 `host_from` / `host_to` 在拨号时替换主机（精确匹配，端口不变，两者必须成对出现；AMQP 与 Management HTTP 均替换）。`QUEUES` / `EXCHANGES` / `SHOW TABLES` / `SHOW EXCHANGES` 经 Management HTTP API（`management_port` 默认 15672，主机取 `host` 第一项，需启用 management 插件；集群内任一节点的 Management 均可看到全部队列与交换机）。`USE name` 之后可用原生命令（`QUEUES` / `EXCHANGES` / `PUBLISH` / `CONSUME` / `DELETE`）或 SQL（`CREATE` / `DROP EXCHANGE`、`CREATE` / `DROP` / `ALTER QUEUE|TABLE`、`INSERT`、`SELECT`），见 [转发](#转发)。业务代码用 `GetDatabase(name).Rabbit`（`*app.RabbitClient`）。
- `s3` 创建时用静态凭证列出 bucket 验证连通与认证（`aws-sdk-go-v2`；默认不使用 TLS，`tls='on'` 时用 https）。`region` 必填。不填 `host` 时走 AWS 默认端点；填写 `host`（及可选 `port`）时连 S3 兼容服务（如 MinIO），默认 path-style（可用 `path_style` 覆盖）。`USE name` 之后用原生命令（`BUCKETS` / `LS` / `GET` / `PUT` / `RM`），见 [转发](#转发)。业务代码用 `GetDatabase(name).S3`（`*app.S3Client`）。
- `risingwave` 创建时 ping 验证连通与认证（PostgreSQL 协议；默认不使用 TLS，`tls='on'` 时启用），认证失败或节点不可达都会创建失败。`database` 是 RisingWave 中的库名（默认常见为 `dev`），转发的语句都在这个库里执行，网关库名与 RW 库名可以不同。`USE name` 之后用 PostgreSQL 语法的 SQL，网关检查权限后**原样转发**（不做 SQL 翻译），见 [转发](#转发)。
- `mongo`、`mongo_shared` 创建时 ping 验证连通与认证（`user` 非空时用 SCRAM 认证，认证库为 `auth_source`），所以认证失败、节点不可达都会创建失败。`host` 自带端口（如 `'10.0.0.1:27017'`），可以写多个节点，逗号分隔；没有写端口的节点默认 `27017`（IPv6 写作 `[::1]:27017`）。不支持单独的 `port` 选项。`mongo` 填副本集的成员（驱动会发现其余成员，`replica_set` 指定副本集名称，建议填写），`mongo_shared` 填 mongos 路由节点。`read_preference` 决定读取的节点，默认 `primary`。`database` 是 mongo 中的库名，转发的语句都在这个库里执行，网关库名与 mongo 的库名可以不同。默认不使用 TLS（`tls='on'` 时启用），连接池大小是每个节点各自的。副本集/分片通告的节点地址可能是 Docker 内网主机名（如 `mongodb`），外网解析不了，此时与 `redis_cluster` 一样用 `host_from` / `host_to` 在拨号时替换主机名（精确匹配，端口不变）。`USE name` 之后可以用 SQL 查询，也可以发 `db.adminCommand` / `db.runCommand` / `db.<collection>.find` 等 shell 原生命令，见 [转发](#转发)。业务代码用 `GetDatabase(name).Mongo.Database(GetDatabase(name).Schema)` 取得 `*mongo.Database`。
- `host` 是主机名或 IP（mongo / kafka / rabbitmq 可为 `host:port`；kafka / rabbitmq 还可逗号分隔多个节点），`database` 是外部数据库中的库名（kafka / s3 不使用；rabbitmq 为 vhost，默认 `/`）；`type` 对所有类型必填，不区分大小写。
- `redis_cluster` 的 `host:port` 是种子节点，其余节点由集群返回。集群返回的节点地址可能是内网 IP，外网连不上，此时用 `host_from` / `host_to` 把节点地址里的主机部分（精确匹配，端口不变）换成外网地址。两者**必须成对出现**，都不填就不替换；只填一个返回 1105。创建时会 ping 所有主节点，所以替换后的地址不可达会直接报错。`mongo` / `mongo_shared` / `kafka` / `rabbitmq` 的 `host_from` / `host_to` 语义相同。
- 业务代码通过 `app.GetDatabase(name)` 取得 `*app.Database`（不存在返回 `nil`），用它的 `Type` 判断类型，再用对应字段：`mysql` / `doris` / `clickhouse` / `risingwave` 用 `SQL`，`kafka` 用 `Kafka`，`rabbitmq` 用 `Rabbit`，`s3` 用 `S3`，`redis` / `redis_cluster` 用 `Redis`，`elasticsearch` 用 `ES`，`mongo` / `mongo_shared` 用 `Mongo`，其余字段为 `nil`。

- `db` 是连接的名称，不区分大小写，保存时统一转为小写，不能重复。
- 创建时会真正连接并 ping（超时 5 秒），失败则返回错误，不保存记录。
- 名称已存在返回 1007；`DROP` 不存在的名称返回 1008；加 `IF NOT EXISTS` / `IF EXISTS` 时这两种情况视为成功。
- 选项不能重复。
- `DROP DATABASE` 会关闭连接并删除记录。
- 需要 `ADMIN` 权限。
- 服务重启时，某个外部库暂时连不上只记录警告，不阻止启动；它恢复后连接池自动重连。
- 密码加密保存：`password` 用 AES-256-GCM 加密后存入 `databases.password`（密文绑定连接名），密钥是工作目录下的 `meta.key`（首次启动自动生成，权限 0600，已加入 `.gitignore`）。**`meta.key` 必须与 `meta.db` 一起备份**，丢失后已保存的密码无法解密，该连接无法恢复（可 `DROP` 后重建）。
- 创建语句记录在 `databases.create_sql`：由服务按规范格式重新生成（不是客户端原文），`password` 固定显示为 `''`（空字符串），为空的 `user`、`database` 省略，类型专属选项（如 `host_from`、`max_open_conns`，仅列出显式指定的）按名称排在最后。
- 类型专属选项以 JSON 存在 `databases.options` 列，新增类型不需要改表结构；旧库启动时自动补这一列。
- `SHOW CREATE DATABASE|SCHEMA db` 返回两列 `Database`、`Create Database`，内容即保存的 `create_sql`（不存在返回 1049）。需要 `READ`。
- 旧版本写入的明文记录（`create_sql` 为空）会在下次启动时自动加密并补上 `create_sql`。
- 审计日志会对 `password` 之后的字符串字面量打码。

### 用户与权限

账号标识为 `user@host`，省略 host 时为 `localhost`（匹配所有回环地址），host 中 `%` 为通配符。

```sql
CREATE USER user[@host] IDENTIFIED [WITH plugin] BY 'password';
ALTER USER user[@host] IDENTIFIED [WITH plugin] BY 'password';
SET PASSWORD [FOR user[@host]] = 'password';
DROP USER user[@host];

GRANT  privs ON *.* TO   user[@host];
REVOKE privs ON *.* FROM user[@host];
SHOW GRANTS [FOR user[@host]];
```

- 权限只有三种，且都是全局的（只支持 `ON *.*`）：
  - `ADMIN`：管理权限，隐含读写；
  - `READ`（同义词 `SELECT`）；
  - `WRITE`（同义词 `INSERT`、`UPDATE`、`DELETE`）；
  - `ALL [PRIVILEGES]` 等于以上全部。
- 新建账号没有任何权限。
- `CREATE USER`、`DROP USER`、`GRANT`、`REVOKE` 需要 `ADMIN`；任何账号都可以修改自己的密码，修改他人的密码需要 `ADMIN`；`SHOW GRANTS FOR` 查看他人需要 `ADMIN`。
- 权限实时读取，`GRANT` / `REVOKE` / `DROP USER` 对已有连接立即生效。
- `plugin` 会被忽略，密码使用 bcrypt 存储（最长 72 字节）。

### 变量

```sql
SELECT @@version, @@global.audit_log, @@session.sql_mode;
SHOW [GLOBAL | SESSION] VARIABLES [LIKE 'pattern'];
SET [SESSION] name = value [, ...];
SET GLOBAL name = value [, ...];
SET NAMES charset [COLLATE collation];
```

- 变量存放在 `meta.db` 的 `variables` 表，`SET GLOBAL` 需要 `ADMIN`；一条 `SET` 中的多个赋值要么全部生效，要么全部不生效。
- 只读变量：`version`、`version_comment`、`lower_case_table_names`、`lower_case_file_system`。
- `audit_log`（0 或 1）只能通过 `SET GLOBAL` 修改，控制是否记录执行的 SQL。
- `max_query_limit`（默认 10000，≥ 1）与 `max_query_offset`（默认 1000000，≥ 0）控制转发 SQL 的拦截阈值，`max_redis_count`（默认 1000，≥ 1）控制 redis 命令一次返回的元素数上限，见 [转发](#转发)。只能通过 `SET GLOBAL` 修改，值必须是整数，否则返回 1231。这些值缓存在内存中，转发时不读 `meta.db`，修改后立即生效，重启时从 `meta.db` 恢复；缺失或无效时使用默认值。已有的 `meta.db` 启动时会自动补上这些变量。

### 其他

| 语句 | 说明 |
| --- | --- |
| `SELECT expr [AS alias], ...` | 未选库时由网关计算：不带 `FROM` 的查询，每列是一个表达式（见下文），可带 `LIMIT`。已选库（会话 `USE` 或 `USE name SELECT ...`）时转发给后端；**例外**：`SELECT DATABASE()` / `SELECT SCHEMA()`（可带别名与 `LIMIT`）**一律由网关执行**，返回会话逻辑库名。带 `FROM` 的转发 `SELECT` 须带 `LIMIT`，无 `FROM` 不强制。需要 `READ` |
| `SHOW DATABASES` | 列出所有外部连接的名称（`Database` 列），按名称排序，数据来自 `meta.db` 的 `databases` 表。需要 `READ` |
| `USE name` | 修改会话的当前库名，`DATABASE()` 会返回它。不校验是否存在，转发时若库不存在返回 1049 |
| `USE name <语句>` | 只对这一条语句生效：优先于会话 `USE`，语句转发给 `name` 指定的库，不改变会话的当前库，见 [转发](#转发)。`CREATE`/`DROP DATABASE`、`SELECT DATABASE()`/`SCHEMA()` 忽略 `name` 由网关执行；全部 `SHOW …` 仍由网关执行，但用 `name` 作为目标库（按后端类型处理 `SHOW TABLES`/`SHOW INDEX` 等）；任意 `SET …`（含 `SET NAMES` 与 `SET k v`）都转发给 `name` |
| `UNUSE` | 清除会话的当前库名（撤销 `USE name` 对会话的作用），`DATABASE()` 变为 NULL；之后未再选库时仅网关语句可执行，其它返回 1105。不删除外部库连接。事务进行中拒绝（与跨库 `USE` 相同，1105） |
| `KILL [CONNECTION\|QUERY] id` | 一律由网关执行（不转发）。`KILL` / `KILL CONNECTION id` 取消目标连接当前查询并断开该连接；`KILL QUERY id` 只取消当前查询不断开。需要 `ADMIN`。未知 `id` 返回 1094。亦支持 `COM_PROCESS_KILL`。被打断的查询返回 1317 |

#### 无 FROM 的 SELECT 表达式

未选库时，`SELECT` 不带 `FROM` 的每一列是一个表达式，网关直接计算，例如 `SELECT 102960 * 4`、`SELECT ROUND(3.14159, 2) AS pi2`。列名为别名；没有别名时为表达式的原文（字符串字面量为其内容）。已选库时该类 `SELECT` 走转发，不再由网关计算；**例外** `SELECT DATABASE()` / `SELECT SCHEMA()` 始终网关求值。

- **运算符**，优先级从低到高：`OR`、`XOR`、`AND`、`NOT`、比较 `= <> != < <= > >= <=>`（`<=>` 对 NULL 安全）与 `IS [NOT] NULL | TRUE | FALSE`、`[NOT] BETWEEN ... AND ...`、`[NOT] IN (...)`、`[NOT] LIKE`（`%`、`_`，`\` 转义，区分大小写）、`+ -`、`* / DIV % MOD`、一元 `- + !`、括号。位运算（`& | ^ ~ << >>`）暂不支持。
- **数值类型**：整数为 BIGINT，溢出返回 1690；小数字面量与 `/` 的结果为 DECIMAL，精确计算，`/` 的小数位数为被除数的小数位数加 4（如 `10 / 4` 得 `2.5000`）；科学计数法（`1e3`）与数学函数的结果为 DOUBLE。`/`、`DIV`、`%`、`MOD` 的除数为 0 时返回 NULL。字符串参与运算时取前导数字，没有则为 0（`'12abc' * 2` 得 `24`）。
- **NULL**：算术与比较中任一操作数为 NULL 结果为 NULL；`AND`、`OR` 按三值逻辑计算。`TRUE`、`FALSE` 即 1、0。
- **CASE**：`CASE x WHEN v THEN r ... [ELSE d] END` 与 `CASE WHEN cond THEN r ... [ELSE d] END`，没有匹配且没有 `ELSE` 时为 NULL。
- **函数**（名称不区分大小写，参数个数不符返回 1582，未知函数返回 1305）：

  | 类别 | 函数 |
  | --- | --- |
  | 数学 | `ABS`、`CEIL` / `CEILING`、`FLOOR`、`ROUND(x[, d])`、`TRUNCATE(x, d)`、`MOD`、`POW` / `POWER`、`SQRT`、`EXP`、`LN`、`LOG([b, ]x)`、`LOG2`、`LOG10`、`SIGN`、`PI()`、`RAND([seed])`、`SIN`、`COS`、`TAN`、`ASIN`、`ACOS`、`ATAN(x[, y])`、`DEGREES`、`RADIANS`、`GREATEST`、`LEAST` |
  | 字符串 | `CONCAT`、`CONCAT_WS`、`LENGTH`（字节数）、`CHAR_LENGTH` / `CHARACTER_LENGTH`（字符数）、`UPPER` / `UCASE`、`LOWER` / `LCASE`、`SUBSTRING` / `SUBSTR` / `MID(s, pos[, len])`、`LEFT`、`RIGHT`、`TRIM`、`LTRIM`、`RTRIM`（只去空格）、`REPLACE`、`REPEAT`、`REVERSE`、`LPAD`、`RPAD`、`INSTR(s, sub)`、`LOCATE(sub, s[, pos])` |
  | 控制流 | `IF`、`IFNULL`、`NULLIF`、`COALESCE`、`ISNULL` |
  | 类型转换 | `CAST(expr AS type)`：`SIGNED`/`UNSIGNED`[`INTEGER`]、`DECIMAL[(M[,D])]`、`CHAR[(N)]`、`BINARY[(N)]`、`DATE`、`DATETIME[(fsp)]`、`TIME[(fsp)]`、`DOUBLE`/`REAL`、`FLOAT`、`JSON`；非法日期时间返回 NULL |
  | 时间 | `NOW([fsp])` / `CURRENT_TIMESTAMP` / `LOCALTIME` / `LOCALTIMESTAMP`、`CURDATE` / `CURRENT_DATE`、`CURTIME([fsp])` / `CURRENT_TIME`、`UNIX_TIMESTAMP([str])`、`DATE_FORMAT(date, format)`（使用服务器本地时区；非法日期返回 NULL；常用说明符 `%Y` `%m` `%d` `%H` `%i` `%s` `%T` `%p` 等） |
  | JSON | `JSON_EXTRACT(doc, path[, path]...)`（等价于 `doc->'path'`）、`doc->>'path'` / `JSON_UNQUOTE`、`JSON_VALUE(doc, path)`、`JSON_VALID`、`JSON_TYPE`、`JSON_LENGTH(doc[, path])`、`JSON_KEYS(doc[, path])`、`JSON_CONTAINS(doc, cand[, path])`、`JSON_CONTAINS_PATH(doc, 'one'\|'all', path, ...)`、`JSON_ARRAY`、`JSON_OBJECT`、`JSON_QUOTE`。结果为 JSON 文本，格式与 MySQL 一致（`", "`、`": "` 分隔，键按长度再按字节排序）；JSON 值与字符串、数字比较时先取出标量。路径支持 `$`、`.key`、`."key"`、`[n]`、`.*`、`[*]`，不支持 `**` 与 `last` |
  | 会话 | `VERSION()`、`DATABASE()` / `SCHEMA()`、`USER()`、`SESSION_USER()`、`SYSTEM_USER()`、`CURRENT_USER()`、`CONNECTION_ID()` |

- **限制**：不支持列引用（`SELECT a` 返回 1054）、子查询、聚合函数（如 `COUNT(*)`）、`INTERVAL`、`||` 与 `&&` 运算符、`RAND(seed)` 的序列与 MySQL 不同。所有函数都是即时求值，`AND`、`OR`、`IF`、`CASE` 的各分支都会计算，因此分支中的溢出也会报错。字符串函数的结果上限为 1 MiB，超出返回 1105。
### 转发

语句是否转发由 **USE** 决定。处理流程如下：

1. `CREATE DATABASE` / `DROP DATABASE`、`CREATE`/`DROP`/`PAUSE`/`RESUME CDC`、全部 `SHOW …`、`KILL …`、`SELECT DATABASE()` / `SELECT SCHEMA()`**任何情况下**由网关处理。`CREATE`/`DROP DATABASE`、CDC 语句、`KILL`、`SELECT DATABASE()`/`SCHEMA()` 忽略 `USE name` 前缀；`SHOW` 用 `USE name`（若有）或会话当前库作为目标库。元数据类 `SHOW` 本地执行；需查后端的 `SHOW`（如 `TABLES`/`INDEX`/`COLUMNS`）按该库**后端类型**由网关转调。`DATABASE()` 返回会话逻辑库名（未选库为 NULL）。
2. 以 `USE name ` 开头且后面还有其它语句：优先于会话 `USE`，一律转发给 `name`（库不存在返回 1049），转到第 5 步。任意 `USE name SET …`（变量形态或 redis `SET k v`）都走转发。
3. 否则若会话已 `USE name`：非网关元数据语句（含无 `FROM` 的其它 `SELECT`、redis `SET k v`）**通通**转发给会话当前库；变量形态 `SET`（`SET NAMES` / `SET name = …` 等）仍由网关按形态留下。
4. 否则（无语句 USE、也无会话 USE）：变量形态 `SET` 与其它网关语句由网关执行；`SET k v` 等鉴权后返回 1105（不再返回 1046）。
5. 已知库的类型：先判断是否是该类型的原生语句（redis 命令、mongo 的 `db.<...>` shell 语句、mysql 的 SQL），是则检查权限后原样转发；后端不支持或本地预检失败则直接报错，不发给后端。
6. 否则语句只能是 SQL：解析 SQL，检查权限，翻译成该类型的原生语句后转发（es 的 `_search` 等请求、mongo 的查询）；无法翻译或不支持则报错。

`USE name <语句>` 是一次性转发：`<语句>` 固定转发给 `name` 指定的库，只作用于这一条语句，不影响会话的当前库，也不受表名中库名限定的影响（不解析、不改写，语句文本原样发出）。例如：

```sql
USE db SELECT * FROM x_user LIMIT 100;   -- 发给 db，即使写成 xxx.x_user 也不改变目标，原样发出
USE sredis set test 1 1;                 -- 发给 sredis，等价于在 redis-cli 中执行 SET test 1 1
```

- `name` 为裸标识符或反引号标识符，不区分大小写；库不存在返回 1049。
- 转发前的语法预检、权限与拦截规则与普通转发完全相同（见下文各类型的说明）：mysql / doris / clickhouse / risingwave 的首个关键字、单条语句、括号配对、`LIMIT` / `WHERE` 规则，redis / kafka / rabbitmq / s3 的命令名与参数个数（及 redis 禁用命令），权限按语句类型区分 `READ` / `WRITE` / `ADMIN`。

没有 `USE name` 前缀、但会话已选库的 SQL 语句，表名可以带库名限定（如 `` SELECT * FROM `db`.`t` ``），但库名限定不能选库：它只能是会话的当前库本身（不区分大小写），否则按跨库语句返回 1105；未选库时该类语句由网关拒绝（1105）。库名只在表名位置识别（`FROM`、`JOIN`、`UPDATE`、`INTO`、`TABLE`，以及 `FROM` 子句中逗号之后），列引用如 `t.id` 不算。mysql / doris / clickhouse / risingwave 类型转发前，库名限定会改写为该库的真实库名（`database` 选项）：mysql / doris / clickhouse 用反引号（如 `` `shop_real`.`t` ``），risingwave 用双引号（如 `"dev".t`），因此网关库名与外部库名可以不同；`database` 为空时不改写。

- **mysql / doris / clickhouse / risingwave**：语句发给外部库执行，结果集或影响行数原样返回。mysql / doris 的错误码与 SQLSTATE 原样返回；risingwave（PostgreSQL）保留远端 SQLSTATE，错误号统一为 1105；clickhouse 保留异常文案，错误号统一为 1105。转发前做本地预检：必须是单条语句，首个关键字为下表之一，括号配对。其余语法由远端服务端判断。risingwave 使用 PostgreSQL 语法，clickhouse 使用 ClickHouse SQL，**均不做 SQL 翻译**（`CREATE MATERIALIZED VIEW`、`CREATE SOURCE` 等以 `CREATE` 开头的语句同样转发）。**mysql / doris** 支持显式事务：`BEGIN` / `BEGIN WORK` / `START TRANSACTION`（含 `READ ONLY` 等选项）/ `COMMIT` / `ROLLBACK`；事务期间会话钉住一条后端连接，OK/EOF 带 `SERVER_STATUS_IN_TRANS`。不支持 `SAVEPOINT`、`XA`，以及 `SET autocommit=0` 的隐式事务（`SET` 仍只改网关变量）。**risingwave / clickhouse** 不转发事务语句，返回 1064。其它非网关形式的 `SET` 对上述 SQL 类型均返回 1064；变量类 `SET`（`SET NAMES` / `SET var = ...` 等）始终由网关处理，即使已选库。事务进行中 `USE` / `UNUSE` / `COM_INIT_DB` / `USE name <语句>`：目标库与当前钉住的库一致则放行（一次性转发仍走钉住连接），不一致则拒绝；客户端断开或 `COM_RESET_CONNECTION` 时自动 `ROLLBACK` 并归还连接。DDL（`CREATE`/`ALTER`/`DROP`/`TRUNCATE`）在 MySQL / Doris 上会隐式提交并释放钉住的连接。

  | 首个关键字 | 所需权限 |
  | --- | --- |
  | `SELECT`、`SHOW`、`DESC`、`DESCRIBE`、`EXPLAIN` | `READ` |
  | `INSERT`、`UPDATE`、`DELETE`、`REPLACE`、`WITH` | `WRITE` |
  | `BEGIN`、`COMMIT`、`ROLLBACK`、`START`（`START TRANSACTION`） | `WRITE`（仅 mysql / doris） |
  | `CREATE`、`ALTER`、`DROP`、`TRUNCATE` | `ADMIN` |

  通过预检后还会拦截危险语句，违反时返回 1105，语句不会发给远端。只检查最外层的子句，子查询里的 `LIMIT`、`WHERE` 不算；`WITH` 语句按其主语句（`SELECT` / `UPDATE` / `DELETE`）检查：
  - 带 `FROM` 的 `SELECT` 必须带 `LIMIT`，`LIMIT` 不能超过 `max_query_limit`，`OFFSET` 不能超过 `max_query_offset`。`LIMIT` 的数字必须是字面量，三种写法 `LIMIT n`、`LIMIT offset, n`、`LIMIT n OFFSET offset` 都会检查。因此 `SELECT COUNT(*) FROM t` 这类聚合查询也要写 `LIMIT`。无 `FROM` 的 `SELECT`（如 `SELECT 1`）不强制 `LIMIT`，若写了仍校验数值上限；
  - `UPDATE`、`DELETE` 必须带 `WHERE`（不判断条件是否恒真）；
  - 语句含 `/*! ... */`、`/*M! ... */` 时拒绝（MySQL 会执行其中的内容；clickhouse / risingwave 同样拒绝以免绕过检查）。

  `SHOW TABLES` / `SHOW TABLE STATUS` 由网关处理：mysql / doris / clickhouse 原样转发给远端；risingwave 查 `information_schema.tables`（排除系统 schema），列名与 mysql 的 `SHOW TABLES` 一致，`LIKE` 在网关侧按 MySQL 规则匹配。

- **redis / redis_cluster**：按空白切分命令，支持 `"..."` 与 `'...'` 引号。转发前检查：
  - 首个词是上表中的 SQL 关键字时返回 1064（SQL 不能发给 redis）；例外：`SELECT` 是 redis 选库命令（`SELECT index`），按 redis 命令处理，不因与 SQL 同名而拒绝；
  - 命令名必须存在于服务端的 `COMMAND` 表，参数个数须符合 arity，否则返回 1064（因此 `SELECT * FROM t` 会因参数个数错误被拒，而 `SELECT 0` 可执行）；
  - `AUTH`、`HELLO`、`MULTI`、`EXEC`、`WATCH`、`MONITOR`、`SUBSCRIBE` 等会改变或阻塞连接状态的命令返回 1105，连接池中的连接会被多个请求复用；
  - 阻塞命令返回 1105：`BLPOP`、`BRPOP`、`BRPOPLPUSH`、`BLMOVE`、`BLMPOP`、`BZPOPMIN`、`BZPOPMAX`、`BZMPOP`、`WAIT`、`WAITAOF`，以及带 `BLOCK` 选项的 `XREAD`、`XREADGROUP`；
  - 屏蔽的命令返回 1105，与权限无关，包括：`KEYS`（请使用 `SCAN`），以及管理命令 `ACL`、`CONFIG`、`CLIENT`、`DEBUG`、`FLUSHALL`、`FLUSHDB`、`SHUTDOWN`、`SAVE`、`BGSAVE`、`BGREWRITEAOF`、`REPLICAOF`、`SLAVEOF`、`SYNC`、`PSYNC`、`FAILOVER`、`MODULE`、`SLOWLOG`。`COMMAND` 中带 `admin` flag 的其它命令同样屏蔽；
  - 权限按 `COMMAND` 的 flags：`dangerous` 需要 `ADMIN`，`write` 需要 `WRITE`，其余需要 `READ`。服务端禁用 `COMMAND` 时跳过 arity 检查，权限统一要求 `ADMIN`；
  - 会返回大量数据的命令在执行前检查元素数，超过 `max_redis_count` 返回 1105，不发给服务端：

    | 命令 | 执行前如何判断 |
    | --- | --- |
    | `MGET` | 参数中的 key 数量 |
    | `HMGET` | 请求的 field 数量 |
    | `HGETALL` | `HLEN key` |
    | `SMEMBERS` | `SCARD key` |
    | `LRANGE` | 由 start、stop 计算；两者都不是负数时直接按请求的范围计算（不看实际长度），否则先 `LLEN key` 换算 |
    | `ZRANGE`、`ZREVRANGE` | 同 `LRANGE`，长度用 `ZCARD key`；`ZRANGE` 带 `BYSCORE`、`BYLEX` 时按下一行处理 |
    | `ZRANGEBYSCORE`、`ZREVRANGEBYSCORE` | `LIMIT` 的 count 在上限内则放行（负数表示不限），否则 `ZCOUNT key min max`（`BYLEX` 为 `ZLEXCOUNT`）取匹配数量 |
    | `SCAN`、`HSCAN`、`SSCAN`、`ZSCAN` | `COUNT` 不能超过上限，不带 `COUNT` 时服务端默认为 10 |

    参数个数不足或下标、`COUNT` 不是整数时不检查，由服务端返回错误。检查与执行之间集合可能变化，所以上限是软限制。

  结果统一为单列 `result`：数组的每个元素占一行，其它应答占一行；应答整体为 `nil`（如 `GET` 的 key 不存在）时返回零行结果集，与 SQL 查询无匹配行一致。`HGETALL`、`HMGET`、`MGET`、`SMISMEMBER` 与带 `WITHSCORES` 的 `ZRANGE`、`ZRANGEBYSCORE` 例外，结果为键值形式，列名为 `key`、`value`，且 `value` 为 `NULL` 的行不返回；`HSCAN`、`ZSCAN` 的结果为 `cursor`、`key`、`value` 三列，`SCAN`、`SSCAN` 的结果为 `cursor`、`value` 两列，见下文：
  - `HGETALL key`：每个字段占一行，`key` 为字段名，`value` 为值。行序与服务端返回一致（RESP3 下按字段名排序）；
  - `HMGET key field [field ...]`：列名为 `key`、`value`，每个请求的字段占一行，`key` 为请求中的字段名，`value` 为该字段的值；字段不存在时 `value` 为 `NULL`，这些行不返回；
  - `MGET key [key ...]`：列名为 `key`、`value`，每个请求的 key 占一行，`key` 为请求中的 key，`value` 为该 key 的值；key 不存在或不是字符串时 `value` 为 `NULL`，这些行不返回；
  - `SMISMEMBER key member [member ...]`：列名为 `key`、`value`，每个请求的成员占一行，`key` 为请求中的成员，`value` 为 `1`（是集合成员）或 `0`（不是），不存在的成员同样返回（`value` 为 `0`，不是 `NULL`）；
  - `ZRANGE key start stop ... WITHSCORES`、`ZRANGEBYSCORE key min max ... WITHSCORES`：列名为 `key`、`value`，每个成员占一行，`key` 为成员，`value` 为分数。不带 `WITHSCORES` 时结果仍为单列 `result`；
  - `SET` 有两种形式：`SET NAMES ...`、`SET PASSWORD ...`、`SET [GLOBAL | SESSION | LOCAL] name = ...`、`SET @@var = ...` 由网关处理（即使已选库）；其余（如 `SET key value`）转发。已选库时 `SELECT index` 按 redis 选库命令转发；初始库序号也可在 `CREATE DATABASE` 的 `database` 选项指定。
  - `HSCAN key cursor [MATCH pattern] [COUNT count]`、`ZSCAN key cursor [MATCH pattern] [COUNT count]`：列名为 `cursor`、`key`、`value`，每个字段（ZSCAN 为成员）占一行，`key` 为字段名或成员，`value` 为值（ZSCAN 为分数）。每行都带本次应答的下一游标 `cursor`，客户端取任意一行的 `cursor` 即可继续翻页，`cursor` 为 `0` 时遍历结束；本页没有元素时仍返回一行，`key`、`value` 为 `NULL`，保证游标不丢失；
  - `SCAN cursor [MATCH pattern] [COUNT count]`、`SSCAN key cursor [MATCH pattern] [COUNT count]`：列名为 `cursor`、`value`，每个元素占一行，`value` 为键名或集合成员。与 `HSCAN` 相同，每行都带下一游标 `cursor`，本页没有元素时仍返回一行，`value` 为 `NULL`；
- **kafka**：`CREATE` / `DROP` / `ALTER TOPIC|TABLE` 为 SQL DDL（见下）；其余按空白切分原生命令，支持 `"..."` 与 `'...'` 引号（与 redis 相同，不去除注释）。转发前检查：
  - `KILL` 由网关处理（见上），不会转发到 kafka；
  - 除 DDL / `INSERT` / `SELECT` 外，首个词是 SQL 关键字时返回 1064（不能发给 kafka）；
  - 支持的原生命令：
    - `TOPICS`：列出 topic（`READ`），结果单列 `topic`；
    - `PRODUCE topic value` / `PRODUCE topic key value`：写入一条消息（`WRITE`），结果列为 `topic`、`partition`、`offset`；
    - `PEEK topic offset count` / `PEEK topic FROM partition offset count`：按分区直接 peek 存量消息（不使用 consumer group、不提交 offset；`READ`）。无 `FROM` 时 partition 为 0；`offset` / `partition` 为非负整数，从该绝对 offset 起读（小于日志头则钳到 earliest）。`count` 必须是正整数且不超过 `max_query_limit`。结果列为 `topic`、`partition`、`offset`、`key`、`value`。不阻塞等待新消息；超时或无更多消息时返回已读到的行；
    - `CONSUME n FROM topic.group`：按 consumer group 在该 topic 上的已提交 offset 起读至多 `n` 条（`READ`），**不**提交 offset；无提交时从 earliest 开始。group 与 topic 无关返回 1105；topic 不存在返回 1146。结果列同 `PEEK`。不阻塞等待新消息；
    - `CONSUME n FROM topic.group COMMIT`：同上，读完后把各已读分区的提交 offset 推进到下一条（admin OffsetCommit）。组内仍有在线成员时可能失败；
  - `SHOW TABLES` / `SHOW TABLE STATUS` 把 topic 当作表（不含 `__` 开头的内部 topic；`LIKE` 在网关侧过滤）：
    - `SHOW TABLES` / `SHOW FULL TABLES` / `SHOW TABLE STATUS`（不带表名，可带 `LIKE`）：每个 topic 一行详情，列为 `topic`、`partitions`、`replicas`、`messages`（各分区 `last-first` offset 之和）、`retention_ms`（如 `7d`、`1h30m`）、`retention_bytes`（如 `1GiB`、`512MiB`）、`cleanup_policy`；`-1` 显示为 `unlimited`；
    - `SHOW TABLE STATUS topic`（可带 `FROM|IN db`）：该 topic 相关 consumer group 详情，按 group × partition 展开，列为 `consumer`、`state`、`members`、`partition`、`committed_offset`、`log_end_offset`、`lag`、`member_id`、`client_id`、`client_host`（无提交 offset 的分区 `committed_offset`/`lag` 为 `NULL`；无在线 member 时后三列为 `NULL`）。仅列 group id 用 `SELECT consumer FROM topic`。
  - **DDL**（需要 `ADMIN`；`TOPIC` 与 `TABLE` 等价，主推 `TOPIC`；名称不能以 `__` 开头）：
    - `CREATE TOPIC|TABLE [IF NOT EXISTS] name WITH (partitions = n, replicas = n, retention_ms = n, retention_bytes = n [, cleanup_policy = 'delete'|'compact'|'compact,delete'])`：创建 topic。`WITH` 以及 `partitions`、`replicas`、`retention_ms`、`retention_bytes` 必填；`cleanup_policy` 可选。已存在返回 1050，`IF NOT EXISTS` 视为成功。
    - `DROP TOPIC|TABLE [IF EXISTS] name`：删除 topic；不存在返回 1146，`IF EXISTS` 视为成功。
    - `CREATE CONSUMER [IF NOT EXISTS] name FROM [db.]topic [WITH (offset = 'earliest'|'latest'|n)]`：创建与该 topic 关联的 consumer group（对各分区提交 offset；`ADMIN`）。默认 `offset=earliest`；也可用 `latest` 或非负整数。已存在返回 1050，`IF NOT EXISTS` 视为成功；topic 不存在返回 1146。
    - `ALTER CONSUMER name FROM [db.]topic SET (offset = 'earliest'|'latest'|n)`：重置该 consumer group 在 topic 上的提交 offset（`ADMIN`）。group 与 topic 无关时返回 1105；topic 不存在返回 1146。组内仍有在线成员时可能失败（Kafka 拒绝 admin offset commit）。
    - `DROP CONSUMER [IF EXISTS] name FROM [db.]topic`：删除与该 topic 相关的 consumer group（`ADMIN`）。group 与 topic 无关或不存在时返回 1105，`IF EXISTS` 视为成功；组内仍有在线成员时返回 1105（`NonEmptyGroup`）。
    - `ALTER TOPIC|TABLE name SET (retention_ms = n, retention_bytes = n, cleanup_policy = '...')`：只改常用配置；不能改 `partitions` / `replicas`（返回 1105）；topic 不存在返回 1146。`retention_ms` / `retention_bytes` 除整数外还接受易读值（与 `SHOW TABLES` 展示一致），如 `'7d'`、`'1h30m'`、`'1GiB'`、`unlimited`。
    - `INSERT [INTO] [db.]topic (value) VALUES (...)[, (...)]` / `INSERT ... (key, value) VALUES (...)`：每行一条消息（对齐 `PRODUCE`），需要 `WRITE`。只允许列 `key`、`value`，必须有 `value`；`key` 可省略或为 `NULL`；`value` 不能为 `NULL`。字面量规则同 es/mongo INSERT（字符串原样，数字 / 布尔写成文本）。最多 1000 行。不支持 `INSERT ... SELECT`、`ON DUPLICATE KEY UPDATE`。内部 topic（`__` 前缀）不允许写入。
    - `SELECT * | col [AS alias], ... FROM [db.]topic [WHERE partition = n] LIMIT n | LIMIT m, n | LIMIT n OFFSET m`：按分区从起始 offset 顺序读消息（对齐 `PEEK`），需要 `READ`。列仅为 `topic`、`partition`、`offset`、`key`、`value`（`*` 按此顺序展开）。必须带 `LIMIT`（受 `max_query_limit` / `max_query_offset` 约束）。默认读全部非空分区（支持 Navicat 的 `SELECT * FROM \`db\`.\`topic\` LIMIT 0,1000`）；`WHERE partition = n` 只读该分区。空分区用水位快速跳过。不支持 `ORDER BY`、`JOIN`、`GROUP BY`、`DISTINCT`、表达式与聚合。不阻塞等待新消息；消息不足时返回已读到的行。内部 topic（`__` 前缀）不允许。
    - `SHOW COLUMNS` / `SHOW FULL COLUMNS` / `DESCRIBE` / `SHOW CREATE TABLE` / `SHOW INDEX`：按固定消息列（`topic`/`partition`/`offset`/`key`/`value`）返回表结构，便于 Navicat 等客户端打开表；topic 不存在返回 1146。
    - `SELECT consumer [AS alias] FROM [db.]topic LIMIT ...`：列出与该 topic 相关的 consumer group（组成员订阅/分配了该 topic，或对其有已提交 offset），结果列名为 `consumer`（或别名），值为 group id，按名称排序后分页。不可与消息列混用；不支持 `WHERE`。topic 不存在返回 1146。
- **rabbitmq**：按空白切分命令，支持 `"..."` 与 `'...'` 引号（与 redis / kafka 相同，不去除注释）。转发前检查：
  - `CREATE` / `DROP EXCHANGE`、`CREATE` / `DROP QUEUE|TABLE`、`ALTER QUEUE|TABLE BIND|UNBIND EXCHANGE`、`INSERT`、`SELECT` 为 SQL（见下）；其它 SQL 关键字开头的语句返回 1064（例外：`DELETE queue count` 为原生命令，见下）；
  - 支持的原生命令：
    - `QUEUES`：经 Management API 列出当前 vhost 的队列（`READ`），结果单列 `queue`；
    - `EXCHANGES`：经 Management API 列出当前 vhost 的交换机（`READ`；不含默认交换机与 `amq.*`），列为 `exchange`、`type`、`durable`、`auto_delete`、`internal`；
    - `PUBLISH queue value`：经默认交换机（exchange 为空、routing key = queue）写入一条消息（`WRITE`）；
    - `PUBLISH exchange routing_key value`：写入指定交换机（`WRITE`）；结果列为 `exchange`、`routing_key`；
    - `CONSUME queue count`：用 `basic.get` 非阻塞取至多 `count` 条（`READ`），**不** ack，读完后 requeue（与 `SELECT` peek 相同，消息仍在队列）；`count` 必须是正整数且不超过 `max_query_limit`；结果列为 `queue`、`exchange`、`routing_key`、`delivery_tag`、`body`。队列为空时返回已读到的行（可能为空）；
    - `CONSUME queue count ACK`：同上，但读完后 ack，消息真正消费（对齐 kafka `CONSUME … COMMIT`）；
    - `DELETE queue count`：从队头消费并 ack 至多 `count` 条（`WRITE`），只返回影响行数（实际删除条数；队列消息不足时返回已删条数，可为 0）。`count` 必须是正整数且不超过 `max_query_limit`；队列不存在返回 1146。不返回消息内容（与 `CONSUME … ACK` 不同）；
  - **DDL**（需要 `ADMIN`；禁止操作预置交换机：默认交换机与 `amq.*`；`QUEUE` 与 `TABLE` 等价）：
    - `CREATE EXCHANGE [IF NOT EXISTS] name WITH (type = 'direct'|'topic'|'fanout'|'headers' [, durable = true|false] [, auto_delete = true|false] [, internal = true|false])`：经 AMQP 声明交换机。`WITH` 与 `type` 必填；`durable` 默认 `true`，其余默认 `false`。名称可含 `.`（如 `orders.events`）。已存在返回 1050，`IF NOT EXISTS` 视为成功。
    - `DROP EXCHANGE [IF EXISTS] name`：删除前经 Management API 解绑所有以该交换机为 source、destination 为 queue 的绑定，再删除交换机；不存在返回 1146，`IF EXISTS` 视为成功；预置交换机返回 1105。
    - `CREATE QUEUE|TABLE [IF NOT EXISTS] name [WITH (durable = true|false, auto_delete = true|false, exchange = '...', routing_key = '...')]`：经 AMQP 声明队列。`WITH` 可选；`durable` 默认 `true`，`auto_delete` 默认 `false`。指定 `exchange` 时创建后绑定到该交换机（允许 `amq.*`；`routing_key` 缺省 `''`，单独写 `routing_key` 而无 `exchange` 返回 1105）；交换机不存在返回 1146，绑定失败会回滚删除刚建的队列。已存在返回 1050，`IF NOT EXISTS` 视为成功（不补绑）。
    - `DROP QUEUE|TABLE [IF EXISTS] name`：经 Management API 删除队列（绑定一并移除）；不存在返回 1146，`IF EXISTS` 视为成功。
    - `ALTER QUEUE|TABLE name BIND EXCHANGE exchange [WITH (routing_key = '...')]`：把队列绑定到交换机（`ADMIN`）。`routing_key` 缺省为 `''`；允许 `amq.*` 预置交换机；队列或交换机不存在返回 1146。
    - `ALTER QUEUE|TABLE name UNBIND EXCHANGE exchange [WITH (routing_key = '...')]`：解除绑定。指定 `routing_key` 时只解该键；省略时解绑该交换机上的全部绑定。
    - `INSERT [INTO] exchange (body) VALUES (...)[, (...)]` / `INSERT ... (routing_key, body) VALUES (...)`：每行向该交换机 publish 一条消息（对齐 `PUBLISH exchange routing_key value`），需要 `WRITE`。目标名是交换机（点是名字一部分，如 `orders.events`）。只允许列 `routing_key`、`body`，必须有 `body`；`routing_key` 可省略或为 `NULL`（视为空串）。`body` 不能为 `NULL`。字面量规则同 kafka INSERT。最多 1000 行。交换机不存在返回 1146（允许写入 `amq.*`）。不支持 `INSERT ... SELECT`、`ON DUPLICATE KEY UPDATE`。直连队列仍用 `PUBLISH queue value`。
    - `SELECT * | col [AS alias], ... FROM [db.]queue LIMIT n | LIMIT m, n | LIMIT n OFFSET m`：从队列头非阻塞 peek 至多 count 条（`READ`；读完后 requeue，不真正消费，与 `CONSUME … ACK` 不同）。列仅为 `queue`、`exchange`、`routing_key`、`delivery_tag`、`body`（`*` 按此顺序展开）。必须带 `LIMIT`（受 `max_query_limit` / `max_query_offset` 约束）；**offset / `LIMIT m,n` 的起始位移语法接受但不生效**，只按 count 从队头取。不支持 `WHERE`、`ORDER BY`、`JOIN`、`GROUP BY`、`DISTINCT`、表达式。消息不足时返回已读到的行；队列不存在返回 1146。
  - `SHOW TABLES` / `SHOW TABLE STATUS` 把 queue 当作表（`LIKE` 在网关侧过滤；依赖 Management API）：
    - `SHOW TABLES` / `SHOW FULL TABLES`（可带 `LIKE`）：列出队列名；
    - `SHOW TABLE STATUS`（不带表名，可带 `LIKE`）：每个队列一行详情，列为 `queue`、`messages`、`messages_ready`、`messages_unacked`、`consumers`、`state`、`durable`、`auto_delete`、`exclusive`、`memory`；
    - `SHOW TABLE STATUS queue`（可带 `FROM|IN db`）：该队列状态 + 绑定的交换机（按绑定展开；无绑定仍返回一行，`exchange`/`routing_key` 为 `NULL`），列为 `exchange`、`routing_key`、`messages`、`messages_ready`、`messages_unacked`、`consumers`、`state`、`durable`、`auto_delete`、`exclusive`、`memory`（不含默认空名交换机上的隐式绑定）；队列不存在返回 1146。
  - `SHOW EXCHANGES`（可带 `FROM|IN db`、`LIKE`）：列出交换机，结果列同 `EXCHANGES`（不含预置交换机；仅 rabbitmq；依赖 Management API）。
- **s3**：按空白切分命令，支持 `"..."` 与 `'...'` 引号（与 redis / kafka 相同，不去除注释）。转发前检查：
  - 首个词是 SQL 关键字时返回 1064（SQL 不能发给 s3；删除对象用 `RM` 而不是 `DELETE`）；
  - 支持的命令：
    - `BUCKETS`：列出 bucket（`READ`），结果单列 `bucket`；
    - `LS bucket [prefix] [count]`：列出对象（`READ`），`count` 为正整数且不超过 `max_query_limit`（省略时用该上限）；结果列为 `key`、`size`、`last_modified`；
    - `GET bucket key`：读取对象正文（`READ`），最大 1MiB；结果列为 `bucket`、`key`、`content_type`、`body`；
    - `PUT bucket key value`：写入对象（`WRITE`），`value` 最大 1MiB；结果列为 `bucket`、`key`、`size`；
    - `RM bucket key`：删除对象（`WRITE`）；结果列为 `bucket`、`key`；
  - `SHOW TABLES` / `SHOW TABLE STATUS` 把 bucket 当作表（`LIKE` 在网关侧过滤）。
- **elasticsearch**：`SHOW TABLES` / `SHOW FULL TABLES` 把 index 当作表（列名固定为 `Tables`，FULL 时另有 `Table_type`；`LIKE` 在网关侧过滤，不写入列名），`SHOW CREATE TABLE`、`SHOW COLUMNS`、`SHOW INDEX` 按 mapping 返回表结构（嵌套对象展开为 `a.b` 列），`SELECT` 转成 `_search` 请求，`INSERT` 转成 `_bulk` 请求，`UPDATE` 转成 `_update_by_query` 请求，`DELETE` 转成 `_delete_by_query` 请求，`CREATE TABLE` / `ALTER TABLE` / `DROP TABLE` 管理 index 与 mapping（见下文），其余语句返回 1105。`SELECT` 的语法：

  ```sql
  SELECT * | expr [AS alias] | agg [AS alias], ...
  FROM [db.]index
  [WHERE cond] [ORDER BY field [ASC|DESC], ...] [LIMIT n | LIMIT m, n | LIMIT n OFFSET m]
  ```

  - **选择列表的表达式**：除了字段与聚合，还可以写普通表达式，语法与无 `FROM` 的 `SELECT` 相同（见上文），例如 `SELECT n + 1 AS n1, UPPER(level), CONCAT(level, '-', msg) FROM logs LIMIT 10`。表达式中的列引用是 mapping 中的字段（嵌套字段写作 `user.id`），网关对每一行按 `_source` 求值，字段缺失时为 `NULL`。无列名时列名为表达式原文。表达式列不能与聚合函数混用（1140）。
  - 表达式在网关计算，不是 es 的 script：因此不需要开启 es 的脚本功能，也不会在 es 端执行用户输入。代价是需要的字段会全部从 es 取回后再计算。
  - **JSON 函数与 `->`、`->>`**：用法同上文的 JSON 函数。JSON 列可以是 `object` / `flattened` 字段，也可以是 `keyword` / `text` 里存的 JSON 文本。路径只含键名（`$.a.b`、`$."a b"`）时对应到 es 的子字段 `col.a.b`，例如 `JSON_EXTRACT(user, '$.id') = 7`、`user->>'$.id' > 3`、`ORDER BY attrs->>'$.env'`、`SUM(user->>'$.id')`，由 es 执行；`flattened` 字段下任意子键都视为 `keyword`。`JSON_CONTAINS_PATH(col, 'one'|'all', path, ...)` 对应 `exists` 查询，`JSON_CONTAINS(col, '标量'[, path])` 对应 `term` 查询，也由 es 执行。
  - **es 不能执行的条件在网关处理**：`WHERE` 或 `ORDER BY` 中含表达式、函数、数组下标 / 通配符路径（`$.a[0]`、`$.a[*]`）、`text` 字段上的比较（`=`、`IN` 取字段原始值比较，不做分词）、字段与字段的比较等时，不能转成 es 查询的部分称为网关条件。`AND` 连接的条件会拆开，es 能执行的部分仍发给 es 缩小范围；`OR`、`NOT` 中只要有一处是网关条件，整个 `OR`、`NOT` 都在网关计算。此时网关向 es 取回命中的文档（`from=0, size=10000`），在网关过滤、排序、分页，再返回结果。
    - 候选文档（es 能执行的条件命中的文档）超过 10000 时返回 1105，需要补充 es 能执行的条件（字段与字面量的比较）来缩小范围。
    - 网关条件不能与聚合函数一起使用，`MATCH` 也不能出现在含网关条件的 `OR`、`NOT` 中，返回 1105。
    - `ORDER BY` 含表达式时，排序也在网关进行，`NULL` 视为最小，与 MySQL 一致。
    - JSON 函数在网关计算时，报错与 MySQL 一致（非法 JSON 返回 3141，非法路径返回 3143），但只在对具体行求值时才触发，没有候选文档时不会报错。

  - `cond` 支持 `AND`、`OR`、`NOT`、括号，以及字段与字面量的 `= != <> < <= > >=`、`[NOT] IN`、`[NOT] BETWEEN`、`[NOT] LIKE`、`[NOT] MATCH`、`IS [NOT] NULL`。`text` 字段的 `=`、`IN` 转为 `match_phrase`，其余为 `term`；`LIKE` 转为 `wildcard`（`%` → `*`，`_` → `?`，区分大小写）。
  - **全文检索用 `MATCH`**：`field [NOT] MATCH 'text'` 转为 es 的 `match` 查询，文本按字段的分词器切分，默认任一词命中即可，例如 `WHERE msg MATCH 'hello world'`。`text` 字段上使用 `LIKE` 返回 1105，应改用 `MATCH`；`keyword` 字段上 `LIKE` 与 `MATCH` 都是精确匹配的语义，按字段类型选择即可。
  - 日期字面量 `'2024-01-02 03:04:05'` 会转成 `T` 分隔，按 UTC 解释。字段名必须在 mapping 中，否则返回 1054；表名带 `-` 等字符时用反引号括起。
  - 聚合只支持不带 `GROUP BY` 的 `COUNT(*)`、`COUNT([DISTINCT] f)`、`SUM`、`AVG`、`MIN`、`MAX`，不能与普通字段混用（1140），结果为一行；`COUNT(DISTINCT)` 是 es 的近似去重。没有匹配时 `SUM` 为 `0`（MySQL 为 `NULL`）。
  - 不带聚合函数时必须带 `LIMIT`，受 `max_query_limit`、`max_query_offset` 限制（es 自身还限制 `from + size` 不超过 `index.max_result_window`，默认 10000）；`ORDER BY` 升序时 `NULL` 在前，降序时在后，与 MySQL 一致。`ORDER BY` 的字段需是可排序的类型（`text` 字段由 es 返回错误）。
  - 结果列按 mapping 的类型转为文本：布尔为 `1`/`0`，对象与数组为 JSON 文本，缺失的字段为 `NULL`。`SELECT *` 的列与 `SHOW COLUMNS` 一致。
  - 不支持 `DISTINCT`、`GROUP BY`、`HAVING`、`JOIN`、`UNION`、子查询、表别名，返回 1105 或 1064。es 返回的错误以 1105 返回。
  - **INSERT**：`INSERT [INTO] [db.]index (col, ...) VALUES (v, ...)[, (v, ...)]`，每行一个文档，最多 1000 行，经 `_bulk` 的 `create` 动作写入，需要 `WRITE` 权限。
    - 列名必须指定（否则 1105）；每个列名必须在 mapping 中（否则 1054），索引必须已存在（否则 1146）。嵌套字段写作 `user.id`（可以不加反引号）。数组与对象字段本身不是 mapping 中的叶子，不能直接写入。
    - `_id` 列不属于 mapping，作为文档 id，不能为 NULL（1048），与已有文档重复时返回 1062。不指定 `_id` 时由 es 生成。
    - 值只能是字面量：字符串、数字（可带正负号）、`TRUE`、`FALSE`、`NULL`，其它表达式（如 `NOW()`、`1 + 1`）返回 1105 或 1064。日期字段的字符串字面量（如 `'2024-01-02 03:04:05'`）按 UTC 转为 RFC 3339；其它值按 JSON 原样发送，类型不符时由 es 返回错误（1105）。
    - 多行不是原子的：遇到错误时之前的行可能已经写入，错误信息中给出已写入的行数。写入后 es 要经过 refresh（默认约 1 秒）才能被 `SELECT` 看到，网关不主动刷新。
  - **UPDATE**：`UPDATE [db.]index SET col = v[, col = v ...] WHERE cond [LIMIT n]`，经 `_update_by_query` 更新，需要 `WRITE` 权限。
    - 列名与 INSERT 相同：必须在 mapping 中（否则 1054），索引必须已存在（否则 1146），嵌套字段写作 `user.id`。值只能是字面量（见 INSERT），日期字段的字符串按 UTC 转为 RFC 3339。`_id` 不能更新（1105），同一列只能设置一次（1110）。
    - 必须带 `WHERE`（否则 1105），不支持 `ORDER BY`、`LIMIT m,n`、`OFFSET`。可选 `LIMIT n`（字面量，受 `max_query_limit` 约束）映射为 `max_docs`；`LIMIT 0` 不访问后端。`WHERE` 的写法与 `SELECT` 相同，但只能是 es 能执行的条件（字段与字面量的比较等）；含表达式、函数、字段与字段的比较，以及 `OR`、`NOT` 中含有它们时返回 1105，不会在网关逐行更新。
    - 只修改 `SET` 的字段：嵌套字段的其它子字段保持不变，`SET col = NULL` 写入 `null`。使用 `refresh=true`，更新完成后即可被 `SELECT` 看到。
    - 多文档不是原子的：中途失败时已更新的文档不会回滚，错误信息中给出已更新的文档数。更新期间被其它写入修改的文档会被跳过，同样返回 1105 并给出数量。超过转发超时（30 秒）时返回 1105，但 es 上的更新任务可能仍在执行。
    - 返回的影响行数为 es 报告的 `updated`，计数口径可能与 mongo 不同。
  - **DELETE**：`DELETE FROM [db.]index WHERE cond`，经 `_delete_by_query` 删除，需要 `WRITE` 权限。
    - 必须带 `WHERE`（否则 1105），不支持 `LIMIT`、`ORDER BY`、多表删除，避免误删全部文档。索引必须已存在（否则 1146）。`WHERE` 的写法与 `SELECT` 相同，但只能是 es 能执行的条件；含网关条件时返回 1105。
    - 使用 `refresh=true`，删除完成后即可被 `SELECT` 看到。多文档不是原子的：中途失败时已删除的文档不会回滚，错误信息中给出已删除的文档数。更新期间被其它写入修改的文档会被跳过，同样返回 1105 并给出数量。
    - 返回的影响行数为 es 报告的 `deleted`。
  - **DROP TABLE**：`DROP TABLE [IF EXISTS] [db.]index`，删除整个 index，需要 `ADMIN` 权限。
    - 只支持单表；不支持 `TEMPORARY`、多表、`CASCADE` / `RESTRICT`。`DROP DATABASE` 由网关管理连接（见上文），不会删除 es 中的数据；`DROP INDEX` 等其它形式返回 1105。
    - index 不存在返回 1146；带 `IF EXISTS` 时视为成功。名称中的 `*`、`,` 会匹配多个 index，拒绝（1146）。
  - **CREATE TABLE**：`CREATE TABLE [IF NOT EXISTS] [db.]index (col type [NULL|NOT NULL] [DEFAULT lit] [COMMENT '...'], ...) [ENGINE[=]...] [DEFAULT CHARSET[=]...]`，创建 index 与 mapping，需要 `ADMIN` 权限。
    - 列类型与 `SHOW CREATE TABLE` 对应：`VARCHAR(n)` → `keyword`（`ignore_above=n`），`TEXT` → `text`，`BIGINT` → `long`，`BIGINT UNSIGNED` → `unsigned_long`，`INT` → `integer`，`SMALLINT` → `short`，`TINYINT` → `byte`，`TINYINT(1)` / `BOOL` → `boolean`，`DOUBLE` → `double`，`FLOAT` → `float`，`DATETIME` / `DATETIME(3)` / `DATE` / `TIMESTAMP` → `date`，`DATETIME(6)` → `date_nanos`，`BLOB` → `binary`，`JSON` → `object`。嵌套字段写作 `user.id`。
    - `COMMENT 'es type: T'` 可指定 es 类型（如 `geo_point`、`nested`），便于把 `SHOW CREATE TABLE` 的结果原样建回；`VARCHAR(n)` 的 `ignore_above` 在类型为 `keyword` 时仍保留。
    - 接受并忽略 `NULL` / `NOT NULL` / `DEFAULT`、以及 `ENGINE`、`CHARSET`、`COLLATE`、表级 `COMMENT`（与 `SHOW CREATE TABLE` 输出兼容）。不支持主键、索引、表级约束、`DECIMAL`、无符号的 `INT`/`SMALLINT`/`TINYINT`。`_id` 不能作为列创建。
    - 至少一列；同名列返回 1060；`a` 与 `a.b` 冲突返回 1105。index 已存在返回 1050；`IF NOT EXISTS` 时视为成功。
  - **ALTER TABLE**：`ALTER TABLE [db.]index ADD [COLUMN] col type [属性...] [, ADD [COLUMN] ...]`，经 `PUT _mapping` 添加字段，需要 `ADMIN` 权限。
    - 列类型与 `CREATE TABLE` 相同。只支持 `ADD`；`DROP` / `MODIFY` / `CHANGE` / `RENAME` 等返回 1105（es 不能改或删已有字段类型）。
    - 列已存在返回 1060；index 不存在返回 1146。
    - 不支持 `INSERT ... SELECT`、`ON DUPLICATE KEY UPDATE`、`REPLACE`，返回 1105。
- **mongo / mongo_shared**：集合视为表，SQL 转成对 mongo 的查询，语法与限制同 es（见上文），写法完全一致，区别在 mongo 没有 schema。`SHOW TABLES`、`SHOW TABLE STATUS` 列出库中的集合（不含 `system.` 开头的），`SHOW CREATE TABLE`、`SHOW COLUMNS`、`SHOW INDEX` 见下，`INSERT`、`UPDATE`、`DELETE`、`DROP TABLE` 见下。另支持 mongo shell 风格的原生命令（与 SQL 转换互不影响）：

  ```text
  db.adminCommand({ hello: 1 })   -- 在 admin 库上 RunCommand
  db.runCommand({ ping: 1 })      -- 在 CREATE DATABASE 的 database（Schema）上 RunCommand
  db.users.find()                 -- 查集合，可带 filter / projection
  db.users.find({ a: 1 }).sort({ n: -1 }).skip(2).limit(10)
  db.users.findOne({ _id: 'x' })
  db.users.countDocuments({ status: 1 })
  db.users.updateOne({ name: 'shark' }, { $set: { age: 31, city: 'Osaka' } })
  db.users.updateOne({ name: 'Alice' }, { $set: { age: 26 } }, { upsert: true })
  db.users.updateMany({ status: 1 }, { $set: { status: 2 } })
  db.users.replaceOne({ name: 'Tom' }, { name: 'Tom', age: 26, city: 'Tokyo' })
  db.users.insertOne({ name: 'shark', age: 30, tags: ['go', 'mongodb'], create_time: new Date() })
  db.users.insertMany([{ name: 'Tom', age: 25 }, { name: 'Jack', age: 28 }])
  db.users.deleteOne({ name: 'shark' })
  db.users.deleteMany({ status: 0 })
  db.users.drop()                 -- 删除集合；不存在返回 false
  show collections                -- 列出当前库集合（不含 system.），结果同 SHOW TABLES
  USE mg db.users.find()          -- 一次性转发，写法相同
  ```

  - 参数为 JS 风格文档字面量（键可不加引号，支持嵌套对象/数组、字符串、数字、`true`/`false`/`null`、尾逗号）。结果转为 **MySQL 结果集**：文档顶层字段为列（`_id` 优先，其余按名字排序），每个文档一行；标量按文本输出，**对象与数组字段直接返回 JSON 字符串**（不展开为 `a.b`）。无匹配时返回零行结果集，表头空白（协议不允许零列，用空格列名占位；有 projection 时列为投影字段）；集合不存在同样返回空结果集，不是 1146。`adminCommand` / `runCommand` 同样把应答文档展开为列。
  - `show collections` 需要 `READ`，列出当前库中的集合名（不含 `system.` 开头的），按名称排序，结果列与 `SHOW TABLES` 相同。不支持额外参数；`SHOW TABLES` 仍由网关处理，也可用于列出同一批集合。
  - `find` / `findOne` 需要 `READ`。未写 `.limit(n)` 时最多返回 `max_query_limit` 条；`.limit` / `.skip` 分别不能超过 `max_query_limit` / `max_query_offset`。
  - `countDocuments([filter])` 需要 `READ`，统计匹配文档数，返回一列 `n`。参数可省略或为一个 filter 文档，不支持 options 与链式调用。集合不存在时返回 `0`，与 mongo 一致。
  - `updateOne(filter, update[, options])` / `updateMany(filter, update[, options])` 需要 `WRITE`，分别更新匹配的第一个或全部文档，返回一行结果集，列为 `acknowledged`、`modifiedCount`、`matchedCount`、`upsertedCount`；仅当实际 upsert 插入时才多一列 `upsertedId`（新文档 `_id`，ObjectId 为 24 位 hex），未插入时没有该字段（不是 `NULL`），与直连 mongo 一致。前两个参数都必须是文档；可选第三参 options 目前仅支持 `upsert`（布尔），其它 option 返回 1105；不支持链式调用。无匹配且未插入时为 `true`、`0`、`0`、`0`；匹配但字段值未变化时为 `true`、`0`、`1`、`0`；upsert 插入时 `upsertedCount` 为 `1` 且带 `upsertedId`。`updateMany` 多文档不是原子的，遇错时之前的文档可能已更新。
  - `replaceOne(filter, replacement)` 需要 `WRITE`，用整份文档替换匹配的第一个文档（不是 `$set` 局部更新），返回一行结果集，列为 `acknowledged`、`modifiedCount`、`matchedCount`、`upsertedCount`（与 `updateOne` / 直连 mongo 一致；仅当实际 upsert 插入时才多一列 `upsertedId`）。两个参数都必须是文档，不支持 options 与链式调用。无匹配时为 `true`、`0`、`0`、`0`。
  - `insertOne(doc)` 需要 `WRITE`，写入一个文档（集合不存在时自动创建），返回影响 1 行。参数必须是且只能是一个文档，不支持 `.xxx()` 链式调用（返回 1105）。重复 `_id` 返回 1062，与 `INSERT` 一致。
  - `insertMany([doc, ...])` 需要 `WRITE`，批量写入文档（集合不存在时自动创建），返回影响行数为写入文档数。参数必须是且只能是一个非空文档数组，不支持 options 与链式调用。重复 `_id` 返回 1062；多文档不是原子的，遇错时之前的文档可能已写入。
  - `deleteOne(filter)` / `deleteMany(filter)` 需要 `WRITE`，分别删除匹配的第一个或全部文档，返回一行结果集，列为 `acknowledged`、`deletedCount`，与直连 mongo 一致。参数必须是且只能是一个**非空** filter 文档（`{}`、缺参会清空集合，一律返回 1064）；不支持 options 与链式调用。无匹配时为 `true`、`0`。`deleteMany` 多文档不是原子的，遇错时之前的文档可能已删除。
  - `drop()` 需要 `ADMIN`，删除整个集合，返回一行一列 `ok`（`true`/`false`），与直连 mongo 一致：集合存在并删除为 `true`，不存在为 `false`（不是 1146，也不同于 `DROP TABLE`）。不支持参数与链式调用。
  - 参数字面量中支持 `new Date()`（当前时间）与 `new Date('2024-01-02 03:04:05')`（字符串按 UTC 解释，格式同 SQL 中的日期字面量，无法解析返回 1064），写入 BSON 日期。其它形式（如 `new Date(毫秒数)`、`ObjectId()`、`ISODate()`）暂不支持，返回 1064 或 1105。
  - `adminCommand` / `runCommand` 的权限按命令首字段：`hello`、`ping`、`find`、`aggregate`、`listCollections` 等只读命令要 `READ`；`insert`、`update`、`delete`、`createIndexes` 等要 `WRITE`；其余要 `ADMIN`。屏蔽 `shutdown`、`logout`、`authenticate`、事务相关命令与 `getMore`（连接池复用），返回 1105。
  - 其它集合方法（如 `aggregate`）与其它 `db.xxx(...)` 暂不支持，返回 1105。

  其余既非 SQL 也非上述 shell 命令的语句返回 1105。`SELECT` 的语法：

  ```sql
  SELECT * | expr [AS alias] | agg [AS alias], ...
  FROM [db.]collection
  [WHERE cond] [ORDER BY field [ASC|DESC], ...] [LIMIT n | LIMIT m, n | LIMIT n OFFSET m]
  ```

  - **表结构来自采样**：mongo 没有 mapping，网关读取集合最先返回的 200 个文档推断列：子文档展开为 `a.b` 列，`_id` 排在最前，其余按名称排序；数组与空子文档为 `json`；同一字段类型不同时取较宽的数值类型（`int` < `bigint` < `double` < `decimal(65,30)`），其余为 `json`。类型映射：`string` → `text`，`int` → `int`，`long` → `bigint`，`double` → `double`，`decimal` → `decimal(65,30)`，`bool` → `tinyint(1)`，`date` → `datetime(3)`，`ObjectId` → `varchar(24)`，UUID → `varchar(36)`，二进制 → `blob`，其余 → `text`。`SHOW COLUMNS` 的 `Comment`（`FULL`）与 `SHOW CREATE TABLE` 的列注释给出 BSON 类型；`_id` 为 `NOT NULL` 与 `PRI`。集合为空时只有 `_id`；只出现在其余文档中的字段不会出现在 `SELECT *` 与 `SHOW COLUMNS` 中，但查询时可以直接引用。
  - **字段不要求存在**：与 es 不同，`WHERE`、`ORDER BY`、选择列表中引用采样中没有的字段不会返回 1054，缺失的字段按 `NULL` 处理（`WHERE` 下推给 mongo，字段不存在的文档不会匹配 `=` 等比较）。嵌套字段写作 `user.id`，也可以整体用反引号括起。查询不存在的集合返回空结果（`SHOW COLUMNS`、`SHOW CREATE TABLE`、`SHOW INDEX` 返回 1146）。以 `$` 开头的字段名（路径中任一片段）返回 1105，mongo 会把它们当作操作符。
  - **下推给 mongo 的条件**：`AND`、`OR`、`NOT`、括号，以及字段与字面量的 `= != <> < <= > >=`、`[NOT] IN`、`[NOT] BETWEEN`、`[NOT] LIKE`、`[NOT] MATCH`、`IS [NOT] NULL`，转为 `find` 的 filter。`=` 对数组字段匹配任一元素；`0`、`1` 同时匹配布尔值（`flag = 1` 匹配 `true`，`flag = 0` 匹配 `false`）；字符串字面量在字段是 `ObjectId` 时转为 `ObjectId`（24 位十六进制），在字段是日期时按 UTC 转为日期，格式 `'2024-01-02'`、`'2024-01-02 03:04:05[.fff]'` 或 ISO 8601，此时才会读取采样。`LIKE` 转为正则（`%` → `.*`，`_` → `.`，`\` 转义，整体匹配，区分大小写）。`NOT`、`!=` 与 mongo 的语义一致：缺失该字段的文档也会匹配（MySQL 中 `NULL` 不匹配）。比较只匹配同类型的值（如 `n > 1` 不匹配字符串）。
  - **全文检索用 `MATCH`**：`field [NOT] MATCH 'text'` 把文本按空白切成词，字段值包含任一词即命中，不区分大小写，例如 `WHERE msg MATCH 'hello world'`。这不是 mongo 的 `$text`（它要求文本索引且不能指定字段），没有分词与词干处理，是正则的子串匹配，大集合上较慢。
  - **JSON 函数与 `->`、`->>`**：用法同 es。路径只含键且存在于采样结果中时（如 `JSON_EXTRACT(user, '$.id') = 7`、`user->>'$.id' > 3`、`ORDER BY attrs->>'$.env'`、`SUM(user->>'$.id')`）对应子文档的路径 `user.id`，由 mongo 执行；`JSON_CONTAINS_PATH` 对应字段非空，`JSON_CONTAINS(col, '标量'[, path])` 对应等值。字段是字符串形式的 JSON 文本（路径在文档里不存在）、路径含下标或通配符时，在网关求值。
  - **mongo 不能执行的条件在网关处理**：规则与 es 相同——`WHERE` 或 `ORDER BY` 中含表达式、函数、字段与字段的比较等时，`AND` 连接的条件拆开，能下推的部分仍发给 mongo，`OR`、`NOT` 中有一处在网关计算则整个在网关计算；网关向 mongo 取回候选文档（最多 10000 个），在网关过滤、排序、分页。候选文档超过 10000 返回 1105，网关条件不能与聚合函数一起使用，`MATCH` 也不能出现在含网关条件的 `OR`、`NOT` 中。
  - **聚合**：只支持不带 `GROUP BY` 的 `COUNT(*)`、`COUNT([DISTINCT] f)`、`SUM`、`AVG`、`MIN`、`MAX`，不能与普通字段混用（1140），结果为一行，用 `aggregate` 管道执行。`COUNT(f)` 不计 `null` 与缺失；`COUNT(DISTINCT f)` 是精确去重（在 mongo 中收集去重集合，基数很大时占用内存）；没有匹配时 `COUNT`、`SUM` 为 `0`（`SUM` 与 es 一致，MySQL 为 `NULL`），其余为 `NULL`。
  - 不带聚合函数时必须带 `LIMIT`，受 `max_query_limit`、`max_query_offset` 限制；`ORDER BY` 升序时 `NULL`（含缺失）在前，降序时在后，与 MySQL 一致。`SELECT` 只取回用到的字段（投影）。大 `OFFSET` 在 mongo 中需要跳过文档，较慢。
  - 结果列转为文本：布尔为 `1`/`0`，`ObjectId` 为十六进制串，日期为 `YYYY-MM-DD HH:MM:SS.fff`（UTC），UUID 带连字符，`Decimal128` 与数字保持精度，子文档与数组为 JSON 文本（键按字节序排序），缺失的字段与 `null` 为 `NULL`。
  - `SHOW INDEX` 返回集合的真实索引（每个键一行）：`Non_unique` 为 0 表示唯一（`_id_` 总是唯一），`Collation` 为 `A`/`D`（升序/降序），`text`、`hashed`、`2dsphere` 等特殊索引的 `Collation` 为 `NULL`，`Index_type` 分别为 `FULLTEXT`、`HASH`、`SPATIAL`，其余为 `BTREE`；稀疏、TTL、部分索引记在 `Index_comment`。
  - `SHOW TABLE STATUS` 逐个集合用 `$collStats` 读取：`Rows` 为文档数，`Avg_row_length` 为平均文档大小，`Data_length` 为数据大小，`Engine` 为 `MongoDB`，`Create_time` 为 `NULL`；视图或没有权限时统计列为 `NULL`。集合很多时较慢。**mongo_shared** 中 `Rows`、`Data_length` 是各分片之和，`Comment` 为 `shards=N`（多于一个分片时）；查询经 mongos 路由，对分片集合同样有效，表结构采样与查询的结果顺序以 mongos 返回为准。**mongo** 按 `read_preference` 选择读取的节点，从节点上的数据可能落后。
  - **INSERT**：`INSERT [INTO] [db.]collection (col, ...) VALUES (v, ...)[, (v, ...)]`，每行一个文档，最多 1000 行，用 `insertMany` 按顺序写入，需要 `WRITE` 权限。
    - 列名必须指定（否则 1105）。列名可以是嵌套路径（`user.id`），不能包含以 `$` 开头的片段（与 `SELECT` 一样返回 1105）。列名不要求出现在采样得到的列中，`a` 与 `a.b` 同时出现时返回 1105。
    - `_id` 列作为文档的 `_id`，不能为 NULL（1048）；不指定时由 mongo 生成。与已有文档的 `_id` 重复时返回 1062。集合不存在时自动创建，与 mongo 一致，不返回 1146。
    - 值的规则与 es 相同（只能是字面量，见上文）。字符串字面量在采样得到的字段是 `ObjectId` 时（24 位十六进制）转为 `ObjectId`，是日期时按 UTC 转为日期，其余保持字符串。字段是布尔时，整数 `0`、`1` 转为 `false`、`true`，与查询一致。只有语句中含字符串或整数字面量时才采样，采样规则同 `SELECT`。
    - 多行不是原子的：遇到错误时之前的行可能已经写入。
  - **UPDATE**：`UPDATE [db.]collection SET col = v[, col = v ...] WHERE cond [LIMIT n]`，需要 `WRITE` 权限。
    - 列名与 INSERT 相同，可以是嵌套路径（`user.id`），用 `$set` 只改该字段，其余字段保持不变。`_id` 不能更新（1105）。集合不存在返回 1146。值的规则同 INSERT：字符串在字段是 `ObjectId` 或日期时转换，整数 `0`、`1` 在字段是布尔时转为 `false`、`true`。
    - 必须带 `WHERE`（否则 1105），不支持 `ORDER BY`、`LIMIT m,n`、`OFFSET`。可选 `LIMIT n`（字面量，受 `max_query_limit` 约束）：`LIMIT 1` 用 `updateOne`；无 `LIMIT` 或 `n>1` 用 `updateMany`（`n>1` 时语法接受但不生效，原生无限量）；`LIMIT 0` 不访问后端。`WHERE` 的写法与 `SELECT` 相同，但只能是 mongo 能执行的条件，含网关条件时返回 1105。
    - 多文档不是原子的：遇到错误时已更新的文档不会回滚。返回的影响行数为实际被修改的文档数（值未变的文档不计入）。
  - **DELETE**：`DELETE FROM [db.]collection WHERE cond`，用 `deleteMany` 删除，需要 `WRITE` 权限。
    - 必须带 `WHERE`（否则 1105），不支持 `LIMIT`、`ORDER BY`、多表删除。集合不存在返回 1146。`WHERE` 的写法与 `SELECT` 相同，但只能是 mongo 能执行的条件，含网关条件时返回 1105。
    - 多文档不是原子的：遇到错误时已删除的文档不会回滚。返回的影响行数为实际删除的文档数。
  - **DROP TABLE**：`DROP TABLE [IF EXISTS] [db.]collection`，删除整个集合，需要 `ADMIN` 权限。
    - 只支持单表；不支持 `TEMPORARY`、多表、`CASCADE` / `RESTRICT`。`DROP DATABASE` 由网关管理连接，不会删除 mongo 中的库或集合；`DROP INDEX` 等其它形式返回 1105。
    - 集合不存在返回 1146；带 `IF EXISTS` 时视为成功。
    - 不支持 `INSERT ... SELECT`、`ON DUPLICATE KEY UPDATE`、`REPLACE` 与其它 DDL，返回 1105 或 1064。mongo 返回的错误以 1105 返回。
- 不带 `FROM` 的 `SELECT`：未选库时由网关计算；已选库（会话 `USE` 或 `USE name SELECT ...`）时转发给后端。发往 mysql 时无 `FROM` 不强制 `LIMIT`。

支持预处理语句（`COM_STMT_PREPARE` / `EXECUTE` / `CLOSE` / `RESET` / `SEND_LONG_DATA`）：网关在会话内保存 SQL，执行时按绑定参数插值为字面量后走与文本协议相同的转发与守卫规则；结果集以二进制行协议返回。不透传后端原生预处理。

## 审计

`audit_log` 开启时，每条客户端执行的 SQL 都会写入日志（含账号、来源、耗时、结果）。`IDENTIFIED` / `PASSWORD` 之后的字符串字面量会被替换为空字符串 `''`，但 `host_from` / `host_to` 的值不打码；含凭据的语句失败时不记录错误详情。

## 开发

```bash
gofmt -l .
go vet ./...
go test -race ./...
```

mongo 的集成测试需要真实的 mongo，默认跳过。设置环境变量后运行（副本集与 mongos 可以只测其一；测试在随机命名的库中建集合，结束时删除该库）：

```bash
DATAFLOW_TEST_RMONGO=127.0.0.1:27017 DATAFLOW_TEST_RMONGO_REPLSET=rs0 \
DATAFLOW_TEST_SMONGO=127.0.0.1:27018 \
go test ./server -run MongoIntegration -v
```
