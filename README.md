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

下面列出的是网关自己处理的语句。其余语句（包括与它们同名关键字的其它形式，如 `CREATE TABLE`、`SELECT ... FROM`）会转发给 `USE` 选中的外部库，见 [转发](#转发)。除特别说明外，语句末尾的 `;` 可有可无，关键字不区分大小写，名称可用反引号引用。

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

-- redis 集群，节点返回内网 IP 时用 host_from -> host_to 换成外网 IP
CREATE DATABASE redis WITH (
    type = 'credis', host = '203.0.113.10', port = 7001, password = 'your-redis-password',
    host_from = '172.16.0.10', host_to = '203.0.113.10'
);

DROP DATABASE [IF EXISTS] db;

SHOW CREATE DATABASE db;
```

支持的类型（`type`）与选项，没列出的选项会被拒绝（返回 1105）：

| type | 说明 | 必填 | 可选（默认值） | 业务代码获取 |
| --- | --- | --- | --- | --- |
| `mysql` | MySQL | `host`、`user`、`database` | `port`（3306）、`password`，以及下表的数值选项 | `GetDatabase(name).SQL`（`*sql.DB`） |
| `sredis` | Redis 单机 | `host` | `port`（6379）、`user`、`password`、`database`（库序号，非负整数，默认 0），以及下表的数值选项 | `GetDatabase(name).Redis`（`redis.UniversalClient`，`sredis` 实际是 `*redis.Client`） |
| `credis` | Redis Cluster | `host` | `port`（6379）、`user`、`password`、`host_from`、`host_to`，以及下表的数值选项 | `GetDatabase(name).Redis`（`redis.UniversalClient`，`credis` 实际是 `*redis.ClusterClient`） |

数值选项（超时、连接池等）都是整数，时间单位为秒。未指定时使用括号中的默认值，取值超出范围返回 1105：

| 选项 | mysql（默认值，范围） | sredis / credis（默认值，范围） | 说明 |
| --- | --- | --- | --- |
| `connect_timeout` | 5（1–300） | 5（1–300） | 建立连接的超时，也用于创建时的 ping |
| `read_timeout` | 30（1–3600） | 3（1–300） | 读超时，防止请求长时间挂起。需要执行更慢的查询时调大 |
| `write_timeout` | 30（1–3600） | 3（1–300） | 写超时 |
| `max_open_conns` | 100（1–1000） | — | 连接池最大连接数 |
| `max_idle_conns` | 50（0–1000） | — | 连接池最大空闲连接数 |
| `conn_max_lifetime` | 1800（0–86400） | — | 连接最长存活时间，0 表示不限 |
| `conn_max_idle_time` | 300（0–86400） | 300（1–86400） | 连接最长空闲时间，0 表示不限（redis 不接受 0）。应小于中间负载均衡器的空闲断开时间 |
| `pool_size` | — | 100（1–1000） | 连接池大小。credis 下每个主节点各有这么多连接 |
| `min_idle_conns` | — | 10（0–1000） | 连接池保持的最少空闲连接数 |
| `max_retries` | — | 3（0–10） | 网络错误时的重试次数，0 表示不重试 |

- 数值选项未指定时不保存，也不出现在 `create_sql` 中，而是在连接时取当前版本的默认值。因此升级后，未指定这些选项的已有连接会在下次启动时使用新默认值（如 mysql 的 `max_open_conns` 从不限变为 100）。需要固定某个值时，建连时显式指定即可。
- `host` 是主机名或 IP，`database` 是外部数据库中的库名；`type` 对所有类型必填，不区分大小写。
- `credis` 的 `host:port` 是种子节点，其余节点由集群返回。集群返回的节点地址可能是内网 IP，外网连不上，此时用 `host_from` / `host_to` 把节点地址里的主机部分（精确匹配，端口不变）换成外网地址。两者**必须成对出现**，都不填就不替换；只填一个返回 1105。创建时会 ping 所有主节点，所以替换后的地址不可达会直接报错。
- 业务代码通过 `app.GetDatabase(name)` 取得 `*app.Database`（不存在返回 `nil`），用它的 `Type` 判断类型，再用对应字段：`mysql` 用 `SQL`，`sredis` / `credis` 用 `Redis`，其余字段为 `nil`。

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
- `max_query_limit`（默认 10000，≥ 1）与 `max_query_offset`（默认 1000000，≥ 0）控制转发 SQL 的拦截阈值，见 [转发](#转发)。只能通过 `SET GLOBAL` 修改，值必须是整数，否则返回 1231。两个值缓存在内存中，转发时不读 `meta.db`，修改后立即生效，重启时从 `meta.db` 恢复；缺失或无效时使用默认值。已有的 `meta.db` 启动时会自动补上这两个变量。

### 其他

| 语句 | 说明 |
| --- | --- |
| `SELECT expr [AS alias], ...` | 仅支持不带 `FROM` 的查询：变量、字面量、`VERSION()`、`DATABASE()`、`USER()`、`CURRENT_USER()`、`CONNECTION_ID()`，可带 `LIMIT`。带 `FROM` 的查询转发给当前库。需要 `READ` |
| `SHOW DATABASES` | 列出所有外部连接的名称（`Database` 列），按名称排序，数据来自 `meta.db` 的 `databases` 表。需要 `READ` |
| `USE name` | 修改会话的当前库名，`DATABASE()` 会返回它。不校验是否存在，转发时若库不存在返回 1049 |

### 转发

`USE name` 选中外部库后，网关自己处理的语句之外的语句都原样转发给该库，目标由库的 `type` 决定。未选库时返回 1046。

SQL 语句中表名带库名（如 `` SELECT * FROM `db`.`t` ``）时，语句转发给 `db` 这个库，忽略 `USE` 选中的库，因此可以不选库。库名按网关中的名字查找，不存在返回 1049。库名只在表名位置识别（`FROM`、`JOIN`、`UPDATE`、`INTO`、`TABLE`，以及 `FROM` 子句中逗号之后），列引用如 `t.id` 不算。同一条语句引用多个库时返回 1105。转发前，库名限定会改写为该库的真实库名（`database` 选项，如 `` `shop_real`.`t` ``），因此网关库名与 MySQL 中的库名可以不同；`database` 为空时不改写。

- **mysql**：语句发给 MySQL 执行，结果集或影响行数原样返回，错误码与 SQLSTATE 也原样返回。转发前做本地预检：必须是单条语句，首个关键字为下表之一，括号配对。其余语法由 MySQL 服务端判断。不转发事务语句（`BEGIN`、`COMMIT` 等）和非网关形式的 `SET`，返回 1064。

  | 首个关键字 | 所需权限 |
  | --- | --- |
  | `SELECT`、`SHOW`、`DESC`、`DESCRIBE`、`EXPLAIN` | `READ` |
  | `INSERT`、`UPDATE`、`DELETE`、`REPLACE`、`WITH` | `WRITE` |
  | `CREATE`、`ALTER`、`DROP`、`TRUNCATE` | `ADMIN` |

  通过预检后还会拦截危险语句，违反时返回 1105，语句不会发给 MySQL。只检查最外层的子句，子查询里的 `LIMIT`、`WHERE` 不算；`WITH` 语句按其主语句（`SELECT` / `UPDATE` / `DELETE`）检查：
  - `SELECT` 必须带 `LIMIT`，`LIMIT` 不能超过 `max_query_limit`，`OFFSET` 不能超过 `max_query_offset`。`LIMIT` 的数字必须是字面量，三种写法 `LIMIT n`、`LIMIT offset, n`、`LIMIT n OFFSET offset` 都会检查。因此 `SELECT COUNT(*) FROM t` 这类聚合查询也要写 `LIMIT`；
  - `UPDATE`、`DELETE` 必须带 `WHERE`（不判断条件是否恒真）；
  - 语句含 `/*! ... */`、`/*M! ... */` 时拒绝，MySQL 会执行其中的内容，绕过上面的检查。

- **sredis / credis**：按空白切分命令，支持 `"..."` 与 `'...'` 引号。转发前检查：
  - 首个词是上表中的 SQL 关键字时返回 1064（SQL 不能发给 redis）；
  - 命令名必须存在于服务端的 `COMMAND` 表，参数个数须符合 arity，否则返回 1064；
  - `AUTH`、`HELLO`、`MULTI`、`EXEC`、`WATCH`、`MONITOR`、`SUBSCRIBE` 等会改变或阻塞连接状态的命令返回 1105，连接池中的连接会被多个请求复用；
  - 权限按 `COMMAND` 的 flags：`admin`、`dangerous` 需要 `ADMIN`，`write` 需要 `WRITE`，其余需要 `READ`。服务端禁用 `COMMAND` 时跳过 arity 检查，权限统一要求 `ADMIN`。
  
  结果统一为单列 `result`：数组的每个元素占一行，`nil` 为 `NULL`，其它应答占一行。`SET` 有两种形式：`SET NAMES ...`、`SET PASSWORD ...`、`SET [GLOBAL | SESSION | LOCAL] name = ...`、`SET @@var = ...` 由网关处理，其余（如 `SET key value`）转发。`SELECT` 不带 `FROM` 时始终由网关处理，不转发给 redis（库序号使用 `database` 选项指定）。
- 不带 `FROM` 的 `SELECT` 始终由网关处理，即使当前库是外部库，因此 `SELECT NOW()` 在 mysql 库中会得到网关的函数不存在错误。

不支持预处理语句（`COM_STMT_PREPARE`），请使用文本协议。

## 审计

`audit_log` 开启时，每条客户端执行的 SQL 都会写入日志（含账号、来源、耗时、结果）。`IDENTIFIED` / `PASSWORD` 之后的字符串字面量会被替换为空字符串 `''`，但 `host_from` / `host_to` 的值不打码；含凭据的语句失败时不记录错误详情。

## 开发

```bash
gofmt -l .
go vet ./...
go test -race ./...
```
