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

-- Elasticsearch，开启了安全认证时带 user / password，https 用 scheme 指定
CREATE DATABASE es WITH (
    type = 'es', host = '127.0.0.1', port = 9200, user = 'elastic', password = 'your-es-password', scheme = 'https'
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
| `es` | Elasticsearch | `host` | `port`（9200）、`user`、`password`（必须同时指定 `user`）、`scheme`（`http`（默认）或 `https`，不区分大小写），以及下表的数值选项 | `GetDatabase(name).ES`（`*app.ESClient`，见下文） |

数值选项（超时、连接池等）都是整数，时间单位为秒。未指定时使用括号中的默认值，取值超出范围返回 1105：

| 选项 | mysql（默认值，范围） | sredis / credis（默认值，范围） | es（默认值，范围） | 说明 |
| --- | --- | --- | --- | --- |
| `connect_timeout` | 5（1–300） | 5（1–300） | 5（1–300） | 建立连接的超时（es 含 TLS 握手），也用于创建时的 ping |
| `read_timeout` | 30（1–3600） | 3（1–300） | 30（1–3600） | 读超时，防止请求长时间挂起。需要执行更慢的查询时调大。es 为单个请求的总超时 |
| `write_timeout` | 30（1–3600） | 3（1–300） | — | 写超时 |
| `max_open_conns` | 100（1–1000） | — | — | 连接池最大连接数 |
| `max_idle_conns` | 50（0–1000） | — | 50（1–1000） | 连接池最大空闲连接数 |
| `conn_max_lifetime` | 1800（0–86400） | — | — | 连接最长存活时间，0 表示不限 |
| `conn_max_idle_time` | 300（0–86400） | 300（1–86400） | 300（0–86400） | 连接最长空闲时间，0 表示不限（redis 不接受 0）。应小于中间负载均衡器的空闲断开时间 |
| `pool_size` | — | 100（1–1000） | — | 连接池大小。credis 下每个主节点各有这么多连接 |
| `min_idle_conns` | — | 10（0–1000） | — | 连接池保持的最少空闲连接数 |
| `max_retries` | — | 3（0–10） | — | 网络错误时的重试次数，0 表示不重试 |

- 数值选项未指定时不保存，也不出现在 `create_sql` 中，而是在连接时取当前版本的默认值。因此升级后，未指定这些选项的已有连接会在下次启动时使用新默认值（如 mysql 的 `max_open_conns` 从不限变为 100）。需要固定某个值时，建连时显式指定即可。
- `es` 创建时请求 `GET /` 验证连通与认证（需返回 200），所以认证失败、`scheme` 与服务端不符都会创建失败。`user` 非空时使用 Basic 认证；证书按系统根证书校验，不支持跳过校验；不使用环境变量中的代理。`USE es` 之后可以用 SQL 查询，见 [转发](#转发)。业务代码用 `GetDatabase(name).ES.Do(ctx, method, path, body)` 发请求（`path` 以 `/` 开头，调用方关闭响应体）。
- `host` 是主机名或 IP，`database` 是外部数据库中的库名；`type` 对所有类型必填，不区分大小写。
- `credis` 的 `host:port` 是种子节点，其余节点由集群返回。集群返回的节点地址可能是内网 IP，外网连不上，此时用 `host_from` / `host_to` 把节点地址里的主机部分（精确匹配，端口不变）换成外网地址。两者**必须成对出现**，都不填就不替换；只填一个返回 1105。创建时会 ping 所有主节点，所以替换后的地址不可达会直接报错。
- 业务代码通过 `app.GetDatabase(name)` 取得 `*app.Database`（不存在返回 `nil`），用它的 `Type` 判断类型，再用对应字段：`mysql` 用 `SQL`，`sredis` / `credis` 用 `Redis`，`es` 用 `ES`，其余字段为 `nil`。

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
| `SELECT expr [AS alias], ...` | 仅支持不带 `FROM` 的查询：每列是一个表达式（见下文），可带 `LIMIT`。带 `FROM` 的查询转发给当前库。需要 `READ` |
| `SHOW DATABASES` | 列出所有外部连接的名称（`Database` 列），按名称排序，数据来自 `meta.db` 的 `databases` 表。需要 `READ` |
| `USE name` | 修改会话的当前库名，`DATABASE()` 会返回它。不校验是否存在，转发时若库不存在返回 1049 |
| `USE name <语句>` | 只对这一条语句生效：语句原样转发给 `name` 指定的库，不改变会话的当前库，见 [转发](#转发) |

#### 无 FROM 的 SELECT 表达式

`SELECT` 不带 `FROM` 时，每一列是一个表达式，网关直接计算，例如 `SELECT 102960 * 4`、`SELECT ROUND(3.14159, 2) AS pi2`。列名为别名；没有别名时为表达式的原文（字符串字面量为其内容）。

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
  | 时间 | `NOW([fsp])` / `CURRENT_TIMESTAMP` / `LOCALTIME` / `LOCALTIMESTAMP`、`CURDATE` / `CURRENT_DATE`、`CURTIME([fsp])` / `CURRENT_TIME`、`UNIX_TIMESTAMP([str])`（使用服务器本地时区） |
  | JSON | `JSON_EXTRACT(doc, path[, path]...)`（等价于 `doc->'path'`）、`doc->>'path'` / `JSON_UNQUOTE`、`JSON_VALUE(doc, path)`、`JSON_VALID`、`JSON_TYPE`、`JSON_LENGTH(doc[, path])`、`JSON_KEYS(doc[, path])`、`JSON_CONTAINS(doc, cand[, path])`、`JSON_CONTAINS_PATH(doc, 'one'\|'all', path, ...)`、`JSON_ARRAY`、`JSON_OBJECT`、`JSON_QUOTE`。结果为 JSON 文本，格式与 MySQL 一致（`", "`、`": "` 分隔，键按长度再按字节排序）；JSON 值与字符串、数字比较时先取出标量。路径支持 `$`、`.key`、`."key"`、`[n]`、`.*`、`[*]`，不支持 `**` 与 `last` |
  | 会话 | `VERSION()`、`DATABASE()` / `SCHEMA()`、`USER()`、`SESSION_USER()`、`SYSTEM_USER()`、`CURRENT_USER()`、`CONNECTION_ID()` |

- **限制**：不支持列引用（`SELECT a` 返回 1054）、子查询、聚合函数（如 `COUNT(*)`）、`CAST`、`INTERVAL`、`||` 与 `&&` 运算符、`RAND(seed)` 的序列与 MySQL 不同。所有函数都是即时求值，`AND`、`OR`、`IF`、`CASE` 的各分支都会计算，因此分支中的溢出也会报错。字符串函数的结果上限为 1 MiB，超出返回 1105。
### 转发

`USE name` 选中外部库后，网关自己处理的语句之外的语句都原样转发给该库，目标由库的 `type` 决定。未选库时返回 1046。

`USE name <语句>` 是一次性转发：`<语句>` 固定转发给 `name` 指定的库，只作用于这一条语句，不影响会话的当前库，也不受表名中库名限定的影响（不解析、不改写，语句文本原样发出）。例如：

```sql
USE db SELECT * FROM x_user LIMIT 100;   -- 发给 db，即使写成 xxx.x_user 也不改变目标，原样发出
USE sredis set test 1 1;                 -- 发给 sredis，等价于在 redis-cli 中执行 SET test 1 1
```

- `name` 为裸标识符或反引号标识符，不区分大小写；库不存在返回 1049。
- 转发前的语法预检、权限与拦截规则与普通转发完全相同（见下文各类型的说明）：mysql 的首个关键字、单条语句、括号配对、`LIMIT` / `WHERE` 规则，redis 的命令名、参数个数与禁用命令，权限按语句类型区分 `READ` / `WRITE` / `ADMIN`。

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
  - `SET` 有两种形式：`SET NAMES ...`、`SET PASSWORD ...`、`SET [GLOBAL | SESSION | LOCAL] name = ...`、`SET @@var = ...` 由网关处理，其余（如 `SET key value`）转发。`SELECT` 不带 `FROM` 时始终由网关处理，不转发给 redis（库序号使用 `database` 选项指定）。
  - `HSCAN key cursor [MATCH pattern] [COUNT count]`、`ZSCAN key cursor [MATCH pattern] [COUNT count]`：列名为 `cursor`、`key`、`value`，每个字段（ZSCAN 为成员）占一行，`key` 为字段名或成员，`value` 为值（ZSCAN 为分数）。每行都带本次应答的下一游标 `cursor`，客户端取任意一行的 `cursor` 即可继续翻页，`cursor` 为 `0` 时遍历结束；本页没有元素时仍返回一行，`key`、`value` 为 `NULL`，保证游标不丢失；
  - `SCAN cursor [MATCH pattern] [COUNT count]`、`SSCAN key cursor [MATCH pattern] [COUNT count]`：列名为 `cursor`、`value`，每个元素占一行，`value` 为键名或集合成员。与 `HSCAN` 相同，每行都带下一游标 `cursor`，本页没有元素时仍返回一行，`value` 为 `NULL`；
- **es**：`SHOW CREATE TABLE`、`SHOW COLUMNS`、`SHOW INDEX` 按 mapping 返回表结构（index 视为表，嵌套对象展开为 `a.b` 列），`SELECT` 转成 `_search` 请求，其余语句返回 1105。`SELECT` 的语法：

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
- 不带 `FROM` 的 `SELECT` 始终由网关计算，即使当前库是外部库，不会发给外部库。需要在外部库中计算的表达式，请用 `USE name SELECT ... LIMIT n` 的形式。

不支持预处理语句（`COM_STMT_PREPARE`），请使用文本协议。

## 审计

`audit_log` 开启时，每条客户端执行的 SQL 都会写入日志（含账号、来源、耗时、结果）。`IDENTIFIED` / `PASSWORD` 之后的字符串字面量会被替换为空字符串 `''`，但 `host_from` / `host_to` 的值不打码；含凭据的语句失败时不记录错误详情。

## 开发

```bash
gofmt -l .
go vet ./...
go test -race ./...
```
