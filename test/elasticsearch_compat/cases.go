package main

// Case 定义一条顺序依赖的 ES/SQL 用例。同一阶段内按切片顺序执行。
type Case struct {
	ID       string
	Category string
	// SQL 为发给 Dataflow 的语句（不含 USE 前缀）。直连阶段执行语义等价 REST。
	SQL string
	// Ordered：结果行按顺序比较（带确定性 ORDER BY 的 SELECT）。
	Ordered bool
	// Unordered：按多重集合比较（默认无 ORDER BY 的查询 / SHOW）。
	Unordered bool
	// Guard：守卫边界。直连成功或不适用 vs Dataflow 1105 记为预期现象，不计入产品缺陷。
	Guard bool
	// SkipDirect：直连阶段跳过（网关专用语义 / 仅 Dataflow 路径）；只比较会话 vs 一次性。
	SkipDirect bool
	// SyntaxOrArity：语法类错误，不要求错误文案一致。
	SyntaxOrArity bool
	// RefreshAfter：执行成功后对 compat_elasticsearch_* 做 _refresh（INSERT 可见性）。
	RefreshAfter bool
	// ObserveOnly：观察项（如 _id 不能出现在 WHERE），记入报告但不计入主对比缺陷。
	ObserveOnly bool
	Note        string
}

func buildCases() []Case {
	const users = "compat_elasticsearch_users"
	const logs = "compat_elasticsearch_logs"
	const tmp = "compat_elasticsearch_tmp"

	return []Case{
		// ---------- DDL ----------
		{ID: "ddl-01", Category: "DDL", SQL: `DROP TABLE IF EXISTS ` + users, Unordered: true},
		{ID: "ddl-02", Category: "DDL", SQL: `DROP TABLE IF EXISTS ` + logs, Unordered: true},
		{ID: "ddl-03", Category: "DDL", SQL: `DROP TABLE IF EXISTS ` + tmp, Unordered: true},
		{ID: "ddl-04", Category: "DDL", SQL: `CREATE TABLE ` + users + ` (
  name VARCHAR(64),
  age BIGINT,
  active TINYINT(1),
  score DOUBLE,
  created_at DATETIME,
  ` + "`user.id`" + ` BIGINT,
  ` + "`user.city`" + ` VARCHAR(64)
)`, Unordered: true},
		{ID: "ddl-05", Category: "DDL", SQL: `CREATE TABLE ` + logs + ` (
  level VARCHAR(32),
  msg TEXT,
  n BIGINT
)`, Unordered: true},
		{ID: "ddl-06", Category: "DDL", SQL: `SHOW TABLES LIKE 'compat_elasticsearch_%'`, Unordered: true},
		{ID: "ddl-07", Category: "DDL", SQL: `SHOW COLUMNS FROM ` + users, Unordered: true},
		{ID: "ddl-08", Category: "DDL", SQL: `SHOW CREATE TABLE ` + users, Ordered: true, SkipDirect: true, Note: "CREATE 文本含 COMMENT 等，直连只做会话/一次性对比"},
		{ID: "ddl-09", Category: "DDL", SQL: `ALTER TABLE ` + users + ` ADD COLUMN level VARCHAR(32)`, Unordered: true},
		{ID: "ddl-10", Category: "DDL", SQL: `SHOW COLUMNS FROM ` + users + ` LIKE 'level'`, Unordered: true},
		{ID: "ddl-11", Category: "DDL", SQL: `CREATE TABLE IF NOT EXISTS ` + users + ` (name VARCHAR(64))`, Unordered: true, Note: "IF NOT EXISTS 已存在应成功"},
		{ID: "ddl-12", Category: "DDL", SQL: `CREATE TABLE ` + tmp + ` (k VARCHAR(32), v BIGINT)`, Unordered: true},
		{ID: "ddl-13", Category: "DDL", SQL: `DROP TABLE ` + tmp, Unordered: true},
		{ID: "ddl-14", Category: "DDL", SQL: `DROP TABLE IF EXISTS ` + tmp, Unordered: true},

		// ---------- INSERT ----------
		{ID: "ins-01", Category: "INSERT", SQL: `INSERT INTO ` + users + ` (name, age, active, score, created_at, ` + "`user.id`" + `, ` + "`user.city`" + `, level) VALUES
('Alice', 30, TRUE, 9.5, '2024-01-02 03:04:05', 7, 'Tokyo', 'info'),
('Bob', 25, FALSE, 8.0, '2024-02-03 04:05:06', 8, 'Osaka', 'warn')`, RefreshAfter: true},
		{ID: "ins-02", Category: "INSERT", SQL: `INSERT INTO ` + users + ` (_id, name, age, active, score, created_at, ` + "`user.id`" + `, ` + "`user.city`" + `, level) VALUES
('carol', 'Carol', 40, TRUE, 7.5, '2024-03-04 05:06:07', 9, 'Kyoto', 'info')`, RefreshAfter: true},
		{ID: "ins-03", Category: "INSERT", SQL: `INSERT INTO ` + logs + ` (level, msg, n) VALUES
('info', 'hello world', 1),
('warn', 'bye world', 2),
('info', 'hello there', 3)`, RefreshAfter: true},
		{ID: "ins-04", Category: "INSERT", SQL: `INSERT INTO ` + users + ` (_id, name, age) VALUES ('carol', 'Dup', 1)`, Note: "重复 _id → 1062"},

		// ---------- SELECT ----------
		{ID: "sel-01", Category: "SELECT", SQL: `SELECT name, age, active, score, ` + "`user.city`" + `, level FROM ` + users + ` ORDER BY name ASC LIMIT 10`, Ordered: true},
		{ID: "sel-02", Category: "SELECT", SQL: `SELECT name, age FROM ` + users + ` WHERE age >= 30 ORDER BY age DESC LIMIT 10`, Ordered: true},
		{ID: "sel-03", Category: "SELECT", SQL: `SELECT name FROM ` + users + ` WHERE name = 'Alice' LIMIT 5`, Ordered: true},
		{ID: "sel-04", Category: "SELECT", SQL: `SELECT name, age FROM ` + users + ` WHERE age BETWEEN 26 AND 35 LIMIT 10`, Unordered: true},
		{ID: "sel-05", Category: "SELECT", SQL: `SELECT name FROM ` + users + ` WHERE ` + "`user.city`" + ` IN ('Tokyo', 'Kyoto') ORDER BY name LIMIT 10`, Ordered: true},
		{ID: "sel-06", Category: "SELECT", SQL: `SELECT name FROM ` + users + ` WHERE name LIKE 'A%' LIMIT 10`, Unordered: true},
		{ID: "sel-07", Category: "SELECT", SQL: `SELECT level, msg FROM ` + logs + ` WHERE msg MATCH 'hello' ORDER BY n ASC LIMIT 10`, Ordered: true},
		{ID: "sel-08", Category: "SELECT", SQL: `SELECT name, age FROM ` + users + ` WHERE active = TRUE ORDER BY name LIMIT 10`, Ordered: true},
		{ID: "sel-09", Category: "SELECT", SQL: `SELECT name FROM ` + users + ` WHERE name = 'no_such' LIMIT 5`, Ordered: true, Note: "空结果"},
		{ID: "sel-10", Category: "SELECT", SQL: `SELECT name, age FROM ` + users + ` ORDER BY age ASC LIMIT 1 OFFSET 1`, Ordered: true},
		{ID: "sel-11", Category: "SELECT", SQL: `SELECT name, age + 1 AS age1, UPPER(level) AS lv FROM ` + users + ` WHERE name = 'Alice' LIMIT 5`, Ordered: true, SkipDirect: true, Note: "网关表达式列"},
		{ID: "sel-12", Category: "SELECT", SQL: `SELECT * FROM ` + users + ` ORDER BY name LIMIT 10`, Ordered: true, Note: "SELECT * 列与 mapping 一致"},

		// ---------- AGG ----------
		{ID: "agg-01", Category: "AGG", SQL: `SELECT COUNT(*) FROM ` + users, Ordered: true},
		{ID: "agg-02", Category: "AGG", SQL: `SELECT COUNT(*) FROM ` + users + ` WHERE active = TRUE`, Ordered: true},
		{ID: "agg-03", Category: "AGG", SQL: `SELECT AVG(score), MAX(age), MIN(age), SUM(age) FROM ` + users, Ordered: true},
		{ID: "agg-04", Category: "AGG", SQL: `SELECT COUNT(*) FROM ` + logs + ` WHERE level = 'info'`, Ordered: true},

		// ---------- UPDATE / DELETE ----------
		{ID: "upd-01", Category: "UPDATE", SQL: `UPDATE ` + users + ` SET age = 31, ` + "`user.city`" + ` = 'Nara' WHERE name = 'Alice'`},
		{ID: "upd-02", Category: "UPDATE", SQL: `SELECT name, age, ` + "`user.city`" + ` FROM ` + users + ` WHERE name = 'Alice' LIMIT 5`, Ordered: true},
		{ID: "del-01", Category: "DELETE", SQL: `DELETE FROM ` + users + ` WHERE name = 'Bob'`},
		{ID: "del-02", Category: "DELETE", SQL: `SELECT name FROM ` + users + ` ORDER BY name LIMIT 10`, Ordered: true},

		// ---------- ERROR ----------
		{ID: "err-01", Category: "ERROR", SQL: `SELECT name FROM compat_elasticsearch_no_such LIMIT 5`, Note: "未知表 → 1146"},
		{ID: "err-02", Category: "ERROR", SQL: `SELECT no_col FROM ` + users + ` LIMIT 5`, Note: "未知列 → 1054"},
		{ID: "err-03", Category: "ERROR", SQL: `SELECT name FROM ` + users + ` WHERE no_col = 1 LIMIT 5`, Note: "WHERE 未知列 → 1054"},
		{ID: "err-04", Category: "ERROR", SQL: `SELECT level FROM ` + logs + ` WHERE msg LIKE '%hello%' LIMIT 5`, Note: "text 上 LIKE → 1105"},
		{ID: "err-05", Category: "ERROR", SQL: `SELECT name, age FROM ` + users + ` GROUP BY name LIMIT 10`, SyntaxOrArity: true, SkipDirect: true, Note: "GROUP BY 不支持"},
		{ID: "err-06", Category: "ERROR", SQL: `SELEC name FROM ` + users + ` LIMIT 1`, SyntaxOrArity: true, SkipDirect: true, Note: "语法错误"},

		// ---------- OBSERVE (_id) ----------
		{ID: "obs-01", Category: "OBSERVE", SQL: `SELECT _id, name FROM ` + users + ` LIMIT 5`, ObserveOnly: true, SkipDirect: true, Note: "_id 不能出现在 SELECT 列表"},
		{ID: "obs-02", Category: "OBSERVE", SQL: `SELECT name FROM ` + users + ` WHERE _id = 'carol' LIMIT 5`, ObserveOnly: true, SkipDirect: true, Note: "_id 不能出现在 WHERE"},

		// ---------- GUARD ----------
		{ID: "grd-01", Category: "GUARD", SQL: `SELECT name, age FROM ` + users, Guard: true, SkipDirect: true, Note: "无 LIMIT → 1105"},
		{ID: "grd-02", Category: "GUARD", SQL: `SELECT name FROM ` + users + ` LIMIT 10001`, Guard: true, SkipDirect: true, Note: "超大 LIMIT → 1105"},
		{ID: "grd-03", Category: "GUARD", SQL: `SELECT name FROM ` + users + ` LIMIT 1 OFFSET 100000`, Guard: true, SkipDirect: true, Note: "超大 OFFSET → 1105"},
		{ID: "grd-04", Category: "GUARD", SQL: `UPDATE ` + users + ` SET age = 1`, Guard: true, SkipDirect: true, Note: "无 WHERE UPDATE → 1105"},
		{ID: "grd-05", Category: "GUARD", SQL: `DELETE FROM ` + users, Guard: true, SkipDirect: true, Note: "无 WHERE DELETE → 1105"},
		{ID: "grd-06", Category: "GUARD", SQL: `SELECT a.name FROM ` + users + ` a JOIN ` + logs + ` b ON a.name = b.level LIMIT 10`, Guard: true, SkipDirect: true, SyntaxOrArity: true, Note: "JOIN 不支持"},
	}
}
