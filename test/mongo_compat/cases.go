package main

// Case 定义一条顺序依赖的 mongo 用例。同一阶段内按切片顺序执行。
type Case struct {
	ID            string
	Category      string
	SQL           string // 发给 Dataflow 的语句（SQL 或 mongo shell）；直连执行语义等价操作
	Ordered       bool
	Unordered     bool
	Guard         bool // 守卫边界；不一致计入 mismatch，标记为设计差异
	SkipDirect    bool
	SyntaxOrArity bool
	ObserveOnly   bool // 观察项；不一致计入 mismatch，标记为设计差异
	Note          string
}

func buildCases() []Case {
	const users = "compat_mongo_users"
	const logs = "compat_mongo_logs"
	const tmp = "compat_mongo_tmp"

	return []Case{
		// ---------- cleanup / lifecycle ----------
		{ID: "ddl-01", Category: "DDL", SQL: `DROP TABLE IF EXISTS ` + users, Unordered: true},
		{ID: "ddl-02", Category: "DDL", SQL: `DROP TABLE IF EXISTS ` + logs, Unordered: true},
		{ID: "ddl-03", Category: "DDL", SQL: `DROP TABLE IF EXISTS ` + tmp, Unordered: true},

		// ---------- INSERT creates collections ----------
		{ID: "ins-01", Category: "INSERT", SQL: `INSERT INTO ` + users + ` (name, age, active, score, created_at, ` + "`user.id`" + `, ` + "`user.city`" + `, level) VALUES
('Alice', 30, TRUE, 9.5, '2024-01-02 03:04:05', 7, 'Tokyo', 'info'),
('Bob', 25, FALSE, 8.0, '2024-02-03 04:05:06', 8, 'Osaka', 'warn')`},
		{ID: "ins-02", Category: "INSERT", SQL: `INSERT INTO ` + users + ` (_id, name, age, active, score, created_at, ` + "`user.id`" + `, ` + "`user.city`" + `, level) VALUES
('carol', 'Carol', 40, TRUE, 7.5, '2024-03-04 05:06:07', 9, 'Kyoto', 'info')`},
		{ID: "ins-03", Category: "INSERT", SQL: `INSERT INTO ` + logs + ` (level, msg, n) VALUES
('info', 'hello world', 1),
('warn', 'bye world', 2),
('info', 'hello there', 3)`},
		{ID: "ins-04", Category: "INSERT", SQL: `INSERT INTO ` + users + ` (_id, name, age) VALUES ('carol', 'Dup', 1)`, Note: "重复 _id → 1062"},

		// ---------- SHOW / DROP lifecycle ----------
		{ID: "ddl-04", Category: "DDL", SQL: `SHOW TABLES LIKE 'compat_mongo_%'`, Unordered: true},
		{ID: "ddl-05", Category: "DDL", SQL: `SHOW COLUMNS FROM ` + users, Unordered: true, SkipDirect: true, Note: "采样列形态；直连只做会话/一次性"},
		{ID: "ddl-06", Category: "DDL", SQL: `SHOW CREATE TABLE ` + users, Ordered: true, SkipDirect: true, Note: "CREATE 文本采样依赖；直连跳过"},
		{ID: "ddl-07", Category: "DDL", SQL: `INSERT INTO ` + tmp + ` (_id, k, v) VALUES ('t1', 'x', 1)`},
		{ID: "ddl-08", Category: "DDL", SQL: `DROP TABLE ` + tmp, Unordered: true},
		{ID: "ddl-09", Category: "DDL", SQL: `DROP TABLE IF EXISTS ` + tmp, Unordered: true},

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
		{ID: "sel-12", Category: "SELECT", SQL: `SELECT _id, name FROM ` + users + ` WHERE _id = 'carol' LIMIT 5`, Ordered: true, Note: "mongo 可用 _id"},
		{ID: "sel-13", Category: "SELECT", SQL: `SELECT level, msg FROM ` + logs + ` WHERE msg LIKE '%hello%' ORDER BY n ASC LIMIT 10`, Ordered: true, Note: "mongo LIKE→正则"},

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

		// ---------- SHELL ----------
		{ID: "sh-01", Category: "SHELL", SQL: `db.runCommand({ ping: 1 })`, Unordered: true, SkipDirect: true, Note: "应答列形态以 Dataflow 双路径为准"},
		{ID: "sh-02", Category: "SHELL", SQL: `db.` + logs + `.countDocuments({ level: 'info' })`, Ordered: true},
		{ID: "sh-03", Category: "SHELL", SQL: `db.` + users + `.find({ name: 'Carol' }).limit(5)`, Unordered: true, SkipDirect: true, Note: "shell find 列展开；双路径对比"},
		{ID: "sh-04", Category: "SHELL", SQL: `db.` + users + `.updateOne({ name: 'Carol' }, { $set: { score: 7.75 } })`, Unordered: true, SkipDirect: true, Note: "shell 结果列形态；副作用由 sh-05 校验（双路径）"},
		{ID: "sh-05", Category: "SHELL", SQL: `SELECT name, score FROM ` + users + ` WHERE name = 'Carol' LIMIT 5`, Ordered: true, SkipDirect: true, Note: "依赖 sh-04；直连跳过，只比会话/一次性"},

		// ---------- ERROR ----------
		{ID: "err-01", Category: "ERROR", SQL: `SHOW COLUMNS FROM compat_mongo_no_such`, Note: "未知集合 SHOW COLUMNS → 1146"},
		{ID: "err-02", Category: "ERROR", SQL: `SELECT name FROM compat_mongo_no_such LIMIT 5`, Ordered: true, Note: "未知集合 SELECT → 空结果"},
		{ID: "err-03", Category: "ERROR", SQL: `DROP TABLE compat_mongo_no_such`, Note: "未知集合 DROP → 1146"},
		{ID: "err-04", Category: "ERROR", SQL: `CREATE TABLE compat_mongo_x (a INT)`, SyntaxOrArity: true, SkipDirect: true, Note: "CREATE TABLE 不支持"},
		{ID: "err-05", Category: "ERROR", SQL: `SELECT name, age FROM ` + users + ` GROUP BY name LIMIT 10`, SyntaxOrArity: true, SkipDirect: true, Note: "GROUP BY 不支持"},
		{ID: "err-06", Category: "ERROR", SQL: `SELEC name FROM ` + users + ` LIMIT 1`, SyntaxOrArity: true, SkipDirect: true, Note: "语法错误"},

		// ---------- GUARD ----------
		{ID: "grd-01", Category: "GUARD", SQL: `SELECT name, age FROM ` + users, Guard: true, SkipDirect: true, Note: "无 LIMIT → 1105"},
		{ID: "grd-02", Category: "GUARD", SQL: `SELECT name FROM ` + users + ` LIMIT 10001`, Guard: true, SkipDirect: true, Note: "超大 LIMIT → 1105"},
		{ID: "grd-03", Category: "GUARD", SQL: `SELECT name FROM ` + users + ` LIMIT 1 OFFSET 100000`, Guard: true, SkipDirect: true, Note: "超大 OFFSET → 1105"},
		{ID: "grd-04", Category: "GUARD", SQL: `UPDATE ` + users + ` SET age = 1`, Guard: true, SkipDirect: true, Note: "无 WHERE UPDATE → 1105"},
		{ID: "grd-05", Category: "GUARD", SQL: `DELETE FROM ` + users, Guard: true, SkipDirect: true, Note: "无 WHERE DELETE → 1105"},
		{ID: "grd-06", Category: "GUARD", SQL: `SELECT a.name FROM ` + users + ` a JOIN ` + logs + ` b ON a.name = b.level LIMIT 10`, Guard: true, SkipDirect: true, SyntaxOrArity: true, Note: "JOIN 不支持"},
	}
}
