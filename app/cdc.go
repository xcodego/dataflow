package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// CDC 状态。
const (
	CDCStatusRunning = "running"
	CDCStatusPaused  = "paused"
)

var (
	ErrCDCExists   = errors.New("cdc already exists")
	ErrCDCNotFound = errors.New("cdc not found")
)

// CDCConfig 是一条 CDC 任务定义，对应 cdcs 表中的一行。
type CDCConfig struct {
	Name        string
	SrcDB       string
	DstDB       string
	Topic       string
	KeyTemplate string // 可选；空表示 Kafka 消息无 key
	Status      string
	Checkpoint  string
}

// initCDCTable 创建 cdcs 表（已有 meta.db 也补建），并补齐后加列。
func initCDCTable() error {
	_, err := Meta.Exec(`CREATE TABLE IF NOT EXISTS cdcs (
		name TEXT PRIMARY KEY,
		src_db TEXT NOT NULL,
		dst_db TEXT NOT NULL,
		topic TEXT NOT NULL,
		status TEXT NOT NULL,
		checkpoint TEXT NOT NULL DEFAULT '',
		create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
	)`)
	if err != nil {
		return err
	}
	var has int
	if err := Meta.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('cdcs') WHERE name = 'key_template'`).Scan(&has); err != nil {
		return err
	}
	if has == 0 {
		if _, err := Meta.Exec(`ALTER TABLE cdcs ADD COLUMN key_template TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	return nil
}

// AddCDC 写入一条 CDC；名称已存在返回 ErrCDCExists。
func AddCDC(ctx context.Context, c CDCConfig) error {
	c.Name = strings.ToLower(c.Name)
	c.SrcDB = strings.ToLower(c.SrcDB)
	c.DstDB = strings.ToLower(c.DstDB)
	if c.Status == "" {
		c.Status = CDCStatusRunning
	}
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	res, err := Meta.ExecContext(ctx,
		`INSERT OR IGNORE INTO cdcs (name, src_db, dst_db, topic, key_template, status, checkpoint) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		c.Name, c.SrcDB, c.DstDB, c.Topic, c.KeyTemplate, c.Status, c.Checkpoint)
	if err != nil {
		return fmt.Errorf("save cdc %s: %w", c.Name, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("save cdc %s: %w", c.Name, err)
	}
	if n == 0 {
		return ErrCDCExists
	}
	return nil
}

// GetCDC 按名称读取；不存在返回 ErrCDCNotFound。
func GetCDC(ctx context.Context, name string) (CDCConfig, error) {
	name = strings.ToLower(name)
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	var c CDCConfig
	err := Meta.QueryRowContext(ctx,
		`SELECT name, src_db, dst_db, topic, key_template, status, checkpoint FROM cdcs WHERE name = ?`, name).
		Scan(&c.Name, &c.SrcDB, &c.DstDB, &c.Topic, &c.KeyTemplate, &c.Status, &c.Checkpoint)
	if errors.Is(err, sql.ErrNoRows) {
		return CDCConfig{}, ErrCDCNotFound
	}
	if err != nil {
		return CDCConfig{}, fmt.Errorf("get cdc %s: %w", name, err)
	}
	return c, nil
}

// ListCDCs 返回全部 CDC 定义。
func ListCDCs(ctx context.Context) ([]CDCConfig, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	rows, err := Meta.QueryContext(ctx,
		`SELECT name, src_db, dst_db, topic, key_template, status, checkpoint FROM cdcs ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("list cdcs: %w", err)
	}
	defer rows.Close()
	var out []CDCConfig
	for rows.Next() {
		var c CDCConfig
		if err := rows.Scan(&c.Name, &c.SrcDB, &c.DstDB, &c.Topic, &c.KeyTemplate, &c.Status, &c.Checkpoint); err != nil {
			return nil, fmt.Errorf("list cdcs: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// UpdateCDCStatus 更新状态（running / paused）。
func UpdateCDCStatus(ctx context.Context, name, status string) error {
	name = strings.ToLower(name)
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	res, err := Meta.ExecContext(ctx, `UPDATE cdcs SET status = ? WHERE name = ?`, status, name)
	if err != nil {
		return fmt.Errorf("update cdc status %s: %w", name, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("update cdc status %s: %w", name, err)
	}
	if n == 0 {
		return ErrCDCNotFound
	}
	return nil
}

// UpdateCDCCheckpoint 持久化位点；失败只记日志由调用方决定是否重试。
func UpdateCDCCheckpoint(ctx context.Context, name, checkpoint string) error {
	name = strings.ToLower(name)
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	res, err := Meta.ExecContext(ctx, `UPDATE cdcs SET checkpoint = ? WHERE name = ?`, checkpoint, name)
	if err != nil {
		return fmt.Errorf("update cdc checkpoint %s: %w", name, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("update cdc checkpoint %s: %w", name, err)
	}
	if n == 0 {
		return ErrCDCNotFound
	}
	return nil
}

// DeleteCDC 删除定义；不存在返回 ErrCDCNotFound。
func DeleteCDC(ctx context.Context, name string) error {
	name = strings.ToLower(name)
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	res, err := Meta.ExecContext(ctx, `DELETE FROM cdcs WHERE name = ?`, name)
	if err != nil {
		return fmt.Errorf("delete cdc %s: %w", name, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("delete cdc %s: %w", name, err)
	}
	if n == 0 {
		return ErrCDCNotFound
	}
	return nil
}

// CDCsUsingDatabase 返回引用了该逻辑库（作源或目标）的 CDC 名称。
func CDCsUsingDatabase(ctx context.Context, dbName string) ([]string, error) {
	dbName = strings.ToLower(dbName)
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	rows, err := Meta.QueryContext(ctx, `SELECT name FROM cdcs WHERE src_db = ? OR dst_db = ? ORDER BY name`, dbName, dbName)
	if err != nil {
		return nil, fmt.Errorf("cdcs using database %s: %w", dbName, err)
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, fmt.Errorf("cdcs using database %s: %w", dbName, err)
		}
		names = append(names, n)
	}
	return names, rows.Err()
}

// LoadDBConfig 从 meta.db 读出逻辑库连接配置（含解密后的密码），供 CDC 源端使用。
func LoadDBConfig(ctx context.Context, name string) (DBConfig, error) {
	name = strings.ToLower(name)
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	var c DBConfig
	var createSQL, options string
	err := Meta.QueryRowContext(ctx,
		`SELECT name, type, host, port, account, password, db_name, create_sql, options FROM databases WHERE name = ?`, name).
		Scan(&c.Name, &c.Type, &c.Host, &c.Port, &c.User, &c.Password, &c.Database, &createSQL, &options)
	if errors.Is(err, sql.ErrNoRows) {
		return DBConfig{}, ErrDatabaseNotFound
	}
	if err != nil {
		return DBConfig{}, fmt.Errorf("load database config %s: %w", name, err)
	}
	if options != "" {
		if err := json.Unmarshal([]byte(options), &c.Options); err != nil {
			return DBConfig{}, fmt.Errorf("decode options of %s: %w", name, err)
		}
	}
	if createSQL != "" {
		if c.Password, err = decryptPassword(c.Name, c.Password); err != nil {
			return DBConfig{}, fmt.Errorf("decrypt password of %s: %w", name, err)
		}
	}
	return c, nil
}
