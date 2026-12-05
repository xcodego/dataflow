package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"dataflow/app"

	"go.uber.org/zap"
)

var cdcSrcTypes = map[string]struct{}{
	"mysql": {}, "mongo": {}, "mongo_shared": {},
}

var showCDCCols = []string{"Name", "Source", "Destination", "Topic", "Key", "Status", "Active", "Checkpoint"}

// showCDCs 处理 SHOW CDC|CDCS [LIKE 'pattern']，按名称过滤（SQL LIKE，与 SHOW DATABASES 相同）。
func (c *conn) showCDCs(ctx context.Context, p *parser) error {
	if err := c.require(ctx, permRead); err != nil {
		return err
	}
	pattern := "%"
	if p.kw("LIKE") {
		t := p.next()
		if t.kind != 's' {
			return syntaxErr(t.text)
		}
		pattern = t.text
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	qctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	dbRows, err := app.Meta.QueryContext(qctx,
		`SELECT name, src_db, dst_db, topic, key_template, status, checkpoint FROM cdcs WHERE name LIKE ? ESCAPE '\' ORDER BY name`, pattern)
	if err != nil {
		return fmt.Errorf("query cdcs: %w", err)
	}
	var rows [][]sql.NullString
	for dbRows.Next() {
		var name, src, dst, topic, keyTmpl, status, cp string
		if err := dbRows.Scan(&name, &src, &dst, &topic, &keyTmpl, &status, &cp); err != nil {
			dbRows.Close()
			return fmt.Errorf("scan cdc: %w", err)
		}
		active := "no"
		if cdcWorkerRunning(name) {
			active = "yes"
		}
		rows = append(rows, []sql.NullString{
			{String: name, Valid: true},
			{String: src, Valid: true},
			{String: dst, Valid: true},
			{String: topic, Valid: true},
			{String: keyTmpl, Valid: true},
			{String: status, Valid: true},
			{String: active, Valid: true},
			{String: cp, Valid: true},
		})
	}
	err = dbRows.Err()
	dbRows.Close()
	if err != nil {
		return fmt.Errorf("iterate cdcs: %w", err)
	}
	return c.writeResultSet(showCDCCols, rows)
}

// createCDC 处理 CREATE CDC name FROM src TO dst topic [WITH (key = '...')]。
// src 逻辑库类型须为 mysql / mongo / mongo_shared；dst 须为 kafka；topic 必须已存在。
// key 可选，支持占位符 {table}、{.field}；缺省无 Kafka key。创建后立即按 running 启动。
func (c *conn) createCDC(ctx context.Context, p *parser) error {
	nameTok := p.next()
	if nameTok.kind != 'w' && nameTok.kind != 'i' || nameTok.text == "" {
		return syntaxErr(nameTok.text)
	}
	if !p.kw("FROM") {
		return syntaxErr(p.peek().text)
	}
	srcTok := p.next()
	if srcTok.kind != 'w' && srcTok.kind != 'i' || srcTok.text == "" {
		return syntaxErr(srcTok.text)
	}
	if !p.kw("TO") {
		return syntaxErr(p.peek().text)
	}
	dstTok := p.next()
	if dstTok.kind != 'w' && dstTok.kind != 'i' || dstTok.text == "" {
		return syntaxErr(dstTok.text)
	}
	topicTok := p.next()
	if topicTok.kind != 'w' && topicTok.kind != 'i' && topicTok.kind != 's' || topicTok.text == "" {
		return syntaxErr(topicTok.text)
	}
	keyTmpl := ""
	if p.kw("WITH") {
		if !p.sym("(") {
			return syntaxErr(p.peek().text)
		}
		for {
			k := p.next()
			if k.kind != 'w' && k.kind != 'i' || !p.sym("=") {
				return syntaxErr(k.text)
			}
			v := p.next()
			if v.kind != 's' && v.kind != 'n' && v.kind != 'w' {
				return syntaxErr(v.text)
			}
			switch strings.ToLower(k.text) {
			case "key":
				keyTmpl = v.text
			default:
				return newErr(1105, "HY000", "unknown cdc option '%s', supported: key", k.text)
			}
			if p.sym(")") {
				break
			}
			if !p.sym(",") {
				return syntaxErr(p.peek().text)
			}
		}
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}

	name := strings.ToLower(nameTok.text)
	srcName := strings.ToLower(srcTok.text)
	dstName := strings.ToLower(dstTok.text)
	topic := topicTok.text

	src := app.GetDatabase(srcName)
	if src == nil {
		return newErr(1049, "42000", "Unknown database '%s'", srcName)
	}
	if _, ok := cdcSrcTypes[src.Type]; !ok {
		return newErr(1105, "HY000", "cdc source '%s' type '%s' not supported, want mysql, mongo or mongo_shared", srcName, src.Type)
	}
	dst := app.GetDatabase(dstName)
	if dst == nil {
		return newErr(1049, "42000", "Unknown database '%s'", dstName)
	}
	if dst.Type != "kafka" {
		return newErr(1105, "HY000", "cdc destination '%s' type '%s' not supported, want kafka", dstName, dst.Type)
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	_, err := kafkaTopicPartitions(qctx, dst, topic)
	cancel()
	if err != nil {
		return mapKafkaTopicExistErr(dst, topic, err)
	}

	cfg := app.CDCConfig{
		Name:        name,
		SrcDB:       srcName,
		DstDB:       dstName,
		Topic:       topic,
		KeyTemplate: keyTmpl,
		Status:      app.CDCStatusRunning,
	}
	err = app.AddCDC(ctx, cfg)
	if errors.Is(err, app.ErrCDCExists) {
		return newErr(1007, "HY000", "Can't create cdc '%s'; cdc exists", name)
	}
	if err != nil {
		return err
	}
	if err := startCDCWorker(cfg); err != nil {
		_ = app.DeleteCDC(ctx, name)
		return newErr(1105, "HY000", "start cdc '%s': %s", name, err.Error())
	}
	app.Logger.Info("cdc created", zap.String("operator", c.user), zap.String("name", name),
		zap.String("src", srcName), zap.String("dst", dstName), zap.String("topic", topic),
		zap.String("key", keyTmpl))
	return c.writeOK(0)
}

func cdcLogFields(cfg app.CDCConfig, extra ...zap.Field) []zap.Field {
	fields := []zap.Field{
		zap.String("name", cfg.Name),
		zap.String("src", cfg.SrcDB),
		zap.String("dst", cfg.DstDB),
		zap.String("topic", cfg.Topic),
		zap.String("key", cfg.KeyTemplate),
		zap.String("status", cfg.Status),
		zap.String("checkpoint", cfg.Checkpoint),
		zap.Bool("worker_active", cdcWorkerRunning(cfg.Name)),
	}
	return append(fields, extra...)
}

// dropCDC 处理 DROP CDC name：停任务并删元数据。
func (c *conn) dropCDC(ctx context.Context, p *parser) error {
	nameTok := p.next()
	if nameTok.kind != 'w' && nameTok.kind != 'i' || nameTok.text == "" {
		return syntaxErr(nameTok.text)
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}
	name := strings.ToLower(nameTok.text)
	cfg, err := app.GetCDC(ctx, name)
	if errors.Is(err, app.ErrCDCNotFound) {
		app.Logger.Warn("cdc drop skipped, not found", zap.String("operator", c.user), zap.String("name", name))
		return newErr(1008, "HY000", "Can't drop cdc '%s'; cdc doesn't exist", name)
	}
	if err != nil {
		return err
	}
	wasActive := cdcWorkerRunning(name)
	app.Logger.Info("cdc drop begin", cdcLogFields(cfg,
		zap.String("operator", c.user),
		zap.Bool("will_stop_worker", wasActive))...)
	stopCDCWorker(name)
	if err := app.DeleteCDC(ctx, name); err != nil {
		app.Logger.Error("cdc drop failed", append(cdcLogFields(cfg, zap.String("operator", c.user)), zap.Error(err))...)
		return err
	}
	app.Logger.Info("cdc dropped", cdcLogFields(cfg,
		zap.String("operator", c.user),
		zap.Bool("worker_stopped", wasActive),
		zap.String("status", "deleted"))...)
	return c.writeOK(0)
}

// pauseCDC 处理 PAUSE CDC name：停运行时并置 status=paused。
func (c *conn) pauseCDC(ctx context.Context, p *parser) error {
	nameTok := p.next()
	if nameTok.kind != 'w' && nameTok.kind != 'i' || nameTok.text == "" {
		return syntaxErr(nameTok.text)
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}
	name := strings.ToLower(nameTok.text)
	cfg, err := app.GetCDC(ctx, name)
	if errors.Is(err, app.ErrCDCNotFound) {
		app.Logger.Warn("cdc pause skipped, not found", zap.String("operator", c.user), zap.String("name", name))
		return newErr(1105, "HY000", "Unknown cdc '%s'", name)
	}
	if err != nil {
		return err
	}
	if cfg.Status == app.CDCStatusPaused {
		app.Logger.Info("cdc pause noop, already paused", cdcLogFields(cfg, zap.String("operator", c.user))...)
		return c.writeOK(0)
	}
	wasActive := cdcWorkerRunning(name)
	app.Logger.Info("cdc pause begin", cdcLogFields(cfg,
		zap.String("operator", c.user),
		zap.Bool("will_stop_worker", wasActive))...)
	stopCDCWorker(name)
	if err := app.UpdateCDCStatus(ctx, name, app.CDCStatusPaused); err != nil {
		app.Logger.Error("cdc pause failed", append(cdcLogFields(cfg, zap.String("operator", c.user)), zap.Error(err))...)
		return err
	}
	cfg.Status = app.CDCStatusPaused
	app.Logger.Info("cdc paused", cdcLogFields(cfg,
		zap.String("operator", c.user),
		zap.Bool("worker_stopped", wasActive),
		zap.String("prev_status", app.CDCStatusRunning))...)
	return c.writeOK(0)
}

// resumeCDC 处理 RESUME CDC name：置 running 并从位点继续。
func (c *conn) resumeCDC(ctx context.Context, p *parser) error {
	nameTok := p.next()
	if nameTok.kind != 'w' && nameTok.kind != 'i' || nameTok.text == "" {
		return syntaxErr(nameTok.text)
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}
	name := strings.ToLower(nameTok.text)
	cfg, err := app.GetCDC(ctx, name)
	if errors.Is(err, app.ErrCDCNotFound) {
		app.Logger.Warn("cdc resume skipped, not found", zap.String("operator", c.user), zap.String("name", name))
		return newErr(1105, "HY000", "Unknown cdc '%s'", name)
	}
	if err != nil {
		return err
	}
	if cfg.Status == app.CDCStatusRunning {
		if cdcWorkerRunning(name) {
			app.Logger.Info("cdc resume noop, already running", cdcLogFields(cfg, zap.String("operator", c.user))...)
			return c.writeOK(0)
		}
		app.Logger.Warn("cdc resume repair worker", cdcLogFields(cfg,
			zap.String("operator", c.user),
			zap.String("reason", "status running but worker inactive"))...)
		if err := startCDCWorker(cfg); err != nil {
			app.Logger.Error("cdc resume repair failed", append(cdcLogFields(cfg, zap.String("operator", c.user)), zap.Error(err))...)
			return newErr(1105, "HY000", "start cdc '%s': %s", name, err.Error())
		}
		app.Logger.Info("cdc resume repaired", cdcLogFields(cfg, zap.String("operator", c.user))...)
		return c.writeOK(0)
	}
	app.Logger.Info("cdc resume begin", cdcLogFields(cfg,
		zap.String("operator", c.user),
		zap.String("prev_status", cfg.Status))...)
	if err := app.UpdateCDCStatus(ctx, name, app.CDCStatusRunning); err != nil {
		app.Logger.Error("cdc resume failed", append(cdcLogFields(cfg, zap.String("operator", c.user)), zap.Error(err))...)
		return err
	}
	cfg.Status = app.CDCStatusRunning
	if err := startCDCWorker(cfg); err != nil {
		_ = app.UpdateCDCStatus(ctx, name, app.CDCStatusPaused)
		app.Logger.Error("cdc resume start worker failed, reverted to paused",
			append(cdcLogFields(cfg, zap.String("operator", c.user)), zap.Error(err))...)
		return newErr(1105, "HY000", "start cdc '%s': %s", name, err.Error())
	}
	app.Logger.Info("cdc resumed", cdcLogFields(cfg,
		zap.String("operator", c.user),
		zap.String("prev_status", app.CDCStatusPaused),
		zap.Bool("worker_started", true))...)
	return c.writeOK(0)
}
