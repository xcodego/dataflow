package server

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"time"

	"dataflow/app"

	"github.com/segmentio/kafka-go"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.uber.org/zap"
)

// mongoDBMatch 判断 change stream 事件的 ns.db 是否为 CDC 指定库（mongo 库名区分大小写）。
func mongoDBMatch(got any, want string) bool {
	s, _ := got.(string)
	return s != "" && s == want
}

// runMongoCDC 用 change stream 同步 mongo / mongo_shared 库变更到 Kafka。
// 只处理源逻辑库 database 选项指定的库（Database().Watch + $match ns.db）；其它库忽略。
// 位点为 resume token 的 base64。空位点从当前起订（不含历史）。
// 返回值 checkpoint 是已成功写出后的位点，由调用方在 Kafka flush 后再落盘。
func runMongoCDC(ctx context.Context, stopping <-chan struct{}, cfg app.CDCConfig, srcDB *app.Database, src app.DBConfig, w *kafka.Writer) (string, error) {
	if srcDB.Mongo == nil {
		return "", fmt.Errorf("mongo source %s not connected", cfg.SrcDB)
	}
	dbName := strings.TrimSpace(src.Database)
	if dbName == "" {
		return "", fmt.Errorf("mongo source %s has empty database", cfg.SrcDB)
	}
	opts := options.ChangeStream().SetFullDocument(options.UpdateLookup)
	if cfg.Checkpoint != "" {
		tok, err := parseMongoCheckpoint(cfg.Checkpoint)
		if err != nil {
			return "", err
		}
		opts.SetResumeAfter(tok)
	}
	// 库级 Watch，并用 $match 限定 ns.db / 行变更类型，与 mysql 只听指定 database 一致。
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.D{
			{Key: "ns.db", Value: dbName},
			{Key: "operationType", Value: bson.D{{Key: "$in", Value: bson.A{"insert", "update", "replace", "delete"}}}},
		}}},
	}
	watchCtx, watchCancel := cdcEventWait(ctx, stopping)
	defer watchCancel()
	cs, err := srcDB.Mongo.Database(dbName).Watch(watchCtx, pipeline, opts)
	if err != nil {
		if cdcShouldStop(ctx, stopping) {
			return "", nil
		}
		return "", fmt.Errorf("watch change stream: %w", err)
	}
	defer cs.Close(context.WithoutCancel(ctx))
	app.Logger.Info("cdc mongo change stream started",
		zap.String("name", cfg.Name), zap.String("src", cfg.SrcDB), zap.String("database", dbName),
		zap.String("topic", cfg.Topic), zap.Bool("resume", cfg.Checkpoint != ""))

	var lastSave time.Time
	var lastCP string
	for {
		if cdcShouldStop(ctx, stopping) {
			return lastCP, nil
		}
		evCtx, evCancel := cdcEventWait(ctx, stopping)
		got := cs.Next(evCtx)
		evCancel()
		if !got {
			if cdcShouldStop(ctx, stopping) {
				return lastCP, nil
			}
			if err := cs.Err(); err != nil {
				return lastCP, err
			}
			return lastCP, ctx.Err()
		}
		var doc bson.M
		if err := cs.Decode(&doc); err != nil {
			return lastCP, fmt.Errorf("decode change event: %w", err)
		}
		ev, key, ok := mongoChangeToEvent(cfg, dbName, doc)
		if !ok {
			continue
		}
		if err := publishCDCEvent(ctx, w, renderCDCKey(cfg.KeyTemplate, key, ev.Before, ev.After), ev); err != nil {
			return lastCP, err
		}
		raw := cs.ResumeToken()
		if len(raw) > 0 {
			lastCP = formatMongoCheckpoint(raw)
			if lastSave.IsZero() || time.Since(lastSave) >= 2*time.Second {
				saveCheckpointFlush(cfg.Name, lastCP)
				lastSave = time.Now()
			}
		}
	}
}

func mongoChangeToEvent(cfg app.CDCConfig, dbName string, doc bson.M) (cdcEvent, string, bool) {
	opType, _ := doc["operationType"].(string)
	// driver v2 把嵌套文档解成 bson.D（不是 bson.M），必须经 bsonToMap 再取字段。
	ns := bsonToMap(doc["ns"])
	if ns == nil || !mongoDBMatch(ns["db"], dbName) {
		return cdcEvent{}, "", false
	}
	coll, _ := ns["coll"].(string)
	if coll == "" || strings.HasPrefix(coll, "system.") {
		return cdcEvent{}, "", false
	}
	tsMS := time.Now().UnixMilli()
	if ct, ok := doc["clusterTime"].(bson.Timestamp); ok {
		tsMS = int64(ct.T) * 1000
	}
	var op string
	var before, after map[string]any
	switch opType {
	case "insert":
		op = "c"
		after = bsonToMap(doc["fullDocument"])
	case "update", "replace":
		op = "u"
		after = bsonToMap(doc["fullDocument"])
		before = bsonToMap(doc["fullDocumentBeforeChange"])
		if before == nil {
			before = bsonToMap(doc["documentKey"])
		}
	case "delete":
		op = "d"
		before = bsonToMap(doc["fullDocumentBeforeChange"])
		if before == nil {
			before = bsonToMap(doc["documentKey"])
		}
	default:
		return cdcEvent{}, "", false
	}
	return cdcEvent{
		Op:     op,
		Table:  coll,
		TS:     tsMS,
		Before: before,
		After:  after,
	}, coll, true
}

func bsonToMap(v any) map[string]any {
	if v == nil {
		return nil
	}
	switch x := v.(type) {
	case bson.D:
		out := make(map[string]any, len(x))
		for _, e := range x {
			out[e.Key] = normalizeBSON(e.Value)
		}
		return out
	case bson.M:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeBSON(val)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeBSON(val)
		}
		return out
	default:
		return nil
	}
}

func normalizeBSON(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case bson.ObjectID:
		return x.Hex()
	case bson.A:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = normalizeBSON(e)
		}
		return out
	case bson.M:
		return bsonToMap(x)
	case bson.D:
		out := make(map[string]any, len(x))
		for _, e := range x {
			out[e.Key] = normalizeBSON(e.Value)
		}
		return out
	case bson.Binary:
		return base64.StdEncoding.EncodeToString(x.Data)
	case bson.DateTime:
		return time.UnixMilli(int64(x)).UTC().Format(time.RFC3339Nano)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case bson.Decimal128:
		return x.String()
	case []byte:
		return string(x)
	default:
		return normalizeCDCValue(v)
	}
}

func formatMongoCheckpoint(tok bson.Raw) string {
	return base64.StdEncoding.EncodeToString(tok)
}

func parseMongoCheckpoint(s string) (bson.Raw, error) {
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("invalid mongo checkpoint: %w", err)
	}
	return bson.Raw(b), nil
}
