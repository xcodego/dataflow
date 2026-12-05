package server

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strings"
	"sync"
	"time"

	"dataflow/app"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

// cdcDrainTimeout 是优雅停机等待当前事件写完并落位点的最长时间；超时后硬取消。
const cdcDrainTimeout = 30 * time.Second

type cdcWorker struct {
	cfg      app.CDCConfig
	cancel   context.CancelFunc
	stopping chan struct{}
	stopOnce sync.Once
	done     chan struct{}
}

func (w *cdcWorker) requestStop() {
	w.stopOnce.Do(func() { close(w.stopping) })
}

var (
	cdcMu         sync.Mutex
	cdcWorkers    = map[string]*cdcWorker{}
	cdcRoot       context.Context
	cdcRootCancel context.CancelFunc
)

// startCDCRuntime 在服务启动后加载 meta 中的 running CDC 并拉起。
func startCDCRuntime(ctx context.Context) {
	cdcMu.Lock()
	if cdcRootCancel != nil {
		cdcRootCancel()
		cdcRootCancel = nil
	}
	cdcRoot = ctx
	cdcMu.Unlock()
	list, err := app.ListCDCs(ctx)
	if err != nil {
		app.Logger.Error("list cdcs on start", zap.Error(err))
		return
	}
	for _, cfg := range list {
		if cfg.Status != app.CDCStatusRunning {
			continue
		}
		if err := startCDCWorker(cfg); err != nil {
			app.Logger.Error("start cdc worker", zap.String("name", cfg.Name), zap.Error(err))
		}
	}
}

// stopCDCRuntime 优雅停止全部 worker：先排空再硬取消兜底，并等待退出。
func stopCDCRuntime() {
	cdcMu.Lock()
	names := make([]string, 0, len(cdcWorkers))
	for name := range cdcWorkers {
		names = append(names, name)
	}
	cancel := cdcRootCancel
	cdcRootCancel = nil
	cdcMu.Unlock()
	for _, name := range names {
		stopCDCWorker(name)
	}
	if cancel != nil {
		cancel()
	}
}

func cdcWorkerRunning(name string) bool {
	cdcMu.Lock()
	defer cdcMu.Unlock()
	_, ok := cdcWorkers[name]
	return ok
}

// startCDCWorker 启动（或替换）一个 CDC worker。调用前 meta 应为 running。
// 若尚未 Run（单测），会挂一个可取消的后台 root。
func startCDCWorker(cfg app.CDCConfig) error {
	cdcMu.Lock()
	defer cdcMu.Unlock()
	if cdcRoot == nil {
		cdcRoot, cdcRootCancel = context.WithCancel(context.Background())
	}
	if old, ok := cdcWorkers[cfg.Name]; ok {
		delete(cdcWorkers, cfg.Name)
		cdcMu.Unlock()
		stopCDCWorkerLocked(old)
		cdcMu.Lock()
	}
	ctx, cancel := context.WithCancel(cdcRoot)
	w := &cdcWorker{
		cfg:      cfg,
		cancel:   cancel,
		stopping: make(chan struct{}),
		done:     make(chan struct{}),
	}
	cdcWorkers[cfg.Name] = w
	go runCDCWorker(ctx, w)
	return nil
}

func stopCDCWorker(name string) {
	cdcMu.Lock()
	w, ok := cdcWorkers[name]
	if ok {
		delete(cdcWorkers, name)
	}
	cdcMu.Unlock()
	if !ok {
		return
	}
	stopCDCWorkerLocked(w)
}

// stopCDCWorkerLocked 先 graceful stop，超时再硬取消，始终等到 done。
func stopCDCWorkerLocked(w *cdcWorker) {
	w.requestStop()
	timer := time.NewTimer(cdcDrainTimeout)
	defer timer.Stop()
	select {
	case <-w.done:
		return
	case <-timer.C:
		app.Logger.Warn("cdc drain timeout, force cancel", zap.String("name", w.cfg.Name))
		w.cancel()
		<-w.done
	}
}

func runCDCWorker(ctx context.Context, w *cdcWorker) {
	defer close(w.done)
	backoff := time.Second
	for {
		if cdcShouldStop(ctx, w.stopping) {
			return
		}
		cfg, err := app.GetCDC(context.WithoutCancel(ctx), w.cfg.Name)
		if err != nil {
			if cdcShouldStop(ctx, w.stopping) {
				return
			}
			app.Logger.Warn("cdc reload config", zap.String("name", w.cfg.Name), zap.Error(err))
			if !cdcSleep(ctx, w.stopping, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}
		if cfg.Status != app.CDCStatusRunning {
			return
		}
		w.cfg = cfg
		err = runCDCOnce(ctx, w.stopping, cfg)
		if cdcShouldStop(ctx, w.stopping) {
			return
		}
		app.Logger.Warn("cdc worker stopped, will retry", zap.String("name", cfg.Name), zap.Error(err))
		if !cdcSleep(ctx, w.stopping, backoff) {
			return
		}
		backoff = nextBackoff(backoff)
	}
}

func runCDCOnce(ctx context.Context, stopping <-chan struct{}, cfg app.CDCConfig) error {
	srcDB := app.GetDatabase(cfg.SrcDB)
	dstDB := app.GetDatabase(cfg.DstDB)
	if srcDB == nil {
		return fmt.Errorf("source database %s not found", cfg.SrcDB)
	}
	if dstDB == nil || dstDB.Kafka == nil {
		return fmt.Errorf("destination database %s not found or not kafka", cfg.DstDB)
	}
	srcCfg, err := app.LoadDBConfig(context.WithoutCancel(ctx), cfg.SrcDB)
	if err != nil {
		return err
	}
	writer := &kafka.Writer{
		Addr:         kafka.TCP(dstDB.Kafka.Brokers...),
		Topic:        cfg.Topic,
		Balancer:     &kafka.Hash{},
		Transport:    dstDB.Kafka.Transport,
		RequiredAcks: kafka.RequireOne,
		BatchSize:    1, // 单条确认后再返回，降低停机窗口内未落盘风险
		BatchTimeout: 10 * time.Millisecond,
		Async:        false,
	}

	var (
		checkpoint string
		runErr     error
	)
	switch srcDB.Type {
	case "mysql":
		checkpoint, runErr = runMySQLCDC(ctx, stopping, cfg, srcCfg, writer)
	case "mongo", "mongo_shared":
		checkpoint, runErr = runMongoCDC(ctx, stopping, cfg, srcDB, srcCfg, writer)
	default:
		_ = writer.Close()
		return fmt.Errorf("unsupported cdc source type %s", srcDB.Type)
	}

	// 先 flush Kafka，再落位点：保证位点不会超过已确认写入。
	closeErr := writer.Close()
	if checkpoint != "" {
		saveCheckpointFlush(cfg.Name, checkpoint)
	}
	if runErr != nil {
		return runErr
	}
	return closeErr
}

// cdcEvent 写入 Kafka 的变更事件（短字段名）。
type cdcEvent struct {
	Op     string         `json:"o"`
	Table  string         `json:"t"`
	TS     int64          `json:"s"`
	Before map[string]any `json:"b"`
	After  map[string]any `json:"a"`
}

func publishCDCEvent(ctx context.Context, w *kafka.Writer, key string, ev cdcEvent) error {
	buf := getBytesBuffer()
	defer putBytesBuffer(buf)
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(ev); err != nil {
		return err
	}
	val := buf.Bytes()
	if n := len(val); n > 0 && val[n-1] == '\n' {
		val = val[:n-1]
	}
	msg := kafka.Message{Value: val}
	if key != "" {
		msg.Key = []byte(key)
	}
	// 写出使用独立超时上下文：优雅停机时仍把当前事件写完并等 Kafka ack。
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	return w.WriteMessages(writeCtx, msg)
}

// renderCDCKey 按模板生成 Kafka key。空模板返回空（无 key）。
// 占位符：{table} 表/集合名；{.field} / {.a.b} 取行字段（优先 after，再 before）。
func renderCDCKey(tmpl, table string, before, after map[string]any) string {
	if tmpl == "" {
		return ""
	}
	row := after
	if row == nil {
		row = before
	}
	var b strings.Builder
	b.Grow(len(tmpl) + 16)
	for i := 0; i < len(tmpl); {
		if tmpl[i] != '{' {
			b.WriteByte(tmpl[i])
			i++
			continue
		}
		j := strings.IndexByte(tmpl[i:], '}')
		if j < 0 {
			b.WriteString(tmpl[i:])
			break
		}
		j += i
		ph := tmpl[i+1 : j]
		switch {
		case ph == "table":
			b.WriteString(table)
		case strings.HasPrefix(ph, "."):
			if v := cdcRowField(row, ph[1:]); v != nil {
				b.WriteString(fmt.Sprint(v))
			}
		default:
			b.WriteByte('{')
			b.WriteString(ph)
			b.WriteByte('}')
		}
		i = j + 1
	}
	return b.String()
}

func cdcRowField(row map[string]any, path string) any {
	if row == nil || path == "" {
		return nil
	}
	cur := any(row)
	for _, p := range strings.Split(path, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur, ok = m[p]
		if !ok {
			return nil
		}
	}
	return cur
}

// saveCheckpointFlush 周期性/停机落盘：不受业务 ctx 取消影响。
func saveCheckpointFlush(name, cp string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := app.UpdateCDCCheckpoint(ctx, name, cp); err != nil {
		app.Logger.Warn("flush cdc checkpoint", zap.String("name", name), zap.Error(err))
	}
}

func cdcServerID(name string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte("dataflow-cdc:" + name))
	id := h.Sum32()
	if id < 1000 {
		id += 1000
	}
	return id
}

func cdcShouldStop(ctx context.Context, stopping <-chan struct{}) bool {
	select {
	case <-stopping:
		return true
	default:
	}
	return ctx.Err() != nil
}

func cdcSleep(ctx context.Context, stopping <-chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-stopping:
		return false
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func nextBackoff(d time.Duration) time.Duration {
	d *= 2
	if d > 30*time.Second {
		return 30 * time.Second
	}
	return d
}

// cdcEventWait 等待下一次源事件；stopping 时取消等待以便优雅退出。
func cdcEventWait(ctx context.Context, stopping <-chan struct{}) (context.Context, context.CancelFunc) {
	evCtx, cancel := context.WithCancel(ctx)
	if stopping == nil {
		return evCtx, cancel
	}
	go func() {
		select {
		case <-stopping:
			cancel()
		case <-evCtx.Done():
		}
	}()
	return evCtx, cancel
}
