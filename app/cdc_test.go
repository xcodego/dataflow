package app

import (
	"context"
	"os"
	"testing"
)

func TestCDCMetaCRUD(t *testing.T) {
	dir := t.TempDir()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("config.yaml", []byte("port: 3206\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		Stop()
		_ = os.Chdir(wd)
	})

	ctx := context.Background()
	cfg := CDCConfig{Name: "C1", SrcDB: "Mysql", DstDB: "Kafka", Topic: "orders", KeyTemplate: "{table}_{.id}", Status: CDCStatusRunning}
	if err := AddCDC(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	if err := AddCDC(ctx, cfg); err != ErrCDCExists {
		t.Fatalf("dup: %v", err)
	}
	got, err := GetCDC(ctx, "c1")
	if err != nil || got.Name != "c1" || got.SrcDB != "mysql" || got.DstDB != "kafka" || got.Topic != "orders" || got.KeyTemplate != "{table}_{.id}" {
		t.Fatalf("get: %+v %v", got, err)
	}
	if err := UpdateCDCStatus(ctx, "c1", CDCStatusPaused); err != nil {
		t.Fatal(err)
	}
	if err := UpdateCDCCheckpoint(ctx, "c1", "bin:1"); err != nil {
		t.Fatal(err)
	}
	got, _ = GetCDC(ctx, "c1")
	if got.Status != CDCStatusPaused || got.Checkpoint != "bin:1" {
		t.Fatalf("updated: %+v", got)
	}
	list, err := ListCDCs(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("list: %v %v", list, err)
	}
	refs, err := CDCsUsingDatabase(ctx, "mysql")
	if err != nil || len(refs) != 1 {
		t.Fatalf("refs: %v %v", refs, err)
	}
	if err := DeleteCDC(ctx, "c1"); err != nil {
		t.Fatal(err)
	}
	if _, err := GetCDC(ctx, "c1"); err != ErrCDCNotFound {
		t.Fatalf("after delete: %v", err)
	}
}
