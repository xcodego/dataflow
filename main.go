package main

import (
	"context"
	"dataflow/app"
	"dataflow/server"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	//os.Remove("meta.db")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := app.Init(ctx); err != nil {
		panic(err)
	}
	if err := server.Run(ctx); err != nil {
		panic(err)
	}
	<-ctx.Done()
	server.Stop()
	app.Stop()
}
