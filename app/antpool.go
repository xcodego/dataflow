package app

import (
	"github.com/panjf2000/ants/v2"
)

// 全局协程池容量：同时承载客户端连接处理与短任务（如 jsonsql 并行分片）。
const antPoolSize = 10000

// AntPool 是进程级 ants 协程池，由 Init 创建、Stop 释放。
var AntPool *ants.Pool

func initAntPool() error {
	p, err := ants.NewPool(antPoolSize, ants.WithNonblocking(true))
	if err != nil {
		return err
	}
	AntPool = p
	return nil
}

func releaseAntPool() {
	if AntPool == nil {
		return
	}
	AntPool.Release()
	AntPool = nil
}

// Go 把任务提交到 AntPool；池未就绪、已关闭或已满时退回裸 go，避免阻塞调用方。
func Go(task func()) {
	if AntPool != nil {
		if err := AntPool.Submit(task); err == nil {
			return
		}
	}
	go task()
}
