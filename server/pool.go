package server

import (
	"bytes"
	"sync"
)

// 超过此容量的缓冲不回池，避免偶发大包长期占内存。
const maxPoolBufCap = 1 << 20

var byteBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

func getByteBuf() *[]byte {
	return byteBufPool.Get().(*[]byte)
}

func putByteBuf(bp *[]byte) {
	if bp == nil || cap(*bp) > maxPoolBufCap {
		return
	}
	*bp = (*bp)[:0]
	byteBufPool.Put(bp)
}

var bytesBufferPool = sync.Pool{
	New: func() any { return new(bytes.Buffer) },
}

func getBytesBuffer() *bytes.Buffer {
	buf := bytesBufferPool.Get().(*bytes.Buffer)
	buf.Reset()
	return buf
}

func putBytesBuffer(buf *bytes.Buffer) {
	if buf == nil || buf.Cap() > maxPoolBufCap {
		return
	}
	buf.Reset()
	bytesBufferPool.Put(buf)
}
