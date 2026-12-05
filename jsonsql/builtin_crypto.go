package jsonsql

import (
	"crypto/aes"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/hex"
	"io"
)

func registerCryptoBuiltins() {
	registerBuiltin("md5", 1, fnMD5)
	registerBuiltin("sha1", 1, fnSHA1)
	registerBuiltin("sha", 1, fnSHA1)
	registerBuiltin("sha2", 2, fnSHA2)
	registerBuiltin("to_base64", 1, fnToBase64)
	registerBuiltin("from_base64", 1, fnFromBase64)
	registerBuiltin("aes_encrypt", -1, fnAESEncrypt)
	registerBuiltin("aes_decrypt", -1, fnAESDecrypt)
	registerBuiltin("random_bytes", 1, fnRandomBytes)
}

func fnMD5(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	sum := md5.Sum([]byte(s))
	return String(hex.EncodeToString(sum[:])), nil
}

func fnSHA1(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	sum := sha1.Sum([]byte(s))
	return String(hex.EncodeToString(sum[:])), nil
}

func fnSHA2(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	bits, ok2 := argInt(args[1])
	if !ok || !ok2 {
		return Null(), nil
	}
	var sum []byte
	switch bits {
	case 0, 256:
		h := sha256.Sum256([]byte(s))
		sum = h[:]
	case 224:
		h := sha256.Sum224([]byte(s))
		sum = h[:]
	case 384:
		h := sha512.Sum384([]byte(s))
		sum = h[:]
	case 512:
		h := sha512.Sum512([]byte(s))
		sum = h[:]
	default:
		return Null(), nil
	}
	return String(hex.EncodeToString(sum)), nil
}

func fnToBase64(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	return String(base64.StdEncoding.EncodeToString([]byte(s))), nil
}

func fnFromBase64(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return Null(), nil
	}
	return String(string(b)), nil
}

func aesKey(key string) []byte {
	k := []byte(key)
	switch {
	case len(k) >= 32:
		return k[:32]
	case len(k) >= 24:
		return k[:24]
	case len(k) >= 16:
		return k[:16]
	default:
		out := make([]byte, 16)
		copy(out, k)
		return out
	}
}

func fnAESEncrypt(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 2 {
		return Null(), nil
	}
	plain, ok1 := argString(args[0])
	key, ok2 := argString(args[1])
	if !ok1 || !ok2 {
		return Null(), nil
	}
	block, err := aes.NewCipher(aesKey(key))
	if err != nil {
		return Null(), nil
	}
	// ECB-like block padding for simplicity (MySQL default historically ECB)
	src := pkcs7Pad([]byte(plain), block.BlockSize())
	dst := make([]byte, len(src))
	for i := 0; i < len(src); i += block.BlockSize() {
		block.Encrypt(dst[i:i+block.BlockSize()], src[i:i+block.BlockSize()])
	}
	return String(string(dst)), nil
}

func fnAESDecrypt(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 2 {
		return Null(), nil
	}
	cipherText, ok1 := argString(args[0])
	key, ok2 := argString(args[1])
	if !ok1 || !ok2 {
		return Null(), nil
	}
	block, err := aes.NewCipher(aesKey(key))
	if err != nil {
		return Null(), nil
	}
	src := []byte(cipherText)
	if len(src)%block.BlockSize() != 0 {
		return Null(), nil
	}
	dst := make([]byte, len(src))
	for i := 0; i < len(src); i += block.BlockSize() {
		block.Decrypt(dst[i:i+block.BlockSize()], src[i:i+block.BlockSize()])
	}
	out, err := pkcs7Unpad(dst, block.BlockSize())
	if err != nil {
		return Null(), nil
	}
	return String(string(out)), nil
}

func pkcs7Pad(data []byte, blockSize int) []byte {
	pad := blockSize - len(data)%blockSize
	out := make([]byte, len(data)+pad)
	copy(out, data)
	for i := len(data); i < len(out); i++ {
		out[i] = byte(pad)
	}
	return out
}

func pkcs7Unpad(data []byte, blockSize int) ([]byte, error) {
	if len(data) == 0 || len(data)%blockSize != 0 {
		return nil, errString("bad padding")
	}
	pad := int(data[len(data)-1])
	if pad == 0 || pad > blockSize || pad > len(data) {
		return nil, errString("bad padding")
	}
	return data[:len(data)-pad], nil
}

func fnRandomBytes(ctx CallCtx, args []Value) (Value, error) {
	if _, ok := nondetOrNull(ctx); !ok {
		return Null(), nil
	}
	n, ok := argInt(args[0])
	if !ok || n <= 0 || n > 1024 {
		return Null(), nil
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return Null(), nil
	}
	return String(string(b)), nil
}
