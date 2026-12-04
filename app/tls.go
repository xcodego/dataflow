package app

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"
)

// TLS option keys stored in DBConfig.Options.
const (
	optTLS           = "tls"
	optTLSCA         = "tls_ca"
	optTLSCert       = "tls_cert"
	optTLSKey        = "tls_key"
	optTLSInsecure   = "tls_insecure"
	optTLSServerName = "tls_server_name"
)

// TLSOptionKeys 是 CREATE DATABASE 可用的 TLS 相关字符串选项（所有 type 共用）。
var TLSOptionKeys = []string{optTLS, optTLSCA, optTLSCert, optTLSKey, optTLSInsecure, optTLSServerName}

// ParseBoolOption 解析 on/true/1/yes 与 off/false/0/no（不区分大小写）。
func ParseBoolOption(s string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "on", "true", "1", "yes":
		return true, true
	case "off", "false", "0", "no":
		return false, true
	default:
		return false, false
	}
}

// TLSEnabled 判断该连接是否启用 TLS。
// 旧版 elasticsearch 曾用 scheme=https 表示 TLS，加载已有记录时仍兼容。
func (c DBConfig) TLSEnabled() bool {
	if v, ok := ParseBoolOption(c.Options[optTLS]); ok {
		return v
	}
	return c.Type == "elasticsearch" && strings.EqualFold(c.Options["scheme"], "https")
}

// TLSConfig 按 Options 构造 *tls.Config；未启用 TLS 时返回 nil。
func (c DBConfig) TLSConfig() (*tls.Config, error) {
	if !c.TLSEnabled() {
		return nil, nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if v, ok := ParseBoolOption(c.Options[optTLSInsecure]); ok && v {
		cfg.InsecureSkipVerify = true
	}
	if sn := c.Options[optTLSServerName]; sn != "" {
		cfg.ServerName = sn
	} else if c.Host != "" && c.Type != "mongo" && c.Type != "mongo_shared" {
		// mongo 的 host 可能是多节点列表，由驱动按节点设置；其它类型默认用连接 host 做 SNI
		cfg.ServerName = c.Host
	}
	if ca := c.Options[optTLSCA]; ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, fmt.Errorf("read tls_ca: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("tls_ca does not contain any certificates")
		}
		cfg.RootCAs = pool
	}
	certPath, keyPath := c.Options[optTLSCert], c.Options[optTLSKey]
	if certPath != "" || keyPath != "" {
		if certPath == "" || keyPath == "" {
			return nil, fmt.Errorf("tls_cert and tls_key must be used together")
		}
		cert, err := tls.LoadX509KeyPair(certPath, keyPath)
		if err != nil {
			return nil, fmt.Errorf("load tls client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}
