package app

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// S3Client 是到 AWS S3 或 S3 兼容存储（如 MinIO）的客户端。
type S3Client struct {
	Client   *s3.Client
	HTTP     *http.Client
	Region   string
	Endpoint string // 自定义端点；空表示 AWS 默认解析
}

// Close 关闭 HTTP 空闲连接。
func (s *S3Client) Close() {
	if s == nil || s.HTTP == nil {
		return
	}
	s.HTTP.CloseIdleConnections()
}

// Ping 列出 bucket 以验证连通与认证。
func (s *S3Client) Ping(ctx context.Context) error {
	_, err := s.Client.ListBuckets(ctx, &s3.ListBucketsInput{})
	return err
}

func openS3(c DBConfig, tlsCfg *tls.Config) (*S3Client, error) {
	region := c.Options["region"]
	if region == "" {
		return nil, fmt.Errorf("region is required")
	}
	dialTimeout := c.durOpt("connect_timeout")
	readTimeout := c.durOpt("read_timeout")
	transport := &http.Transport{
		Proxy:               nil,
		DialContext:         (&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout: dialTimeout,
		MaxIdleConns:        c.intOpt("max_idle_conns"),
		MaxIdleConnsPerHost: c.intOpt("max_idle_conns"),
		IdleConnTimeout:     c.durOpt("conn_max_idle_time"),
		TLSClientConfig:     tlsCfg,
	}
	httpClient := &http.Client{Timeout: readTimeout, Transport: transport}

	awsCfg := aws.Config{
		Region:      region,
		Credentials: credentials.NewStaticCredentialsProvider(c.User, c.Password, ""),
		HTTPClient:  httpClient,
	}

	var endpoint string
	pathStyle := false
	if c.Host != "" {
		scheme := "http"
		if tlsCfg != nil {
			scheme = "https"
		}
		endpoint = scheme + "://" + net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
		pathStyle = true // 自定义端点默认 path-style（MinIO 等需要）
	}
	if v, ok := c.Options["path_style"]; ok {
		switch strings.ToLower(v) {
		case "on", "true", "1":
			pathStyle = true
		case "off", "false", "0":
			pathStyle = false
		default:
			return nil, fmt.Errorf("invalid path_style %q", v)
		}
	}

	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
		o.UsePathStyle = pathStyle
	})
	return &S3Client{Client: client, HTTP: httpClient, Region: region, Endpoint: endpoint}, nil
}
