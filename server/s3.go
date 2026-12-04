package server

import (
	"bytes"
	"context"
	"database/sql"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"dataflow/app"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// s3MaxObjectBytes 是网关 GET/PUT 对象正文的最大字节数（避免把大文件拉进结果集）。
const s3MaxObjectBytes = 1 << 20

// checkS3 校验 s3 命令参数与权限。命令按空白切分（与 redis / kafka 相同，复用 splitRedisArgs）。
//
//	BUCKETS
//	LS bucket [prefix] [count]
//	GET bucket key
//	PUT bucket key value
//	RM bucket key
func checkS3(args []string) (perm, error) {
	if len(args) == 0 {
		return perm{}, newErr(1065, "42000", "Query was empty")
	}
	cmd := strings.ToUpper(args[0])
	if _, sqlKw := sqlStmts[cmd]; sqlKw {
		return perm{}, newErr(1064, "42000", "SQL statement '%s' cannot be sent to s3 database", args[0])
	}
	switch cmd {
	case "BUCKETS":
		if len(args) != 1 {
			return perm{}, newErr(1064, "42000", "BUCKETS takes no arguments")
		}
		return permRead, nil
	case "LS":
		if len(args) < 2 || len(args) > 4 {
			return perm{}, newErr(1064, "42000", "LS bucket [prefix] [count]")
		}
		if args[1] == "" {
			return perm{}, newErr(1064, "42000", "LS bucket must not be empty")
		}
		if len(args) >= 3 {
			// 两参数之后：若最后一项是正整数则视为 count，否则（仅 3 参）视为 prefix
			if len(args) == 4 || looksLikeS3Count(args[len(args)-1]) {
				n, err := strconv.ParseInt(args[len(args)-1], 10, 64)
				if err != nil || n < 1 {
					return perm{}, newErr(1064, "42000", "LS count must be a positive integer")
				}
				if n > maxLimit.cur.Load() {
					return perm{}, newErr(1105, "HY000", "LS count %d exceeds the maximum allowed %d (max_query_limit)", n, maxLimit.cur.Load())
				}
			}
		}
		return permRead, nil
	case "GET":
		if len(args) != 3 {
			return perm{}, newErr(1064, "42000", "GET bucket key")
		}
		if args[1] == "" || args[2] == "" {
			return perm{}, newErr(1064, "42000", "GET bucket and key must not be empty")
		}
		return permRead, nil
	case "PUT":
		if len(args) != 4 {
			return perm{}, newErr(1064, "42000", "PUT bucket key value")
		}
		if args[1] == "" || args[2] == "" {
			return perm{}, newErr(1064, "42000", "PUT bucket and key must not be empty")
		}
		if len(args[3]) > s3MaxObjectBytes {
			return perm{}, newErr(1105, "HY000", "PUT value exceeds the maximum allowed %d bytes", s3MaxObjectBytes)
		}
		return permWrite, nil
	case "RM":
		if len(args) != 3 {
			return perm{}, newErr(1064, "42000", "RM bucket key")
		}
		if args[1] == "" || args[2] == "" {
			return perm{}, newErr(1064, "42000", "RM bucket and key must not be empty")
		}
		return permWrite, nil
	default:
		return perm{}, newErr(1064, "42000", "unknown s3 command '%s', supported: BUCKETS, LS, GET, PUT, RM", args[0])
	}
}

func looksLikeS3Count(s string) bool {
	_, err := strconv.ParseInt(s, 10, 64)
	return err == nil
}

// forwardS3 把命令转发给 s3 类型的外部库。
func (c *conn) forwardS3(ctx context.Context, db *app.Database, text string) error {
	args, err := splitRedisArgs(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text), ";")))
	if err != nil {
		return err
	}
	need, err := checkS3(args)
	if err != nil {
		return err
	}
	if err := c.require(ctx, need); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()

	switch strings.ToUpper(args[0]) {
	case "BUCKETS":
		return c.s3Buckets(qctx, db)
	case "LS":
		bucket := args[1]
		prefix := ""
		count := int(maxLimit.cur.Load())
		if len(args) == 3 {
			if looksLikeS3Count(args[2]) {
				count, _ = strconv.Atoi(args[2])
			} else {
				prefix = args[2]
			}
		} else if len(args) == 4 {
			prefix = args[2]
			count, _ = strconv.Atoi(args[3])
		}
		return c.s3List(qctx, db, bucket, prefix, count)
	case "GET":
		return c.s3Get(qctx, db, args[1], args[2])
	case "PUT":
		return c.s3Put(qctx, db, args[1], args[2], args[3])
	case "RM":
		return c.s3RM(qctx, db, args[1], args[2])
	default:
		return newErr(1064, "42000", "unknown s3 command '%s'", args[0])
	}
}

func (c *conn) s3Buckets(ctx context.Context, db *app.Database) error {
	out, err := db.S3.Client.ListBuckets(ctx, &s3.ListBucketsInput{})
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	names := make([]string, 0, len(out.Buckets))
	for _, b := range out.Buckets {
		if b.Name != nil {
			names = append(names, *b.Name)
		}
	}
	slices.Sort(names)
	rows := make([][]sql.NullString, len(names))
	for i, name := range names {
		rows[i] = []sql.NullString{{String: name, Valid: true}}
	}
	return c.writeResultSet([]string{"bucket"}, rows)
}

func (c *conn) s3List(ctx context.Context, db *app.Database, bucket, prefix string, count int) error {
	in := &s3.ListObjectsV2Input{
		Bucket:  aws.String(bucket),
		MaxKeys: aws.Int32(int32(count)),
	}
	if prefix != "" {
		in.Prefix = aws.String(prefix)
	}
	out, err := db.S3.Client.ListObjectsV2(ctx, in)
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	rows := make([][]sql.NullString, 0, len(out.Contents))
	for _, obj := range out.Contents {
		key := ""
		if obj.Key != nil {
			key = *obj.Key
		}
		size := ""
		if obj.Size != nil {
			size = strconv.FormatInt(*obj.Size, 10)
		}
		mod := ""
		if obj.LastModified != nil {
			mod = obj.LastModified.UTC().Format(time.RFC3339)
		}
		rows = append(rows, []sql.NullString{
			{String: key, Valid: true},
			{String: size, Valid: size != ""},
			{String: mod, Valid: mod != ""},
		})
		if len(rows) >= count {
			break
		}
	}
	return c.writeResultSet([]string{"key", "size", "last_modified"}, rows)
}

func (c *conn) s3Get(ctx context.Context, db *app.Database, bucket, key string) error {
	out, err := db.S3.Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	defer out.Body.Close()
	if out.ContentLength != nil && *out.ContentLength > s3MaxObjectBytes {
		return newErr(1105, "HY000", "object size %d exceeds the maximum allowed %d bytes", *out.ContentLength, s3MaxObjectBytes)
	}
	body, err := io.ReadAll(io.LimitReader(out.Body, s3MaxObjectBytes+1))
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	if len(body) > s3MaxObjectBytes {
		return newErr(1105, "HY000", "object size exceeds the maximum allowed %d bytes", s3MaxObjectBytes)
	}
	ctype := ""
	if out.ContentType != nil {
		ctype = *out.ContentType
	}
	return c.writeResultSet([]string{"bucket", "key", "content_type", "body"}, [][]sql.NullString{{
		{String: bucket, Valid: true},
		{String: key, Valid: true},
		{String: ctype, Valid: ctype != ""},
		{String: string(body), Valid: true},
	}})
}

func (c *conn) s3Put(ctx context.Context, db *app.Database, bucket, key, value string) error {
	_, err := db.S3.Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader([]byte(value)),
		ContentType: aws.String("text/plain; charset=utf-8"),
	})
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	return c.writeResultSet([]string{"bucket", "key", "size"}, [][]sql.NullString{{
		{String: bucket, Valid: true},
		{String: key, Valid: true},
		{String: strconv.Itoa(len(value)), Valid: true},
	}})
}

func (c *conn) s3RM(ctx context.Context, db *app.Database, bucket, key string) error {
	_, err := db.S3.Client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return newErr(1105, "HY000", "%s", err.Error())
	}
	return c.writeResultSet([]string{"bucket", "key"}, [][]sql.NullString{{
		{String: bucket, Valid: true},
		{String: key, Valid: true},
	}})
}

// showS3Buckets 处理 s3 库的 SHOW [FULL] TABLES：bucket 当作表。
func (c *conn) showS3Buckets(ctx context.Context, db *app.Database, full, status bool, like string, hasLike bool) error {
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	out, err := db.S3.Client.ListBuckets(qctx, &s3.ListBucketsInput{})
	if err != nil {
		return newErr(1105, "HY000", "show tables on database '%s': %s", db.Name, err.Error())
	}
	names := make([]string, 0, len(out.Buckets))
	for _, b := range out.Buckets {
		if b.Name != nil {
			names = append(names, *b.Name)
		}
	}
	slices.Sort(names)
	if hasLike {
		re := likeRegexp(like)
		filtered := names[:0]
		for _, name := range names {
			if re.MatchString(name) {
				filtered = append(filtered, name)
			}
		}
		names = filtered
	}
	if status {
		rows := make([][]sql.NullString, len(names))
		for i, name := range names {
			row := make([]sql.NullString, len(tableStatusCols))
			row[0] = sql.NullString{String: name, Valid: true}
			row[1] = sql.NullString{String: "S3", Valid: true}
			rows[i] = row
		}
		return c.writeResultSet(tableStatusCols, rows)
	}
	col := "Tables_in_" + db.Name
	if hasLike {
		col += " (" + like + ")"
	}
	cols := []string{col}
	if full {
		cols = append(cols, "Table_type")
	}
	rows := make([][]sql.NullString, len(names))
	for i, name := range names {
		row := []sql.NullString{{String: name, Valid: true}}
		if full {
			row = append(row, sql.NullString{String: "BASE TABLE", Valid: true})
		}
		rows[i] = row
	}
	return c.writeResultSet(cols, rows)
}
