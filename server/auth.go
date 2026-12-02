package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"slices"
	"time"

	"dataflow/app"

	"golang.org/x/crypto/bcrypt"
)

const authPlugin = "caching_sha2_password"

var (
	rsaKey *rsa.PrivateKey
	pubPEM []byte
)

// initAuthKey 生成 RSA 密钥，用于 caching_sha2_password 在非 TLS 连接上的完整认证。
func initAuthKey() error {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return fmt.Errorf("generate rsa key: %w", err)
	}
	der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		return fmt.Errorf("marshal public key: %w", err)
	}
	rsaKey = key
	pubPEM = pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
	return nil
}

const (
	capLongPassword         = 1 << 0
	capFoundRows            = 1 << 1
	capLongFlag             = 1 << 2
	capConnectWithDB        = 1 << 3
	capProtocol41           = 1 << 9
	capTransactions         = 1 << 13
	capSecureConn           = 1 << 15
	capPluginAuth           = 1 << 19
	capPluginAuthLenencData = 1 << 21
	serverCaps              = capLongPassword | capFoundRows | capLongFlag | capConnectWithDB |
		capProtocol41 | capTransactions | capSecureConn | capPluginAuth | capPluginAuthLenencData
)

func (c *conn) handshake(ctx context.Context) error {
	if err := c.nc.SetDeadline(time.Now().Add(handshakeTimeout)); err != nil {
		return err
	}
	version, err := c.getVar(ctx, "global", "version")
	if err != nil {
		return err
	}

	// scramble 不含 0 字节，避免被客户端按 NUL 截断
	scramble := make([]byte, 20)
	if _, err := rand.Read(scramble); err != nil {
		return fmt.Errorf("generate scramble: %w", err)
	}
	for i, b := range scramble {
		scramble[i] = b%94 + 33
	}

	pkt := make([]byte, 0, 128)
	pkt = append(pkt, 10)
	pkt = append(pkt, version...)
	pkt = append(pkt, 0)
	pkt = binary.LittleEndian.AppendUint32(pkt, c.id)
	pkt = append(pkt, scramble[:8]...)
	pkt = append(pkt, 0)
	pkt = binary.LittleEndian.AppendUint16(pkt, uint16(serverCaps&0xffff))
	pkt = append(pkt, charsetUTF8MB4)
	pkt = binary.LittleEndian.AppendUint16(pkt, statusAutocommit)
	pkt = binary.LittleEndian.AppendUint16(pkt, uint16(serverCaps>>16&0xffff))
	pkt = append(pkt, 21)
	pkt = append(pkt, make([]byte, 10)...)
	pkt = append(pkt, scramble[8:]...)
	pkt = append(pkt, 0)
	pkt = append(pkt, authPlugin...)
	pkt = append(pkt, 0)
	if err := c.writePacket(pkt); err != nil {
		return err
	}
	if err := c.w.Flush(); err != nil {
		return err
	}

	resp, err := c.readPacket()
	if err != nil {
		return err
	}
	if len(resp) < 32 {
		return errors.New("handshake response too short")
	}
	caps := binary.LittleEndian.Uint32(resp)
	if caps&capProtocol41 == 0 || caps&capPluginAuth == 0 {
		return c.refuse(newErr(1043, "08S01", "Bad handshake"))
	}
	rest := resp[32:]
	user, rest, ok := readNul(rest)
	if !ok {
		return errors.New("malformed handshake response: user")
	}
	var authData []byte
	switch {
	case caps&capPluginAuthLenencData != 0:
		authData, rest, ok = readLenenc(rest)
	case caps&capSecureConn != 0 && len(rest) > 0:
		n := int(rest[0])
		ok = len(rest) >= 1+n
		if ok {
			authData, rest = rest[1:1+n], rest[1+n:]
		}
	default:
		var s string
		s, rest, ok = readNul(rest)
		authData = []byte(s)
	}
	if !ok {
		return errors.New("malformed handshake response: auth data")
	}
	var db string
	if caps&capConnectWithDB != 0 {
		if db, rest, ok = readNul(rest); !ok {
			return errors.New("malformed handshake response: database")
		}
	}
	plugin, _, ok := readNul(rest)
	if !ok {
		plugin = string(rest)
	}

	if plugin != authPlugin {
		sw := make([]byte, 0, 48)
		sw = append(sw, 0xfe)
		sw = append(sw, authPlugin...)
		sw = append(sw, 0)
		sw = append(sw, scramble...)
		sw = append(sw, 0)
		if err := c.writePacket(sw); err != nil {
			return err
		}
		if err := c.w.Flush(); err != nil {
			return err
		}
		if authData, err = c.readPacket(); err != nil {
			return err
		}
	}

	pass, usingPass, err := c.readPassword(authData, scramble)
	if err != nil {
		return err
	}
	userHost, good, err := checkPassword(ctx, user, c.host, pass)
	if err != nil {
		return err
	}
	if !good {
		using := "NO"
		if usingPass {
			using = "YES"
		}
		return c.refuse(newErr(1045, "28000", "Access denied for user '%s'@'%s' (using password: %s)", user, c.host, using))
	}

	c.user = user
	c.userHost = userHost
	c.db = db
	if err := c.writeOK(0); err != nil {
		return err
	}
	if err := c.w.Flush(); err != nil {
		return err
	}
	return c.nc.SetDeadline(time.Time{})
}

// refuse 向客户端发送错误并返回该错误。
func (c *conn) refuse(me *mysqlError) error {
	c.writeErr(me)
	if err := c.w.Flush(); err != nil {
		return err
	}
	return me
}

// readPassword 通过 caching_sha2_password 的完整认证流程取得明文密码：
// 客户端用服务端 RSA 公钥加密（密码 NUL 结尾，与 scramble 异或）后发送。
func (c *conn) readPassword(authData, scramble []byte) (string, bool, error) {
	if len(authData) == 0 {
		return "", false, nil
	}
	if err := c.writePacket([]byte{0x01, 0x04}); err != nil {
		return "", false, err
	}
	if err := c.w.Flush(); err != nil {
		return "", false, err
	}
	pkt, err := c.readPacket()
	if err != nil {
		return "", false, err
	}
	if len(pkt) == 1 && pkt[0] == 0x02 {
		if err := c.writePacket(append([]byte{0x01}, pubPEM...)); err != nil {
			return "", false, err
		}
		if err := c.w.Flush(); err != nil {
			return "", false, err
		}
		if pkt, err = c.readPacket(); err != nil {
			return "", false, err
		}
	}
	plain, err := rsa.DecryptOAEP(sha1.New(), nil, rsaKey, pkt, nil)
	if err != nil {
		return "", false, fmt.Errorf("decrypt password: %w", err)
	}
	for i := range plain {
		plain[i] ^= scramble[i%len(scramble)]
	}
	if i := bytes.IndexByte(plain, 0); i >= 0 {
		plain = plain[:i]
	}
	return string(plain), true, nil
}

// checkPassword 按 MySQL 规则选取与客户端 IP 匹配的最具体的 account@host，
// 只校验该条记录的密码，返回命中记录的 host。
func checkPassword(ctx context.Context, user, clientIP, password string) (string, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	rows, err := app.Meta.QueryContext(ctx, `SELECT host, password FROM users WHERE account = ?`, user)
	if err != nil {
		return "", false, fmt.Errorf("query user %s: %w", user, err)
	}
	type candidate struct{ host, hash string }
	var cands []candidate
	for rows.Next() {
		var cd candidate
		if err := rows.Scan(&cd.host, &cd.hash); err != nil {
			rows.Close()
			return "", false, fmt.Errorf("scan user %s: %w", user, err)
		}
		if matchHost(cd.host, clientIP) {
			cands = append(cands, cd)
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return "", false, fmt.Errorf("iterate user %s: %w", user, err)
	}
	if len(cands) == 0 {
		return "", false, nil
	}
	slices.SortFunc(cands, func(a, b candidate) int { return compareHostSpecificity(a.host, b.host) })
	best := cands[0]
	return best.host, bcrypt.CompareHashAndPassword([]byte(best.hash), []byte(password)) == nil, nil
}
