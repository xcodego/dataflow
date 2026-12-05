package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"golang.org/x/crypto/bcrypt"
	"gopkg.in/yaml.v3"
	_ "modernc.org/sqlite"
)

var Logger *zap.Logger
var Meta *sql.DB

// defaultPort 是 config.yaml 缺失或无效时使用的服务端口。
const defaultPort = 3206

// Config 是 config.yaml 的缓存，由 Init 读取，之后只读。
var Config struct {
	Port int `yaml:"port"`
}

func Init(ctx context.Context) error {
	// 初始化日志记录器
	{
		encoderConfig := zap.NewProductionEncoderConfig()
		encoderConfig.EncodeTime = func(t time.Time, enc zapcore.PrimitiveArrayEncoder) {
			enc.AppendString(t.Format("2006-01-02 15:04:05.000"))
		}
		encoderConfig.CallerKey = "caller"
		encoderConfig.EncodeCaller = zapcore.ShortCallerEncoder
		encoderConfig.EncodeLevel = zapcore.CapitalLevelEncoder

		consoleEncoder := zapcore.NewConsoleEncoder(encoderConfig)
		consoleCore := zapcore.NewCore(consoleEncoder, zapcore.AddSync(os.Stdout), zapcore.DebugLevel)
		Logger = zap.New(consoleCore, zap.AddCaller())
	}
	// 读取配置并缓存；读取、解析失败或端口无效时使用默认端口
	{
		var err error
		data, readErr := os.ReadFile("config.yaml")
		if readErr != nil {
			err = fmt.Errorf("read config.yaml: %w", readErr)
		} else if err = yaml.Unmarshal(data, &Config); err != nil {
			err = fmt.Errorf("parse config.yaml: %w", err)
		} else if Config.Port < 1 || Config.Port > 65535 {
			err = fmt.Errorf("invalid port %d in config.yaml", Config.Port)
		}
		if err != nil {
			Logger.Warn("load config failed, use default")
			Config.Port = defaultPort
		} else {
			Logger.Info("config loaded...")
		}
	}
	needInit := false
	// 检查 meta.data 文件是否存在，如果不存在则需要初始化
	{
		_, err := os.Stat("meta.db")
		needInit = errors.Is(err, os.ErrNotExist)
	}
	// 如果需要初始化,sqlite
	{
		db, err := sql.Open("sqlite", "./meta.db")
		if err != nil {
			return err
		}
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		if err := db.Ping(); err != nil {
			return err
		}
		_, err = db.Exec(`PRAGMA journal_mode = WAL;PRAGMA synchronous = FULL;PRAGMA foreign_keys = ON;PRAGMA busy_timeout = 5000;`)
		if err != nil {
			return err
		}
		Meta = db
	}

	// databases 表在已有的 meta.db 中也可能缺失，因此不放在 needInit 里
	_, err := Meta.Exec(`CREATE TABLE IF NOT EXISTS databases (
		name TEXT PRIMARY KEY,
		type TEXT NOT NULL,
		host TEXT NOT NULL,
		port INTEGER NOT NULL,
		account TEXT NOT NULL,
		password TEXT NOT NULL,
		db_name TEXT NOT NULL,
		create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
		create_sql TEXT NOT NULL DEFAULT '',
		options TEXT NOT NULL DEFAULT ''
	);`)
	if err != nil {
		return err
	}
	// 早期版本的 databases 表没有 create_sql、options 列
	for _, col := range []string{"create_sql", "options"} {
		var has int
		if err := Meta.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('databases') WHERE name = ?`, col).Scan(&has); err != nil {
			return err
		}
		if has == 0 {
			if _, err := Meta.Exec(`ALTER TABLE databases ADD COLUMN ` + col + ` TEXT NOT NULL DEFAULT ''`); err != nil {
				return err
			}
		}
	}
	if err := loadKey(); err != nil {
		return err
	}
	if err := initCDCTable(); err != nil {
		return err
	}

	if needInit {
		Logger.Info("initializing...")
		{
			// 初始化user表,和root用户
			{
				sql := `CREATE TABLE IF NOT EXISTS users (
    		id INTEGER PRIMARY KEY AUTOINCREMENT,
    		account TEXT NOT NULL,
    		host TEXT NOT NULL DEFAULT 'localhost',
    		password TEXT NOT NULL,
    		perm_admin INTEGER NOT NULL DEFAULT 0,
    		perm_read INTEGER NOT NULL DEFAULT 0,
    		perm_write INTEGER NOT NULL DEFAULT 0,
    		create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    		UNIQUE (account, host)
			);`
				_, err := Meta.Exec(sql)
				if err != nil {
					return err
				}
				password, err := bcrypt.GenerateFromPassword(
					[]byte("root"),
					bcrypt.DefaultCost,
				)
				if err != nil {
					return err
				}
				// root 默认只允许本机(localhost/127.0.0.1/::1)连接，拥有全部权限
				_, err = Meta.Exec(`
    			INSERT OR IGNORE INTO users (account, host, password, perm_admin, perm_read, perm_write)
			    VALUES ('root', 'localhost', ?, 1, 1, 1)
				`, string(password))
				if err != nil {
					return err
				}
				Logger.Info("initialized user table and root user")
			}
			// 初始化variables表
			{
				sql := `CREATE TABLE IF NOT EXISTS variables (
   	 			name TEXT PRIMARY KEY,
    			value TEXT NOT NULL,
    			description TEXT,
    			create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    			update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
				);`
				_, err := Meta.Exec(sql)
				if err != nil {
					return err
				}
				_, err = Meta.Exec(`
				INSERT OR IGNORE INTO variables (name, value, description) VALUES
				('version', '1.0.0', 'SharkFlow version'),
				('version_comment', 'SharkFlow Data Gateway', 'Server description'),
				('lower_case_table_names', '1', 'Table names are case insensitive'),
				('lower_case_file_system', '1', 'Filesystem is case insensitive'),
				('sql_mode', 'STRICT_TRANS_TABLES', 'SQL execution mode'),
				('autocommit', '1', 'Autocommit mode'),
				('character_set_client', 'utf8mb4', 'Client character set'),
				('character_set_connection', 'utf8mb4', 'Connection character set'),
				('character_set_results', 'utf8mb4', 'Result character set'),
				('collation_connection', 'utf8mb4_general_ci', 'Connection collation'),
				('max_allowed_packet', '67108864', 'Maximum packet size'),
				('audit_log', '1', 'Log executed SQL statements (1=on, 0=off)')
			`)
				if err != nil {
					return err
				}
				Logger.Info("initialized variables table and default variables")
			}
		}
		Logger.Info("initialized")
	}
	// 后加的变量也要补进已有的 meta.db，所以放在 needInit 之外
	_, err = Meta.Exec(`
		INSERT OR IGNORE INTO variables (name, value, description) VALUES
		('max_query_limit', '10000', 'Maximum LIMIT allowed in SELECT, SELECT must have LIMIT'),
		('max_query_offset', '1000000', 'Maximum OFFSET allowed in SELECT'),
		('max_redis_count', '1000', 'Maximum number of elements a redis command may return or request')
	`)
	if err != nil {
		return err
	}
	if err := loadDatabases(ctx); err != nil {
		return err
	}
	return initAntPool()
}

func Stop() {
	Logger.Info("stopping...")
	closeDatabases()
	releaseAntPool()
	// 关闭Meta
	if Meta != nil {
		Meta.Close()
	}
	// 关闭日志记录器
	if Logger != nil {
		Logger.Sync()
	}
}
