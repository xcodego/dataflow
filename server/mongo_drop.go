package server

import (
	"context"
	"errors"

	"dataflow/app"
)

// dropMongo 执行 DROP TABLE：删除集合。集合不存在返回 1146；带 IF EXISTS 时视为成功。
// 需要 ADMIN 权限。不支持 DROP DATABASE（由网关处理）及其它 DROP 形式。
func (c *conn) dropMongo(ctx context.Context, db *app.Database, p *parser) error {
	st, err := parseDropTable(p)
	if err != nil {
		return err
	}
	if err := c.require(ctx, permAdmin); err != nil {
		return err
	}
	qctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	if err := mongoCheckCollection(qctx, db, st.table); err != nil {
		var me *mysqlError
		if st.ifExists && errors.As(err, &me) && me.code == 1146 {
			return c.writeOK(0)
		}
		return err
	}
	if err := db.Mongo.Database(db.Schema).Collection(st.table).Drop(qctx); err != nil {
		return mongoErr(db, err)
	}
	return c.writeOK(0)
}
