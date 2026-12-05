package jsonsql

type selectStmt struct {
	star     bool
	items    []selectItem
	where    expr
	hasWhere bool
}

type selectItem struct {
	expr  expr
	alias string
	star  bool
}

type expr interface{ exprNode() }

type litExpr struct {
	v val
}

type pathExpr struct {
	segs []pathSeg
}

type unaryExpr struct {
	op string
	x  expr
}

type binaryExpr struct {
	op          string
	left, right expr
}

type isNullExpr struct {
	x   expr
	not bool
}

type funcExpr struct {
	name string
	args []expr
	// castType set for CAST(... AS type) / cast(x, type)
	castType string
}

type caseExpr struct {
	operand expr // nil => searched CASE; non-nil => simple CASE
	whens   []caseWhen
	else_   expr // may be nil
}

type caseWhen struct {
	cond expr // for simple CASE: compare value; for searched: condition
	then expr
}

type inExpr struct {
	x    expr
	list []expr
	not  bool
}

type betweenExpr struct {
	x         expr
	low, high expr
	not       bool
}

type likeExpr struct {
	x       expr
	pattern expr
	escape  expr // may be nil
	not     bool
}

type memberOfExpr struct {
	x     expr
	array expr
}

func (litExpr) exprNode()      {}
func (pathExpr) exprNode()     {}
func (unaryExpr) exprNode()    {}
func (binaryExpr) exprNode()   {}
func (isNullExpr) exprNode()   {}
func (funcExpr) exprNode()     {}
func (caseExpr) exprNode()     {}
func (inExpr) exprNode()       {}
func (betweenExpr) exprNode()  {}
func (likeExpr) exprNode()     {}
func (memberOfExpr) exprNode() {}
