package jsonsql

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

func registerDateTimeBuiltins() {
	registerBuiltin("now", 0, fnNow)
	registerBuiltin("current_timestamp", 0, fnNow)
	registerBuiltin("localtime", 0, fnNow)
	registerBuiltin("localtimestamp", 0, fnNow)
	registerBuiltin("sysdate", 0, fnNow)
	registerBuiltin("curdate", 0, fnCurDate)
	registerBuiltin("current_date", 0, fnCurDate)
	registerBuiltin("curtime", 0, fnCurTime)
	registerBuiltin("current_time", 0, fnCurTime)
	registerBuiltin("utc_date", 0, fnUTCDate)
	registerBuiltin("utc_time", 0, fnUTCTime)
	registerBuiltin("utc_timestamp", 0, fnUTCTimestamp)
	registerBuiltin("unix_timestamp", -1, fnUnixTimestamp)
	registerBuiltin("from_unixtime", -1, fnFromUnixTime)
	registerBuiltin("date", 1, fnDatePart)
	registerBuiltin("time", 1, fnTimePart)
	registerBuiltin("timestamp", -1, fnTimestamp)
	registerBuiltin("makedate", 2, fnMakeDate)
	registerBuiltin("maketime", 3, fnMakeTime)
	registerBuiltin("str_to_date", 2, fnStrToDate)
	registerBuiltin("from_days", 1, fnFromDays)
	registerBuiltin("to_days", 1, fnToDays)
	registerBuiltin("to_seconds", 1, fnToSeconds)
	registerBuiltin("sec_to_time", 1, fnSecToTime)
	registerBuiltin("time_to_sec", 1, fnTimeToSec)
	registerBuiltin("date_add", 3, fnDateAdd)
	registerBuiltin("adddate", -1, fnAddDate)
	registerBuiltin("date_sub", 3, fnDateSub)
	registerBuiltin("subdate", -1, fnSubDate)
	registerBuiltin("addtime", 2, fnAddTime)
	registerBuiltin("subtime", 2, fnSubTime)
	registerBuiltin("timestampadd", 3, fnTimestampAdd)
	registerBuiltin("timestampdiff", 3, fnTimestampDiff)
	registerBuiltin("datediff", 2, fnDateDiff)
	registerBuiltin("timediff", 2, fnTimeDiff)
	registerBuiltin("year", 1, fnYear)
	registerBuiltin("month", 1, fnMonth)
	registerBuiltin("day", 1, fnDay)
	registerBuiltin("dayofmonth", 1, fnDay)
	registerBuiltin("dayofweek", 1, fnDayOfWeek)
	registerBuiltin("dayofyear", 1, fnDayOfYear)
	registerBuiltin("week", -1, fnWeek)
	registerBuiltin("weekday", 1, fnWeekday)
	registerBuiltin("weekofyear", 1, fnWeekOfYear)
	registerBuiltin("quarter", 1, fnQuarter)
	registerBuiltin("hour", 1, fnHour)
	registerBuiltin("minute", 1, fnMinute)
	registerBuiltin("second", 1, fnSecond)
	registerBuiltin("microsecond", 1, fnMicrosecond)
	registerBuiltin("last_day", 1, fnLastDay)
	registerBuiltin("extract", 2, fnExtract)
	registerBuiltin("date_format", 2, fnDateFormat)
	registerBuiltin("time_format", 2, fnTimeFormat)
	registerBuiltin("get_format", 2, fnGetFormat)
	registerBuiltin("convert_tz", 3, fnConvertTZ)
	registerBuiltin("monthname", 1, fnMonthName)
	registerBuiltin("dayname", 1, fnDayName)
}

func ctxNow(ctx CallCtx) time.Time {
	if cc, ok := ctx.(callCtx); ok {
		return cc.now().In(cc.loc())
	}
	return time.Now()
}

func parseTimeVal(v val, loc *time.Location) (time.Time, bool) {
	switch v.typ {
	case TypeInt:
		return time.Unix(v.i, 0).In(loc), true
	case TypeFloat:
		sec := int64(v.f)
		nsec := int64((v.f - float64(sec)) * 1e9)
		return time.Unix(sec, nsec).In(loc), true
	case TypeString:
		s := strings.TrimSpace(v.s)
		layouts := []string{
			time.RFC3339Nano, time.RFC3339,
			"2006-01-02 15:04:05.999999", "2006-01-02 15:04:05",
			"2006-01-02", "15:04:05", "20060102", "060102",
		}
		for _, l := range layouts {
			if t, err := time.ParseInLocation(l, s, loc); err == nil {
				return t, true
			}
		}
	}
	return time.Time{}, false
}

func locOf(ctx CallCtx) *time.Location {
	if cc, ok := ctx.(callCtx); ok {
		return cc.loc()
	}
	return time.Local
}

func fnNow(ctx CallCtx, _ []Value) (Value, error) {
	t := ctxNow(ctx)
	return String(t.Format("2006-01-02 15:04:05")), nil
}
func fnCurDate(ctx CallCtx, _ []Value) (Value, error) {
	return String(ctxNow(ctx).Format("2006-01-02")), nil
}
func fnCurTime(ctx CallCtx, _ []Value) (Value, error) {
	return String(ctxNow(ctx).Format("15:04:05")), nil
}
func fnUTCDate(ctx CallCtx, _ []Value) (Value, error) {
	return String(ctxNow(ctx).UTC().Format("2006-01-02")), nil
}
func fnUTCTime(ctx CallCtx, _ []Value) (Value, error) {
	return String(ctxNow(ctx).UTC().Format("15:04:05")), nil
}
func fnUTCTimestamp(ctx CallCtx, _ []Value) (Value, error) {
	return String(ctxNow(ctx).UTC().Format("2006-01-02 15:04:05")), nil
}

func fnUnixTimestamp(ctx CallCtx, args []Value) (Value, error) {
	if len(args) == 0 {
		return Int(ctxNow(ctx).Unix()), nil
	}
	t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
	if !ok {
		return Null(), nil
	}
	return Int(t.Unix()), nil
}

func fnFromUnixTime(ctx CallCtx, args []Value) (Value, error) {
	n, ok := argFloat(args[0])
	if !ok {
		return Null(), nil
	}
	sec := int64(n)
	nsec := int64((n - float64(sec)) * 1e9)
	t := time.Unix(sec, nsec).In(locOf(ctx))
	if len(args) >= 2 {
		fmtStr, ok := argString(args[1])
		if ok {
			return String(mysqlFormat(t, fmtStr)), nil
		}
	}
	return String(t.Format("2006-01-02 15:04:05")), nil
}

func fnDatePart(ctx CallCtx, args []Value) (Value, error) {
	t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
	if !ok {
		return Null(), nil
	}
	return String(t.Format("2006-01-02")), nil
}
func fnTimePart(ctx CallCtx, args []Value) (Value, error) {
	t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
	if !ok {
		return Null(), nil
	}
	return String(t.Format("15:04:05")), nil
}
func fnTimestamp(ctx CallCtx, args []Value) (Value, error) {
	if len(args) == 0 {
		return fnNow(ctx, nil)
	}
	t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
	if !ok {
		return Null(), nil
	}
	if len(args) >= 2 {
		add, ok2 := parseDurationLike(asVal(args[1]))
		if ok2 {
			t = t.Add(add)
		}
	}
	return String(t.Format("2006-01-02 15:04:05")), nil
}

func parseDurationLike(v val) (time.Duration, bool) {
	s, ok := v.toString()
	if !ok {
		return 0, false
	}
	parts := strings.Split(s, ":")
	if len(parts) == 3 {
		h, _ := strconv.Atoi(parts[0])
		m, _ := strconv.Atoi(parts[1])
		sec, _ := strconv.ParseFloat(parts[2], 64)
		return time.Duration(h)*time.Hour + time.Duration(m)*time.Minute + time.Duration(sec*float64(time.Second)), true
	}
	return 0, false
}

func fnMakeDate(ctx CallCtx, args []Value) (Value, error) {
	y, ok1 := argInt(args[0])
	doy, ok2 := argInt(args[1])
	if !ok1 || !ok2 || doy < 1 {
		return Null(), nil
	}
	t := time.Date(int(y), 1, 1, 0, 0, 0, 0, locOf(ctx)).AddDate(0, 0, int(doy-1))
	return String(t.Format("2006-01-02")), nil
}

func fnMakeTime(_ CallCtx, args []Value) (Value, error) {
	h, ok1 := argInt(args[0])
	m, ok2 := argInt(args[1])
	s, ok3 := argFloat(args[2])
	if !ok1 || !ok2 || !ok3 {
		return Null(), nil
	}
	return String(fmt.Sprintf("%02d:%02d:%06.3f", h, m, s)), nil
}

func fnStrToDate(ctx CallCtx, args []Value) (Value, error) {
	s, ok1 := argString(args[0])
	f, ok2 := argString(args[1])
	if !ok1 || !ok2 {
		return Null(), nil
	}
	layout := mysqlFormatToLayout(f)
	t, err := time.ParseInLocation(layout, s, locOf(ctx))
	if err != nil {
		return Null(), nil
	}
	return String(t.Format("2006-01-02 15:04:05")), nil
}

func fnFromDays(ctx CallCtx, args []Value) (Value, error) {
	n, ok := argInt(args[0])
	if !ok {
		return Null(), nil
	}
	// MySQL day 0 = 0000-00-00; approximate from unix epoch offset
	t := time.Date(0, 1, 1, 0, 0, 0, 0, locOf(ctx)).AddDate(0, 0, int(n))
	return String(t.Format("2006-01-02")), nil
}

func fnToDays(ctx CallCtx, args []Value) (Value, error) {
	t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
	if !ok {
		return Null(), nil
	}
	base := time.Date(0, 1, 1, 0, 0, 0, 0, locOf(ctx))
	return Int(int64(t.Sub(base).Hours() / 24)), nil
}

func fnToSeconds(ctx CallCtx, args []Value) (Value, error) {
	t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
	if !ok {
		return Null(), nil
	}
	base := time.Date(0, 1, 1, 0, 0, 0, 0, locOf(ctx))
	return Int(int64(t.Sub(base).Seconds())), nil
}

func fnSecToTime(_ CallCtx, args []Value) (Value, error) {
	n, ok := argInt(args[0])
	if !ok {
		return Null(), nil
	}
	neg := n < 0
	if neg {
		n = -n
	}
	h := n / 3600
	m := (n % 3600) / 60
	s := n % 60
	out := fmt.Sprintf("%02d:%02d:%02d", h, m, s)
	if neg {
		out = "-" + out
	}
	return String(out), nil
}

func fnTimeToSec(ctx CallCtx, args []Value) (Value, error) {
	t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
	if !ok {
		s, ok2 := argString(args[0])
		if !ok2 {
			return Null(), nil
		}
		d, ok3 := parseDurationLike(val{typ: TypeString, s: s})
		if !ok3 {
			return Null(), nil
		}
		return Int(int64(d.Seconds())), nil
	}
	return Int(int64(t.Hour()*3600 + t.Minute()*60 + t.Second())), nil
}

func addInterval(t time.Time, unit string, n float64) time.Time {
	unit = strings.ToUpper(unit)
	ni := int(n)
	switch unit {
	case "MICROSECOND":
		return t.Add(time.Duration(n) * time.Microsecond)
	case "SECOND":
		return t.Add(time.Duration(n) * time.Second)
	case "MINUTE":
		return t.Add(time.Duration(n) * time.Minute)
	case "HOUR":
		return t.Add(time.Duration(n) * time.Hour)
	case "DAY":
		return t.AddDate(0, 0, ni)
	case "WEEK":
		return t.AddDate(0, 0, ni*7)
	case "MONTH":
		return t.AddDate(0, ni, 0)
	case "QUARTER":
		return t.AddDate(0, ni*3, 0)
	case "YEAR":
		return t.AddDate(ni, 0, 0)
	default:
		return t
	}
}

func fnDateAdd(ctx CallCtx, args []Value) (Value, error) {
	t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
	if !ok {
		return Null(), nil
	}
	n, ok2 := argFloat(args[1])
	unit, ok3 := argString(args[2])
	if !ok2 || !ok3 {
		return Null(), nil
	}
	t = addInterval(t, unit, n)
	return String(t.Format("2006-01-02 15:04:05")), nil
}

func fnDateSub(ctx CallCtx, args []Value) (Value, error) {
	n, _ := argFloat(args[1])
	return fnDateAdd(ctx, []Value{args[0], Float(-n), args[2]})
}

func fnAddDate(ctx CallCtx, args []Value) (Value, error) {
	if len(args) == 2 {
		// ADDDATE(date, days)
		t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
		d, ok2 := argInt(args[1])
		if !ok || !ok2 {
			return Null(), nil
		}
		return String(t.AddDate(0, 0, int(d)).Format("2006-01-02")), nil
	}
	return fnDateAdd(ctx, args)
}

func fnSubDate(ctx CallCtx, args []Value) (Value, error) {
	if len(args) == 2 {
		t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
		d, ok2 := argInt(args[1])
		if !ok || !ok2 {
			return Null(), nil
		}
		return String(t.AddDate(0, 0, -int(d)).Format("2006-01-02")), nil
	}
	return fnDateSub(ctx, args)
}

func fnAddTime(ctx CallCtx, args []Value) (Value, error) {
	t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
	d, ok2 := parseDurationLike(asVal(args[1]))
	if !ok || !ok2 {
		return Null(), nil
	}
	return String(t.Add(d).Format("2006-01-02 15:04:05")), nil
}
func fnSubTime(ctx CallCtx, args []Value) (Value, error) {
	t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
	d, ok2 := parseDurationLike(asVal(args[1]))
	if !ok || !ok2 {
		return Null(), nil
	}
	return String(t.Add(-d).Format("2006-01-02 15:04:05")), nil
}

func fnTimestampAdd(ctx CallCtx, args []Value) (Value, error) {
	unit, ok1 := argString(args[0])
	n, ok2 := argFloat(args[1])
	t, ok3 := parseTimeVal(asVal(args[2]), locOf(ctx))
	if !ok1 || !ok2 || !ok3 {
		return Null(), nil
	}
	return String(addInterval(t, unit, n).Format("2006-01-02 15:04:05")), nil
}

func fnTimestampDiff(ctx CallCtx, args []Value) (Value, error) {
	unit, ok1 := argString(args[0])
	t1, ok2 := parseTimeVal(asVal(args[1]), locOf(ctx))
	t2, ok3 := parseTimeVal(asVal(args[2]), locOf(ctx))
	if !ok1 || !ok2 || !ok3 {
		return Null(), nil
	}
	d := t2.Sub(t1)
	switch strings.ToUpper(unit) {
	case "MICROSECOND":
		return Int(d.Microseconds()), nil
	case "SECOND":
		return Int(int64(d.Seconds())), nil
	case "MINUTE":
		return Int(int64(d.Minutes())), nil
	case "HOUR":
		return Int(int64(d.Hours())), nil
	case "DAY":
		return Int(int64(d.Hours() / 24)), nil
	case "WEEK":
		return Int(int64(d.Hours() / 24 / 7)), nil
	case "MONTH":
		return Int(int64(t2.Year()-t1.Year())*12 + int64(t2.Month()-t1.Month())), nil
	case "QUARTER":
		months := int64(t2.Year()-t1.Year())*12 + int64(t2.Month()-t1.Month())
		return Int(months / 3), nil
	case "YEAR":
		return Int(int64(t2.Year() - t1.Year())), nil
	default:
		return Null(), nil
	}
}

func fnDateDiff(ctx CallCtx, args []Value) (Value, error) {
	t1, ok1 := parseTimeVal(asVal(args[0]), locOf(ctx))
	t2, ok2 := parseTimeVal(asVal(args[1]), locOf(ctx))
	if !ok1 || !ok2 {
		return Null(), nil
	}
	d1 := time.Date(t1.Year(), t1.Month(), t1.Day(), 0, 0, 0, 0, time.UTC)
	d2 := time.Date(t2.Year(), t2.Month(), t2.Day(), 0, 0, 0, 0, time.UTC)
	return Int(int64(d1.Sub(d2).Hours() / 24)), nil
}

func fnTimeDiff(ctx CallCtx, args []Value) (Value, error) {
	t1, ok1 := parseTimeVal(asVal(args[0]), locOf(ctx))
	t2, ok2 := parseTimeVal(asVal(args[1]), locOf(ctx))
	if !ok1 || !ok2 {
		return Null(), nil
	}
	d := t1.Sub(t2)
	sec := int64(d.Seconds())
	return fnSecToTime(nil, []Value{Int(sec)})
}

func extractTime(ctx CallCtx, args []Value) (time.Time, bool) {
	return parseTimeVal(asVal(args[0]), locOf(ctx))
}

func fnYear(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	return Int(int64(t.Year())), nil
}
func fnMonth(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	return Int(int64(t.Month())), nil
}
func fnDay(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	return Int(int64(t.Day())), nil
}
func fnDayOfWeek(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	// MySQL: 1=Sunday
	return Int(int64(t.Weekday()) + 1), nil
}
func fnDayOfYear(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	return Int(int64(t.YearDay())), nil
}
func fnWeek(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	_, w := t.ISOWeek()
	return Int(int64(w)), nil
}
func fnWeekday(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	// MySQL WEEKDAY: 0=Monday
	return Int(int64((int(t.Weekday()) + 6) % 7)), nil
}
func fnWeekOfYear(ctx CallCtx, args []Value) (Value, error) {
	return fnWeek(ctx, args)
}
func fnQuarter(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	return Int(int64((t.Month()-1)/3 + 1)), nil
}
func fnHour(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	return Int(int64(t.Hour())), nil
}
func fnMinute(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	return Int(int64(t.Minute())), nil
}
func fnSecond(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	return Int(int64(t.Second())), nil
}
func fnMicrosecond(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	return Int(int64(t.Nanosecond() / 1e3)), nil
}
func fnLastDay(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	first := time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, t.Location())
	last := first.AddDate(0, 1, -1)
	return String(last.Format("2006-01-02")), nil
}

func fnExtract(ctx CallCtx, args []Value) (Value, error) {
	unit, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	t, ok2 := parseTimeVal(asVal(args[1]), locOf(ctx))
	if !ok2 {
		return Null(), nil
	}
	switch strings.ToUpper(unit) {
	case "YEAR":
		return Int(int64(t.Year())), nil
	case "MONTH":
		return Int(int64(t.Month())), nil
	case "DAY":
		return Int(int64(t.Day())), nil
	case "HOUR":
		return Int(int64(t.Hour())), nil
	case "MINUTE":
		return Int(int64(t.Minute())), nil
	case "SECOND":
		return Int(int64(t.Second())), nil
	case "MICROSECOND":
		return Int(int64(t.Nanosecond() / 1e3)), nil
	case "WEEK":
		_, w := t.ISOWeek()
		return Int(int64(w)), nil
	case "QUARTER":
		return Int(int64((t.Month()-1)/3 + 1)), nil
	default:
		return Null(), nil
	}
}

func fnDateFormat(ctx CallCtx, args []Value) (Value, error) {
	t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
	f, ok2 := argString(args[1])
	if !ok || !ok2 {
		return Null(), nil
	}
	return String(mysqlFormat(t, f)), nil
}
func fnTimeFormat(ctx CallCtx, args []Value) (Value, error) {
	return fnDateFormat(ctx, args)
}

func fnGetFormat(_ CallCtx, args []Value) (Value, error) {
	typ, _ := argString(args[0])
	f, _ := argString(args[1])
	key := strings.ToUpper(typ) + "|" + strings.ToUpper(f)
	m := map[string]string{
		"DATE|USA": `%m.%d.%Y`, "DATE|JIS": `%Y-%m-%d`, "DATE|ISO": `%Y-%m-%d`, "DATE|EUR": `%d.%m.%Y`, "DATE|INTERNAL": `%Y%m%d`,
		"DATETIME|USA": `%Y-%m-%d %H.%i.%s`, "DATETIME|JIS": `%Y-%m-%d %H:%i:%s`, "DATETIME|ISO": `%Y-%m-%d %H:%i:%s`, "DATETIME|EUR": `%Y-%m-%d %H.%i.%s`, "DATETIME|INTERNAL": `%Y%m%d%H%i%s`,
		"TIME|USA": `%h:%i:%s %p`, "TIME|JIS": `%H:%i:%s`, "TIME|ISO": `%H:%i:%s`, "TIME|EUR": `%H.%i.%s`, "TIME|INTERNAL": `%H%i%s`,
	}
	if v, ok := m[key]; ok {
		return String(v), nil
	}
	return Null(), nil
}

func fnConvertTZ(ctx CallCtx, args []Value) (Value, error) {
	t, ok := parseTimeVal(asVal(args[0]), locOf(ctx))
	from, ok2 := argString(args[1])
	to, ok3 := argString(args[2])
	if !ok || !ok2 || !ok3 {
		return Null(), nil
	}
	fl, err1 := time.LoadLocation(from)
	tl, err2 := time.LoadLocation(to)
	if err1 != nil || err2 != nil {
		return Null(), nil
	}
	// reinterpret wall clock in from zone, then convert to to zone
	wall := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), fl)
	return String(wall.In(tl).Format("2006-01-02 15:04:05")), nil
}

func fnMonthName(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	return String(t.Month().String()), nil
}
func fnDayName(ctx CallCtx, args []Value) (Value, error) {
	t, ok := extractTime(ctx, args)
	if !ok {
		return Null(), nil
	}
	return String(t.Weekday().String()), nil
}

func mysqlFormatToLayout(f string) string {
	r := strings.NewReplacer(
		"%Y", "2006", "%y", "06", "%m", "01", "%d", "02",
		"%H", "15", "%h", "03", "%i", "04", "%s", "05", "%f", "999999",
		"%p", "PM",
	)
	return r.Replace(f)
}

func mysqlFormat(t time.Time, f string) string {
	var b strings.Builder
	for i := 0; i < len(f); i++ {
		if f[i] == '%' && i+1 < len(f) {
			switch f[i+1] {
			case 'Y':
				b.WriteString(t.Format("2006"))
			case 'y':
				b.WriteString(t.Format("06"))
			case 'm':
				b.WriteString(t.Format("01"))
			case 'd':
				b.WriteString(t.Format("02"))
			case 'H':
				b.WriteString(t.Format("15"))
			case 'h':
				b.WriteString(t.Format("03"))
			case 'i':
				b.WriteString(t.Format("04"))
			case 's':
				b.WriteString(t.Format("05"))
			case 'p':
				b.WriteString(t.Format("PM"))
			case 'W':
				b.WriteString(t.Weekday().String())
			case 'M':
				b.WriteString(t.Month().String())
			case '%':
				b.WriteByte('%')
			default:
				b.WriteByte('%')
				b.WriteByte(f[i+1])
			}
			i++
			continue
		}
		b.WriteByte(f[i])
	}
	return b.String()
}
