# jsonsql 函数与转换测试报告

- 生成时间: 2026-12-05 21:28:09
- 内置函数用例: **182** 通过 / **0** 失败 / 合计 **182**
- 复杂转换用例: **3** 通过 / **0** 失败 / 合计 **3**

## 复杂转换用例

| 用例 | 结果 | 说明 |
|---|---|---|
| cdc_route | PASS | `[{"id":1,"rk":"c/1"},{"id":2,"rk":"d/2"}]` |
| nested_json_path | PASS | `[{"n":"ann","t":"red","age":"20","label":"ANN-red"}]` |
| datetime_crypto_json | PASS | `[{"dt":"20240615","dig":"3302ea7508e22994b9322fc0a3b5c48d","ext2":{"city":"SH","flag":"H"},"user2":"alice"}]` |

## 全函数覆盖

### crypto (9/9)

| 函数 | 结果 | 表达式 | 输出摘要 |
|---|---|---|---|
| `aes_decrypt` | PASS | `aes_decrypt(aes_encrypt('hi','0123456789abcdef'),'0123456789abcdef')` | hi |
| `aes_encrypt` | PASS | `length(aes_encrypt('hi','0123456789abcdef'))` | 16 |
| `from_base64` | PASS | `from_base64('YQ==')` | a |
| `md5` | PASS | `md5('a')` | 0cc175b9c0f1b6a831c399e269772661 |
| `random_bytes` | PASS | `length(random_bytes(4))` | 4 |
| `sha` | PASS | `sha('a')` | 86f7e437faa5a7fce15d1ddcb9eaeaea377667b8 |
| `sha1` | PASS | `sha1('a')` | 86f7e437faa5a7fce15d1ddcb9eaeaea377667b8 |
| `sha2` | PASS | `sha2('a',256)` | ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb |
| `to_base64` | PASS | `to_base64('a')` | YQ== |

### datetime (57/57)

| 函数 | 结果 | 表达式 | 输出摘要 |
|---|---|---|---|
| `adddate` | PASS | `adddate('2024-06-15',1)` | 2024-06-16 |
| `addtime` | PASS | `addtime('2024-06-15 00:00:00','01:00:00')` | 2024-06-15 01:00:00 |
| `convert_tz` | PASS | `convert_tz('2024-06-15 12:00:00','UTC','UTC')` | 2024-06-15 12:00:00 |
| `curdate` | PASS | `curdate()` | 2024-06-15 |
| `current_date` | PASS | `current_date()` | 2024-06-15 |
| `current_time` | PASS | `current_time()` | 12:30:45 |
| `current_timestamp` | PASS | `current_timestamp()` | 2024-06-15 12:30:45 |
| `curtime` | PASS | `curtime()` | 12:30:45 |
| `date` | PASS | `date('2024-06-15 12:30:45')` | 2024-06-15 |
| `date_add` | PASS | `date_add('2024-06-15',1,'DAY')` | 2024-06-16 00:00:00 |
| `date_format` | PASS | `date_format('2024-06-15','%Y-%m')` | 2024-06 |
| `date_sub` | PASS | `date_sub('2024-06-15',1,'DAY')` | 2024-06-14 00:00:00 |
| `datediff` | PASS | `datediff('2024-06-15','2024-06-01')` | 14 |
| `day` | PASS | `day('2024-06-15')` | 15 |
| `dayname` | PASS | `dayname('2024-06-15')` | Saturday |
| `dayofmonth` | PASS | `dayofmonth('2024-06-15')` | 15 |
| `dayofweek` | PASS | `dayofweek('2024-06-15')` | 7 |
| `dayofyear` | PASS | `dayofyear('2024-06-15')` | 167 |
| `extract` | PASS | `extract('YEAR','2024-06-15')` | 2024 |
| `from_days` | PASS | `from_days(1000)` | 0002-09-27 |
| `from_unixtime` | PASS | `from_unixtime(1718452245)` | 2024-06-15 11:50:45 |
| `get_format` | PASS | `get_format('DATE','ISO')` | %Y-%m-%d |
| `hour` | PASS | `hour('2024-06-15 12:30:45')` | 12 |
| `last_day` | PASS | `last_day('2024-06-15')` | 2024-06-30 |
| `localtime` | PASS | `localtime()` | 2024-06-15 12:30:45 |
| `localtimestamp` | PASS | `localtimestamp()` | 2024-06-15 12:30:45 |
| `makedate` | PASS | `makedate(2024,1)` | 2024-01-01 |
| `maketime` | PASS | `maketime(1,2,3)` | 01:02:03.000 |
| `microsecond` | PASS | `microsecond('2024-06-15 12:30:45')` | 0 |
| `minute` | PASS | `minute('2024-06-15 12:30:45')` | 30 |
| `month` | PASS | `month('2024-06-15')` | 6 |
| `monthname` | PASS | `monthname('2024-06-15')` | June |
| `now` | PASS | `now()` | 2024-06-15 12:30:45 |
| `quarter` | PASS | `quarter('2024-06-15')` | 2 |
| `sec_to_time` | PASS | `sec_to_time(61)` | 00:01:01 |
| `second` | PASS | `second('2024-06-15 12:30:45')` | 45 |
| `str_to_date` | PASS | `str_to_date('2024-06-15','%Y-%m-%d')` | 2024-06-15 00:00:00 |
| `subdate` | PASS | `subdate('2024-06-15',1)` | 2024-06-14 |
| `subtime` | PASS | `subtime('2024-06-15 02:00:00','01:00:00')` | 2024-06-15 01:00:00 |
| `sysdate` | PASS | `sysdate()` | 2024-06-15 12:30:45 |
| `time` | PASS | `time('2024-06-15 12:30:45')` | 12:30:45 |
| `time_format` | PASS | `time_format('12:30:45','%H:%i')` | 12:30 |
| `time_to_sec` | PASS | `time_to_sec('00:01:01')` | 61 |
| `timediff` | PASS | `timediff('12:00:00','11:00:00')` | 01:00:00 |
| `timestamp` | PASS | `timestamp('2024-06-15 12:30:45')` | 2024-06-15 12:30:45 |
| `timestampadd` | PASS | `timestampadd('DAY',1,'2024-06-15')` | 2024-06-16 00:00:00 |
| `timestampdiff` | PASS | `timestampdiff('DAY','2024-06-01','2024-06-15')` | 14 |
| `to_days` | PASS | `to_days('2024-06-15')` | 106751 |
| `to_seconds` | PASS | `to_seconds('2024-06-15')` | 9.223372036e+09 |
| `unix_timestamp` | PASS | `unix_timestamp('2024-06-15 12:30:45')` | 1.718454645e+09 |
| `utc_date` | PASS | `utc_date()` | 2024-06-15 |
| `utc_time` | PASS | `utc_time()` | 12:30:45 |
| `utc_timestamp` | PASS | `utc_timestamp()` | 2024-06-15 12:30:45 |
| `week` | PASS | `week('2024-06-15')` | 24 |
| `weekday` | PASS | `weekday('2024-06-15')` | 5 |
| `weekofyear` | PASS | `weekofyear('2024-06-15')` | 24 |
| `year` | PASS | `year('2024-06-15')` | 2024 |

### flow (7/7)

| 函数 | 结果 | 表达式 | 输出摘要 |
|---|---|---|---|
| `coalesce` | PASS | `coalesce(null, 1)` | 1 |
| `greatest` | PASS | `greatest(1,2)` | 2 |
| `if` | PASS | `if(1,'y','n')` | y |
| `ifnull` | PASS | `ifnull(null, 1)` | 1 |
| `isnull` | PASS | `isnull(null)` | true |
| `least` | PASS | `least(1,2)` | 1 |
| `nullif` | PASS | `nullif(1,0)` | 1 |

### json (28/28)

| 函数 | 结果 | 表达式 | 输出摘要 |
|---|---|---|---|
| `json_array` | PASS | `json_array(1)` | [1] |
| `json_array_append` | PASS | `json_array_append(json_array(1),'$',2)` | [1 2] |
| `json_array_insert` | PASS | `json_array_insert(json_array(1),'$[0]',0)` | [0 1] |
| `json_contains` | PASS | `json_contains(json_array(1), json_array(1))` | true |
| `json_contains_path` | PASS | `json_contains_path(json_object('a',1),'one','$.a')` | true |
| `json_depth` | PASS | `json_depth(json_array(1))` | 2 |
| `json_extract` | PASS | `json_extract(json_object('a',1),'$.a')` | 1 |
| `json_insert` | PASS | `json_insert(json_object('a',1),'$.b',2)` | map[a:1 b:2] |
| `json_keys` | PASS | `json_keys(json_object('a',1))` | [a] |
| `json_length` | PASS | `json_length(json_array(1))` | 1 |
| `json_merge` | PASS | `json_merge(json_array(1), json_array(2))` | [1 2] |
| `json_merge_patch` | PASS | `json_merge_patch(json_object('a',1), json_object('b',2))` | map[a:1 b:2] |
| `json_merge_preserve` | PASS | `json_merge_preserve(json_array(1), json_array(2))` | [1 2] |
| `json_object` | PASS | `json_object('a',1)` | map[a:1] |
| `json_overlaps` | PASS | `json_overlaps(json_array(1), json_array(1))` | true |
| `json_pretty` | PASS | `json_pretty(json_array(1))` | [   1 ] |
| `json_quote` | PASS | `json_quote('x')` | "x" |
| `json_remove` | PASS | `json_remove(json_object('a',1),'$.a')` | map[] |
| `json_replace` | PASS | `json_replace(json_object('a',1),'$.a',2)` | map[a:2] |
| `json_schema_valid` | PASS | `json_schema_valid(json_object('a',1), json_object('a',1))` | true |
| `json_schema_validation_report` | PASS | `json_schema_validation_report(json_object('a',1), json_object('a',1))` | map[valid:true] |
| `json_search` | PASS | `json_search(json_array('a'),'one','a')` | $[0] |
| `json_set` | PASS | `json_set(json_object('a',1),'$.b',2)` | map[a:1 b:2] |
| `json_type` | PASS | `json_type(1)` | DOUBLE |
| `json_unquote` | PASS | `json_unquote(json_quote('x'))` | x |
| `json_valid` | PASS | `json_valid('1')` | true |
| `json_value` | PASS | `json_value(json_object('a','x'),'$.a')` | x |
| `member_of` | PASS | `member_of(1, json_array(1))` | true |

### numeric (31/31)

| 函数 | 结果 | 表达式 | 输出摘要 |
|---|---|---|---|
| `abs` | PASS | `abs(-1)` | 1 |
| `acos` | PASS | `acos(1)` | 0 |
| `asin` | PASS | `asin(0)` | 0 |
| `atan` | PASS | `atan(0)` | 0 |
| `atan2` | PASS | `atan2(0,1)` | 0 |
| `bit_count` | PASS | `bit_count(1)` | 1 |
| `ceil` | PASS | `ceil(1.1)` | 2 |
| `ceiling` | PASS | `ceiling(1.1)` | 2 |
| `conv` | PASS | `conv('10',10,2)` | 1010 |
| `cos` | PASS | `cos(0)` | 1 |
| `cot` | PASS | `cot(1)` | 0.6420926159343308 |
| `crc32` | PASS | `crc32('a')` | 3.904355907e+09 |
| `degrees` | PASS | `degrees(1)` | 57.29577951308232 |
| `exp` | PASS | `exp(0)` | 1 |
| `floor` | PASS | `floor(1.9)` | 1 |
| `ln` | PASS | `ln(1)` | 0 |
| `log` | PASS | `log(10)` | 2.302585092994046 |
| `log10` | PASS | `log10(10)` | 1 |
| `log2` | PASS | `log2(2)` | 1 |
| `mod` | PASS | `mod(5,2)` | 1 |
| `pi` | PASS | `pi()` | 3.141592653589793 |
| `pow` | PASS | `pow(2,2)` | 4 |
| `power` | PASS | `power(2,2)` | 4 |
| `radians` | PASS | `radians(180)` | 3.141592653589793 |
| `rand` | PASS | `rand(1)` | 0.6046602879796196 |
| `round` | PASS | `round(1.4)` | 1 |
| `sign` | PASS | `sign(1)` | 1 |
| `sin` | PASS | `sin(0)` | 0 |
| `sqrt` | PASS | `sqrt(4)` | 2 |
| `tan` | PASS | `tan(0)` | 0 |
| `truncate` | PASS | `truncate(1.29,1)` | 1.2 |

### regex (4/4)

| 函数 | 结果 | 表达式 | 输出摘要 |
|---|---|---|---|
| `regexp_instr` | PASS | `regexp_instr('a1','[0-9]')` | 2 |
| `regexp_like` | PASS | `regexp_like('abc','b')` | true |
| `regexp_replace` | PASS | `regexp_replace('a1','[0-9]','X')` | aX |
| `regexp_substr` | PASS | `regexp_substr('a12','[0-9]+')` | 12 |

### string (44/44)

| 函数 | 结果 | 表达式 | 输出摘要 |
|---|---|---|---|
| `ascii` | PASS | `ascii('A')` | 65 |
| `bin` | PASS | `bin(2)` | 10 |
| `char` | PASS | `char(65)` | A |
| `char_length` | PASS | `char_length('ab')` | 2 |
| `character_length` | PASS | `character_length('ab')` | 2 |
| `concat` | PASS | `concat('a','b')` | ab |
| `concat_ws` | PASS | `concat_ws('-',1,2)` | 1-2 |
| `elt` | PASS | `elt(1,'a')` | a |
| `field` | PASS | `field('b','a','b')` | 2 |
| `find_in_set` | PASS | `find_in_set('b','a,b')` | 2 |
| `format` | PASS | `format(1.2,1)` | 1.2 |
| `hex` | PASS | `hex('A')` | 41 |
| `insert` | PASS | `insert('abc',2,1,'X')` | aXc |
| `instr` | PASS | `instr('abc','b')` | 2 |
| `lcase` | PASS | `lcase('A')` | a |
| `left` | PASS | `left('abc',2)` | ab |
| `length` | PASS | `length('ab')` | 2 |
| `locate` | PASS | `locate('b','abc')` | 2 |
| `lower` | PASS | `lower('A')` | a |
| `lpad` | PASS | `lpad('a',2,'0')` | 0a |
| `ltrim` | PASS | `ltrim(' a')` | a |
| `make_set` | PASS | `make_set(1,'a')` | a |
| `mid` | PASS | `mid('abc',1,2)` | ab |
| `oct` | PASS | `oct(8)` | 10 |
| `octet_length` | PASS | `octet_length('ab')` | 2 |
| `ord` | PASS | `ord('A')` | 65 |
| `position` | PASS | `position('b','abc')` | 2 |
| `quote` | PASS | `quote('a')` | 'a' |
| `repeat` | PASS | `repeat('a',2)` | aa |
| `replace` | PASS | `replace('a','a','b')` | b |
| `reverse` | PASS | `reverse('ab')` | ba |
| `right` | PASS | `right('abc',2)` | bc |
| `rpad` | PASS | `rpad('a',2,'0')` | a0 |
| `rtrim` | PASS | `rtrim('a ')` | a |
| `soundex` | PASS | `soundex('a')` | A000 |
| `space` | PASS | `space(2)` |    |
| `sprintf` | PASS | `sprintf('%v',1)` | 1 |
| `substr` | PASS | `substr('abc',1,2)` | ab |
| `substring` | PASS | `substring('abc',1,2)` | ab |
| `substring_index` | PASS | `substring_index('a.b','.',1)` | a |
| `trim` | PASS | `trim(' a ')` | a |
| `ucase` | PASS | `ucase('a')` | A |
| `unhex` | PASS | `unhex('41')` | A |
| `upper` | PASS | `upper('a')` | A |

### type (2/2)

| 函数 | 结果 | 表达式 | 输出摘要 |
|---|---|---|---|
| `cast` | PASS | `cast(1 AS char)` | 1 |
| `convert` | PASS | `convert('1', signed)` | 1 |

