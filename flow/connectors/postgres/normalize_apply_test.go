//go:build tilt

package connpostgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddl"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

type applyCase struct {
	table string
	ddl   string
	soft  bool
	full  bool
	// noKeys leaves the schema without primary key columns, instead of using every column when keys is nil
	noKeys bool
	keys   []string
	cols   [][2]string
	raw    []string
	expect string
	// deleted is id:del:(at is set) for every row, for soft delete cases
	deleted string
}

func applySchema(c applyCase) *protos.TableSchema {
	fields := make([]*protos.FieldDescription, 0, len(c.cols))
	for _, col := range c.cols {
		fields = append(fields, &protos.FieldDescription{Name: col[0], Type: col[1], TypeModifier: -1})
	}
	keys := c.keys
	if keys == nil && !c.noKeys {
		for _, col := range c.cols {
			keys = append(keys, col[0])
		}
	}
	return &protos.TableSchema{
		TableIdentifier: c.table, PrimaryKeyColumns: keys, IsReplicaIdentityFull: c.full,
		Columns: fields, System: protos.TypeSystem_PG,
	}
}

//nolint:lll // raw change fixtures read best one record per line
var applyCases = []applyCase{
	{
		table: "sw", ddl: "create table sw(id int primary key, code text not null unique); insert into sw values (1,'a'),(2,'b')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"code", "text"}},
		raw:    []string{`1|{"id":"1","code":"tmp"}|{}|`, `1|{"id":"2","code":"a"}|{}|`, `1|{"id":"1","code":"b"}|{}|`},
		expect: "1:b 2:a",
	},
	{
		table: "sh", ddl: "create table sh(id int primary key, pos int not null unique); insert into sh values (1,1),(2,2),(3,3)",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"pos", "int4"}},
		raw: []string{
			`1|{"id":"1","pos":"-1"}|{}|`, `1|{"id":"2","pos":"-2"}|{}|`, `1|{"id":"3","pos":"-3"}|{}|`,
			`1|{"id":"1","pos":"2"}|{}|`, `1|{"id":"2","pos":"3"}|{}|`, `1|{"id":"3","pos":"4"}|{}|`,
		},
		expect: "1:2 2:3 3:4",
	},
	{
		table: "bk", ddl: "create table bk(id int primary key, room int, during int4range, exclude using gist (room with =, during with &&)); " +
			"insert into bk values (1,1,'[1,2)'),(2,1,'[2,3)')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"room", "int4"}, {"during", "int4range"}},
		raw: []string{
			`1|{"id":"1","room":"1","during":"[10,11)"}|{}|`, `1|{"id":"2","room":"1","during":"[1,2)"}|{}|`,
			`1|{"id":"1","room":"1","during":"[2,3)"}|{}|`,
		},
		expect: "1:1:[2,3) 2:1:[1,2)",
	},
	{
		table: "pm", ddl: "create table pm(id int primary key, big text not null, s int); insert into pm values (1, 'BIG', 1), (2, 'y', 2)",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"big", "text"}, {"s", "int4"}},
		raw:    []string{`1|{"id":"1001","s":"5"}|{"id":"1","big":null,"s":null}|big`, `1|{"id":"2","big":"z","s":"7"}|{}|`},
		expect: "1001:BIG:5 2:z:7",
	},
	{
		table: "pk", ddl: "create table pk(id int primary key, name text unique); insert into pk values (1,'a'),(2,'b')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"name", "text"}},
		raw: []string{
			`1|{"id":"10","name":"a"}|{"id":"1","name":null}|`, `1|{"id":"1","name":"b"}|{"id":"2","name":null}|`,
			`2|{"id":"10","name":null}|{"id":"10","name":null}|`,
		},
		expect: "1:b",
	},
	{
		table: "np", ddl: "create table np(a int, b text, f float8); insert into np values (1,'x',1),(1,'x',1),(2,null,2),(3,'z','NaN')",
		full: true, cols: [][2]string{{"a", "int4"}, {"b", "text"}, {"f", "float8"}},
		raw: []string{
			`2|{"a":"1","b":"x","f":"1"}|{"a":"1","b":"x","f":"1"}|`,
			`1|{"a":"2","b":"y","f":"2"}|{"a":"2","b":null,"f":"2"}|`, `1|{"a":"3","b":"z","f":"-3"}|{"a":"3","b":"z","f":"NaN"}|`,
			`0|{"a":"4","b":"w","f":"4"}|{}|`, `0|{"a":"4","b":"w","f":"4"}|{}|`,
		},
		expect: "1:x:1 2:y:2 3:z:-3 4:w:4 4:w:4",
	},
	{
		table: "nk", ddl: "create table nk(a int, b text); alter table nk replica identity full; insert into nk values (1,'x'),(2,'y')",
		full: true, noKeys: true, cols: [][2]string{{"a", "int4"}, {"b", "text"}},
		raw:    []string{`2|{"a":"1","b":"x"}|{"a":"1","b":"x"}|`, `1|{"a":"2","b":"z"}|{"a":"2","b":"y"}|`, `0|{"a":"3","b":"w"}|{}|`},
		expect: "2:z 3:w",
	},
	{
		table: "nj", ddl: "create table nj(j json, p point, x xml); insert into nj values ('{\"a\": 1}', '(1,2)', '<a/>'), ('{\"a\": 1}', '(1,2)', '<a/>')",
		full: true, cols: [][2]string{{"j", "json"}, {"p", "point"}, {"x", "xml"}},
		raw: []string{
			`1|{"j":"{\"a\": 2}","p":"(1,2)","x":"<a/>"}|{"j":"{\"a\": 1}","p":"(1,2)","x":"<a/>"}|`,
			`2|{"j":"{\"a\": 1}","p":"(1,2)","x":"<a/>"}|{"j":"{\"a\": 1}","p":"(1,2)","x":"<a/>"}|`,
		},
		expect: `{"a": 2}:(1,2):<a/>`,
	},
	{
		table: "ri", ddl: "create table ri(id int primary key, u int not null unique, v text); insert into ri values (1,10,'a'),(2,20,'b'),(3,30,'c')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"u", "int4"}, {"v", "text"}},
		raw: []string{
			`2|{"id":null,"u":"20","v":null}|{"id":null,"u":"20","v":null}|`,
			`1|{"id":"3","u":"31","v":"c"}|{"id":null,"u":"30","v":null}|`,
		},
		expect: "1:10:a 3:31:c",
	},
	{
		table: "cmp", ddl: "create type cmp_t as (a int, b text); create table cmp(id int primary key, c cmp_t, cs cmp_t[], big text not null)",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"c", "cmp_t"}, {"cs", "_cmp_t"}, {"big", "text"}},
		raw:    []string{`0|{"id":"1","c":"(1,x)","cs":"{\"(2,y)\"}","big":"B"}|{}|`, `1|{"id":"7","c":"(3,z)","cs":"{}"}|{"id":"1","c":null,"cs":null,"big":null}|big`},
		expect: `7:(3,z):{}:B`,
	},
	{
		table: "ida", ddl: "create table ida(id int generated always as identity primary key, n int generated always as identity (maxvalue 5 cycle) unique, v text)",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"n", "int4"}, {"v", "text"}},
		raw:    []string{`0|{"id":"1000","n":"3","v":"x"}|{}|`, `1|{"id":"1000","n":"3","v":"y"}|{}|`},
		expect: "1000:3:y",
	},
	{
		table: "nm", ddl: "create table nm(id int primary key, _peerdb_record_type int, _peerdb_rank int, r int)",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"_peerdb_record_type", "int4"}, {"_peerdb_rank", "int4"}, {"r", "int4"}},
		raw:    []string{`0|{"id":"1","_peerdb_record_type":"7","_peerdb_rank":"8","r":"9"}|{}|`, `0|{"id":"2","_peerdb_record_type":"7","_peerdb_rank":"8","r":"9"}|{}|`, `2|{"id":"2","_peerdb_record_type":null,"_peerdb_rank":null,"r":null}|{"id":"2"}|`},
		expect: "1:7:8:9",
	},
	{
		table: "sd", ddl: "create table sd(id int primary key, v text, del bool, at timestamptz); insert into sd values (1,'a',false,null),(2,'b',false,null)",
		soft: true, keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
		raw:    []string{`1|{"id":"10","v":"a"}|{"id":"1","v":null}|`, `2|{"id":"2","v":null}|{"id":"2","v":null}|`, `2|{"id":"3","v":null}|{"id":"3","v":null}|`},
		expect: "10:a 2:b 3:", deleted: "2:true:true 3:true:true 10:false:true",
	},
	{
		table: "hot", ddl: "create table hot(id int primary key, v int); insert into hot values (1,0),(2,0)",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "int4"}},
		raw: []string{
			`1|{"id":"1","v":"1"}|{}|`, `1|{"id":"1","v":"2"}|{}|`, `2|{"id":"2","v":null}|{"id":"2","v":null}|`,
			`0|{"id":"2","v":"5"}|{}|`, `0|{"id":"3","v":"6"}|{}|`,
		},
		expect: "1:2 2:5 3:6",
	},
	// TRUNCATE on the plain MERGE path: changes before it are dropped, and keys it freed are inserted again
	{
		table: "trm", ddl: "create table trm(id int primary key, v text); insert into trm values (1,'a'),(2,'b')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
		raw: []string{
			`1|{"id":"1","v":"a1"}|{}|`, `0|{"id":"3","v":"c"}|{}|`, `3|{}|{}|`,
			`0|{"id":"1","v":"new"}|{}|`, `0|{"id":"4","v":"d"}|{}|`, `1|{"id":"4","v":"d2"}|{}|`,
		},
		expect: "1:new 4:d2",
	},
	// two TRUNCATEs in a batch: only the changes after the last one remain, and a final TRUNCATE leaves nothing
	{
		table: "trt", ddl: "create table trt(id int primary key, v text); insert into trt values (1,'a')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
		raw:    []string{`0|{"id":"2","v":"b"}|{}|`, `3|{}|{}|`, `0|{"id":"3","v":"c"}|{}|`, `3|{}|{}|`, `0|{"id":"4","v":"d"}|{}|`},
		expect: "4:d",
	},
	{
		table: "tre", ddl: "create table tre(id int primary key, v text); insert into tre values (1,'a')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
		raw:    []string{`0|{"id":"2","v":"b"}|{}|`, `3|{}|{}|`},
		expect: "",
	},
	// TRUNCATE on the source order path: a key move before it is dropped, the one after it is applied
	{
		table: "trk", ddl: "create table trk(id int primary key, v text); insert into trk values (1,'a')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
		raw: []string{
			`1|{"id":"10","v":"a"}|{"id":"1","v":null}|`, `3|{}|{}|`,
			`0|{"id":"1","v":"x"}|{}|`, `1|{"id":"2","v":"x"}|{"id":"1","v":null}|`,
		},
		expect: "2:x",
	},
	// TRUNCATE on the MERGE-or-replay path: the DO block's MERGE applies only the swap after it, into an empty table
	{
		table: "trs", ddl: "create table trs(id int primary key, code text not null unique); insert into trs values (1,'a'),(2,'b'),(3,'c')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"code", "text"}},
		raw: []string{
			`1|{"id":"3","code":"z"}|{}|`, `3|{}|{}|`, `0|{"id":"1","code":"a"}|{}|`, `0|{"id":"2","code":"b"}|{}|`,
			`1|{"id":"1","code":"tmp"}|{}|`, `1|{"id":"2","code":"a"}|{}|`, `1|{"id":"1","code":"b"}|{}|`,
		},
		expect: "1:b 2:a",
	},
	// TRUNCATE of a table without a primary key: the whole-row replay keeps duplicates inserted after it
	{
		table: "trn", ddl: "create table trn(a int, b text); alter table trn replica identity full; insert into trn values (1,'x'),(1,'x')",
		full: true, noKeys: true, cols: [][2]string{{"a", "int4"}, {"b", "text"}},
		raw:    []string{`2|{"a":"1","b":"x"}|{"a":"1","b":"x"}|`, `3|{}|{}|`, `0|{"a":"2","b":"y"}|{}|`, `0|{"a":"2","b":"y"}|{}|`},
		expect: "2:y 2:y",
	},
	// soft delete: TRUNCATE marks the rows deleted, like a DELETE would, and a key inserted again is live
	{
		table: "trd", ddl: "create table trd(id int primary key, v text, del bool not null default false, at timestamptz); insert into trd(id, v) values (1,'a'),(2,'b')",
		soft: true, keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
		raw:    []string{`1|{"id":"1","v":"a1"}|{}|`, `3|{}|{}|`, `0|{"id":"2","v":"b2"}|{}|`},
		expect: "1:a 2:b2", deleted: "1:true:true 2:false:true",
	},
	// replica identity full without a key: deleting the row that has a NULL leaves the identical one with 0,
	// as NULL never equals NULL in a match on every column
	{
		table: "fnd", ddl: "create table fnd(id int, v text, n int); alter table fnd replica identity full; insert into fnd values (4,'a',null),(4,'a',0)",
		full: true, noKeys: true, cols: [][2]string{{"id", "int4"}, {"v", "text"}, {"n", "int4"}},
		raw:    []string{`2|{"id":"4","v":"a","n":null}|{"id":"4","v":"a","n":null}|`},
		expect: "4:a:0",
	},
	// replica identity full without a key, with jsonb: an update then a delete of the updated row leaves nothing,
	// where a match on the new row would leave the old one behind
	{
		table: "fjb", ddl: `create table fjb(id int, v text, j jsonb); alter table fjb replica identity full; insert into fjb values (1,'a','{"k": 1}')`,
		full: true, noKeys: true, cols: [][2]string{{"id", "int4"}, {"v", "text"}, {"j", "jsonb"}},
		raw: []string{
			`1|{"id":"1","v":"b","j":"{\"k\": 1}"}|{"id":"1","v":"a","j":"{\"k\": 1}"}|`,
			`2|{"id":"1","v":"b","j":"{\"k\": 1}"}|{"id":"1","v":"b","j":"{\"k\": 1}"}|`,
		},
		expect: "",
	},
	// plain MERGE with unchanged TOAST: updates leaving out big, big and big2, or nothing (distinct toast column sets),
	// and an insert then update whose TOAST value the pull side backfilled from the insert
	{
		table: "tm", ddl: "create table tm(id int primary key, big text not null, big2 text, s int); insert into tm values (1,'B1','C1',1),(2,'B2','C2',2),(3,'B3','C3',3)",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"big", "text"}, {"big2", "text"}, {"s", "int4"}},
		raw: []string{
			`1|{"id":"1","big2":"c1","s":"10"}|{}|big`, `1|{"id":"2","big":"b2","big2":"c2","s":"20"}|{}|`, `1|{"id":"3","s":"30"}|{}|big,big2`,
			`0|{"id":"4","big":"b4","big2":"c4","s":"4"}|{}|`, `1|{"id":"4","big":"b4","big2":"c4","s":"40"}|{}|`,
		},
		expect: "1:B1:c1:10 2:b2:c2:20 3:B3:C3:30 4:b4:c4:40",
	},
	// MERGE under a savepoint conflicts on the swap of code, and the source order replay keeps the unchanged TOAST big
	{
		table: "tsp", ddl: "create table tsp(id int primary key, code text not null unique, big text not null); insert into tsp values (1,'a','B1'),(2,'b','B2')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"code", "text"}, {"big", "text"}},
		raw:    []string{`1|{"id":"1","code":"tmp"}|{}|big`, `1|{"id":"2","code":"a"}|{}|big`, `1|{"id":"1","code":"b"}|{}|big`},
		expect: "1:b:B1 2:a:B2",
	},
	// composite key: one key column moves, then another row moves into the freed key
	{
		table: "ck", ddl: "create table ck(a int, b int, v text, primary key (a, b)); insert into ck values (1,1,'x'),(1,2,'y')",
		keys: []string{"a", "b"}, cols: [][2]string{{"a", "int4"}, {"b", "int4"}, {"v", "text"}},
		raw:    []string{`1|{"a":"1","b":"3","v":"x2"}|{"a":"1","b":"1","v":null}|`, `1|{"a":"1","b":"1","v":"y"}|{"a":"1","b":"2","v":null}|`},
		expect: "1:1:y 1:3:x2",
	},
	// composite key: delete and update on the plain MERGE path
	{
		table: "cd", ddl: "create table cd(a int, b int, v text, primary key (a, b)); insert into cd values (1,1,'x'),(1,2,'y'),(2,1,'z')",
		keys: []string{"a", "b"}, cols: [][2]string{{"a", "int4"}, {"b", "int4"}, {"v", "text"}},
		raw:    []string{`2|{"a":"1","b":"2","v":null}|{"a":"1","b":"2","v":null}|`, `1|{"a":"2","b":"1","v":"z2"}|{}|`},
		expect: "1:1:x 2:1:z2",
	},
	// composite key: swap on a secondary unique index, so the MERGE conflicts and replays
	{
		table: "cs", ddl: "create table cs(a int, b int, u int not null unique, primary key (a, b)); insert into cs values (1,1,10),(1,2,20)",
		keys: []string{"a", "b"}, cols: [][2]string{{"a", "int4"}, {"b", "int4"}, {"u", "int4"}},
		raw:    []string{`1|{"a":"1","b":"1","u":"0"}|{}|`, `1|{"a":"1","b":"2","u":"10"}|{}|`, `1|{"a":"1","b":"1","u":"20"}|{}|`},
		expect: "1:1:20 1:2:10",
	},
	// key move chains: 2→3 then 1→2 (two rows shifting), and one row moving 5→6→7
	{
		table: "ch", ddl: "create table ch(id int primary key, v text); insert into ch values (1,'a'),(2,'b'),(5,'e')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
		raw: []string{
			`1|{"id":"3","v":"b"}|{"id":"2","v":null}|`, `1|{"id":"2","v":"a"}|{"id":"1","v":null}|`,
			`1|{"id":"6","v":"e"}|{"id":"5","v":null}|`, `1|{"id":"7","v":"e2"}|{"id":"6","v":null}|`,
		},
		expect: "2:a 3:b 7:e2",
	},
	// a row moving 1→10 and back to 1, and an insert of key 2 after its row moved away to 20
	{
		table: "bf", ddl: "create table bf(id int primary key, v text); insert into bf values (1,'a'),(2,'b')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
		raw: []string{
			`1|{"id":"10","v":"a1"}|{"id":"1","v":null}|`, `1|{"id":"1","v":"a2"}|{"id":"10","v":null}|`,
			`1|{"id":"20","v":"b"}|{"id":"2","v":null}|`, `0|{"id":"2","v":"new"}|{}|`,
		},
		expect: "1:a2 20:b 2:new",
	},
	// a deferred unique index isn't checked until commit, so the plain MERGE's swap succeeds
	{
		table: "df", ddl: "create table df(id int primary key, code text not null unique deferrable initially deferred); insert into df values (1,'a'),(2,'b')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"code", "text"}},
		raw:    []string{`1|{"id":"1","code":"tmp"}|{}|`, `1|{"id":"2","code":"a"}|{}|`, `1|{"id":"1","code":"b"}|{}|`},
		expect: "1:b 2:a",
	},
	// a deferrable, initially immediate unique index is checked at the end of the MERGE, so its swap succeeds too
	{
		table: "di", ddl: "create table di(id int primary key, code text not null unique deferrable initially immediate); insert into di values (1,'a'),(2,'b')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"code", "text"}},
		raw:    []string{`1|{"id":"1","code":"tmp"}|{}|`, `1|{"id":"2","code":"a"}|{}|`, `1|{"id":"1","code":"b"}|{}|`},
		expect: "1:b 2:a",
	},
	// a partial unique index conflicts on the swap like a full one, and a row outside it keeps the same code
	{
		table: "pu", ddl: "create table pu(id int primary key, code text not null, live bool not null); create unique index on pu(code) where live; " +
			"insert into pu values (1,'a',true),(2,'b',true),(3,'a',false)",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"code", "text"}, {"live", "bool"}},
		raw:    []string{`1|{"id":"1","code":"tmp","live":"true"}|{}|`, `1|{"id":"2","code":"a","live":"true"}|{}|`, `1|{"id":"1","code":"b","live":"true"}|{}|`},
		expect: "1:b:true 2:a:true 3:a:false",
	},
	// mixed-case table and column names on the plain MERGE path
	{
		table: "MixedMerge", ddl: `create table "MixedMerge"("Id" int primary key, "Val" text); insert into "MixedMerge" values (1,'a')`,
		keys: []string{"Id"}, cols: [][2]string{{"Id", "int4"}, {"Val", "text"}},
		raw:    []string{`1|{"Id":"1","Val":"b"}|{}|`, `0|{"Id":"2","Val":"c"}|{}|`},
		expect: "1:b 2:c",
	},
	// mixed-case table and column names on the source order path
	{
		table: "MixedMove", ddl: `create table "MixedMove"("Id" int primary key, "Val" text); insert into "MixedMove" values (1,'a'),(2,'b')`,
		keys: []string{"Id"}, cols: [][2]string{{"Id", "int4"}, {"Val", "text"}},
		raw:    []string{`1|{"Id":"10","Val":"a"}|{"Id":"1","Val":null}|`, `2|{"Id":"2","Val":null}|{"Id":"2","Val":null}|`},
		expect: "10:a",
	},
	// soft delete on the plain MERGE path: a delete the pull side couldn't backfill keeps the row's values,
	// and an insert then delete in one batch leaves a deleted row
	{
		table: "sm", ddl: "create table sm(id int primary key, v text, del bool not null default false, at timestamptz); insert into sm(id, v) values (1,'a'),(2,'b'),(5,'e')",
		soft: true, keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
		raw: []string{
			`1|{"id":"1","v":"a1"}|{}|`, `2|{"id":"2","v":null}|{"id":"2","v":null}|_peerdb_not_backfilled_delete`,
			`0|{"id":"3","v":"c"}|{}|`, `2|{"id":"3","v":"c"}|{"id":"3","v":"c"}|_peerdb_not_backfilled_delete`, `0|{"id":"4","v":"d"}|{}|`,
		},
		expect: "1:a1 2:b 3:c 4:d 5:e", deleted: "1:false:true 2:true:true 3:true:true 4:false:true 5:false:false",
	},
	// soft delete on the source order path: a key move, a delete then re-insert of the same key, a delete of a missing row
	{
		table: "so", ddl: "create table so(id int primary key, v text, del bool not null default false, at timestamptz); insert into so(id, v) values (1,'a'),(2,'b'),(5,'e')",
		soft: true, keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
		raw: []string{
			`1|{"id":"10","v":"a"}|{"id":"1","v":null}|`, `2|{"id":"2","v":null}|{"id":"2","v":null}|_peerdb_not_backfilled_delete`,
			`0|{"id":"2","v":"b2"}|{}|`, `2|{"id":"3","v":null}|{"id":"3","v":null}|_peerdb_not_backfilled_delete`,
		},
		expect: "10:a 2:b2 3: 5:e", deleted: "2:false:true 3:true:true 5:false:false 10:false:true",
	},
}

func TestNormalizeRecords(t *testing.T) {
	ctx := t.Context()
	c, err := NewPostgresConnector(ctx, nil, internal.GetCatalogPostgresConfigFromEnv(ctx))
	require.NoError(t, err)
	defer c.Close()
	_, err = c.conn.Exec(ctx, "create extension if not exists btree_gist")
	require.NoError(t, err)
	require.NoError(t, c.SetupMetadataTables(ctx))
	for _, ac := range applyCases {
		t.Run(ac.table, func(t *testing.T) {
			job := setupApplyJob(t, c)
			setupApplyCase(t, c, job, ac, 1)
			req := &model.NormalizeRecordsRequest{
				FlowJobName: job, SyncBatchID: 1,
				TableNameSchemaMapping: map[string]*protos.TableSchema{job + "." + ac.table: applySchema(ac)},
			}
			if ac.soft {
				req.SoftDeleteColName, req.SyncedAtColName = "del", "at"
			}
			_, err := c.NormalizeRecords(ctx, req)
			require.NoError(t, err)
			checkApplyCase(t, c, job, ac)
		})
	}
}

// TestNormalizeRecordsOneBatch applies every case in one batch, so their statements share one pipeline,
// including MERGEs that conflict in the middle of it and replay in source order. With parallelism above 1,
// the plain MERGEs apply on connections of their own instead, alongside the rest.
func TestNormalizeRecordsOneBatch(t *testing.T) {
	ctx := t.Context()
	c, err := NewPostgresConnector(ctx, nil, internal.GetCatalogPostgresConfigFromEnv(ctx))
	require.NoError(t, err)
	defer c.Close()
	_, err = c.conn.Exec(ctx, "create extension if not exists btree_gist")
	require.NoError(t, err)
	require.NoError(t, c.SetupMetadataTables(ctx))

	for _, parallelism := range []string{"1", "4"} {
		t.Run("parallelism "+parallelism, func(t *testing.T) {
			job := setupApplyJob(t, c)
			req := &model.NormalizeRecordsRequest{
				FlowJobName: job, SyncBatchID: 1, TableNameSchemaMapping: map[string]*protos.TableSchema{},
				Env: map[string]string{"PEERDB_POSTGRES_NORMALIZE_PARALLELISM": parallelism},
			}
			for i, ac := range applyCases {
				if ac.soft {
					// soft delete is set for the whole mirror, so it gets its own test case above
					continue
				}
				setupApplyCase(t, c, job, ac, 1+100*i)
				req.TableNameSchemaMapping[job+"."+ac.table] = applySchema(ac)
			}
			_, err := c.NormalizeRecords(ctx, req)
			require.NoError(t, err)
			for _, ac := range applyCases {
				if !ac.soft {
					t.Run(ac.table, func(t *testing.T) { checkApplyCase(t, c, job, ac) })
				}
			}
			normalized, err := c.GetLastNormalizeBatchID(ctx, job)
			require.NoError(t, err)
			require.Equal(t, int64(1), normalized)
		})
	}
}

// TestNormalizeRecordsWithoutMerge applies the conflicting cases with the UPSERT and DELETE that stand in for
// MERGE before Postgres 15, which must replay in source order when they conflict, as the MERGE does.
func TestNormalizeRecordsWithoutMerge(t *testing.T) {
	ctx := t.Context()
	c, err := NewPostgresConnector(ctx, nil, internal.GetCatalogPostgresConfigFromEnv(ctx))
	require.NoError(t, err)
	defer c.Close()
	_, err = c.conn.Exec(ctx, "create extension if not exists btree_gist")
	require.NoError(t, err)
	require.NoError(t, c.SetupMetadataTables(ctx))

	job := setupApplyJob(t, c)
	req := &model.NormalizeRecordsRequest{FlowJobName: job, SyncBatchID: 1, TableNameSchemaMapping: map[string]*protos.TableSchema{}}
	var cases []applyCase
	for i, ac := range applyCases {
		if ac.table == "sw" || ac.table == "sh" || ac.table == "bk" {
			setupApplyCase(t, c, job, ac, 1+100*i)
			req.TableNameSchemaMapping[job+"."+ac.table] = applySchema(ac)
			cases = append(cases, ac)
		}
	}
	gen := &normalizeStmtGenerator{
		Logger:             c.logger,
		rawTableName:       getRawTableIdentifier(job),
		tableSchemaMapping: req.TableNameSchemaMapping,
		peerdbCols:         &protos.PeerDBColumns{},
		supportsMerge:      false,
		metadataSchema:     c.metadataSchema,
	}
	gen.unchangedToastColumnsMap, err = c.getTableNametoUnchangedCols(ctx, job, 1)
	require.NoError(t, err)
	_, err = c.normalizeBatch(ctx, 1, req, gen, nil)
	require.NoError(t, err)
	for _, ac := range cases {
		t.Run(ac.table, func(t *testing.T) { checkApplyCase(t, c, job, ac) })
	}
}

// setupApplyJob creates a mirror with a raw table and a schema named after it, and returns its name.
func setupApplyJob(t *testing.T, c *PostgresConnector) string {
	t.Helper()
	ctx := t.Context()
	job := "apply_" + strings.ToLower(common.RandomString(8))
	_, err := c.CreateRawTable(ctx, &protos.CreateRawTableInput{FlowJobName: job})
	require.NoError(t, err)
	_, err = c.conn.Exec(ctx, fmt.Sprintf("insert into %s.%s values ($1, 0, 1, 0)", c.metadataSchema, mirrorJobsTableIdentifier), job)
	require.NoError(t, err)
	// the search path stays on the job's schema, where the cases' unqualified types (cmp_t) resolve
	_, err = c.conn.Exec(ctx, fmt.Sprintf("create schema %s; set search_path = %s, public", job, job))
	require.NoError(t, err)
	return job
}

// setupApplyCase creates the case's table in the job's schema and adds its changes to batch 1 of the raw
// table, with timestamps from firstTimestamp on.
func setupApplyCase(t *testing.T, c *PostgresConnector, job string, ac applyCase, firstTimestamp int) {
	t.Helper()
	_, err := c.conn.Exec(t.Context(), ac.ddl)
	require.NoError(t, err)
	insertRaw(t, c, job, job+"."+ac.table, 1, firstTimestamp, ac.raw)
}

// insertRaw adds changes for destination table dstTable to batch batchID of the job's raw table,
// with timestamps from firstTimestamp on.
func insertRaw(t *testing.T, c *PostgresConnector, job string, dstTable string, batchID int64, firstTimestamp int, raw []string) {
	t.Helper()
	for i, r := range raw {
		f := strings.SplitN(r, "|", 4)
		_, err := c.conn.Exec(t.Context(), fmt.Sprintf(`insert into %s.%s values (gen_random_uuid(), $1, $2, $3, $4::text::int, $5, $6, $7)`,
			c.metadataSchema, getRawTableIdentifier(job)), firstTimestamp+i, dstTable, f[1], f[0], f[2], batchID, f[3])
		require.NoError(t, err)
	}
}

// checkApplyCase checks that the case's table, in schema, has the rows it expects.
func checkApplyCase(t *testing.T, c *PostgresConnector, schema string, ac applyCase) {
	t.Helper()
	ctx := t.Context()
	parsed, err := common.ParseTableIdentifier(schema + "." + ac.table)
	require.NoError(t, err)
	name := parsed.String()
	if ac.soft {
		var deleted string
		require.NoError(t, c.conn.QueryRow(ctx,
			"select string_agg(id || ':' || del || ':' || (at is not null), ' ' order by id) from "+name).Scan(&deleted))
		require.Equal(t, ac.deleted, deleted)
	}
	cols := make([]string, 0, len(ac.cols))
	for _, col := range ac.cols {
		cols = append(cols, fmt.Sprintf("coalesce(%s::text, '')", common.QuoteIdentifier(col[0])))
	}
	row := strings.Join(cols, "||':'||")
	var got string
	require.NoError(t, c.conn.QueryRow(ctx, fmt.Sprintf("select coalesce(string_agg(%s, ' ' order by %s), '') from %s",
		row, row, name)).Scan(&got))
	require.Equal(t, ac.expect, got)
}

// newApplyConnector connects to the catalog Postgres and sets up the metadata tables.
func newApplyConnector(t *testing.T) *PostgresConnector {
	t.Helper()
	ctx := t.Context()
	c, err := NewPostgresConnector(ctx, nil, internal.GetCatalogPostgresConfigFromEnv(ctx))
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })
	require.NoError(t, c.SetupMetadataTables(ctx))
	return c
}

// TestNormalizeRecordsSoftDeleteOneBatch applies every soft delete case in one batch, as soft delete is set for
// the whole mirror: the plain MERGE (sm) and source order (sd, so) paths share one pipeline.
func TestNormalizeRecordsSoftDeleteOneBatch(t *testing.T) {
	c := newApplyConnector(t)
	job := setupApplyJob(t, c)
	req := &model.NormalizeRecordsRequest{
		FlowJobName: job, SyncBatchID: 1, TableNameSchemaMapping: map[string]*protos.TableSchema{},
		SoftDeleteColName: "del", SyncedAtColName: "at",
	}
	for i, ac := range applyCases {
		if ac.soft {
			setupApplyCase(t, c, job, ac, 1+100*i)
			req.TableNameSchemaMapping[job+"."+ac.table] = applySchema(ac)
		}
	}
	_, err := c.NormalizeRecords(t.Context(), req)
	require.NoError(t, err)
	for _, ac := range applyCases {
		if ac.soft {
			t.Run(ac.table, func(t *testing.T) { checkApplyCase(t, c, job, ac) })
		}
	}
}

// TestNormalizeRecordsSeveralBatches normalizes batches 1 and 2 in one call, where batch 2 changes what batch 1
// wrote. The source order DO block is the same text in both batches, so pgx reuses it and only the batch ID
// setting tells it which batch to apply.
func TestNormalizeRecordsSeveralBatches(t *testing.T) {
	c := newApplyConnector(t)
	job := setupApplyJob(t, c)
	// source order path: batch 1 moves the row 1→2, batch 2 moves it 2→3
	mv := applyCase{
		table: "mv", ddl: "create table mv(id int primary key, v text); insert into mv values (1,'a')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}}, expect: "3:c",
	}
	// plain MERGE path: batch 1 inserts, batch 2 updates with big unchanged TOAST and inserts another row
	mg := applyCase{
		table: "mg", ddl: "create table mg(id int primary key, v text, big text not null)",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}, {"big", "text"}}, expect: "1:b:BIG 2:c:B2",
	}
	for _, ac := range []applyCase{mv, mg} {
		_, err := c.conn.Exec(t.Context(), ac.ddl)
		require.NoError(t, err)
	}
	insertRaw(t, c, job, job+".mv", 1, 1, []string{`1|{"id":"2","v":"b"}|{"id":"1","v":null}|`})
	insertRaw(t, c, job, job+".mg", 1, 10, []string{`0|{"id":"1","v":"a","big":"BIG"}|{}|`})
	insertRaw(t, c, job, job+".mv", 2, 20, []string{`1|{"id":"3","v":"c"}|{"id":"2","v":null}|`})
	insertRaw(t, c, job, job+".mg", 2, 30, []string{`1|{"id":"1","v":"b"}|{}|big`, `0|{"id":"2","v":"c","big":"B2"}|{}|`})

	_, err := c.NormalizeRecords(t.Context(), &model.NormalizeRecordsRequest{
		FlowJobName: job, SyncBatchID: 2,
		TableNameSchemaMapping: map[string]*protos.TableSchema{job + ".mv": applySchema(mv), job + ".mg": applySchema(mg)},
	})
	require.NoError(t, err)
	checkApplyCase(t, c, job, mv)
	checkApplyCase(t, c, job, mg)
	normalized, err := c.GetLastNormalizeBatchID(t.Context(), job)
	require.NoError(t, err)
	require.Equal(t, int64(2), normalized)
}

// TestNormalizeRecordsUnmappedTable skips a table that has changes in the batch but isn't in the mirror's
// table mapping, and applies the rest.
func TestNormalizeRecordsUnmappedTable(t *testing.T) {
	c := newApplyConnector(t)
	job := setupApplyJob(t, c)
	ok := applyCase{
		table: "ok", ddl: "create table ok(id int primary key, v text)",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
		raw: []string{`0|{"id":"1","v":"a"}|{}|`}, expect: "1:a",
	}
	setupApplyCase(t, c, job, ok, 1)
	insertRaw(t, c, job, job+".unmapped", 1, 10, []string{`0|{"id":"1","v":"a"}|{}|`})
	_, err := c.NormalizeRecords(t.Context(), &model.NormalizeRecordsRequest{
		FlowJobName: job, SyncBatchID: 1, TableNameSchemaMapping: map[string]*protos.TableSchema{job + ".ok": applySchema(ok)},
	})
	require.NoError(t, err)
	checkApplyCase(t, c, job, ok)
}

// TestNormalizeRecordsErrorTable checks that an error in a batch of several tables names the table that failed,
// not the first one (#5073), and that the batch is rolled back. e1 and e3 apply fine, e2 fails.
func TestNormalizeRecordsErrorTable(t *testing.T) {
	c := newApplyConnector(t)
	good := func(table string) applyCase {
		return applyCase{
			table: table, ddl: fmt.Sprintf("create table %s(id int primary key, v text); insert into %s values (1,'a')", table, table),
			keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
			raw: []string{`1|{"id":"1","v":"b"}|{}|`}, expect: "1:a",
		}
	}
	cols := [][2]string{{"id", "int4"}, {"v", "text"}}
	withMissing := append(slices.Clone(cols), [2]string{"missing", "text"})
	for _, bad := range []struct {
		name string
		ac   applyCase
	}{
		// the mapping has a column the destination lacks, so preparing e2's MERGE fails before any statement runs
		{"prepare", applyCase{
			ddl: "create table e2(id int primary key, v text)", keys: []string{"id"},
			cols: withMissing, raw: []string{`0|{"id":"1","v":"a","missing":"m"}|{}|`},
		}},
		// e2's MERGE runs after other statements and violates NOT NULL
		{"not null", applyCase{
			ddl: "create table e2(id int primary key, v text not null)", keys: []string{"id"},
			cols: cols, raw: []string{`0|{"id":"1","v":null}|{}|`},
		}},
		// e2 is in the mapping but doesn't exist on the destination
		{"no table", applyCase{ddl: "select", keys: []string{"id"}, cols: cols, raw: []string{`0|{"id":"1","v":"a"}|{}|`}}},
		// e2 applies in source order (its key moves), and its DO block fails on the missing column only when it runs
		{"source order", applyCase{
			ddl: "create table e2(id int primary key, v text); insert into e2 values (1,'a')", keys: []string{"id"},
			cols: withMissing, raw: []string{`1|{"id":"2","v":"a","missing":"m"}|{"id":"1","v":null,"missing":null}|`},
		}},
	} {
		t.Run(bad.name, func(t *testing.T) {
			job := setupApplyJob(t, c)
			bad.ac.table = "e2"
			req := &model.NormalizeRecordsRequest{FlowJobName: job, SyncBatchID: 1, TableNameSchemaMapping: map[string]*protos.TableSchema{}}
			for i, ac := range []applyCase{good("e1"), bad.ac, good("e3")} {
				setupApplyCase(t, c, job, ac, 1+100*i)
				req.TableNameSchemaMapping[job+"."+ac.table] = applySchema(ac)
			}
			_, err := c.NormalizeRecords(t.Context(), req)
			require.ErrorContains(t, err, "error executing normalize statement for table "+job+".e2:")
			// the batch is rolled back
			checkApplyCase(t, c, job, good("e1"))
			checkApplyCase(t, c, job, good("e3"))
			normalized, err := c.GetLastNormalizeBatchID(t.Context(), job)
			require.NoError(t, err)
			require.Equal(t, int64(0), normalized)
		})
	}
}

/*
TestNormalizeRecordsConcurrentTables locks mv, which replays in source order as its key moves, so the batch can't
finish. The plain MERGE tables, TblB in a mixed-case schema and cc, must commit meanwhile on connections of their
own while the batch stays unnormalized. Canceling mv's statement then fails the batch like a crash would, and
the retry applies the whole batch again over tables that already have it: TblB's TOAST-unchanged update, its
deletes and its updates must leave the same rows.
*/
func TestNormalizeRecordsConcurrentTables(t *testing.T) {
	c := newApplyConnector(t)
	// other locks mv and reads the tables while c normalizes
	other := newApplyConnector(t)
	for _, soft := range []bool{false, true} {
		t.Run(fmt.Sprintf("soft delete %t", soft), func(t *testing.T) {
			ctx := t.Context()
			job := setupApplyJob(t, c)
			mixed := "Mixed_" + job
			const softCols = "del bool not null default false, at timestamptz"
			mv := applyCase{
				table: "mv", ddl: "create table mv(id int primary key, v text, " + softCols + "); insert into mv values (1,'a')",
				soft: soft, keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
				expect: "1:a", deleted: "1:false:false",
			}
			b := applyCase{
				table: "TblB", ddl: fmt.Sprintf(`create schema %[1]s;
					create table %[1]s."TblB"(id int primary key, "Val" text, big text, %[2]s);
					insert into %[1]s."TblB" values (1,'a','BIG1'),(2,'b','BIG2'),(3,'c','BIG3')`, common.QuoteIdentifier(mixed), softCols),
				soft: soft, keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"Val", "text"}, {"big", "text"}},
				raw: []string{
					`1|{"id":"1","Val":"a2"}|{}|big`,
					`2|{"id":"2","Val":"b","big":"BIG2"}|{"id":"2","Val":"b","big":"BIG2"}|`,
					`0|{"id":"4","Val":"d","big":"BIG4"}|{}|`,
					`0|{"id":"5","Val":"e","big":"BIG5"}|{}|`,
					`2|{"id":"5","Val":"e","big":"BIG5"}|{"id":"5","Val":"e","big":"BIG5"}|`,
					`1|{"id":"3","Val":"c1","big":"BIG3"}|{}|`,
					`1|{"id":"3","Val":"c2","big":"BIG3"}|{}|`,
				},
				expect: "1:a2:BIG1 3:c2:BIG3 4:d:BIG4",
			}
			cc := applyCase{
				table: "cc", ddl: "create table cc(id int primary key, v text, " + softCols + "); insert into cc values (1,'x')",
				soft: soft, keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
				raw: []string{`1|{"id":"1","v":"y"}|{}|`, `0|{"id":"2","v":"z"}|{}|`}, expect: "1:y 2:z", deleted: "1:false:true 2:false:true",
			}
			if soft {
				b.expect = "1:a2:BIG1 2:b:BIG2 3:c2:BIG3 4:d:BIG4 5:e:BIG5"
				b.deleted = "1:false:true 2:true:true 3:false:true 4:false:true 5:true:true"
			}
			for _, ac := range []applyCase{mv, b, cc} {
				_, err := c.conn.Exec(ctx, ac.ddl)
				require.NoError(t, err)
			}
			insertRaw(t, c, job, job+".mv", 1, 1, []string{`1|{"id":"2","v":"a"}|{"id":"1","v":null}|`})
			insertRaw(t, c, job, mixed+".TblB", 1, 100, b.raw)
			insertRaw(t, c, job, job+".cc", 1, 200, cc.raw)
			req := &model.NormalizeRecordsRequest{
				FlowJobName: job, SyncBatchID: 1,
				TableNameSchemaMapping: map[string]*protos.TableSchema{
					job + ".mv": applySchema(mv), mixed + ".TblB": applySchema(b), job + ".cc": applySchema(cc),
				},
				Env: map[string]string{"PEERDB_POSTGRES_NORMALIZE_PARALLELISM": "0"},
			}
			if soft {
				req.SoftDeleteColName, req.SyncedAtColName = "del", "at"
			}
			_, err := c.NormalizeRecords(ctx, req)
			require.ErrorContains(t, err, "PEERDB_POSTGRES_NORMALIZE_PARALLELISM must be at least 1, got 0")
			req.Env["PEERDB_POSTGRES_NORMALIZE_PARALLELISM"] = "4"

			lockTx, err := other.conn.Begin(ctx)
			require.NoError(t, err)
			defer lockTx.Rollback(ctx) //nolint:errcheck // rolled back below, this only covers a failed check
			_, err = lockTx.Exec(ctx, "lock table "+job+".mv in exclusive mode")
			require.NoError(t, err)
			normalized := make(chan error, 1)
			go func() {
				_, err := c.NormalizeRecords(ctx, req)
				normalized <- err
			}()
			require.Eventually(t, func() bool {
				// mv's statement waits for the lock, and TblB and cc have committed
				var done bool
				err := lockTx.QueryRow(ctx, fmt.Sprintf(`select exists(select from pg_locks where relation = '%s.mv'::regclass
					and not granted) and exists(select from %s."TblB" where "Val" = 'c2') and exists(select from %s.cc where v = 'y')`,
					job, common.QuoteIdentifier(mixed), job)).Scan(&done)
				return err == nil && done
			}, 30*time.Second, 50*time.Millisecond)
			checkApplyCase(t, other, mixed, b)
			checkApplyCase(t, other, job, cc)
			checkApplyCase(t, other, job, mv)
			batchID, err := other.GetLastNormalizeBatchID(ctx, job)
			require.NoError(t, err)
			require.Equal(t, int64(0), batchID)

			var canceled int
			require.NoError(t, lockTx.QueryRow(ctx, fmt.Sprintf(`select count(*) filter (where pg_cancel_backend(pid))
				from pg_locks where relation = '%s.mv'::regclass and not granted`, job)).Scan(&canceled))
			require.Equal(t, 1, canceled)
			require.ErrorContains(t, <-normalized, "error executing normalize statement for table "+job+".mv: ")
			require.NoError(t, lockTx.Rollback(ctx))
			checkApplyCase(t, other, mixed, b)
			checkApplyCase(t, other, job, cc)
			checkApplyCase(t, other, job, mv)
			batchID, err = other.GetLastNormalizeBatchID(ctx, job)
			require.NoError(t, err)
			require.Equal(t, int64(0), batchID)

			_, err = c.NormalizeRecords(ctx, req)
			require.NoError(t, err)
			mv.expect, mv.deleted = "2:a", "2:false:true"
			checkApplyCase(t, c, mixed, b)
			checkApplyCase(t, c, job, cc)
			checkApplyCase(t, c, job, mv)
			batchID, err = c.GetLastNormalizeBatchID(ctx, job)
			require.NoError(t, err)
			require.Equal(t, int64(1), batchID)
		})
	}
}

func TestNormalizeThroughput(t *testing.T) {
	rows, _ := strconv.Atoi(os.Getenv("PEERDB_APPLY_BENCH_ROWS"))
	if rows == 0 {
		t.Skip("set PEERDB_APPLY_BENCH_ROWS")
	}
	ctx := t.Context()
	c, err := NewPostgresConnector(ctx, nil, internal.GetCatalogPostgresConfigFromEnv(ctx))
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.SetupMetadataTables(ctx))
	for _, shape := range []string{"update", "insert", "pkmove"} {
		job := "bench_" + strings.ToLower(common.RandomString(8))
		name := job + ".t"
		_, err := c.CreateRawTable(ctx, &protos.CreateRawTableInput{FlowJobName: job})
		require.NoError(t, err)
		_, err = c.conn.Exec(ctx, fmt.Sprintf("insert into %s.%s values ($1, 0, 1, 0)", c.metadataSchema, mirrorJobsTableIdentifier), job)
		require.NoError(t, err)
		_, err = c.conn.Exec(ctx, fmt.Sprintf(`create schema %[1]s;
			create table %[2]s(id bigint primary key, a int not null, b text, u bigint unique);
			insert into %[2]s select g, g, md5(g::text), g from generate_series(1, %[3]d) g`, job, name, rows))
		require.NoError(t, err)
		key, typ, match := "g", 1, "'{}'::jsonb"
		switch shape {
		case "insert":
			key, typ = "g + $2::int", 0
		case "pkmove":
			key, match = "case when g = 1 then -1 else g end", "case when g = 1 then '{\"id\":\"1\"}'::jsonb else '{}' end"
		}
		_, err = c.conn.Exec(ctx, fmt.Sprintf(`insert into %s.%s select gen_random_uuid(), g, $1,
			jsonb_build_object('id', (%s)::text, 'a', (g + 1)::text, 'b', md5(g::text), 'u', (%s)::text), %d, %s, 1, ''
			from generate_series(1, $2::int) g`, c.metadataSchema, getRawTableIdentifier(job), key, key, typ, match), name, rows)
		require.NoError(t, err)
		_, err = c.conn.Exec(ctx, fmt.Sprintf("vacuum analyze %s.%s", c.metadataSchema, getRawTableIdentifier(job)))
		require.NoError(t, err)
		start := time.Now()
		_, err = c.NormalizeRecords(ctx, &model.NormalizeRecordsRequest{
			FlowJobName: job, SyncBatchID: 1,
			TableNameSchemaMapping: map[string]*protos.TableSchema{name: {
				TableIdentifier: name, PrimaryKeyColumns: []string{"id"},
				System: protos.TypeSystem_PG, Columns: []*protos.FieldDescription{
					{Name: "id", Type: "int8"},
					{Name: "a", Type: "int4"},
					{Name: "b", Type: "text"},
					{Name: "u", Type: "int8"},
				},
			}},
		})
		require.NoError(t, err)
		t.Logf("BENCH shape=%s rows=%d normalize_s=%.2f", shape, rows, time.Since(start).Seconds())
	}
}

// TestNormalizeRecordsTruncateForeignKey truncates a parent and a child that references it in one batch. Truncated
// one at a time, the parent would fail on the child's foreign key; the source truncated them in one statement.
func TestNormalizeRecordsTruncateForeignKey(t *testing.T) {
	c := newApplyConnector(t)
	job := setupApplyJob(t, c)
	parent := applyCase{
		table: "fkp", ddl: "create table fkp(id int primary key, v text); insert into fkp values (1,'a')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}}, expect: "10:p",
	}
	child := applyCase{
		table: "fkc", ddl: "create table fkc(id int primary key, pid int references fkp(id)); insert into fkc values (1,1)",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"pid", "int4"}}, expect: "1:10",
	}
	for _, ac := range []applyCase{parent, child} {
		_, err := c.conn.Exec(t.Context(), ac.ddl)
		require.NoError(t, err)
	}
	// the sync side writes one TRUNCATE row per table of the statement, with the same timestamp
	insertRaw(t, c, job, job+".fkp", 1, 1, []string{`3|{}|{}|`})
	insertRaw(t, c, job, job+".fkc", 1, 1, []string{`3|{}|{}|`})
	insertRaw(t, c, job, job+".fkp", 1, 2, []string{`0|{"id":"10","v":"p"}|{}|`})
	insertRaw(t, c, job, job+".fkc", 1, 3, []string{`0|{"id":"1","pid":"10"}|{}|`})
	_, err := c.NormalizeRecords(t.Context(), &model.NormalizeRecordsRequest{
		FlowJobName: job, SyncBatchID: 1,
		TableNameSchemaMapping: map[string]*protos.TableSchema{job + ".fkp": applySchema(parent), job + ".fkc": applySchema(child)},
	})
	require.NoError(t, err)
	checkApplyCase(t, c, job, parent)
	checkApplyCase(t, c, job, child)
}

// TestNormalizeRecordsTruncateLaterBatch truncates in batch 2 what batch 1 wrote, in one NormalizeRecords call.
func TestNormalizeRecordsTruncateLaterBatch(t *testing.T) {
	c := newApplyConnector(t)
	job := setupApplyJob(t, c)
	ac := applyCase{
		table: "trl", ddl: "create table trl(id int primary key, v text)",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}}, expect: "3:c",
	}
	_, err := c.conn.Exec(t.Context(), ac.ddl)
	require.NoError(t, err)
	insertRaw(t, c, job, job+".trl", 1, 1, []string{`0|{"id":"1","v":"a"}|{}|`, `0|{"id":"2","v":"b"}|{}|`})
	insertRaw(t, c, job, job+".trl", 2, 10, []string{`3|{}|{}|`, `0|{"id":"3","v":"c"}|{}|`})
	_, err = c.NormalizeRecords(t.Context(), &model.NormalizeRecordsRequest{
		FlowJobName: job, SyncBatchID: 2, TableNameSchemaMapping: map[string]*protos.TableSchema{job + ".trl": applySchema(ac)},
	})
	require.NoError(t, err)
	checkApplyCase(t, c, job, ac)
}

// A mirror that replicates DDL gets its DDL tables with the raw table; a retried sync replaces the
// batch's stored DDL, and dropping the mirror deletes what it stored.
func TestReplicatedDDLStorage(t *testing.T) {
	ctx := t.Context()
	c := newApplyConnector(t)
	job := "ddlstore_" + strings.ToLower(common.RandomString(8))
	_, err := c.CreateRawTable(ctx, &protos.CreateRawTableInput{FlowJobName: job, ReplicateDdl: true})
	require.NoError(t, err)
	var seqColumn string
	require.NoError(t, c.conn.QueryRow(ctx, `select format_type(atttypid, atttypmod) from pg_attribute
		where attrelid = to_regclass($1) and attname = $2`,
		common.QuoteIdentifier(c.metadataSchema)+"."+common.QuoteIdentifier(getRawTableIdentifier(job)), ddl.SeqColumn).Scan(&seqColumn))
	require.Equal(t, "integer", seqColumn)

	store := func(ddls ...ddl.PendingDDL) {
		tx, err := c.conn.Begin(ctx)
		require.NoError(t, err)
		require.NoError(t, c.ddlApplier().StoreBatch(ctx, tx, job, 1, ddls))
		require.NoError(t, tx.Commit(ctx))
	}
	stored := func() string {
		var got string
		require.NoError(t, c.conn.QueryRow(ctx, fmt.Sprintf(`select coalesce(string_agg(seq || ':' || lsn || ':' || mirrored_tables::text
			|| ':' || payload::text, ' ' order by seq), '') from %s.peerdb_ddl_log where mirror_job_name = $1 and batch_id = 1`,
			c.metadataSchema), job).Scan(&got))
		return got
	}
	store(ddl.PendingDDL{Seq: 0, LSN: 10, Payload: `{"v": 1}`, MirroredTables: map[uint32]string{7: "app.t"}},
		ddl.PendingDDL{Seq: 1, LSN: 20, Payload: `{"v": 2}`})
	require.Equal(t, `0:10:{"7": "app.t"}:{"v": 1} 1:20:null:{"v": 2}`, stored())
	store(ddl.PendingDDL{Seq: 0, LSN: 11, Payload: `{"v": 3}`, MirroredTables: map[uint32]string{}})
	require.Equal(t, `0:11:{}:{"v": 3}`, stored())

	_, err = c.conn.Exec(ctx, fmt.Sprintf(`insert into %s.peerdb_ddl_object_state values ($1, 'pg_class', 7, '{}')`,
		c.metadataSchema), job)
	require.NoError(t, err)
	require.NoError(t, c.SyncFlowCleanup(ctx, job))
	var left int
	require.NoError(t, c.conn.QueryRow(ctx, fmt.Sprintf(`select (select count(*) from %[1]s.peerdb_ddl_log where mirror_job_name = $1)
		+ (select count(*) from %[1]s.peerdb_ddl_object_state where mirror_job_name = $1)`, c.metadataSchema), job).Scan(&left))
	require.Zero(t, left)
}

// TestNormalizeRecordsTruncateBetweenDDL truncates tables between two replicated DDL statements: each segment
// truncates only for its own TRUNCATE rows, and drops only its own rows before them. The tables take the three
// ways a table is applied: MERGE (Tr, which the second statement adds a column to), source order (Mv, whose key
// moves) and MERGE with replay (Sw, whose unique code the truncated row held).
//
// The parallelism setting must not apply: merged on a worker connection, Tr's rows after ADD COLUMN would wait for
// the lock the batch's uncommitted ALTER TABLE holds while the batch waits for them, until the timeout.
func TestNormalizeRecordsTruncateBetweenDDL(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	c := newApplyConnector(t)
	job := setupDDLJob(t, c)
	_, err := c.conn.Exec(ctx, fmt.Sprintf(`create table %[1]s."Tr"(id int primary key, v text);
		create table %[1]s."Mv"(id int primary key, v text); create table %[1]s."Sw"(id int primary key, code text unique)`, job))
	require.NoError(t, err)

	tr := applyCase{table: "Tr", keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}}}
	mv := applyCase{table: "Mv", keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}}, expect: "6:f 7:g"}
	sw := applyCase{table: "Sw", keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"code", "text"}}, expect: "2:x"}

	insertSegmentRaw(t, c, job, []segmentRaw{
		{"Tr", `{"id":"1","v":"a"}`, `{}`, 0, 1, 0},
		{"Mv", `{"id":"1","v":"a"}`, `{}`, 0, 2, 0},
		{"Sw", `{"id":"1","code":"x"}`, `{}`, 0, 3, 0},
		{"Tr", `{"id":"2","v":"b"}`, `{}`, 1, 10, 0},
		{"Tr", `{}`, `{}`, 1, 11, truncateRecordType},
		{"Mv", `{}`, `{}`, 1, 11, truncateRecordType},
		{"Sw", `{}`, `{}`, 1, 11, truncateRecordType},
		{"Tr", `{"id":"3","v":"c"}`, `{}`, 1, 12, 0},
		{"Mv", `{"id":"5","v":"e"}`, `{}`, 1, 13, 0},
		{"Mv", `{"id":"6","v":"f"}`, `{"id":"5","v":null}`, 1, 14, 1},
		{"Sw", `{"id":"2","code":"x"}`, `{}`, 1, 15, 0},
		{"Tr", `{"id":"4","v":"d","w":"z"}`, `{}`, 2, 20, 0},
		{"Mv", `{"id":"7","v":"g"}`, `{}`, 2, 21, 0},
	})

	const trOID = 100
	trState := func(cols ...ddl.Column) *ddl.TableState {
		return &ddl.TableState{
			OID: trOID, Schema: "src", Name: "Tr", QName: `src."Tr"`, Relkind: "r", Persistence: "p", ReplicaIdentity: "d",
			Owner: "app", Columns: cols,
			Indexes: []ddl.Index{{
				OID: 101, Name: "Tr_pkey", Primary: true, Unique: true, Valid: true, KeyColumns: []string{"id"},
				Def: `CREATE UNIQUE INDEX "Tr_pkey" ON src."Tr" USING btree (id)`,
			}},
		}
	}
	id := ddl.Column{Attnum: 1, Name: "id", Type: "integer", NotNull: true, IsLocal: true}
	v := ddl.Column{Attnum: 2, Name: "v", Type: "text", IsLocal: true}
	w := ddl.Column{Attnum: 3, Name: "w", Type: "text", IsLocal: true}
	storeDDLBatch(t, c, job, map[uint32]string{trOID: "src.Tr"},
		ddl.Message{Event: ddl.EventBaseline, Tag: "BASELINE", Tables: []ddl.TableChange{{OID: trOID, Post: trState(id, v)}}},
		ddl.Message{
			Event: "ddl_command_end", Tag: "ALTER TABLE", Query: `ALTER TABLE src."Tr" ADD COLUMN w text`,
			Tables: []ddl.TableChange{{OID: trOID, Post: trState(id, v, w)}},
		},
	)

	res, err := c.NormalizeRecords(ctx, &model.NormalizeRecordsRequest{
		FlowJobName: job, SyncBatchID: 1, ReplicateDDL: true,
		TableNameSchemaMapping: map[string]*protos.TableSchema{
			job + ".Tr": withTableOID(applySchema(tr), trOID), job + ".Mv": applySchema(mv), job + ".Sw": applySchema(sw),
		},
		TableMappings: []*protos.TableMapping{{SourceTableIdentifier: "src.Tr", DestinationTableIdentifier: job + ".Tr"}},
		Env:           map[string]string{"PEERDB_POSTGRES_NORMALIZE_PARALLELISM": "4"},
	})
	require.NoError(t, err)
	require.Empty(t, res.DDLNotices)

	tr.cols, tr.expect = append(tr.cols, [2]string{"w", "text"}), "3:c: 4:d:z"
	for _, ac := range []applyCase{tr, mv, sw} {
		t.Run(ac.table, func(t *testing.T) { checkApplyCase(t, c, job, ac) })
	}
}

// setupDDLJob creates a mirror that replicates DDL, with a raw table and a schema named after it,
// and returns its name.
func setupDDLJob(t *testing.T, c *PostgresConnector) string {
	t.Helper()
	ctx := t.Context()
	job := "apply_" + strings.ToLower(common.RandomString(8))
	_, err := c.CreateRawTable(ctx, &protos.CreateRawTableInput{FlowJobName: job, ReplicateDdl: true})
	require.NoError(t, err)
	_, err = c.conn.Exec(ctx, fmt.Sprintf("insert into %s.%s values ($1, 0, 1, 0)", c.metadataSchema, mirrorJobsTableIdentifier), job)
	require.NoError(t, err)
	_, err = c.conn.Exec(ctx, "create schema "+job)
	require.NoError(t, err)
	return job
}

func withTableOID(schema *protos.TableSchema, oid uint32) *protos.TableSchema {
	schema.TableOid = oid
	return schema
}

// segmentRaw is a raw change of batch 1 for table, in the job's schema, in DDL segment seq.
type segmentRaw struct {
	table       string
	data, match string
	seq, ts     int
	typ         int
}

func insertSegmentRaw(t *testing.T, c *PostgresConnector, job string, raw []segmentRaw) {
	t.Helper()
	for _, r := range raw {
		_, err := c.conn.Exec(t.Context(), fmt.Sprintf(`insert into %s.%s (_peerdb_uid, _peerdb_timestamp, _peerdb_destination_table_name,
			_peerdb_data, _peerdb_record_type, _peerdb_match_data, _peerdb_batch_id, _peerdb_unchanged_toast_columns, %s)
			values (gen_random_uuid(), $1, $2, $3, $4, $5, 1, '', $6)`, c.metadataSchema, getRawTableIdentifier(job), ddl.SeqColumn),
			r.ts, job+"."+r.table, r.data, r.typ, r.match, r.seq)
		require.NoError(t, err)
	}
}

// storeDDLBatch stores messages as the DDL of batch 1, in order, each describing the mirrored tables.
func storeDDLBatch(t *testing.T, c *PostgresConnector, job string, mirrored map[uint32]string, msgs ...ddl.Message) {
	t.Helper()
	ctx := t.Context()
	pending := make([]ddl.PendingDDL, 0, len(msgs))
	for seq := range msgs {
		msgs[seq].Version = ddl.Version
		payload, err := json.Marshal(msgs[seq])
		require.NoError(t, err)
		pending = append(pending, ddl.PendingDDL{
			Seq: int32(seq), LSN: int64(seq + 1), Payload: string(payload), MirroredTables: mirrored,
		})
	}
	tx, err := c.conn.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, c.ddlApplier().StoreBatch(ctx, tx, job, 1, pending))
	require.NoError(t, tx.Commit(ctx))
}

// Rows written with an enum label before ALTER TYPE ... RENAME VALUE and committed after it are
// decoded with the old label, in plain, array and domain columns alike: normalize renames it in
// all of them, and leaves the rows before the rename as they are. The table was renamed on the
// source first, and its mapping keeps its former name. Once ADD VALUE makes the old name
// a label again, rows with it keep it, and normalize pages because a row from before the rename
// can no longer be told apart.
func TestNormalizeRecordsRenamedEnumLabel(t *testing.T) {
	ctx := t.Context()
	c := newApplyConnector(t)
	job := setupDDLJob(t, c)
	_, err := c.conn.Exec(ctx, fmt.Sprintf(`create type %[1]s.mood as enum ('old', 'ok');
		create domain %[1]s.mood_d as %[1]s.mood;
		create table %[1]s."Moods"(id int primary key, m %[1]s.mood, "Ms" %[1]s.mood[], d %[1]s.mood_d, ds %[1]s.mood_d[]);
		create table %[1]s.other(id int primary key, "Ms" text)`, job))
	require.NoError(t, err)

	const moodOID, moodArrayOID, domainOID, domainArrayOID, tableOID = 500, 501, 502, 503, 600
	mood := func(label string, added ...ddl.EnumLabel) *ddl.TypeState {
		return &ddl.TypeState{
			OID: moodOID, ArrayOID: moodArrayOID, Schema: job, Name: "mood", QName: job + ".mood", TypType: "e", Owner: "app",
			EnumLabels: append([]ddl.EnumLabel{{OID: 510, Label: label}, {OID: 511, Label: "ok"}}, added...),
		}
	}
	base, baseOID := job+".mood", ddl.OID(moodOID)
	domain := &ddl.TypeState{
		OID: domainOID, ArrayOID: domainArrayOID, Schema: job, Name: "mood_d", QName: job + ".mood_d", TypType: "d", Owner: "app",
		BaseType: &base, BaseTypeOID: &baseOID,
	}
	table := &ddl.TableState{
		OID: tableOID, Schema: "src", Name: "Moods", QName: `src."Moods"`, Relkind: "r", Persistence: "p", ReplicaIdentity: "d",
		Owner: "app",
		Columns: []ddl.Column{
			{Attnum: 1, Name: "id", Type: "integer", TypeOID: 23, NotNull: true, IsLocal: true},
			{Attnum: 2, Name: "m", Type: job + ".mood", TypeOID: moodOID, IsLocal: true},
			{Attnum: 3, Name: "Ms", Type: job + ".mood[]", TypeOID: moodArrayOID, IsLocal: true},
			{Attnum: 4, Name: "d", Type: job + ".mood_d", TypeOID: domainOID, IsLocal: true},
			{Attnum: 5, Name: "ds", Type: job + ".mood_d[]", TypeOID: domainArrayOID, IsLocal: true},
		},
		Indexes: []ddl.Index{{
			OID: 601, Name: "Moods_pkey", Primary: true, Unique: true, Valid: true, KeyColumns: []string{"id"},
			Def: `CREATE UNIQUE INDEX "Moods_pkey" ON src."Moods" USING btree (id)`,
		}},
	}
	renamed := *table
	renamed.Name, renamed.QName = "Moods2", `src."Moods2"`
	storeDDLBatch(t, c, job, map[uint32]string{tableOID: "src.Moods"},
		ddl.Message{
			Event: ddl.EventBaseline, Tag: "BASELINE",
			Types:  []ddl.TypeChange{{OID: moodOID, Post: mood("old")}, {OID: domainOID, Post: domain}},
			Tables: []ddl.TableChange{{OID: tableOID, Post: table}},
		},
		ddl.Message{
			Event: "ddl_command_end", Tag: "ALTER TABLE", Query: `ALTER TABLE src."Moods" RENAME TO "Moods2"`,
			Tables: []ddl.TableChange{{OID: tableOID, Post: &renamed}},
		},
		ddl.Message{
			Event: "ddl_command_end", Tag: "ALTER TYPE", Query: "ALTER TYPE mood RENAME VALUE 'old' TO 'new'",
			Types: []ddl.TypeChange{{OID: moodOID, Post: mood("new")}},
		},
		ddl.Message{
			Event: "ddl_command_end", Tag: "ALTER TYPE", Query: "ALTER TYPE mood ADD VALUE 'old'",
			Types: []ddl.TypeChange{{OID: moodOID, Post: mood("new", ddl.EnumLabel{OID: 512, Label: "old"})}},
		},
	)
	insertSegmentRaw(t, c, job, []segmentRaw{
		{"Moods", `{"id":"1","m":"old","Ms":"{old,ok}","d":"old","ds":"{old}"}`, `{}`, 2, 1, 0},
		{"Moods", `{"id":"2","m":"ok","Ms":"{{ok,NULL},{old,old}}","d":null,"ds":"{}"}`, `{}`, 3, 2, 0},
		{"Moods", `{"id":"3","m":"ok","Ms":"{ok}","d":"ok","ds":"{ok}"}`, `{}`, 3, 3, 0},
		{"Moods", `{"id":"3","m":"old","Ms":"{ok,old}","d":"old","ds":"{old,ok}"}`, `{}`, 3, 4, 1},
		{"Moods", `{"id":"4","m":"old","Ms":"{old}","d":"old","ds":"{new,old}"}`, `{}`, 4, 5, 0},
		// another table's column of the same name is not an array, and keeps its value
		{"other", `{"id":"1","Ms":"old"}`, `{}`, 3, 5, 0},
	})

	cols := [][2]string{{"id", "int4"}, {"m", job + ".mood"}, {"Ms", job + ".mood[]"}, {"d", job + ".mood_d"}, {"ds", job + ".mood_d[]"}}
	moods := applyCase{table: "Moods", keys: []string{"id"}, cols: cols}
	other := applyCase{table: "other", keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"Ms", "text"}}, expect: "1:old"}
	res, err := c.NormalizeRecords(ctx, &model.NormalizeRecordsRequest{
		FlowJobName: job, SyncBatchID: 1, ReplicateDDL: true,
		TableNameSchemaMapping: map[string]*protos.TableSchema{
			job + ".Moods": withTableOID(applySchema(moods), tableOID), job + ".other": withTableOID(applySchema(other), 700),
		},
		TableMappings: []*protos.TableMapping{
			{SourceTableIdentifier: "src.Moods", DestinationTableIdentifier: job + ".Moods"},
			{SourceTableIdentifier: "src.other", DestinationTableIdentifier: job + ".other"},
		},
	})
	require.NoError(t, err)
	require.Len(t, res.DDLNotices, 1)
	notice, ok := errors.AsType[*exceptions.DDLReplicationError](res.DDLNotices[0])
	require.True(t, ok, "%v", res.DDLNotices[0])
	require.False(t, notice.Blocking)
	require.Equal(t, job+".mood", notice.Object)
	require.Contains(t, notice.Message, `enum label "old" of `+job+`.mood was renamed to "new" and is now another label`)
	moods.expect = "1:new:{new,ok}:new:{new} 2:ok:{{ok,NULL},{new,new}}::{} 3:new:{ok,new}:new:{new,ok} 4:old:{old}:old:{new,old}"
	for _, ac := range []applyCase{moods, other} {
		t.Run(ac.table, func(t *testing.T) { checkApplyCase(t, c, job, ac) })
	}
}

// After REPLICA IDENTITY USING INDEX, the WAL identifies a row by that index's columns: an update
// that changes the primary key carries only the old alternate key, and normalize must match on it,
// not on the primary key, or the old row stays next to the new one.
func TestNormalizeRecordsReplicaIdentityIndex(t *testing.T) {
	ctx := t.Context()
	c := newApplyConnector(t)
	job := setupDDLJob(t, c)
	_, err := c.conn.Exec(ctx, fmt.Sprintf(`create table %[1]s."Ri"(id int primary key, alt int unique not null);
		insert into %[1]s."Ri" values (42, 7), (50, 9)`, job))
	require.NoError(t, err)

	const riOID = 800
	riState := func(identity string, altIsIdentity bool) *ddl.TableState {
		return &ddl.TableState{
			OID: riOID, Schema: "src", Name: "Ri", QName: `src."Ri"`, Relkind: "r", Persistence: "p", ReplicaIdentity: identity,
			Owner: "app",
			Columns: []ddl.Column{
				{Attnum: 1, Name: "id", Type: "integer", TypeOID: 23, NotNull: true, IsLocal: true},
				{Attnum: 2, Name: "alt", Type: "integer", TypeOID: 23, NotNull: true, IsLocal: true},
			},
			Indexes: []ddl.Index{
				{
					OID: 801, Name: "Ri_pkey", Primary: true, Unique: true, Valid: true, KeyColumns: []string{"id"},
					Def: `CREATE UNIQUE INDEX "Ri_pkey" ON src."Ri" USING btree (id)`,
				},
				{
					OID: 802, Name: "Ri_alt_key", Unique: true, Valid: true, KeyColumns: []string{"alt"}, ReplicaIdentity: altIsIdentity,
					Def: `CREATE UNIQUE INDEX "Ri_alt_key" ON src."Ri" USING btree (alt)`,
				},
			},
		}
	}
	storeDDLBatch(t, c, job, map[uint32]string{riOID: "src.Ri"},
		ddl.Message{Event: ddl.EventBaseline, Tag: "BASELINE", Tables: []ddl.TableChange{{OID: riOID, Post: riState("d", false)}}},
		ddl.Message{
			Event: "ddl_command_end", Tag: "ALTER TABLE", Query: `ALTER TABLE src."Ri" REPLICA IDENTITY USING INDEX "Ri_alt_key"`,
			Tables: []ddl.TableChange{{OID: riOID, Post: riState("i", true)}},
		},
	)
	insertSegmentRaw(t, c, job, []segmentRaw{
		{"Ri", `{"id":"43","alt":"8"}`, `{"id":null,"alt":"7"}`, 2, 1, 1},
		{"Ri", `{}`, `{"id":null,"alt":"9"}`, 2, 2, 2},
	})

	ri := applyCase{table: "Ri", keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"alt", "int4"}}, expect: "43:8"}
	res, err := c.NormalizeRecords(ctx, &model.NormalizeRecordsRequest{
		FlowJobName: job, SyncBatchID: 1, ReplicateDDL: true,
		TableNameSchemaMapping: map[string]*protos.TableSchema{job + ".Ri": withTableOID(applySchema(ri), riOID)},
		TableMappings:          []*protos.TableMapping{{SourceTableIdentifier: "src.Ri", DestinationTableIdentifier: job + ".Ri"}},
	})
	require.NoError(t, err)
	require.Empty(t, res.DDLNotices)
	checkApplyCase(t, c, job, ri)
	var identity string
	require.NoError(t, c.conn.QueryRow(ctx, `select c.relreplident::text || ':' || i.indexrelid::regclass::text from pg_class c
		join pg_index i on i.indrelid = c.oid and i.indisreplident where c.oid = to_regclass($1)`,
		common.QuoteIdentifier(job)+`."Ri"`).Scan(&identity))
	require.Equal(t, "i:"+job+`."Ri_alt_key"`, identity)
}

// A trigger the source enables ALWAYS fires there for every write, and the stream carries what it
// did. Normalize runs under session_replication_role = replica, where ALWAYS triggers fire: on the
// destination the trigger stays ENABLE, so replaying the counter update and the insert that fired
// it counts the insert once, in either order.
func TestNormalizeRecordsEnableAlwaysTrigger(t *testing.T) {
	ctx := t.Context()
	c := newApplyConnector(t)
	job := setupDDLJob(t, c)
	_, err := c.conn.Exec(ctx, fmt.Sprintf(`create table %[1]s."Tg"(id int primary key);
		create table %[1]s."Counter"(id int primary key, n int not null);
		insert into %[1]s."Counter" values (1, 0);
		create function %[1]s.bump() returns trigger language plpgsql as $$
		begin update %[1]s."Counter" set n = n + 1 where id = 1; return null; end $$;
		create trigger bump after insert on %[1]s."Tg" for each row execute function %[1]s.bump()`, job))
	require.NoError(t, err)

	const tgOID, counterOID = 900, 910
	tgState := func(enabled string) *ddl.TableState {
		return &ddl.TableState{
			OID: tgOID, Schema: "src", Name: "Tg", QName: `src."Tg"`, Relkind: "r", Persistence: "p", ReplicaIdentity: "d",
			Owner:   "app",
			Columns: []ddl.Column{{Attnum: 1, Name: "id", Type: "integer", TypeOID: 23, NotNull: true, IsLocal: true}},
			Indexes: []ddl.Index{{
				OID: 901, Name: "Tg_pkey", Primary: true, Unique: true, Valid: true, KeyColumns: []string{"id"},
				Def: `CREATE UNIQUE INDEX "Tg_pkey" ON src."Tg" USING btree (id)`,
			}},
			Triggers: []ddl.Trigger{{
				OID: 902, Name: "bump", Enabled: enabled, FunctionOID: 903,
				Def: `CREATE TRIGGER bump AFTER INSERT ON src."Tg" FOR EACH ROW EXECUTE FUNCTION src.bump()`,
			}},
		}
	}
	storeDDLBatch(t, c, job, map[uint32]string{tgOID: "src.Tg"},
		ddl.Message{Event: ddl.EventBaseline, Tag: "BASELINE", Tables: []ddl.TableChange{{OID: tgOID, Post: tgState("O")}}},
		ddl.Message{
			Event: "ddl_command_end", Tag: "ALTER TABLE", Query: `ALTER TABLE src."Tg" ENABLE ALWAYS TRIGGER bump`,
			Tables: []ddl.TableChange{{OID: tgOID, Post: tgState("A")}},
		},
	)
	insertSegmentRaw(t, c, job, []segmentRaw{
		{"Counter", `{"id":"1","n":"1"}`, `{}`, 2, 1, 1},
		{"Tg", `{"id":"1"}`, `{}`, 2, 2, 0},
	})

	tg := applyCase{table: "Tg", keys: []string{"id"}, cols: [][2]string{{"id", "int4"}}, expect: "1"}
	counter := applyCase{table: "Counter", keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"n", "int4"}}, expect: "1:1"}
	res, err := c.NormalizeRecords(ctx, &model.NormalizeRecordsRequest{
		FlowJobName: job, SyncBatchID: 1, ReplicateDDL: true,
		TableNameSchemaMapping: map[string]*protos.TableSchema{
			job + ".Tg": withTableOID(applySchema(tg), tgOID), job + ".Counter": withTableOID(applySchema(counter), counterOID),
		},
		TableMappings: []*protos.TableMapping{
			{SourceTableIdentifier: "src.Tg", DestinationTableIdentifier: job + ".Tg"},
			{SourceTableIdentifier: "src.Counter", DestinationTableIdentifier: job + ".Counter"},
		},
	})
	require.NoError(t, err)
	require.Empty(t, res.DDLNotices)
	for _, ac := range []applyCase{tg, counter} {
		t.Run(ac.table, func(t *testing.T) { checkApplyCase(t, c, job, ac) })
	}
	var enabled string
	require.NoError(t, c.conn.QueryRow(ctx, `select tgenabled::text from pg_trigger where tgrelid = to_regclass($1) and tgname = 'bump'`,
		common.QuoteIdentifier(job)+`."Tg"`).Scan(&enabled))
	require.Equal(t, "O", enabled)

	// the destination's own writes fire it, as the source's do
	_, err = c.conn.Exec(ctx, fmt.Sprintf(`insert into %[1]s."Tg" values (2)`, job))
	require.NoError(t, err)
	counter.expect = "1:2"
	checkApplyCase(t, c, job, counter)
}
