package mysqlserver

import (
	"context"
	gosql "database/sql"
	"encoding/binary"
	"encoding/hex"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Optional independent reference for the report's MySQL-specific expectations.
func TestBugReportNativeMySQLReference(t *testing.T) {
	if os.Getenv("SLOPDB_TEST_BUG_REPORT_MYSQL") != "1" {
		t.Skip("set SLOPDB_TEST_BUG_REPORT_MYSQL=1")
	}
	daemon, err := exec.LookPath("mysqld")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	data, socket, log := filepath.Join(dir, "data"), filepath.Join(dir, "mysql.sock"), filepath.Join(dir, "mysql.log")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if output, err := exec.CommandContext(ctx, daemon, "--no-defaults", "--initialize-insecure", "--datadir="+data, "--log-error="+log).CombinedOutput(); err != nil {
		diagnostic, _ := os.ReadFile(log)
		t.Fatalf("initialize: %v\n%s\n%s", err, output, diagnostic)
	}
	command := exec.Command(daemon, "--no-defaults", "--datadir="+data, "--socket="+socket, "--skip-networking", "--pid-file="+filepath.Join(dir, "mysql.pid"), "--log-error="+log, "--server-id=222", "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--log-bin="+filepath.Join(dir, "binlog"), "--performance-schema=OFF", "--mysqlx=OFF", "--innodb-buffer-pool-size=16M")
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- command.Wait() }()
	pool, err := gosql.Open("mysql", "root@unix("+socket+")/?timeout=1s&readTimeout=3s&writeTimeout=3s")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec("SHUTDOWN")
		_ = pool.Close()
		select {
		case <-exited:
		case <-time.After(10 * time.Second):
			_ = command.Process.Kill()
			t.Error("reference server did not stop")
		}
	})
	deadline := time.Now().Add(20 * time.Second)
	for pool.Ping() != nil {
		if time.Now().After(deadline) {
			diagnostic, _ := os.ReadFile(log)
			t.Fatalf("startup: %s", diagnostic)
		}
		time.Sleep(25 * time.Millisecond)
	}
	pool.SetMaxOpenConns(1)
	mustExec(t, pool, `CREATE USER 'slopdb'@'localhost' IDENTIFIED WITH caching_sha2_password BY ''`)
	mustExec(t, pool, `GRANT ALL ON *.* TO 'slopdb'@'localhost'`)
	mustExec(t, pool, `CREATE DATABASE original_db`)
	mustExec(t, pool, `CREATE DATABASE app`)
	mustExec(t, pool, `USE original_db`)
	mustExec(t, pool, `CREATE TEMPORARY TABLE sticky(id INTEGER PRIMARY KEY)`)
	mustExec(t, pool, `INSERT INTO sticky VALUES(1)`)
	mustExec(t, pool, `USE app`)
	if _, err := pool.Exec(`SELECT id FROM sticky`); err == nil {
		t.Error("reference unexpectedly found unqualified sticky")
	} else {
		t.Logf("#8 native namespace error: %v", err)
	}
	var id int
	if err := pool.QueryRow(`SELECT id FROM original_db.sticky`).Scan(&id); err != nil || id != 1 {
		t.Fatalf("qualified temp: id=%d err=%v", id, err)
	}
	mustExec(t, pool, `CREATE TABLE a(id INTEGER PRIMARY KEY,k TEXT,n INT)`)
	mustExec(t, pool, `INSERT INTO a VALUES(1,'05',5),(2,'5.0',5),(3,'5',5),(4,'x',0)`)
	var n int
	if err := pool.QueryRow(`SELECT COUNT(*) FROM a WHERE k=5`).Scan(&n); err != nil || n != 3 {
		t.Fatalf("native #5: n=%d err=%v", n, err)
	}
	t.Logf("#5 native WHERE k=5: %d matches", n)
	mustExec(t, pool, `CREATE TABLE b(id INTEGER PRIMARY KEY,k INT)`)
	mustExec(t, pool, `INSERT INTO b VALUES(10,5),(20,7),(30,9)`)
	if err := pool.QueryRow(`SELECT COUNT(*) FROM a JOIN b ON a.k=b.k`).Scan(&n); err != nil || n != 3 {
		t.Fatalf("native #3: n=%d err=%v", n, err)
	}
	t.Logf("#3 native TEXT/INT join: %d matches", n)
	mustExec(t, pool, `CREATE TABLE p(id INTEGER PRIMARY KEY,k INT UNIQUE)`)
	mustExec(t, pool, `CREATE TABLE c(id INTEGER PRIMARY KEY,k INT REFERENCES p(k),FOREIGN KEY(k) REFERENCES p(k) ON UPDATE CASCADE)`)
	mustExec(t, pool, `INSERT INTO p VALUES(1,10)`)
	mustExec(t, pool, `INSERT INTO c VALUES(1,10)`)
	mustExec(t, pool, `UPDATE p SET k=NULL WHERE id=1`)
	if err := pool.QueryRow(`SELECT COUNT(*) FROM c WHERE k IS NULL`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("native #6: n=%d err=%v", n, err)
	}
	t.Logf("#6 native cascade updated child to NULL")
	// Last transaction is a row insert, providing interior event boundaries.
	mustExec(t, pool, `CREATE TABLE streamed(id INTEGER PRIMARY KEY)`)
	mustExec(t, pool, `INSERT INTO streamed VALUES(1)`)
	var file, doDB, ignoreDB, gtid string
	var position uint64
	if err := pool.QueryRow(`SHOW BINARY LOG STATUS`).Scan(&file, &position, &doDB, &ignoreDB, &gtid); err != nil {
		if fallback := pool.QueryRow(`SHOW MASTER STATUS`).Scan(&file, &position, &doDB, &ignoreDB, &gtid); fallback != nil {
			t.Fatalf("read binary log status: %v; legacy syntax: %v", err, fallback)
		}
	}
	connect := func() *rawClient {
		conn, err := net.DialTimeout("unix", socket, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		if _, _, err := readPacket(conn, 0, 1<<20); err != nil {
			t.Fatal(err)
		}
		c := &rawClient{conn: conn, writer: packetWriter{conn: conn, sequence: 1}}
		p := append32(nil, clientProtocol41|clientSecureConnection|clientPluginAuth)
		p = append32(p, 1<<20)
		p = append(p, 45)
		p = append(p, make([]byte, 23)...)
		p = append(p, []byte("slopdb\x00\x00caching_sha2_password\x00")...)
		if err := c.writer.write(p); err != nil {
			t.Fatal(err)
		}
		result, next, err := readPacket(conn, 2, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if len(result) > 0 && result[0] == 0xfe {
			c.writer.sequence = next
			if err := c.writer.write(nil); err != nil {
				t.Fatal(err)
			}
			result, _, err = readPacket(conn, c.writer.sequence, 1<<20)
		}
		if err != nil || len(result) == 0 || result[0] != 0 {
			t.Fatalf("native raw login: %x %v", result, err)
		}
		expectOK(t, c.command(t, append([]byte{3}, `SET @master_binlog_checksum='CRC32'`...)), 2)
		return c
	}
	events := readBinlogDump(t, connect(), dumpRequest(file, 4, true))
	var start uint32
	var positions []uint32
	for _, event := range events {
		end := binary.LittleEndian.Uint32(event[13:])
		if event[4] == binlogGTID {
			start = end - uint32(len(event))
			positions = []uint32{start}
		}
		if end > start && uint64(end) < position {
			positions = append(positions, end)
		}
	}
	if len(positions) < 2 {
		t.Fatal("missing reference transaction boundaries")
	}
	source, err := hex.DecodeString(strings.ReplaceAll(strings.Split(gtid, ":")[0], "-", ""))
	if err != nil {
		t.Fatal(err)
	}
	// The same source has a single executed interval starting at one.
	var last uint64
	for _, event := range events {
		if event[4] == binlogGTID {
			last = binary.LittleEndian.Uint64(event[36:])
		}
	}
	set := binary.LittleEndian.AppendUint64(nil, 1)
	set = append(set, source...)
	set = binary.LittleEndian.AppendUint64(set, 1)
	set = binary.LittleEndian.AppendUint64(set, 1)
	set = binary.LittleEndian.AppendUint64(set, last+1)
	for _, pos := range positions {
		request := binary.LittleEndian.AppendUint16([]byte{30}, 1)
		request = binary.LittleEndian.AppendUint32(request, 123)
		request = binary.LittleEndian.AppendUint32(request, uint32(len(file)))
		request = append(request, file...)
		request = binary.LittleEndian.AppendUint64(request, uint64(pos))
		request = binary.LittleEndian.AppendUint32(request, uint32(len(set)))
		request = append(request, set...)
		var payload []byte
		for _, event := range readBinlogDump(t, connect(), request) {
			switch event[4] {
			case binlogGTID, binlogQuery, binlogTableMap, binlogWriteRows, binlogXID:
				payload = append(payload, event[4])
			}
		}
		t.Logf("#9 native position=%d txnStart=%d event kinds=%v", pos, start, payload)
		if pos == start && len(payload) > 0 {
			t.Error("native failed to exclude complete transaction")
		}
		if pos > start && len(payload) == 0 {
			t.Error("native excluded interior transaction; revise review conclusion")
		}
	}
}
