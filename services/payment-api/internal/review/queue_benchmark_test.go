//go:build reviewbench

package review

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func checkBench(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Start a private server instead of accepting an application or test DSN.
func reviewCluster(t *testing.T) *pgx.Conn {
	t.Helper()
	dir := t.TempDir()
	data := filepath.Join(dir, "data")
	pw := rand.Text()
	file := filepath.Join(dir, "pw")
	checkBench(t, os.WriteFile(file, []byte(pw+"\n"), 0600))
	run := func(tool string, args ...string) {
		cmd := exec.Command(tool, args...)
		// Avoid inherited output pipes keeping pg_ctl open on Windows.
		log, err := os.Create(filepath.Join(dir, tool+".log"))
		checkBench(t, err)
		defer log.Close()
		cmd.Stdout, cmd.Stderr = log, log
		if err := cmd.Run(); err != nil {
			out, _ := os.ReadFile(log.Name())
			t.Fatalf("%s: %v %s", tool, err, out)
		}
	}
	run("initdb", "-D", data, "-U", "rfbench", "--pwfile="+file, "-A", "scram-sha-256", "-E", "UTF8", "--locale=C")
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	checkBench(t, err)
	addr := listener.Addr().String()
	port := listener.Addr().(*net.TCPAddr).Port
	checkBench(t, listener.Close())
	run("pg_ctl", "-D", data, "-l", filepath.Join(dir, "server.log"), "-o", fmt.Sprintf("-h 127.0.0.1 -p %d -c unix_socket_directories=", port), "-w", "start")
	t.Cleanup(func() { run("pg_ctl", "-D", data, "-m", "fast", "-w", "stop") })
	ctx := t.Context()
	cfg, err := pgx.ParseConfig("postgres://rfbench@" + addr + "/postgres?sslmode=disable")
	checkBench(t, err)
	cfg.Password = pw
	cfg.DefaultQueryExecMode = pgx.QueryExecModeExec
	db, err := pgx.ConnectConfig(ctx, cfg)
	checkBench(t, err)
	t.Cleanup(func() { db.Close(context.Background()) })
	var actual string
	checkBench(t, db.QueryRow(ctx, "SHOW data_directory").Scan(&actual))
	a, err := os.Stat(actual)
	checkBench(t, err)
	b, err := os.Stat(data)
	checkBench(t, err)
	if !os.SameFile(a, b) {
		t.Fatal("unexpected server data directory")
	}
	t.Log("PostgreSQL", db.PgConn().ParameterStatus("server_version"))
	files, err := filepath.Glob("../../../../database/migrations/*.up.sql")
	checkBench(t, err)
	if len(files) == 0 {
		t.Fatal("no migrations found")
	}
	for _, name := range files {
		sql, err := os.ReadFile(name)
		checkBench(t, err)
		_, err = db.Exec(ctx, string(sql))
		checkBench(t, err)
	}
	return db
}

const seedQueue = `
-- Start with fresh storage even if an earlier fixture was rolled back.
TRUNCATE payments CASCADE;
CREATE TEMP TABLE fixture AS
 SELECT i, lpad(to_hex(50001-i),32,'0')::uuid AS id,
 md5('decision'||i)::uuid AS did, mod(i, %[1]d) = 0 AS pending,
 timestamptz '2025-01-01 00:00:00+00' + ((i-1)/(7*%[1]d))*interval '1 second' AS queued
 FROM generate_series(1,50000) AS i;
INSERT INTO payments (id,idempotency_key,request_fingerprint,customer_id,merchant_id,device_id,amount_minor,currency,country,status)
 SELECT id,i::text,repeat('a',64),'customer','merchant','device',1250,'USD','IN',
 CASE WHEN pending THEN 'REVIEW' ELSE 'ALLOWED' END FROM fixture;
INSERT INTO payment_decisions (decision_id,payment_id,source_event_id,trace_id,schema_version,decision,risk_score,rule_score,model_score,model_probability,model_review_threshold,reason_codes,rule_version,model_version,velocity_5m,new_device,cross_border,baseline_country,decision_at,event_fingerprint)
 SELECT did,id,md5('event'||i)::uuid,md5('trace'||i)::uuid,2,'REVIEW',55,55,55,0.55,0.5,ARRAY['HIGH_AMOUNT'],'rules','model',1,false,false,'IN',queued,repeat('b',64) FROM fixture;
INSERT INTO manual_review_queue (payment_id,decision_id,status,enqueued_at,resolved_at,reviewer_id,resolution_reason)
 SELECT id,did,CASE WHEN pending THEN 'PENDING' ELSE 'APPROVED' END,queued,
 CASE WHEN NOT pending THEN queued+interval '1 minute' END,
 CASE WHEN NOT pending THEN 'reviewer' END,CASE WHEN NOT pending THEN 'verified' END FROM fixture;
ANALYZE payments; ANALYZE payment_decisions; ANALYZE manual_review_queue;`

func TestPendingReviewPlans(t *testing.T) {
	db := reviewCluster(t)
	for _, stride := range []int{100, 2} {
		t.Run(fmt.Sprintf("pending%d", 100/stride), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			tx, err := db.Begin(ctx)
			checkBench(t, err)
			defer tx.Rollback(context.Background())
			_, err = tx.Exec(ctx, fmt.Sprintf(seedQueue, stride))
			checkBench(t, err)
			var total, pending int
			checkBench(t, tx.QueryRow(ctx, "SELECT count(*),count(*) FILTER (WHERE status='PENDING') FROM manual_review_queue").Scan(&total, &pending))
			if total != 50000 || pending != total/stride {
				t.Fatalf("unexpected counts %d/%d", pending, total)
			}
			// Two warm-up pairs, then ten measured pairs with alternating first plan.
			samples := map[bool][]float64{}
			for round := 0; round < 12; round++ {
				for _, indexed := range []bool{round%2 == 0, round%2 != 0} {
					ms := reviewSample(t, ctx, tx, stride, indexed, round)
					if round >= 2 {
						samples[indexed] = append(samples[indexed], ms)
					}
				}
			}
			for _, indexed := range []bool{true, false} {
				v := samples[indexed]
				slices.Sort(v)
				t.Logf("indexed=%t median_ms=%.4f sorted_ms=%v", indexed, (v[4]+v[5])/2, v)
			}
		})
	}
}

func reviewSample(t *testing.T, ctx context.Context, tx pgx.Tx, stride int, indexed bool, round int) float64 {
	t.Helper()
	sample, err := tx.Begin(ctx) // pgx nested transactions use savepoints.
	checkBench(t, err)
	if !indexed {
		_, err = sample.Exec(ctx, "DROP INDEX public.idx_manual_review_queue_pending")
		checkBench(t, err)
	}
	var plan []byte
	checkBench(t, sample.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+selectPendingReviewsSQL, 50).Scan(&plan))
	var result []struct {
		MS float64 `json:"Execution Time"`
	}
	checkBench(t, json.Unmarshal(plan, &result))
	if len(result) != 1 || result[0].MS <= 0 {
		t.Fatal("missing execution time")
	}
	rows, err := sample.Query(ctx, selectPendingReviewsSQL, 50)
	checkBench(t, err)
	defer rows.Close()
	n := 0
	for rows.Next() {
		item, err := scanItem(rows)
		checkBench(t, err)
		// Seven pending rows share a timestamp. IDs decrease with insertion order.
		rank := 7*(n/7+1) - n%7
		want := fmt.Sprintf("00000000-0000-0000-0000-%012x", 50001-rank*stride)
		if item.PaymentID != want || item.ReviewStatus != StatusPending {
			t.Fatalf("row %d: got %s %s, want pending %s", n, item.PaymentID, item.ReviewStatus, want)
		}
		n++
	}
	checkBench(t, rows.Err())
	if n != 50 {
		t.Fatalf("got %d rows", n)
	}
	checkBench(t, sample.Rollback(ctx))
	var restored bool
	checkBench(t, tx.QueryRow(ctx, "SELECT to_regclass('public.idx_manual_review_queue_pending') IS NOT NULL").Scan(&restored))
	if !restored {
		t.Fatal("index not restored")
	}
	if round >= 2 {
		compact := json.RawMessage(plan)
		line, err := json.Marshal(compact)
		checkBench(t, err)
		t.Logf("sample=%d indexed=%t plan=%s", round-1, indexed, line)
	}
	return result[0].MS
}
