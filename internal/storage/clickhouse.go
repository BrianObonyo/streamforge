package storage

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/BrianObonyo/streamforge/internal/aggregation"
	"github.com/BrianObonyo/streamforge/internal/events"
	"github.com/BrianObonyo/streamforge/internal/reliability"
)

// CHConfig configures the ClickHouse store.
type CHConfig struct {
	URL           string // e.g. http://localhost:8123
	Database      string // default "streamforge"
	Table         string // results table, default "window_results"
	LateTbl       string // late-stats table, default "late_stats"
	CheckpointTbl string // processor checkpoints table, default "processor_checkpoints"
	DLQTbl        string // dead-letter table, default "dead_letters"
	User          string
	Password      string
	Timeout       time.Duration
}

// ClickHouse implements Store over ClickHouse's HTTP interface
// (https://clickhouse.com/docs/en/interfaces/http).
//
// Why HTTP instead of the native protocol? It needs no third-party driver, works
// through any proxy, batches naturally (one POST = one INSERT = one data part),
// and supports server-side typed query PARAMETERS — which is how every value that
// originates from a client is passed here. SQL text is never built from user
// input; the only interpolated strings are identifiers validated by identRe.
type ClickHouse struct {
	cfg CHConfig
	hc  *http.Client
}

var identRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// NewClickHouse validates the config and returns a store (no network I/O yet).
func NewClickHouse(cfg CHConfig) (*ClickHouse, error) {
	if cfg.Database == "" {
		cfg.Database = "streamforge"
	}
	if cfg.Table == "" {
		cfg.Table = "window_results"
	}
	if cfg.LateTbl == "" {
		cfg.LateTbl = "late_stats"
	}
	if cfg.CheckpointTbl == "" {
		cfg.CheckpointTbl = "processor_checkpoints"
	}
	if cfg.DLQTbl == "" {
		cfg.DLQTbl = "dead_letters"
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.URL == "" {
		return nil, fmt.Errorf("clickhouse: URL is required")
	}
	for _, id := range []string{cfg.Database, cfg.Table, cfg.LateTbl, cfg.CheckpointTbl, cfg.DLQTbl} {
		if !identRe.MatchString(id) {
			return nil, fmt.Errorf("clickhouse: %q is not a safe identifier", id)
		}
	}
	return &ClickHouse{cfg: cfg, hc: &http.Client{Timeout: cfg.Timeout}}, nil
}

// do POSTs `body` to ClickHouse. `query` (if set) travels in the URL — the form
// required for INSERT, where the body is the data; otherwise the body is the SQL.
func (c *ClickHouse) do(ctx context.Context, query string, params map[string]string, body io.Reader) ([]byte, error) {
	u, err := url.Parse(c.cfg.URL)
	if err != nil {
		return nil, err
	}
	qs := u.Query()
	if query != "" {
		qs.Set("query", query)
	}
	for k, v := range params {
		qs.Set("param_"+k, v)
	}
	// Plain JSON numbers for 64-bit ints (default quotes them as strings).
	qs.Set("output_format_json_quote_64bit_integers", "0")
	u.RawQuery = qs.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), body)
	if err != nil {
		return nil, err
	}
	if c.cfg.User != "" {
		req.Header.Set("X-ClickHouse-User", c.cfg.User)
		req.Header.Set("X-ClickHouse-Key", c.cfg.Password)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("clickhouse request: %w", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if resp.StatusCode != http.StatusOK {
		he := newHTTPError(resp.StatusCode, b)
		if !he.Retryable() {
			return nil, reliability.Permanent(he) // retrying an identical bad request is pointless
		}
		return nil, he
	}
	return b, nil
}

// EnsureSchema creates the database and tables if missing.
//
// window_results uses ReplacingMergeTree(version): when parts merge, ClickHouse
// keeps one row per ORDER BY key — the one with the greatest `version`. That is
// the storage-level half of our idempotency story (the other half is that
// version = event count, so fuller aggregates always win).
//
// NOTE: merges are ASYNCHRONOUS. Until one runs, duplicates coexist on disk, so
// every read below uses FINAL to collapse them at query time.
func (c *ClickHouse) EnsureSchema(ctx context.Context) error {
	db, tbl, late, checkpoints, dlq := c.cfg.Database, c.cfg.Table, c.cfg.LateTbl, c.cfg.CheckpointTbl, c.cfg.DLQTbl
	stmts := []string{
		fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", db),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
			window_start DateTime64(3, 'UTC'),
			window_end   DateTime64(3, 'UTC'),
			kind         LowCardinality(String),
			key          String,
			event_count  UInt64,
			sum_value    Float64,
			min_value    Float64,
			max_value    Float64,
			version      UInt64,
			partition    UInt32
		) ENGINE = ReplacingMergeTree(version)
		PARTITION BY toYYYYMMDD(window_start)
		ORDER BY (kind, key, window_start, window_end)`, db, tbl),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
			ts              DateTime64(3, 'UTC'),
			partition       UInt32,
			on_time         UInt64,
			late            UInt64,
			too_late        UInt64,
			max_lateness_ms UInt64
		) ENGINE = MergeTree
		PARTITION BY toYYYYMMDD(ts)
		ORDER BY ts
		TTL toDateTime(ts) + INTERVAL 30 DAY`, db, late),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
			consumer_group   String,
			topic            String,
			partition        UInt32,
			checkpoint_offset UInt64,
			revision         UInt64,
			config           String,
			state            String
		) ENGINE = ReplacingMergeTree(revision)
		ORDER BY (consumer_group, topic, partition)`, db, checkpoints),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
			failed_at DateTime64(3, 'UTC'),
			reason    LowCardinality(String),
			error     String,
			topic     String,
			partition UInt32,
			offset    Int64,
			key       String,
			value     String
		) ENGINE = MergeTree
		PARTITION BY toYYYYMMDD(failed_at)
		ORDER BY (failed_at, topic, partition, offset)`, db, dlq),
	}
	for _, s := range stmts {
		if _, err := c.do(ctx, "", nil, strings.NewReader(s)); err != nil {
			return fmt.Errorf("ensure schema: %w", err)
		}
	}
	return nil
}

// LoadCheckpoint retrieves the highest durable revision for one partition.
func (c *ClickHouse) LoadCheckpoint(ctx context.Context, group, topic string, partition int) (Checkpoint, bool, error) {
	query := fmt.Sprintf(`SELECT consumer_group, topic, partition, checkpoint_offset,
		revision, config, state FROM %s.%s FINAL
		WHERE consumer_group = {group:String} AND topic = {topic:String} AND partition = {partition:UInt32}
		ORDER BY revision DESC LIMIT 1 FORMAT JSONEachRow`, c.cfg.Database, c.cfg.CheckpointTbl)
	b, err := c.do(ctx, "", map[string]string{
		"group": group, "topic": topic, "partition": fmt.Sprint(partition),
	}, strings.NewReader(query))
	if err != nil {
		return Checkpoint{}, false, err
	}
	type checkpointRow struct {
		Group     string `json:"consumer_group"`
		Topic     string `json:"topic"`
		Partition int    `json:"partition"`
		Offset    int64  `json:"checkpoint_offset"`
		Revision  uint64 `json:"revision"`
		Config    string `json:"config"`
		State     string `json:"state"`
	}
	rows, err := rowsOf[checkpointRow](b)
	if err != nil {
		return Checkpoint{}, false, err
	}
	if len(rows) == 0 {
		return Checkpoint{}, false, nil
	}
	row := rows[0]
	cp := Checkpoint{
		Group: row.Group, Topic: row.Topic, Partition: row.Partition, Offset: row.Offset,
		Revision: row.Revision, Config: row.Config, State: []byte(row.State),
	}
	if err := validateCheckpoint(cp); err != nil {
		return Checkpoint{}, false, err
	}
	return cp, true, nil
}

// SaveCheckpoint appends a versioned snapshot. Reads use FINAL so the highest
// revision is visible before background merges complete.
func (c *ClickHouse) SaveCheckpoint(ctx context.Context, cp Checkpoint) error {
	if err := validateCheckpoint(cp); err != nil {
		return err
	}
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(map[string]any{
		"consumer_group": cp.Group, "topic": cp.Topic, "partition": cp.Partition,
		"checkpoint_offset": cp.Offset, "revision": cp.Revision,
		"config": cp.Config, "state": string(cp.State),
	}); err != nil {
		return err
	}
	query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", c.cfg.Database, c.cfg.CheckpointTbl)
	return c.insert(ctx, query, buf.Bytes())
}

// WriteDeadLetter persists an auditable copy of a dead-letter record.
func (c *ClickHouse) WriteDeadLetter(ctx context.Context, d reliability.DeadLetter) error {
	if err := reliability.ValidateDeadLetter(d); err != nil {
		return err
	}
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(map[string]any{
		"failed_at": fmtCH(d.FailedAt),
		"reason":    d.Reason, "error": d.Error, "topic": d.Topic,
		"partition": d.Partition, "offset": d.Offset,
		"key":   base64.StdEncoding.EncodeToString(d.Key),
		"value": base64.StdEncoding.EncodeToString(d.Value),
	}); err != nil {
		return err
	}
	query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", c.cfg.Database, c.cfg.DLQTbl)
	return c.insert(ctx, query, buf.Bytes())
}

// ListDeadLetters retrieves bounded, newest-first records. All client filters
// use ClickHouse server parameters rather than SQL interpolation.
func (c *ClickHouse) ListDeadLetters(ctx context.Context, q reliability.DeadLetterQuery) ([]reliability.DeadLetter, error) {
	if q.Limit <= 0 {
		q.Limit = 100
	}
	if q.Limit > 1000 {
		return nil, fmt.Errorf("dead-letter limit must be 1..1000")
	}
	where, params := []string{}, map[string]string{}
	if q.Reason != "" {
		where = append(where, "reason = {reason:String}")
		params["reason"] = q.Reason
	}
	if q.Topic != "" {
		where = append(where, "topic = {topic:String}")
		params["topic"] = q.Topic
	}
	sql := fmt.Sprintf("SELECT failed_at, reason, error, topic, partition, offset, key, value FROM %s.%s", c.cfg.Database, c.cfg.DLQTbl)
	if len(where) > 0 {
		sql += " WHERE " + strings.Join(where, " AND ")
	}
	sql += " ORDER BY failed_at DESC LIMIT {limit:UInt32} FORMAT JSONEachRow"
	params["limit"] = fmt.Sprint(q.Limit)
	b, err := c.do(ctx, "", params, strings.NewReader(sql))
	if err != nil {
		return nil, err
	}
	type row struct {
		FailedAt  string `json:"failed_at"`
		Reason    string `json:"reason"`
		Error     string `json:"error"`
		Topic     string `json:"topic"`
		Partition int    `json:"partition"`
		Offset    int64  `json:"offset"`
		Key       string `json:"key"`
		Value     string `json:"value"`
	}
	rows, err := rowsOf[row](b)
	if err != nil {
		return nil, err
	}
	out := make([]reliability.DeadLetter, 0, len(rows))
	for _, r := range rows {
		key, err := base64.StdEncoding.DecodeString(r.Key)
		if err != nil {
			return nil, fmt.Errorf("decode dead-letter key: %w", err)
		}
		value, err := base64.StdEncoding.DecodeString(r.Value)
		if err != nil {
			return nil, fmt.Errorf("decode dead-letter value: %w", err)
		}
		failedAt, err := time.Parse(chTime, r.FailedAt)
		if err != nil {
			return nil, fmt.Errorf("decode dead-letter timestamp: %w", err)
		}
		out = append(out, reliability.DeadLetter{
			Reason: r.Reason, Error: r.Error, Topic: r.Topic, Partition: r.Partition,
			Offset: r.Offset, Key: key, Value: value, FailedAt: failedAt,
		})
	}
	return out, nil
}

// CountDeadLetters returns counts by reason for matching records.
func (c *ClickHouse) CountDeadLetters(ctx context.Context, q reliability.DeadLetterQuery) (map[string]int, error) {
	where, params := []string{}, map[string]string{}
	if q.Reason != "" {
		where = append(where, "reason = {reason:String}")
		params["reason"] = q.Reason
	}
	if q.Topic != "" {
		where = append(where, "topic = {topic:String}")
		params["topic"] = q.Topic
	}
	sql := fmt.Sprintf("SELECT reason, count() AS count FROM %s.%s", c.cfg.Database, c.cfg.DLQTbl)
	if len(where) > 0 {
		sql += " WHERE " + strings.Join(where, " AND ")
	}
	sql += " GROUP BY reason FORMAT JSONEachRow"
	b, err := c.do(ctx, "", params, strings.NewReader(sql))
	if err != nil {
		return nil, err
	}
	type row struct {
		Reason string `json:"reason"`
		Count  int    `json:"count"`
	}
	rows, err := rowsOf[row](b)
	if err != nil {
		return nil, err
	}
	out := map[string]int{}
	for _, r := range rows {
		out[r.Reason] = r.Count
	}
	return out, nil
}

const chTime = "2006-01-02 15:04:05.000"

func fmtCH(t time.Time) string { return t.UTC().Format(chTime) }

// WriteResults inserts one batch as a single JSONEachRow INSERT (one data part).
func (c *ClickHouse) WriteResults(ctx context.Context, rs []aggregation.Result) error {
	if len(rs) == 0 {
		return nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, r := range rs {
		if err := enc.Encode(map[string]any{
			"window_start": fmtCH(r.Window.Start), "window_end": fmtCH(r.Window.End),
			"kind": string(r.Kind), "key": r.Key,
			"event_count": r.Stats.Count, "sum_value": r.Stats.Sum,
			"min_value": r.Stats.Min, "max_value": r.Stats.Max,
			"version": r.Version, "partition": r.Partition,
		}); err != nil {
			return err
		}
	}
	q := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", c.cfg.Database, c.cfg.Table)
	return c.insert(ctx, q, buf.Bytes())
}

// insert POSTs a batch and SELF-HEALS once if the table or database vanished
// (dropped by an operator, fresh volume, TTL'd test env): it recreates the schema
// and retries. Any other error is returned as classified by do().
func (c *ClickHouse) insert(ctx context.Context, query string, body []byte) error {
	_, err := c.do(ctx, query, nil, bytes.NewReader(body))
	if err != nil && isUnknownObject(err) {
		if herr := c.EnsureSchema(ctx); herr == nil {
			_, err = c.do(ctx, query, nil, bytes.NewReader(body))
		}
	}
	return err
}

// WriteLateStats inserts late-arrival counter deltas.
func (c *ClickHouse) WriteLateStats(ctx context.Context, rows []LateStatRow) error {
	if len(rows) == 0 {
		return nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, r := range rows {
		if err := enc.Encode(map[string]any{
			"ts": fmtCH(r.TS), "partition": r.Partition, "on_time": r.OnTime,
			"late": r.Late, "too_late": r.TooLate, "max_lateness_ms": r.MaxLatenessMs,
		}); err != nil {
			return err
		}
	}
	q := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", c.cfg.Database, c.cfg.LateTbl)
	return c.insert(ctx, q, buf.Bytes())
}

// where builds a parameterised WHERE clause. Values go in `params`, never in SQL.
func where(q Query, timeCol string) (string, map[string]string) {
	var conds []string
	p := map[string]string{}
	if q.Kind != "" {
		conds, p["kind"] = append(conds, "kind = {kind:String}"), string(q.Kind)
	}
	if q.Key != "" {
		conds, p["key"] = append(conds, "key = {key:String}"), q.Key
	}
	if !q.From.IsZero() {
		conds, p["from"] = append(conds, timeCol+" >= {from:DateTime64(3, 'UTC')}"), fmtCH(q.From)
	}
	if !q.To.IsZero() {
		conds, p["to"] = append(conds, timeCol+" < {to:DateTime64(3, 'UTC')}"), fmtCH(q.To)
	}
	if len(conds) == 0 {
		return "", p
	}
	return " WHERE " + strings.Join(conds, " AND "), p
}

// rowsOf decodes ClickHouse's JSONEachRow output into dst rows.
func rowsOf[T any](b []byte) ([]T, error) {
	var out []T
	dec := json.NewDecoder(bytes.NewReader(b))
	for dec.More() {
		var r T
		if err := dec.Decode(&r); err != nil {
			return nil, fmt.Errorf("decode clickhouse row: %w", err)
		}
		out = append(out, r)
	}
	return out, nil
}

func (c *ClickHouse) Summary(ctx context.Context, q Query) ([]SummaryRow, error) {
	w, p := where(q, "window_start")
	sql := fmt.Sprintf(`SELECT kind, uniqExact(window_start) AS windows, sum(event_count) AS events,
		sum(sum_value) AS sum, min(min_value) AS min, max(max_value) AS max,
		if(events > 0, sum / events, 0) AS avg
		FROM %s.%s FINAL%s GROUP BY kind ORDER BY kind FORMAT JSONEachRow`, c.cfg.Database, c.cfg.Table, w)
	b, err := c.do(ctx, "", p, strings.NewReader(sql))
	if err != nil {
		return nil, err
	}
	return rowsOf[SummaryRow](b)
}

func (c *ClickHouse) Series(ctx context.Context, q Query) ([]SeriesPoint, error) {
	w, p := where(q, "window_start")
	limit := q.Limit
	if limit <= 0 || limit > 10000 {
		limit = 1000
	}
	sql := fmt.Sprintf(`SELECT toString(window_start) AS ws, toString(window_end) AS we, kind, key,
		event_count AS count, if(event_count > 0, sum_value / event_count, 0) AS avg,
		min_value AS min, max_value AS max
		FROM %s.%s FINAL%s ORDER BY window_start, kind, key LIMIT %d FORMAT JSONEachRow`,
		c.cfg.Database, c.cfg.Table, w, limit) // limit is an int we clamped: safe to format
	b, err := c.do(ctx, "", p, strings.NewReader(sql))
	if err != nil {
		return nil, err
	}
	type raw struct {
		WS    string      `json:"ws"`
		WE    string      `json:"we"`
		Kind  events.Kind `json:"kind"`
		Key   string      `json:"key"`
		Count int64       `json:"count"`
		Avg   float64     `json:"avg"`
		Min   float64     `json:"min"`
		Max   float64     `json:"max"`
	}
	rs, err := rowsOf[raw](b)
	if err != nil {
		return nil, err
	}
	out := make([]SeriesPoint, 0, len(rs))
	for _, r := range rs {
		ws, _ := time.Parse(chTime, r.WS)
		we, _ := time.Parse(chTime, r.WE)
		out = append(out, SeriesPoint{WindowStart: ws.UTC(), WindowEnd: we.UTC(), Kind: r.Kind, Key: r.Key,
			Count: r.Count, Avg: r.Avg, Min: r.Min, Max: r.Max})
	}
	return out, nil
}

func (c *ClickHouse) LateSummary(ctx context.Context, q Query) (LateSummary, error) {
	q.Kind, q.Key = "", "" // late stats have no kind/key dimension
	w, p := where(q, "ts")
	sql := fmt.Sprintf(`SELECT sum(on_time) AS on_time, sum(late) AS late, sum(too_late) AS too_late,
		max(max_lateness_ms) AS max_lateness_ms FROM %s.%s%s FORMAT JSONEachRow`, c.cfg.Database, c.cfg.LateTbl, w)
	b, err := c.do(ctx, "", p, strings.NewReader(sql))
	if err != nil {
		return LateSummary{}, err
	}
	rs, err := rowsOf[LateSummary](b)
	if err != nil || len(rs) == 0 {
		return LateSummary{}, err
	}
	return rs[0], nil
}

var _ Store = (*ClickHouse)(nil)
