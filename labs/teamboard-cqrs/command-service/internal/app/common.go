package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const Topic = "rhd07.task-events.v1"

// Контракт копируется из JSON, а не импортируется из внутренностей соседа.
type Envelope struct {
	EventID          uuid.UUID       `json:"event_id"`
	EventType        string          `json:"event_type"`
	SchemaVersion    int             `json:"schema_version"`
	TenantID         uuid.UUID       `json:"tenant_id"`
	AggregateType    string          `json:"aggregate_type"`
	AggregateID      uuid.UUID       `json:"aggregate_id"`
	AggregateVersion int64           `json:"aggregate_version"`
	OccurredAt       time.Time       `json:"occurred_at"`
	Payload          json.RawMessage `json:"payload"`
}
type State struct {
	TenantID  uuid.UUID `json:"tenant_id"`
	TaskID    uuid.UUID `json:"task_id"`
	ProjectID uuid.UUID `json:"project_id"`
	Title     string    `json:"title"`
	Status    string    `json:"status"`
	Priority  *int16    `json:"priority,omitempty"`
	Version   int64     `json:"version"`
}
type Header struct {
	Format  string          `json:"format"`
	ID      string          `json:"snapshot_id"`
	Topic   string          `json:"topic"`
	Offsets map[int32]int64 `json:"next_offsets"`
}
type Footer struct {
	SHA256 string `json:"sha256"`
	Rows   int64  `json:"rows"`
}

func Pool(ctx context.Context, dsn, role string) (*pgxpool.Pool, error) {
	if dsn == "" {
		return nil, errors.New("DATABASE_URL is required")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 8
	cfg.ConnConfig.ConnectTimeout = 3 * time.Second
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "5000"
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "2000"
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	ready, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var got string
	if err = p.QueryRow(ready, "select current_user").Scan(&got); err != nil || got != role {
		p.Close()
		return nil, fmt.Errorf("database role: got %q want %q: %v", got, role, err)
	}
	return p, nil
}
func Rollback(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = tx.Rollback(ctx) // Уже зафиксированная транзакция закономерно возвращает ErrTxClosed.
}
func Wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
func Broker(opts ...kgo.Opt) (*kgo.Client, error) {
	raw := os.Getenv("KAFKA_BROKERS")
	if raw == "" {
		raw = "localhost:59072"
	}
	base := []kgo.Opt{kgo.SeedBrokers(strings.Split(raw, ",")...), kgo.DialTimeout(3 * time.Second), kgo.RequestTimeoutOverhead(3 * time.Second)}
	return kgo.NewClient(append(base, opts...)...)
}
func Producer() (*kgo.Client, error) {
	return Broker(kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(4*time.Second), kgo.MaxBufferedRecords(8), kgo.MaxBufferedBytes(512<<10))
}

// В учебном журнале ровно одна партиция. Рост их числа требует нового протокола.
func EndOffset(ctx context.Context, c *kgo.Client) (int64, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	req.Topics = []kmsg.ListOffsetsRequestTopic{{Topic: Topic, Partitions: []kmsg.ListOffsetsRequestTopicPartition{{Partition: 0, CurrentLeaderEpoch: -1, Timestamp: -1}}}}
	resp, err := req.RequestWith(ctx, c)
	if err != nil {
		return 0, err
	}
	if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		return 0, errors.New("invalid offset response")
	}
	p := resp.Topics[0].Partitions[0]
	if p.ErrorCode != 0 {
		return 0, fmt.Errorf("offset error %d", p.ErrorCode)
	}
	return p.Offset, nil
}
func Tokens() (map[string]uuid.UUID, error) {
	var result map[string]uuid.UUID
	if err := json.Unmarshal([]byte(os.Getenv("DEMO_TOKENS")), &result); err != nil {
		return nil, err
	}
	if len(result) == 0 {
		return nil, errors.New("DEMO_TOKENS required")
	}
	for token, id := range result {
		if len(token) < 8 || id == uuid.Nil {
			return nil, errors.New("invalid demo identity")
		}
	}
	return result, nil
}
func Authenticate(tokens map[string]uuid.UUID, r *http.Request) (uuid.UUID, bool) {
	// Клиент не выбирает tenant. Заголовок X-Tenant-ID намеренно не читается.
	id, ok := tokens[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
	return id, ok && strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ")
}
func JSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // После записи заголовка нельзя вернуть второй ответ.
}
func Error(w http.ResponseWriter, status int, msg string) {
	JSON(w, status, map[string]string{"error": msg})
}
func Serve(ctx context.Context, handler http.Handler, workers func(context.Context)) error {
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); workers(work) }()
	server := &http.Server{Addr: ":8080", Handler: handler, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 7 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	result := make(chan error, 1)
	go func() { result <- server.ListenAndServe() }()
	var err error
	select {
	case <-ctx.Done():
	case err = <-result:
	}
	cancel()
	shut, stop := context.WithTimeout(context.Background(), 8*time.Second)
	defer stop()
	if e := server.Shutdown(shut); e != nil {
		_ = server.Close()
		err = e
	}
	select {
	case <-done:
	case <-shut.Done():
		return shut.Err()
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
