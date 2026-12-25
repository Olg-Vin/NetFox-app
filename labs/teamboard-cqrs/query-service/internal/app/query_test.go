package app

import (
	"encoding/json"
	"net/url"
	"os"
	"testing"

	"github.com/google/uuid"
)

// TestQueryModels — сводка проекта (РХД-06, вариант Б). Ожидаемые значения
// заданы явно, а не вычислены тем же сравнением Open > 0.
func TestQueryModels(t *testing.T) {
	ctx, p := fixture(t)
	tenant, other, project := uuid.New(), uuid.New(), uuid.New()
	task := func(status string, version int64, id uuid.UUID) {
		t.Helper()
		typ := "task.created"
		if status == "done" {
			typ = "task.completed"
		}
		payload, _ := json.Marshal(Created{ProjectID: project, Title: "задача", Status: status})
		e := Envelope{uuid.New(), typ, 1, tenant, "task", id, version, sample().OccurredAt, payload}
		if _, err := p.Apply(ctx, encoded(t, e), -1); err != nil {
			t.Fatal(err)
		}
	}
	a, b := uuid.New(), uuid.New()
	task("open", 1, a)
	task("open", 1, b)
	task("done", 2, b)

	u, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword("query_reader", "reader_demo")
	reader, err := Pool(ctx, u.String(), "query_reader")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	q := Queries{DB: reader}
	check := func(name string, tenant uuid.UUID, want ProjectSummary) {
		t.Helper()
		got, err := q.Summary(ctx, tenant, project)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%-28s %+v", name, got)
		if got != want {
			t.Fatalf("%s: got %+v want %+v", name, got, want)
		}
	}
	check("одна открытая, одна закрыта", tenant, ProjectSummary{Open: 1, Done: 1, HasOpen: true})
	task("done", 2, a)
	check("последняя закрыта", tenant, ProjectSummary{Open: 0, Done: 2, HasOpen: false})
	check("чужая организация", other, ProjectSummary{Open: 0, Done: 0, HasOpen: false})
}
