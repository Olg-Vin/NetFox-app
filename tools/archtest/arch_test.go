// Архитектурные правила Плёнки, проверяемые на каждом прогоне тестов:
//  1. сервис не импортирует код другого сервиса — только contracts и kit;
//  2. core (доменная модель) не знает про базу, HTTP, gRPC и Kafka;
//  3. kit не зависит ни от одного сервиса;
//  4. «Полки» (РХД-06, ПКП-7): сторона чтения не импортирует сторону записи
//     и наоборот, общий у них только contract; прикладные пакеты command и
//     query не знают про pgx, net/http и Kafka.
package archtest

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

var services = []string{"identity", "catalog", "billing", "playback", "gateway", "shelf"}

func imports(t *testing.T, dir string) map[string][]string {
	out := map[string][]string{}
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".go") {
			return nil
		}
		f, err := parser.ParseFile(token.NewFileSet(), p, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, i := range f.Imports {
			out[p] = append(out[p], strings.Trim(i.Path.Value, `"`))
		}
		return nil
	})
	return out
}

func TestServicesAreIsolated(t *testing.T) {
	root := "../.."
	for _, svc := range services {
		for file, imps := range imports(t, filepath.Join(root, "services", svc)) {
			for _, imp := range imps {
				for _, other := range services {
					if other != svc && strings.HasPrefix(imp, "plenka/"+other) {
						t.Errorf("%s imports %s", file, imp)
					}
				}
				if strings.Contains(file, string(os.PathSeparator)+"core"+string(os.PathSeparator)) {
					for _, bad := range []string{"pgx", "net/http", "google.golang.org/grpc", "franz-go", "plenka/kit/pgkit", "plenka/kit/bus", "plenka/kit/web"} {
						if strings.Contains(imp, bad) {
							t.Errorf("domain core %s depends on infrastructure %s", file, imp)
						}
					}
				}
			}
		}
	}
	for file, imps := range imports(t, filepath.Join(root, "kit")) {
		for _, imp := range imps {
			for _, s := range services {
				if strings.HasPrefix(imp, "plenka/"+s) {
					t.Errorf("kit %s imports service %s", file, imp)
				}
			}
		}
	}
}

func TestShelfReadAndWriteAreSeparate(t *testing.T) {
	root := "../../services/shelf/internal"
	write := []string{"plenka/shelf/internal/command", "plenka/shelf/internal/shelf"} // commandpg, commandhttp — тоже с этим префиксом
	read := []string{"plenka/shelf/internal/query", "plenka/shelf/internal/projection"}
	check := func(dir string, banned []string) {
		for file, imps := range imports(t, filepath.Join(root, dir)) {
			for _, imp := range imps {
				for _, b := range banned {
					if strings.HasPrefix(imp, b) {
						t.Errorf("%s imports %s", file, imp)
					}
				}
			}
		}
	}
	for _, d := range []string{"query", "querypg", "queryhttp", "projection"} {
		check(d, write)
	}
	for _, d := range []string{"command", "commandpg", "commandhttp", "shelf"} {
		check(d, read)
	}
	// HTTP-адаптеры не зависят от адаптеров хранилища (ПКП-7): ошибки,
	// которые они сопоставляют с кодами ответа, объявлены в прикладном слое.
	check("commandhttp", []string{"plenka/shelf/internal/commandpg", "plenka/shelf/internal/sharding"})
	check("queryhttp", []string{"plenka/shelf/internal/querypg"})
	// Хранилища не знают про HTTP: код ответа выбирает адаптер по command.Outcome.
	check("commandpg", []string{"net/http"})
	check("querypg", []string{"net/http"})
	check("sharding", []string{"net/http"})
	for _, d := range []string{"command", "query", "shelf"} {
		for file, imps := range imports(t, filepath.Join(root, d)) {
			for _, imp := range imps {
				for _, bad := range []string{"pgx", "net/http", "franz-go"} {
					if strings.Contains(imp, bad) && !strings.HasSuffix(file, "_test.go") {
						t.Errorf("application package %s depends on %s", file, imp)
					}
				}
			}
		}
	}
}

// Прямых импортов мало: домен может получить net/http через чужой пакет (так
// и было: core → kit/problem → net/http). Поэтому смотрим весь граф
// зависимостей доменных и прикладных пакетов, как его видит go list.
func TestDomainHasNoInfrastructureTransitively(t *testing.T) {
	pkgs := []string{
		"plenka/identity/internal/core", "plenka/catalog/internal/core", "plenka/billing/internal/core", "plenka/playback/internal/core",
		"plenka/identity/internal/usecase", "plenka/catalog/internal/usecase", "plenka/billing/internal/usecase", "plenka/playback/internal/usecase",
		"plenka/shelf/internal/shelf", "plenka/shelf/internal/command", "plenka/shelf/internal/query",
	}
	for _, p := range pkgs {
		cmd := exec.Command("go", "list", "-deps", p)
		cmd.Dir = "../../services/" + strings.Split(p, "/")[1]
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("go list %s: %v", p, err)
		}
		deps := strings.Fields(string(out))
		for _, d := range deps {
			for _, bad := range []string{"net/http", "github.com/jackc/pgx", "google.golang.org/grpc", "github.com/twmb/franz-go"} {
				if d == bad || strings.HasPrefix(d, bad+"/") {
					t.Errorf("%s зависит от %s", p, d)
				}
			}
		}
		t.Logf("%-34s пакетов в графе %d, инфраструктуры нет", p, len(deps))
	}
}
