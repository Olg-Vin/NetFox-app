package sharding

import (
	"fmt"
	"math"
	"os"
	"testing"

	"github.com/google/uuid"
)

// Эталон: тот же контракт, что в методичке (её UUID дают 116 и 32), и
// зрители стенда «Плёнки». Поменять алгоритм незаметно нельзя.
func TestBucketForGolden(t *testing.T) {
	for _, tt := range []struct {
		tenant string
		want   int
	}{
		{"10000000-0000-0000-0000-000000000001", 116},
		{"20000000-0000-0000-0000-000000000002", 32},
		{"0a000000-0000-4000-8000-000000000001", 42},  // Галя
		{"0b000000-0000-4000-8000-000000000002", 112}, // Денис
		{"0c000000-0000-4000-8000-000000000003", 13},  // Вера
	} {
		t.Run(tt.tenant, func(t *testing.T) {
			if got := BucketFor(uuid.MustParse(tt.tenant)); got != tt.want {
				t.Fatalf("bucket=%d, want %d", got, tt.want)
			}
		})
	}
}

// Вариант А, п. 1: 10 000 детерминированных зрителей по 128 бакетам.
// HIST_OUT=файл — записать гистограмму (бакет;зрителей) для рисунка.
func TestBucketHistogram(t *testing.T) {
	const n = 10000
	var hist [BucketCount]int
	for i := 0; i < n; i++ {
		id := uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("plenka-viewer-%05d", i)))
		hist[BucketFor(id)]++
	}
	lo, hi, sum := math.MaxInt, 0, 0
	var sq float64
	for _, c := range hist {
		lo, hi, sum = min(lo, c), max(hi, c), sum+c
	}
	mean := float64(sum) / BucketCount
	for _, c := range hist {
		sq += (float64(c) - mean) * (float64(c) - mean)
	}
	sd := math.Sqrt(sq / BucketCount)
	shardA := 0
	for b := 0; b < 64; b++ {
		shardA += hist[b]
	}
	t.Logf("зрителей %d, бакетов %d: min=%d max=%d среднее=%.2f ст.откл.=%.2f; shard-a (0–63)=%d, shard-b (64–127)=%d",
		n, BucketCount, lo, hi, mean, sd, shardA, n-shardA)
	if out := os.Getenv("HIST_OUT"); out != "" {
		f, err := os.Create(out)
		if err != nil {
			t.Fatal(err)
		}
		for b, c := range hist {
			fmt.Fprintf(f, "%d;%d\n", b, c)
		}
		f.Close()
	}
	if lo == 0 || float64(hi) > 1.5*mean || float64(lo) < 0.5*mean {
		t.Fatalf("skewed: min=%d max=%d mean=%.1f", lo, hi, mean)
	}
}
