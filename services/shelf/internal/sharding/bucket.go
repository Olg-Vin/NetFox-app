// Package sharding — прикладной шардинг «Полок» по зрителю (РХД-07).
//
// Зритель → логический бакет (стабильная функция) → физический шард по
// снимку топологии. Снимок загружается из каталога целиком, проверяется и
// дальше читается из памяти; обновление подменяет указатель атомарно.
package sharding

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/google/uuid"
)

// BucketCount — число логических бакетов. Меняется только миграцией данных.
const BucketCount = 128

// BucketFor — контракт хэширования, закреплён эталонным тестом:
// вход — 16 байт UUID (RFC 4122), SHA-256, первые 8 байт как беззнаковое
// big-endian, остаток от деления на 128. Не hash/maphash: у него случайное
// зерно на каждый запуск процесса.
func BucketFor(tenant uuid.UUID) int {
	d := sha256.Sum256(tenant[:])
	return int(binary.BigEndian.Uint64(d[:8]) % BucketCount)
}
