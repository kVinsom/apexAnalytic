package benchmarks

import (
	"apexanalytic/internal/benchfixture"
	"apexanalytic/internal/event"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
)

// BEN-01: each invocation parses one immutable prevalidated event.
func BenchmarkBEN01Parse(b *testing.B) {
	for _, kind := range []string{"access", "application", "frontend", "infrastructure", "security", "audit"} {
		for _, size := range []int{64, 1024, 4096, 32768} {
			b.Run(fmt.Sprintf("%s/bytes=%d", kind, size), func(b *testing.B) {
				e := benchfixture.Event(kind, size, 8)
				raw := benchfixture.JSON(b, e)
				want := benchfixture.Envelope(b, e)
				b.ReportAllocs()
				b.SetBytes(int64(len(raw)))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					got, err := event.Parse(raw)
					if err != nil || got.Message != e.Message || got.Event.ID != e.Event.ID {
						b.Fatal("parse witness", err)
					}
				}
				b.StopTimer()
				if event.Wrap(e, benchfixture.Now).Fingerprint != want.Fingerprint {
					b.Fatal("input mutated")
				}
			})
		}
	}
	for _, variant := range []string{"unicode", "deep", "near64KiB", "canonical-expansion", "parallel"} {
		b.Run(variant, func(b *testing.B) {
			e := benchfixture.Event("application", 4096, 8)
			switch variant {
			case "unicode":
				e.Message = strings.Repeat("世界", 600)
			case "deep":
				e.Attributes = map[string]any{"a": []any{map[string]any{"b": []any{map[string]any{"c": "value"}}}}}
			case "canonical-expansion":
				e.Message = strings.Repeat("<", 32768)
			}
			raw := benchfixture.JSON(b, e)
			if variant == "canonical-expansion" {
				raw = bytes.ReplaceAll(raw, []byte(`\u003c`), []byte("<"))
			}
			if variant == "near64KiB" {
				raw = append(raw, bytes.Repeat([]byte(" "), event.MaxBytes-len(raw))...)
			}
			parsed, err := event.Parse(raw)
			if err != nil {
				b.Fatal(err)
			}
			if err := event.Wrap(parsed, benchfixture.Now).Validate(); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			b.ResetTimer()
			if variant == "parallel" {
				var failed atomic.Bool
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						got, err := event.Parse(raw)
						if err != nil || got.Message != e.Message {
							failed.Store(true)
						}
					}
				})
				if failed.Load() {
					b.Fatal("parallel parse failed")
				}
			} else {
				for i := 0; i < b.N; i++ {
					if _, err := event.Parse(raw); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func BenchmarkBEN02ParseInvalid(b *testing.B) {
	base := benchfixture.JSON(b, benchfixture.Event("application", 64, 0))
	for _, tc := range []struct {
		name, reason string
		raw          []byte
	}{
		{"early", "invalid_json", []byte("{")}, {"late", "invalid_json", base[:len(base)-1]},
		{"duplicate", "duplicate_field", []byte(`{"a":{"x":1,"x":2}}`)},
		{"number", "invalid_number", bytes.Replace(base, []byte(`"schema_version":1`), []byte(`"schema_version":1.5`), 1)},
		{"utf8", "invalid_utf8", append(bytes.Clone(base), 255)},
		{"secret", "sensitive_field", append([]byte(`{"attributes":{"secret":"sentinel"},`), base[1:]...)},
		{"version", "unsupported_schema", bytes.Replace(base, []byte(`"schema_version":1`), []byte(`"schema_version":2`), 1)},
		{"depth", "excessive_depth", []byte(`{"x":[[[[[[[[[0]]]]]]]]]}`)},
		{"bytes", "event_too_large", bytes.Repeat([]byte(" "), event.MaxBytes+1)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			if _, err := event.Parse(tc.raw); err == nil || err.Error() != tc.reason {
				b.Fatalf("want %s, got %v", tc.reason, err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(tc.raw)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := event.Parse(tc.raw); err == nil || err.Error() != tc.reason {
					b.Fatal("wrong rejection", err)
				}
			}
		})
	}
	b.Run("fields", func(b *testing.B) {
		raw := benchfixture.JSON(b, benchfixture.Event("application", 64, 112))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := event.Parse(raw); err == nil || err.Error() != "excessive_fields" {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkBEN03Hash(b *testing.B) {
	for _, size := range []int{64, 1024, 4096, 65536} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			raw := bytes.Repeat([]byte("x"), size)
			sum := sha256.Sum256(raw)
			want := hex.EncodeToString(sum[:])
			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if event.Hash(raw) != want {
					b.Fatal("hash mismatch")
				}
			}
		})
	}
}
func BenchmarkBEN03Wrap(b *testing.B) {
	for _, fields := range []int{0, 8, 32, 110} {
		b.Run(fmt.Sprint(fields), func(b *testing.B) {
			e := benchfixture.Event("application", 1024, fields)
			want := benchfixture.Envelope(b, e)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got := event.Wrap(e, benchfixture.Now)
				if got.ID != want.ID || got.Fingerprint != want.Fingerprint || got.Index != want.Index {
					b.Fatal("wrap witness mismatch")
				}
			}
		})
	}
}
func BenchmarkBEN04Envelope(b *testing.B) {
	for _, mode := range []string{"small", "large", "attributes", "tampered", "pipeline"} {
		b.Run(mode, func(b *testing.B) {
			size, attrs := 64, 0
			if mode == "large" {
				size = 32768
			}
			if mode == "attributes" {
				attrs = 110
			}
			e := benchfixture.Event("application", size, attrs)
			env := benchfixture.Envelope(b, e)
			raw := benchfixture.JSON(b, e)
			if mode == "tampered" {
				env.Event.Message = "changed"
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got := env
				if mode == "pipeline" {
					p, err := event.Parse(raw)
					if err != nil {
						b.Fatal(err)
					}
					got = event.Wrap(p, benchfixture.Now)
				}
				err := got.Validate()
				if (err != nil) != (mode == "tampered") {
					b.Fatal("validation result", err)
				}
			}
		})
	}
}
