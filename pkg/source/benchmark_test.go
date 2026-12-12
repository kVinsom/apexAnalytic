package source

import (
	"apexanalytic/internal/benchfixture"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
)

func BenchmarkBEN05Clean(b *testing.B) {
	for _, mode := range []string{"plain", "sparse", "dense", "nested"} {
		for _, size := range []int{64, 32768} {
			b.Run(fmt.Sprintf("%s/%d", mode, size), func(b *testing.B) {
				text := strings.Repeat("ordinary ", size/9)
				if mode == "sparse" {
					text += " password=sentinel"
				}
				if mode == "dense" {
					text = strings.Repeat("Bearer sentinel ", size/16)
				}
				var input any = text
				if mode == "nested" {
					input = map[string]any{"safe": text, "nested": []any{map[string]any{"ToKeN": "sentinel", "allowed": "keep"}}}
				}
				before := benchfixture.JSON(b, input)
				out := benchfixture.JSON(b, clean(input))
				if bytes.Contains(out, []byte("sentinel")) || !bytes.Equal(before, benchfixture.JSON(b, input)) {
					b.Fatal("redaction or immutability failure")
				}
				b.ReportAllocs()
				b.SetBytes(int64(len(before)))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					_ = clean(input)
				}
				b.StopTimer()
				if !bytes.Equal(before, benchfixture.JSON(b, input)) {
					b.Fatal("input mutated")
				}
			})
		}
	}
	b.Run("typed-attributes", func(b *testing.B) {
		input := map[string]any{
			"typed_map":   map[string]string{"note": "Bearer sentinel"},
			"typed_slice": []string{"token=sentinel"},
		}
		before := benchfixture.JSON(b, input)
		out, err := cleanAttributes(input)
		if err != nil || bytes.Contains(benchfixture.JSON(b, out), []byte("sentinel")) {
			b.Fatal("typed redaction witness", err)
		}
		b.SetBytes(int64(len(before)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := cleanAttributes(input); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkBEN06Normalize(b *testing.B) {
	for _, tc := range []struct {
		name, kind, raw string
		offset          int64
		wantID          string
	}{
		{"access-query", "access", `{"timestamp":"2026-11-17T12:00:00Z","event_id":"access-1","status":200,"method":"GET","path":"/page?token=sentinel","duration_seconds":"0.001"}`, 0, "access-1"},
		{"journal-short", "journald", `{"__CURSOR":"cursor-1","__REALTIME_TIMESTAMP":"1794916800000000","MESSAGE":"世界"}`, 0, "cursor-1"},
		{"journal-long", "journald", fmt.Sprintf(`{"__CURSOR":%q,"__REALTIME_TIMESTAMP":"1794916800000000","MESSAGE":"message"}`, strings.Repeat("c", 256)), 0, ""},
		{"docker-0", "docker", `{"log":"世界\n","stream":"stdout","time":"2026-11-17T12:00:00Z"}`, 0, ""},
		{"docker-4096", "docker", `{"log":"世界\n","stream":"stdout","time":"2026-11-17T12:00:00Z"}`, 4096, ""},
	} {
		b.Run(tc.name, func(b *testing.B) {
			raw := []byte(tc.raw)
			want := tc.wantID
			if tc.kind == "docker" {
				h := sha256.Sum256([]byte(fmt.Sprintf("original-file\x00%d", tc.offset)))
				want = hex.EncodeToString(h[:])
			}
			if tc.name == "journal-long" {
				h := sha256.Sum256([]byte(strings.Repeat("c", 256)))
				want = hex.EncodeToString(h[:])
			}
			in, err := Normalize(tc.kind, raw, "original-file", tc.offset)
			if err != nil || in.ID != want {
				b.Fatal("normalization identity", err)
			}
			if tc.kind == "access" && (strings.Contains(in.Message, "sentinel") || in.Attributes["duration_ns"] != int64(1000000)) {
				b.Fatal("query redaction or duration units")
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				in, err := Normalize(tc.kind, raw, "original-file", tc.offset)
				if err != nil || in.ID != want {
					b.Fatal(err)
				}
			}
		})
	}
}
