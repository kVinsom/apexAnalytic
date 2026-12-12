package ingest

import (
	"testing"
)

func FuzzBoundedTransport(f *testing.F) {
	f.Add([]byte(`{"schema_version":99,"site_id":"demo"}`), false)
	f.Add([]byte{31, 139, 8}, true)
	f.Fuzz(func(t *testing.T, b []byte, gzip bool) {
		if len(b) > 2<<20 {
			return
		}
		p := &pub{}
		encoding := ""
		if gzip {
			encoding = "gzip"
		}
		code := request(handler(p), b, token, encoding)
		if code == 204 && p.calls == 0 {
			t.Fatal("acknowledgement without disposition")
		}
	})
}
