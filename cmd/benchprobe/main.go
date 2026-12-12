// benchprobe measures a complete, content-validated acceptance/search canary.
package main

import (
	"apexanalytic/internal/probe"
	"context"
	"encoding/json"
	"flag"
	"net/http"
	"os"
	"time"
)

func main() {
	receiver := flag.String("receiver", "http://localhost:8080", "receiver URL")
	es := flag.String("es", "http://localhost:9200", "ES URL")
	site := flag.String("site", "demo", "site")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	start := time.Now()
	err := probe.Canary(ctx, &http.Client{Timeout: 5 * time.Second}, *receiver, *es, os.Getenv("APEX_AGENT_TOKEN"), os.Getenv("ES_API_KEY"), *site)
	out := struct {
		At      time.Time
		Seconds float64
		Success bool
		Error   string
	}{At: start.UTC(), Seconds: time.Since(start).Seconds(), Success: err == nil}
	if err != nil {
		out.Error = err.Error()
	}
	if e := json.NewEncoder(os.Stdout).Encode(out); e != nil {
		os.Exit(1)
	}
	if err != nil {
		os.Exit(1)
	}
}
