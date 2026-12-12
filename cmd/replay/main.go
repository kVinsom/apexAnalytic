package main

import (
	"apexanalytic/internal/config"
	"apexanalytic/internal/kafka"
	"apexanalytic/internal/replay"
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	input := flag.String("input", "", "reviewed bounded DLQ manifest")
	limit := flag.Int("limit", 100, "maximum records, <=1000")
	interval := flag.Duration("interval", 100*time.Millisecond, "publication interval, >=10ms")
	apply := flag.Bool("apply", false, "publish; default validates only")
	operation := flag.String("operation", "", "stable incident operation ID")
	ledger := flag.String("ledger", "", "persistent operation ledger path")
	flag.Parse()
	entries, err := replay.Load(*input, *limit, time.Now())
	if err != nil {
		return err
	}
	if !*apply {
		fmt.Printf("validated %d records; no publication\n", len(entries))
		return nil
	}
	c, err := config.Load("replay")
	if err != nil {
		return err
	}
	cl, err := kafka.New(c, false)
	if err != nil {
		return err
	}
	defer cl.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	n, err := replay.Apply(ctx, kafka.Publisher{Client: cl}, entries, replay.Options{Operation: *operation, Ledger: *ledger, Topic: c.Topic, Critical: c.Critical, Interval: *interval})
	fmt.Printf("accounted %d of %d selected identities\n", n, len(entries))
	return err
}
