package main

import (
	"apexanalytic/pkg/source"
	"bufio"
	"flag"
	"fmt"
	"os"
)

func main() {
	kind := flag.String("source", "access", "access, journald or docker")
	site := flag.String("site", "", "trusted source site")
	service := flag.String("service", "", "service identity")
	host := flag.String("host", "", "host identity")
	dataset := flag.String("dataset", "", "dataset")
	output := flag.String("out", "", "durable NDJSON destination")
	fileID := flag.String("file-id", "", "original Docker file identity")
	offset := flag.Int64("offset", 0, "original byte offset")
	flag.Parse()
	if err := run(*kind, *site, *service, *host, *dataset, *output, *fileID, *offset); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run(kind, site, service, host, dataset, output, fileID string, offset int64) error {
	l, err := source.Open(output, site, service, host, dataset)
	if err != nil {
		return err
	}
	defer l.Close()
	s := bufio.NewScanner(os.Stdin)
	s.Buffer(make([]byte, 4096), 65536)
	// Keep framing bytes in the cursor even though ScanLines strips CR/LF.
	var consumed int
	s.Split(func(data []byte, atEOF bool) (int, []byte, error) {
		advance, token, err := bufio.ScanLines(data, atEOF)
		if token != nil {
			consumed = advance
		}
		return advance, token, err
	})
	for s.Scan() {
		in, err := source.Normalize(kind, s.Bytes(), fileID, offset)
		if err != nil {
			return err
		}
		if _, err = l.Write(in); err != nil {
			return err
		}
		offset += int64(consumed)
	}
	return s.Err()
}
