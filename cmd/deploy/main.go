package main

import (
	"apexanalytic/internal/deploy"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"
)

func main() {
	image := flag.String("image", "apexanalytic:dev", "existing image; resolved to immutable content ID")
	build := flag.Bool("build", false, "build and label source before rollout")
	buildOnly := flag.Bool("build-only", false, "stage image and manifest without deploying")
	sourceDigest := flag.Bool("source-digest", false, "print the current build input digest")
	manifest := flag.String("manifest", "artifacts/release-manifest.json", "build manifest output")
	rollback := flag.Bool("rollback", false, "route to previous manifest")
	workers := flag.Bool("workers", false, "progressively update normal/audit workers; restore on canary failure")
	es := flag.String("es", "http://localhost:9200", "ES canary endpoint")
	site := flag.String("site", "demo", "canary site")
	flag.Parse()
	if *sourceDigest {
		digest, err := deploy.SourceDigest()
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Println(digest)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	if *build || *buildOnly {
		result, err := deploy.Build(ctx, *image, *manifest)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if *buildOnly {
			_ = json.NewEncoder(os.Stdout).Encode(result)
			return
		}
	}
	opts := deploy.Options{Image: *image, ES: *es, Site: *site, Token: os.Getenv("APEX_AGENT_TOKEN"), Rollback: *rollback}
	if *workers {
		result, err := deploy.Workers(ctx, opts)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		_ = json.NewEncoder(os.Stdout).Encode(result)
		return
	}
	state, err := deploy.Rollout(ctx, opts)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = json.NewEncoder(os.Stdout).Encode(state)
}
