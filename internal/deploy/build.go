package deploy

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"time"
)

type BuildManifest struct {
	Image, ImageID, SourceDigest string
	Schema                       int
	Built                        time.Time
}

func Build(ctx context.Context, image, output string) (BuildManifest, error) {
	var manifest BuildManifest
	digest, err := SourceDigest()
	if err != nil {
		return manifest, err
	}
	if _, err = docker(ctx, nil, "build", "--build-arg", "SOURCE_DIGEST="+digest, "-f", "deploy/Dockerfile", "-t", image, "."); err != nil {
		return manifest, err
	}
	id, err := docker(ctx, nil, "image", "inspect", "--format", "{{.Id}}", image)
	if err != nil {
		return manifest, err
	}
	manifest = BuildManifest{Image: image, ImageID: id, SourceDigest: digest, Schema: 1, Built: time.Now().UTC()}
	if output != "" {
		if err = os.MkdirAll(filepath.Dir(output), 0700); err != nil {
			return manifest, err
		}
		b, _ := json.MarshalIndent(manifest, "", "  ")
		if err = write(output, append(b, '\n')); err != nil {
			return manifest, err
		}
	}
	return manifest, nil
}
