package main

import (
	"apexanalytic/internal/app"
	"log/slog"
	"os"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	if err := app.Run("receiver"); err != nil {
		slog.Error("receiver stopped", "error", err)
		os.Exit(1)
	}
}
