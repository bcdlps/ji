package ji

import (
	"fmt"
	"log/slog"
	"os"
	"sync/atomic"
)

var (
	globalLogger atomic.Pointer[slog.Logger]
	globalWriter atomic.Pointer[asyncWriter]
)

func init() {
	globalLogger.Store(slog.Default())
}

func Setup(cfg Config, level slog.Level, debug bool) error {
	var (
		logger *slog.Logger
		writer *asyncWriter
	)

	if debug {
		handler := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
			Level: slog.LevelDebug,
		})
		logger = slog.New(handler)
	} else {
		w, err := newAsyncWriter(cfg)
		if err != nil {
			return fmt.Errorf("setup async logger: %w", err)
		}
		writer = w

		handler := slog.NewJSONHandler(writer, &slog.HandlerOptions{
			Level: level,
		})
		logger = slog.New(handler)
	}

	oldWriter := globalWriter.Swap(writer)
	globalLogger.Store(logger)

	if oldWriter != nil && oldWriter != writer {
		if closeErr := oldWriter.Close(); closeErr != nil {
			return fmt.Errorf("close previous writer: %w", closeErr)
		}
	}

	return nil
}

func L() *slog.Logger {
	if l := globalLogger.Load(); l != nil {
		return l
	}
	return slog.Default()
}

func Release() error {
	writer := globalWriter.Swap(nil)
	globalLogger.Store(slog.Default())
	if writer == nil {
		return nil
	}
	return writer.Close()
}
