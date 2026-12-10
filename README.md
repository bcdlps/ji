# ji

## Install

```bash
go get -u github.com/bcdlps/ji
```

## Example

```go
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/bcdlps/ji"
)

func setup() (debug bool, err error) {
	flag.BoolVar(&debug, "debug", false, "print debug text logs to stdout instead of writing files")
	flag.Parse()

	cfg := ji.DefaultConfig()
	if err := cfg.Validate(); err != nil {
		return false, fmt.Errorf("validate log config: %w", err)
	}

	if err := ji.Setup(cfg, slog.LevelInfo, debug); err != nil {
		return false, fmt.Errorf("setup ji: %w", err)
	}

	return debug, nil
}

func run() error {
	debug, err := setup()
	if err != nil {
		return err
	}
	defer func() {
		if relErr := ji.Release(); relErr != nil {
			fmt.Fprintf(os.Stderr, "release ji: %v\n", relErr)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ji.L().Info("service starting", "port", 2612, "debug", debug)

	if err := serve(ctx); err != nil {
		return fmt.Errorf("serve: %w", err)
	}

	ji.L().Info("service stopped")
	return nil
}

func serve(ctx context.Context) error {
	<-ctx.Done()
	ji.L().Info("shutdown signal received, stopping")
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "fatal: %v\n", err)
		os.Exit(1)
	}
}
```

- `debug` mode: CLI debug flag. When `debug=true`, debug-level text logs are written to `os.Stdout` without touching files, and `Release()` returns `nil`.

## Configuration

| Field            | Type             | `ji.DefaultConfig()` | Description                                                                         |
| ---------------- | ---------------- | -------------------- | ----------------------------------------------------------------------------------- |
| `FilePath`       | `string`         | `logs/app.log`       | Log file path (must be non-empty)                                                   |
| `BufferSize`     | `int`            | `1024`               | Async channel capacity (defaults to 1024 when `<= 0`)                               |
| `MaxSizeMB`      | `int`            | `100`                | Max file size in MiB before rotation (`0` disables size rotation)                   |
| `MaxBackups`     | `int`            | `10`                 | Max rotated backup files to keep (`0` means unlimited)                              |
| `MaxAgeDays`     | `int`            | `7`                  | Max days to retain rotated backups (`0` means unlimited)                            |
| `Compress`       | `bool`           | `true`               | Compress rotated backups with `.gz`                                                 |
| `OverflowPolicy` | `OverflowPolicy` | `ji.OverflowTimeout` | Queue-full policy: `block`, `timeout`, `drop`                                       |
| `EnqueueTimeout` | `time.Duration`  | `5ms`                | Wait duration for `timeout` policy; returns `ErrBufferFull` immediately when `<= 0` |

## License

[MIT](./LICENSE)
