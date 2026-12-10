package ji

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestConfigValidate(t *testing.T) {
	validCfg := Config{
		FilePath:   "/tmp/app.log",
		BufferSize: 0,
		MaxSizeMB:  0,
		MaxBackups: 0,
		MaxAgeDays: 0,
		Compress:   false,
	}
	if err := validCfg.Validate(); err != nil {
		t.Fatalf("expected valid config to pass, got: %v", err)
	}

	invalidCfg := Config{
		FilePath:       "   ",
		BufferSize:     -1,
		MaxSizeMB:      -10,
		MaxBackups:     -2,
		MaxAgeDays:     -3,
		EnqueueTimeout: -1 * time.Second,
		OverflowPolicy: "invalid_policy",
	}
	err := invalidCfg.Validate()
	if err == nil {
		t.Fatal("expected validation error for invalid config, got nil")
	}

	for _, want := range []string{
		"file_path",
		"buffer_size",
		"max_size_mb",
		"max_backups",
		"max_age_days",
		"enqueue_timeout",
		"overflow_policy",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("expected validation error to mention %q, got: %v", want, err)
		}
	}
}

func TestSetupDebugAndNormal(t *testing.T) {
	if L() == nil {
		t.Fatal("expected non-nil default logger from Log()")
	}

	if err := Setup(Config{
		FilePath: filepath.Join(t.TempDir(), "debug.log"),
	}, slog.LevelInfo, true); err != nil {
		t.Fatalf("Setup debug=true failed: %v", err)
	}
	if err := Release(); err != nil {
		t.Fatalf("Release in debug mode failed: %v", err)
	}
	L().Debug("debug message")

	logPath := filepath.Join(t.TempDir(), "prod.log")
	if err := Setup(Config{
		FilePath:   logPath,
		BufferSize: 64,
	}, slog.LevelInfo, false); err != nil {
		t.Fatalf("Setup debug=false failed: %v", err)
	}

	L().Info("hello prod")
	if err := Release(); err != nil {
		t.Fatalf("Release failed: %v", err)
	}

	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read log file: %v", err)
	}
	if !strings.Contains(string(data), `"msg":"hello prod"`) {
		t.Fatalf("unexpected log content: %s", string(data))
	}
}

func TestSetupReplaceWriter(t *testing.T) {
	dir := t.TempDir()
	firstPath := filepath.Join(dir, "first.log")
	secondPath := filepath.Join(dir, "second.log")

	if err := Setup(Config{FilePath: firstPath}, slog.LevelInfo, false); err != nil {
		t.Fatalf("first Setup failed: %v", err)
	}
	L().Info("first log")

	if err := Setup(Config{FilePath: secondPath}, slog.LevelInfo, false); err != nil {
		t.Fatalf("second Setup failed: %v", err)
	}
	L().Info("second log")

	if err := Release(); err != nil {
		t.Fatalf("Release failed: %v", err)
	}

	firstData, err := os.ReadFile(firstPath)
	if err != nil {
		t.Fatalf("read first log: %v", err)
	}
	if !strings.Contains(string(firstData), `"msg":"first log"`) {
		t.Fatalf("unexpected first log content: %s", string(firstData))
	}

	secondData, err := os.ReadFile(secondPath)
	if err != nil {
		t.Fatalf("read second log: %v", err)
	}
	if !strings.Contains(string(secondData), `"msg":"second log"`) {
		t.Fatalf("unexpected second log content: %s", string(secondData))
	}
}

func TestConcurrentWriteSyncAndCloseDrain(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "drain.log")
	aw, err := newAsyncWriter(Config{
		FilePath:   logPath,
		BufferSize: 16,
	})
	if err != nil {
		t.Fatalf("newAsyncWriter failed: %v", err)
	}

	const goroutines = 8
	const perGoroutine = 100
	var wg sync.WaitGroup
	var acceptedCount int64
	var countMu sync.Mutex

	for g := range goroutines {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range perGoroutine {
				line := fmt.Appendf(nil, "g=%d-i=%d\n", id, i)
				_, wErr := aw.Write(line)
				if wErr == nil {
					countMu.Lock()
					acceptedCount++
					countMu.Unlock()
				}
			}
		}(g)
	}

	var closeWg sync.WaitGroup
	for range 3 {
		closeWg.Go(func() {
			_ = aw.Sync()
			if err := aw.Close(); err != nil {
				t.Errorf("Close returned error: %v", err)
			}
		})
	}

	wg.Wait()
	closeWg.Wait()

	if _, err := aw.Write([]byte("after close\n")); err != ErrClosed {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}

	content, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read drained log file: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(string(content), "\n"), "\n")
	if len(lines) != int(acceptedCount) {
		t.Fatalf("expected %d drained lines, got %d", acceptedCount, len(lines))
	}
}

func TestRotateBySizeAndCompress(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "service.log")

	aw, err := newAsyncWriter(Config{
		FilePath:   logPath,
		BufferSize: 64,
		MaxSizeMB:  1,
		MaxBackups: 5,
		Compress:   true,
	})
	if err != nil {
		t.Fatalf("newAsyncWriter failed: %v", err)
	}

	chunk := bytes.Repeat([]byte("A"), 255)
	line := append(chunk, '\n')
	for i := range 6 * 1024 {
		if _, err := aw.Write(line); err != nil {
			t.Fatalf("Write failed at %d: %v", i, err)
		}
	}

	if err := aw.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir failed: %v", err)
	}

	var gzFiles []string
	for _, entry := range entries {
		name := entry.Name()
		if name == "service.log" {
			continue
		}
		if strings.HasSuffix(name, ".gz") {
			gzFiles = append(gzFiles, filepath.Join(dir, name))
		} else {
			t.Fatalf("expected compressed .gz backup when Compress=true, found uncompressed: %s", name)
		}
	}

	if len(gzFiles) == 0 {
		t.Fatal("expected at least one rotated .gz backup file")
	}

	f, err := os.Open(gzFiles[0])
	if err != nil {
		t.Fatalf("open gz file: %v", err)
	}
	defer func() { _ = f.Close() }()

	gr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("gzip.NewReader failed: %v", err)
	}
	defer func() { _ = gr.Close() }()

	decompressed, err := io.ReadAll(gr)
	if err != nil {
		t.Fatalf("read gzip content: %v", err)
	}
	if len(decompressed) == 0 || !bytes.Contains(decompressed, []byte("A")) {
		t.Fatalf("unexpected decompressed content length: %d", len(decompressed))
	}
}

func TestRotateByDate(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "daily.log")

	aw, err := newAsyncWriter(Config{
		FilePath: logPath,
	})
	if err != nil {
		t.Fatalf("newAsyncWriter failed: %v", err)
	}

	if _, err := aw.Write([]byte("yesterday log\n")); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	if err := aw.Sync(); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}

	yesterday := time.Now().Add(-24 * time.Hour)
	yesterdayStr := yesterday.Format(time.DateOnly)
	aw.setCurrentDate(yesterdayStr)

	if _, err := aw.Write([]byte("today log\n")); err != nil {
		t.Fatalf("Write after date change failed: %v", err)
	}
	if err := aw.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	rotatedPath := logPath + "." + yesterdayStr
	rotatedData, err := os.ReadFile(rotatedPath)
	if err != nil {
		t.Fatalf("expected rotated file %s: %v", rotatedPath, err)
	}
	if string(rotatedData) != "yesterday log\n" {
		t.Fatalf("unexpected rotated content: %q", string(rotatedData))
	}

	currentData, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read current log file: %v", err)
	}
	if string(currentData) != "today log\n" {
		t.Fatalf("unexpected current content: %q", string(currentData))
	}
}

func TestCleanBackupsMaxBackupsAndMaxAgeDays(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "app.log")
	if err := os.WriteFile(logPath, []byte("active\n"), 0644); err != nil {
		t.Fatalf("write active log: %v", err)
	}

	now := time.Now()
	specs := []struct {
		suffix string
		age    time.Duration
	}{
		{suffix: now.Add(-10 * 24 * time.Hour).Format(time.DateOnly), age: 10 * 24 * time.Hour},
		{suffix: now.Add(-3 * 24 * time.Hour).Format(time.DateOnly), age: 3 * 24 * time.Hour},
		{suffix: now.Add(-2 * 24 * time.Hour).Format(time.DateOnly), age: 2 * 24 * time.Hour},
		{suffix: now.Add(-1 * 24 * time.Hour).Format(time.DateOnly), age: 1 * 24 * time.Hour},
	}

	for _, s := range specs {
		p := logPath + "." + s.suffix
		if err := os.WriteFile(p, []byte("old\n"), 0644); err != nil {
			t.Fatalf("write backup %s: %v", p, err)
		}
		mod := now.Add(-s.age)
		if err := os.Chtimes(p, mod, mod); err != nil {
			t.Fatalf("chtimes %s: %v", p, err)
		}
	}

	unrelatedPath := filepath.Join(dir, "app.log.notes.txt")
	if err := os.WriteFile(unrelatedPath, []byte("keep me\n"), 0644); err != nil {
		t.Fatalf("write unrelated file: %v", err)
	}

	aw := &asyncWriter{
		filePath:   logPath,
		maxBackups: 2,
		maxAge:     7 * 24 * time.Hour,
	}

	if err := aw.cleanBackups(now); err != nil {
		t.Fatalf("cleanBackups failed: %v", err)
	}

	expiredPath := logPath + "." + specs[0].suffix
	if _, err := os.Stat(expiredPath); !os.IsNotExist(err) {
		t.Fatalf("expected expired backup %s to be removed", expiredPath)
	}

	excessPath := logPath + "." + specs[1].suffix
	if _, err := os.Stat(excessPath); !os.IsNotExist(err) {
		t.Fatalf("expected excess backup %s to be removed", excessPath)
	}

	for _, s := range specs[2:] {
		keptPath := logPath + "." + s.suffix
		if _, err := os.Stat(keptPath); err != nil {
			t.Fatalf("expected recent backup %s to remain: %v", keptPath, err)
		}
	}

	if _, err := os.Stat(unrelatedPath); err != nil {
		t.Fatalf("expected unrelated file to remain: %v", err)
	}
}

func TestOverflowDropAndTimeout(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "overflow.log")

	aw, err := newAsyncWriter(Config{
		FilePath:       logPath,
		BufferSize:     1,
		OverflowPolicy: OverflowDrop,
	})
	if err != nil {
		t.Fatalf("newAsyncWriter failed: %v", err)
	}
	defer func() { _ = aw.Close() }()

	fullWriter := &asyncWriter{
		ch:             make(chan writeRequest, 1),
		stopCh:         make(chan struct{}),
		overflowPolicy: OverflowDrop,
	}
	fullWriter.ch <- writeRequest{data: []byte("occupy\n")}

	_, err = fullWriter.Write([]byte("dropped\n"))
	if !errors.Is(err, ErrBufferFull) {
		t.Fatalf("expected ErrBufferFull on OverflowDrop, got %v", err)
	}
	if fullWriter.DroppedCount() != 1 {
		t.Fatalf("expected DroppedCount=1, got %d", fullWriter.DroppedCount())
	}

	timeoutWriter := &asyncWriter{
		ch:             fullWriter.ch,
		stopCh:         make(chan struct{}),
		overflowPolicy: OverflowTimeout,
		enqueueTimeout: 10 * time.Millisecond,
	}
	start := time.Now()
	_, err = timeoutWriter.Write([]byte("timed out\n"))
	elapsed := time.Since(start)
	if !errors.Is(err, ErrBufferFull) {
		t.Fatalf("expected ErrBufferFull on OverflowTimeout, got %v", err)
	}
	if elapsed < 8*time.Millisecond {
		t.Fatalf("expected to wait around timeout, elapsed=%s", elapsed)
	}
	if timeoutWriter.DroppedCount() != 1 {
		t.Fatalf("expected DroppedCount=1, got %d", timeoutWriter.DroppedCount())
	}
}
