package ji

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrClosed     = errors.New("async writer is closed")
	ErrNoFile     = errors.New("no available log file")
	ErrBufferFull = errors.New("async writer buffer is full")
)

type OverflowPolicy string

const (
	OverflowBlock   OverflowPolicy = "block"
	OverflowTimeout OverflowPolicy = "timeout"
	OverflowDrop    OverflowPolicy = "drop"
)

const (
	timestampLayout   = "20060102-150405.000000000"
	defaultBufferSize = 1024
)

type writeRequest struct {
	data []byte
	sync chan error
}

type Config struct {
	FilePath       string         `json:"file_path" yaml:"file_path"`
	BufferSize     int            `json:"buffer_size" yaml:"buffer_size"`
	MaxSizeMB      int            `json:"max_size_mb" yaml:"max_size_mb"`
	MaxBackups     int            `json:"max_backups" yaml:"max_backups"`
	MaxAgeDays     int            `json:"max_age_days" yaml:"max_age_days"`
	Compress       bool           `json:"compress" yaml:"compress"`
	OverflowPolicy OverflowPolicy `json:"overflow_policy" yaml:"overflow_policy"`
	EnqueueTimeout time.Duration  `json:"enqueue_timeout" yaml:"enqueue_timeout"`
}

func (c Config) Validate() error {
	var errs []error

	if strings.TrimSpace(c.FilePath) == "" {
		errs = append(errs, errors.New("file_path must not be empty"))
	}
	if c.BufferSize < 0 {
		errs = append(errs, fmt.Errorf("buffer_size must be greater than or equal to 0, got %d", c.BufferSize))
	}
	if c.MaxSizeMB < 0 {
		errs = append(errs, fmt.Errorf("max_size_mb must be greater than or equal to 0, got %d", c.MaxSizeMB))
	}
	if c.MaxBackups < 0 {
		errs = append(errs, fmt.Errorf("max_backups must be greater than or equal to 0, got %d", c.MaxBackups))
	}
	if c.MaxAgeDays < 0 {
		errs = append(errs, fmt.Errorf("max_age_days must be greater than or equal to 0, got %d", c.MaxAgeDays))
	}
	if c.EnqueueTimeout < 0 {
		errs = append(errs, fmt.Errorf("enqueue_timeout must be greater than or equal to 0, got %s", c.EnqueueTimeout))
	}

	switch c.OverflowPolicy {
	case "", OverflowBlock, OverflowTimeout, OverflowDrop:
	default:
		errs = append(errs, fmt.Errorf("invalid overflow_policy %q", c.OverflowPolicy))
	}

	return errors.Join(errs...)
}

func DefaultConfig() Config {
	return Config{
		FilePath:       filepath.Join("logs", "app.log"),
		BufferSize:     defaultBufferSize,
		MaxSizeMB:      100,
		MaxBackups:     10,
		MaxAgeDays:     7,
		Compress:       true,
		OverflowPolicy: OverflowTimeout,
		EnqueueTimeout: 5 * time.Millisecond,
	}
}

type asyncWriter struct {
	mu        sync.RWMutex
	errMu     sync.Mutex
	closeOnce sync.Once

	ch     chan writeRequest
	stopCh chan struct{}
	done   chan struct{}

	filePath       string
	maxSize        int64
	maxBackups     int
	maxAge         time.Duration
	compress       bool
	overflowPolicy OverflowPolicy
	enqueueTimeout time.Duration

	file         *os.File
	curSize      int64
	currentDate  string
	closed       bool
	lastErr      error
	droppedCount atomic.Uint64
}

func newAsyncWriter(cfg Config) (*asyncWriter, error) {
	absPath, err := filepath.Abs(cfg.FilePath)
	if err != nil {
		return nil, fmt.Errorf("resolve log path: %w", err)
	}

	if err := os.MkdirAll(filepath.Dir(absPath), 0755); err != nil {
		return nil, fmt.Errorf("create log dir: %w", err)
	}

	bufSize := cfg.BufferSize
	if bufSize <= 0 {
		bufSize = defaultBufferSize
	}

	var maxAge time.Duration
	if cfg.MaxAgeDays > 0 {
		maxAge = time.Duration(cfg.MaxAgeDays) * 24 * time.Hour
	}

	policy := cfg.OverflowPolicy
	if policy == "" {
		policy = OverflowBlock
	}

	aw := &asyncWriter{
		filePath:       absPath,
		ch:             make(chan writeRequest, bufSize),
		stopCh:         make(chan struct{}),
		done:           make(chan struct{}),
		maxSize:        int64(cfg.MaxSizeMB) * 1024 * 1024,
		maxBackups:     cfg.MaxBackups,
		maxAge:         maxAge,
		compress:       cfg.Compress,
		overflowPolicy: policy,
		enqueueTimeout: cfg.EnqueueTimeout,
	}

	if err := aw.openFile(time.Now()); err != nil {
		close(aw.stopCh)
		close(aw.done)
		return nil, fmt.Errorf("open log file: %w", err)
	}

	go aw.worker()

	return aw, nil
}

func (aw *asyncWriter) openFile(now time.Time) error {
	file, err := os.OpenFile(
		aw.filePath,
		os.O_CREATE|os.O_WRONLY|os.O_APPEND,
		0644,
	)
	if err != nil {
		return fmt.Errorf("open file %s: %w", aw.filePath, err)
	}

	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return fmt.Errorf("stat file %s: %w", aw.filePath, err)
	}

	date := now.Format(time.DateOnly)
	if info.Size() > 0 {
		date = info.ModTime().Format(time.DateOnly)
	}

	aw.file = file
	aw.curSize = info.Size()
	aw.setCurrentDate(date)

	return nil
}

func (aw *asyncWriter) setCurrentDate(date string) {
	aw.mu.Lock()
	aw.currentDate = date
	aw.mu.Unlock()
}

func (aw *asyncWriter) getCurrentDate() string {
	aw.mu.RLock()
	defer aw.mu.RUnlock()
	return aw.currentDate
}

func (aw *asyncWriter) isClosed() bool {
	aw.mu.RLock()
	defer aw.mu.RUnlock()
	return aw.closed
}

func (aw *asyncWriter) DroppedCount() uint64 {
	return aw.droppedCount.Load()
}

func (aw *asyncWriter) enqueue(req writeRequest) error {
	switch aw.overflowPolicy {
	case OverflowDrop:
		select {
		case <-aw.stopCh:
			return ErrClosed
		case aw.ch <- req:
			return nil
		default:
			if req.data != nil {
				aw.droppedCount.Add(1)
			}
			return ErrBufferFull
		}

	case OverflowTimeout:
		if aw.enqueueTimeout <= 0 {
			select {
			case <-aw.stopCh:
				return ErrClosed
			case aw.ch <- req:
				return nil
			default:
				if req.data != nil {
					aw.droppedCount.Add(1)
				}
				return ErrBufferFull
			}
		}

		timer := time.NewTimer(aw.enqueueTimeout)
		defer timer.Stop()

		select {
		case <-aw.stopCh:
			return ErrClosed
		case aw.ch <- req:
			return nil
		case <-timer.C:
			if req.data != nil {
				aw.droppedCount.Add(1)
			}
			return ErrBufferFull
		}

	default: // OverflowBlock
		select {
		case <-aw.stopCh:
			return ErrClosed
		case aw.ch <- req:
			return nil
		}
	}
}

func (aw *asyncWriter) Write(p []byte) (int, error) {
	if aw.isClosed() {
		return 0, ErrClosed
	}

	if len(p) == 0 {
		return 0, nil
	}

	buf := make([]byte, len(p))
	copy(buf, p)

	if err := aw.enqueue(writeRequest{data: buf}); err != nil {
		return 0, err
	}

	return len(p), nil
}

func (aw *asyncWriter) Sync() error {
	if aw.isClosed() {
		return ErrClosed
	}

	result := make(chan error, 1)

	select {
	case <-aw.stopCh:
		return ErrClosed
	case aw.ch <- writeRequest{sync: result}:
	}

	select {
	case err := <-result:
		return err
	case <-aw.done:
		return aw.Err()
	}
}

func (aw *asyncWriter) setError(err error) {
	if err == nil {
		return
	}

	aw.errMu.Lock()
	defer aw.errMu.Unlock()
	aw.lastErr = err
}

func (aw *asyncWriter) Err() error {
	aw.errMu.Lock()
	defer aw.errMu.Unlock()
	return aw.lastErr
}

func (aw *asyncWriter) writeAll(data []byte, now time.Time) error {
	if aw.file == nil {
		if err := aw.openFile(now); err != nil {
			return fmt.Errorf("%w: %w", ErrNoFile, err)
		}
	}

	for len(data) > 0 {
		n, err := aw.file.Write(data)
		if n > 0 {
			aw.curSize += int64(n)
			data = data[n:]
		}

		if err != nil {
			return fmt.Errorf("write file: %w", err)
		}

		if n == 0 {
			return io.ErrShortWrite
		}
	}

	return nil
}

func (aw *asyncWriter) handleRequest(req writeRequest) {
	if req.sync != nil {
		var err error
		if aw.file == nil {
			err = ErrNoFile
		} else if syncErr := aw.file.Sync(); syncErr != nil {
			err = fmt.Errorf("sync file: %w", syncErr)
		}

		if err != nil {
			aw.setError(err)
		}

		req.sync <- err
		return
	}

	if req.data != nil {
		if err := aw.writeData(req.data, time.Now()); err != nil {
			aw.setError(fmt.Errorf("write log: %w", err))
		}
	}
}

func (aw *asyncWriter) drainChannel() {
	for {
		select {
		case req := <-aw.ch:
			aw.handleRequest(req)
		default:
			return
		}
	}
}

func (aw *asyncWriter) worker() {
	defer close(aw.done)

	for {
		select {
		case <-aw.stopCh:
			aw.drainChannel()
			if aw.file != nil {
				if err := aw.file.Sync(); err != nil {
					aw.setError(fmt.Errorf("sync on close: %w", err))
				}
				if err := aw.file.Close(); err != nil {
					aw.setError(fmt.Errorf("close log file: %w", err))
				}
				aw.file = nil
			}
			return
		case req := <-aw.ch:
			aw.handleRequest(req)
		}
	}
}

func (aw *asyncWriter) Close() error {
	aw.closeOnce.Do(func() {
		aw.mu.Lock()
		aw.closed = true
		aw.mu.Unlock()
		close(aw.stopCh)
	})

	<-aw.done
	return aw.Err()
}
