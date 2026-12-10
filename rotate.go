package ji

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const gzipExt = ".gz"

func (aw *asyncWriter) shouldRotate(now time.Time, payloadLen int) (dateChanged bool, needRotate bool) {
	nowDate := now.Format(time.DateOnly)
	curDate := aw.getCurrentDate()
	dateChanged = nowDate != curDate

	if dateChanged && aw.curSize == 0 {
		aw.setCurrentDate(nowDate)
		dateChanged = false
	}

	sizeExceeded := false
	if aw.maxSize > 0 && aw.curSize > 0 {
		if aw.curSize >= aw.maxSize || int64(payloadLen) > aw.maxSize-aw.curSize {
			sizeExceeded = true
		}
	}

	return dateChanged, dateChanged || sizeExceeded
}

func (aw *asyncWriter) writeData(data []byte, now time.Time) error {
	dateChanged, needRotate := aw.shouldRotate(now, len(data))

	var rotateErr error
	if needRotate {
		if err := aw.rotate(now, dateChanged); err != nil {
			rotateErr = fmt.Errorf("rotate log: %w", err)
		}
	}

	if aw.file != nil {
		if writeErr := aw.writeAll(data, now); writeErr != nil {
			if rotateErr != nil {
				return errors.Join(rotateErr, writeErr)
			}
			return writeErr
		}
	}

	return rotateErr
}

func (aw *asyncWriter) reopenWithErr(now time.Time, cause error) error {
	if reopenErr := aw.openFile(now); reopenErr != nil {
		return errors.Join(cause, fmt.Errorf("reopen log file: %w", reopenErr))
	}
	return cause
}

func (aw *asyncWriter) rotate(now time.Time, dateChanged bool) error {
	oldDate := aw.getCurrentDate()

	if aw.file != nil {
		err := aw.file.Close()
		aw.file = nil
		if err != nil {
			return aw.reopenWithErr(now, fmt.Errorf("close current log file: %w", err))
		}
	}

	backupPath, err := aw.backupName(oldDate, dateChanged, now)
	if err != nil {
		return aw.reopenWithErr(now, fmt.Errorf("build backup name: %w", err))
	}

	if err := os.Rename(aw.filePath, backupPath); err != nil {
		return aw.reopenWithErr(now, fmt.Errorf("rename log file to %s: %w", backupPath, err))
	}

	if err := aw.openFile(now); err != nil {
		return fmt.Errorf("open new log file: %w", err)
	}

	aw.setCurrentDate(now.Format(time.DateOnly))

	if aw.compress {
		if err := compressFile(backupPath); err != nil {
			aw.setError(fmt.Errorf("compress backup %s: %w", backupPath, err))
		}
	}

	if err := aw.cleanBackups(now); err != nil {
		aw.setError(fmt.Errorf("clean backups: %w", err))
	}

	return nil
}

func (aw *asyncWriter) backupName(oldDate string, dateChanged bool, now time.Time) (string, error) {
	var suffix string
	if dateChanged {
		suffix = oldDate
	} else {
		suffix = now.Format(timestampLayout)
	}

	baseName := aw.filePath + "." + suffix
	for i := 0; ; i++ {
		candidate := baseName
		if i > 0 {
			candidate = fmt.Sprintf("%s.%d", baseName, i)
		}

		gzCandidate := candidate + gzipExt

		_, err := os.Lstat(candidate)
		_, gzErr := os.Lstat(gzCandidate)

		if errors.Is(err, os.ErrNotExist) && errors.Is(gzErr, os.ErrNotExist) {
			return candidate, nil
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("check backup path %s: %w", candidate, err)
		}
		if gzErr != nil && !errors.Is(gzErr, os.ErrNotExist) {
			return "", fmt.Errorf("check compressed backup path %s: %w", gzCandidate, gzErr)
		}
	}
}

func compressFile(srcPath string) error {
	srcFile, err := os.Open(srcPath)
	if err != nil {
		return fmt.Errorf("open source file: %w", err)
	}
	defer func() {
		_ = srcFile.Close()
	}()

	dstPath := srcPath + gzipExt
	dstFile, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return fmt.Errorf("create gz file: %w", err)
	}

	gw := gzip.NewWriter(dstFile)
	if _, err := io.Copy(gw, srcFile); err != nil {
		_ = gw.Close()
		_ = dstFile.Close()
		_ = os.Remove(dstPath)
		return fmt.Errorf("write gzip stream: %w", err)
	}

	if err := gw.Close(); err != nil {
		_ = dstFile.Close()
		_ = os.Remove(dstPath)
		return fmt.Errorf("close gzip writer: %w", err)
	}

	if err := dstFile.Close(); err != nil {
		_ = os.Remove(dstPath)
		return fmt.Errorf("close gz file: %w", err)
	}

	_ = srcFile.Close()
	if err := os.Remove(srcPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove uncompressed backup: %w", err)
	}

	return nil
}

func (aw *asyncWriter) cleanBackups(now time.Time) error {
	if aw.maxBackups <= 0 && aw.maxAge <= 0 {
		return nil
	}

	dir := filepath.Dir(aw.filePath)
	base := filepath.Base(aw.filePath)
	prefix := base + "."

	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read log dir %s: %w", dir, err)
	}

	type backup struct {
		name    string
		path    string
		modTime time.Time
	}

	var backups []backup
	var errs []error

	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, prefix) || !entry.Type().IsRegular() {
			continue
		}

		suffix := strings.TrimPrefix(name, prefix)
		if !isBackupSuffix(suffix) {
			continue
		}

		info, err := entry.Info()
		if err != nil {
			errs = append(errs, fmt.Errorf("stat backup %s: %w", name, err))
			continue
		}

		backups = append(backups, backup{
			name:    name,
			path:    filepath.Join(dir, name),
			modTime: info.ModTime(),
		})
	}

	sort.Slice(backups, func(i, j int) bool {
		if backups[i].modTime.Equal(backups[j].modTime) {
			return backups[i].name > backups[j].name
		}
		return backups[i].modTime.After(backups[j].modTime)
	})

	removed := make(map[string]bool)

	if aw.maxAge > 0 {
		cutoff := now.Add(-aw.maxAge)
		for _, item := range backups {
			if item.modTime.Before(cutoff) {
				if err := os.Remove(item.path); err != nil && !errors.Is(err, os.ErrNotExist) {
					errs = append(errs, fmt.Errorf("remove expired backup %s: %w", item.path, err))
				} else {
					removed[item.path] = true
				}
			}
		}
	}

	if aw.maxBackups > 0 && len(backups) > aw.maxBackups {
		for _, item := range backups[aw.maxBackups:] {
			if removed[item.path] {
				continue
			}
			if err := os.Remove(item.path); err != nil && !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, fmt.Errorf("remove excess backup %s: %w", item.path, err))
			}
		}
	}

	return errors.Join(errs...)
}

func isBackupSuffix(suffix string) bool {
	trimmed := strings.TrimSuffix(suffix, gzipExt)
	if trimmed == "" {
		return false
	}
	return matchesLayoutOrSeq(trimmed, time.DateOnly) || matchesLayoutOrSeq(trimmed, timestampLayout)
}

func matchesLayoutOrSeq(name, layout string) bool {
	if _, err := time.Parse(layout, name); err == nil {
		return true
	}

	last := strings.LastIndex(name, ".")
	if last <= 0 {
		return false
	}

	prefix := name[:last]
	if _, err := time.Parse(layout, prefix); err != nil {
		return false
	}

	return isPositiveNumber(name[last+1:])
}

func isPositiveNumber(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}
