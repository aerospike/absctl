// Copyright 2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	// issuesFileTimeLayout is the start time of a run in the default issues file
	// name: UTC, without separators a file system may refuse.
	issuesFileTimeLayout = "20060102T150405Z"
	// issuesFileExt ends the default issues file name: the file holds one JSON
	// object per line.
	issuesFileExt = ".jsonl"
	// issuesFilePerm keeps the issues file, which names the storage layout of the
	// backup, readable by its owner only.
	issuesFilePerm = 0o600
	// writeCheckPattern names the file probing that the issues file directory
	// can be written to.
	writeCheckPattern = ".absctl-write-check-*"
	// issuesBufferSize batches the issues into fewer writes. The validator writes
	// every issue on its own, and a badly broken backup yields an issue per segment.
	issuesBufferSize = 64 << 10
)

// errNotRegularFile is returned for an issues file that is a device, a pipe or
// anything else but a regular file.
var errNotRegularFile = errors.New("not a regular file")

var _ io.WriteCloser = (*issuesFile)(nil)

// issuesFile is the regular file the validator writes the issues it finds to. The
// file is created on the first write only, so a run that finds nothing wrong leaves
// no file behind, and holds nothing open before it finds an issue.
//
// A file the user named is overwritten when the run writes to it. A default file
// never overwrites another: a name that is taken gets a random suffix.
type issuesFile struct {
	logger *slog.Logger
	// named tells that the user named the file, which is overwritten.
	named bool
	// fallbackErr is why the default file went to the temporary directory. It is
	// logged as a warning once the file is created, so a run without issues says
	// nothing of a file it does not write.
	fallbackErr error

	mu sync.Mutex
	// path is absolute, so that the report names the file wherever it is read.
	// It changes once, when a default file gets a suffix.
	path string
	file *os.File
	buf  *bufio.Writer
	// writeErr is the first write that failed, already returned to the validator.
	writeErr error
}

// newValidationIssuesFile returns the issues file of a validation run over
// backupID started at now: path when set, the default file otherwise. It fails
// right away when the file could not be written, rather than at the first issue
// found, or never for a backup without issues.
//
// The default file goes to the current directory, or to the temporary directory
// when the current one cannot be written to, as in a container whose working
// directory is the read-only root: a backup without issues writes no file, and must
// not fail for want of a place to write one.
func newValidationIssuesFile(
	logger *slog.Logger, path, backupID string, now time.Time,
) (*issuesFile, error) {
	if path != "" {
		return newCheckedIssuesFile(logger, path, true)
	}

	name := defaultIssuesFilePath(backupID, now)

	f, cwdErr := newCheckedIssuesFile(logger, name, false)
	if cwdErr == nil {
		return f, nil
	}

	f, err := newCheckedIssuesFile(logger, filepath.Join(os.TempDir(), name), false)
	if err != nil {
		return nil, errors.Join(cwdErr, err)
	}

	f.fallbackErr = cwdErr

	return f, nil
}

// newCheckedIssuesFile returns the issues file at path once it is known that it
// could be written.
func newCheckedIssuesFile(logger *slog.Logger, path string, named bool) (*issuesFile, error) {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve issues file path %s: %w", path, err)
	}

	f := &issuesFile{logger: logger, named: named, path: absPath}
	if err := f.checkWritable(); err != nil {
		return nil, err
	}

	return f, nil
}

// defaultIssuesFilePath is the issues file of a run over backupID started at now,
// relative to the directory it is written to.
func defaultIssuesFilePath(backupID string, now time.Time) string {
	return backupID + "-validation-" + now.UTC().Format(issuesFileTimeLayout) + issuesFileExt
}

// checkWritable fails when the file could not be written to, leaving any existing
// file and its directory as they were: an existing file the user named is opened
// without being truncated, and otherwise the directory is probed with a temporary
// file. A default file never overwrites another, so only its directory matters.
func (f *issuesFile) checkWritable() error {
	if f.named {
		info, err := os.Stat(f.path)

		switch {
		case err == nil && !info.Mode().IsRegular():
			return fmt.Errorf("failed to use issues file %s: %w", f.path, errNotRegularFile)
		case err == nil:
			existing, err := os.OpenFile(f.path, os.O_WRONLY, issuesFilePerm)
			if err != nil {
				return fmt.Errorf("failed to open issues file %s: %w", f.path, err)
			}

			return closeFile(existing)
		case !errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("failed to stat issues file %s: %w", f.path, err)
		}
	}

	dir := filepath.Dir(f.path)

	probe, err := os.CreateTemp(dir, writeCheckPattern)
	if err != nil {
		return fmt.Errorf("failed to write to issues file directory %s: %w", dir, err)
	}

	closeErr := closeFile(probe)

	if err := os.Remove(probe.Name()); err != nil {
		return errors.Join(closeErr, fmt.Errorf("failed to remove %s: %w", probe.Name(), err))
	}

	return closeErr
}

// Write writes p to the file, creating it on the first call.
func (f *issuesFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.file == nil {
		if err := f.create(); err != nil {
			return 0, err
		}
	}

	n, err := f.buf.Write(p)
	if err != nil {
		f.writeErr = fmt.Errorf("failed to write issues file %s: %w", f.path, err)

		return n, f.writeErr
	}

	return n, nil
}

// create creates the file. The caller holds mu.
func (f *issuesFile) create() error {
	var (
		file *os.File
		err  error
	)

	if f.named {
		file, err = f.openNamed()
	} else {
		file, err = f.createDefault()
	}

	if err != nil {
		return err
	}

	if f.fallbackErr != nil {
		f.logger.Warn("current directory cannot be written to, issues file created in the temporary directory",
			slog.String("issues-file", f.path),
			slog.Any("error", f.fallbackErr),
		)
	}

	f.file = file
	f.buf = bufio.NewWriterSize(file, issuesBufferSize)

	return nil
}

// openNamed opens the file the user named, truncated. It is opened without
// blocking and refused unless it is a regular file, so that a pipe put in its place
// since the check fails the run rather than hanging it where cancellation cannot
// reach.
func (f *issuesFile) openNamed() (*os.File, error) {
	file, err := os.OpenFile(f.path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|syscall.O_NONBLOCK, issuesFilePerm)
	if err != nil {
		return nil, fmt.Errorf("failed to create issues file %s: %w", f.path, err)
	}

	info, err := file.Stat()

	switch {
	case err != nil:
		return nil, errors.Join(fmt.Errorf("failed to stat issues file %s: %w", f.path, err), closeFile(file))
	case !info.Mode().IsRegular():
		return nil, errors.Join(fmt.Errorf("failed to use issues file %s: %w", f.path, errNotRegularFile),
			closeFile(file))
	}

	// A file the user named keeps its mode when it is overwritten, so it is
	// narrowed to the owner the same as a file the run creates. A file of another
	// owner cannot be, and is written to all the same: the user chose it.
	if err := file.Chmod(issuesFilePerm); err != nil {
		f.logger.Warn("failed to restrict issues file permissions",
			slog.String("issues-file", f.path),
			slog.Any("error", err),
		)
	}

	return file, nil
}

// createDefault creates the default file under its name, or, when the name is
// taken, under the name with a random suffix, which no other run or user can take
// ahead of it.
func (f *issuesFile) createDefault() (*os.File, error) {
	file, err := os.OpenFile(f.path, os.O_CREATE|os.O_WRONLY|os.O_EXCL, issuesFilePerm)

	switch {
	case err == nil:
		return file, nil
	case !errors.Is(err, fs.ErrExist):
		return nil, fmt.Errorf("failed to create issues file %s: %w", f.path, err)
	}

	dir := filepath.Dir(f.path)
	pattern := strings.TrimSuffix(filepath.Base(f.path), issuesFileExt) + "-*" + issuesFileExt

	file, err = os.CreateTemp(dir, pattern)
	if err != nil {
		return nil, fmt.Errorf("failed to create issues file in %s: %w", dir, err)
	}

	f.path = file.Name()

	return file, nil
}

// WrittenPath is where the issues were written, or empty when nothing was.
func (f *issuesFile) WrittenPath() string {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.file == nil {
		return ""
	}

	return f.path
}

// WriteFailed tells that a write failed, so the file may hold part of the issues
// only, and end in a partial line. The failure was returned to the validator, and
// is not returned again by Close.
func (f *issuesFile) WriteFailed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.writeErr != nil
}

// Close flushes, syncs and closes the file if it was created. A file never written
// to is not created by Close.
func (f *issuesFile) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.file == nil {
		return nil
	}

	var errs []error

	// A write that failed left its error in the buffer, which a flush returns
	// again: it was returned already.
	if err := f.buf.Flush(); err != nil && f.writeErr == nil {
		errs = append(errs, fmt.Errorf("failed to write issues file %s: %w", f.path, err))
	}

	if err := f.file.Sync(); err != nil {
		errs = append(errs, fmt.Errorf("failed to sync issues file %s: %w", f.path, err))
	}

	errs = append(errs, closeFile(f.file))

	return errors.Join(errs...)
}

// closeIssues closes the issues file of a run, and returns where its issues are:
// empty when none were written, or when the file does not hold all of them.
func closeIssues(issues *issuesFile) (string, error) {
	err := issues.Close()
	if err != nil || issues.WriteFailed() {
		return "", err
	}

	return issues.WrittenPath(), nil
}

// closeFile closes file, naming it in the error.
func closeFile(file *os.File) error {
	if err := file.Close(); err != nil {
		return fmt.Errorf("failed to close %s: %w", file.Name(), err)
	}

	return nil
}
