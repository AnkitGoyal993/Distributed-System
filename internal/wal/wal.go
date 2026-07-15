package wal

import (
	"bufio"
	"os"
	"strings"
)

// WAL represents a Write-Ahead Log.
type WAL struct {
	file *os.File
}

// Open opens (or creates) the WAL file.
func Open(path string) (*WAL, error) {

	file, err := os.OpenFile(
		path,
		os.O_CREATE|os.O_RDWR|os.O_APPEND,
		0644,
	)

	if err != nil {
		return nil, err
	}

	return &WAL{
		file: file,
	}, nil
}

// Append writes an operation to the WAL.
func (w *WAL) Append(operation string) error {

	_, err := w.file.WriteString(operation + "\n")

	return err
}

// Replay reads all operations from the WAL.
func (w *WAL) Replay() ([]string, error) {

	_, err := w.file.Seek(0, 0)
	if err != nil {
		return nil, err
	}

	var operations []string

	scanner := bufio.NewScanner(w.file)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())

		if line != "" {
			operations = append(operations, line)
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}

	return operations, nil
}

// Close closes the WAL file.
func (w *WAL) Close() error {
	return w.file.Close()
}
