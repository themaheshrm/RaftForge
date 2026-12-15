//go:build windows

package storage

// syncDir is a no-op on Windows: directory handles cannot be flushed
// (FlushFileBuffers fails on them), and NTFS journals metadata changes such
// as renames itself. Production deployments target Linux, where the
// directory fsync matters (see syncdir_unix.go).
func syncDir(string) error { return nil }
