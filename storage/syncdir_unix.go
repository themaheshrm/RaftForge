//go:build !windows

package storage

import "os"

// syncDir fsyncs a directory, making renames and file creations in it
// durable. Without it a crash can roll back a rename on ext4/xfs even
// though the renamed file's contents were fsynced.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return err
	}
	return d.Close()
}
