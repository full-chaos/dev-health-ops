// Package cacheinputs makes the files a test reads only through a child process (helm, bash, go, git) inputs of the
// go test result cache. go test reuses a cached result unless a file or directory the test binary itself opened changed
// (it compares size, mode and mtime); a file that only a child process read is not in that list, so an edit to it gave
// "ok (cached)" for a test that would now fail (CHAOS-11747).
package cacheinputs

import (
	"os"
	"path/filepath"
)

// Track opens every directory and every file under each root, so go test lists them as inputs of the running test
// binary. A relative root is resolved against the working directory (the package directory under go test). go test
// records opens only while tests run, so call it from a test or a helper a test calls, never from TestMain before m.Run.
func Track(roots ...string) error {
	for _, root := range roots {
		info, err := os.Stat(root)
		if err != nil {
			return err
		}
		if err := track(root, info.IsDir()); err != nil {
			return err
		}
	}
	return nil
}

// TrackListing opens each directory without walking it, so go test lists its entries as an input: a file added to it
// or removed from it reruns a cached test.
func TrackListing(dirs ...string) error {
	for _, dir := range dirs {
		f, err := os.Open(dir)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	return nil
}

// A symbolic link is opened, not walked: a link to a directory records its listing and cannot loop.
func track(path string, dir bool) error {
	if !dir {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		return f.Close()
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := track(filepath.Join(path, entry.Name()), entry.IsDir()); err != nil {
			return err
		}
	}
	return nil
}
