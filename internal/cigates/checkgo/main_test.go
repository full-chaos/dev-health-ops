package checkgo_test

import (
	"os"
	"testing"
)

// scratchDir holds the package's shared scratch tree (the discovery-tree copy).
var scratchDir string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "checkgo-scratch-")
	if err != nil {
		panic(err)
	}
	scratchDir = dir
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}
