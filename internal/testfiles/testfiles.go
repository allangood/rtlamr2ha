// Package testfiles locates the IQ captures in testdata/iq. That folder is
// local only (not in git): create or refresh it with
//
//	scripts/dev scripts/golden-reference
package testfiles

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// Dir is the absolute path of testdata/iq.
func Dir() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", "testdata", "iq")
}

// Path returns the path of testdata/iq/name, failing the test with
// instructions if the file does not exist.
func Path(t testing.TB, name string) string {
	t.Helper()
	path := filepath.Join(Dir(), name)
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("test capture %s missing (testdata/ is local only, not in git).\n"+
			"Create it with: scripts/dev scripts/golden-reference", name)
	}
	return path
}
