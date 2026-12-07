package shadow

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The shadow template and the job's relay are interLink's, byte for byte, at the
// version go.mod requires, so that a shadow here behaves as the virtual
// kubelet's. After a bump of interLink, this test names the files to copy.
func TestTemplatesAreInterLinks(t *testing.T) {
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/interlink-hq/interlink").Output()
	if err != nil {
		t.Fatalf("locating the interLink module: %v", err)
	}
	dir := filepath.Join(strings.TrimSpace(string(out)), "pkg", "virtualkubelet", "templates")
	for name, ours := range map[string]string{
		"shadow-ssh-template.yaml": sshTemplate,
		"reverse-relay.py":         reverseRelay,
	} {
		theirs, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if string(theirs) != ours {
			t.Errorf("templates/%s differs from interLink's: copy %s", name, filepath.Join(dir, name))
		}
	}
}
