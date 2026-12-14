package kvraft

import (
	"os/exec"
	"strings"
	"testing"
)

func TestKvraftDoesNotImportNetHTTP(t *testing.T) {
	output, err := exec.Command("go", "list", "-f", `{{join .Imports " "}}`, "github.com/theaveasso/YAD/internal/kvraft").CombinedOutput()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, output)
	}
	for _, imported := range strings.Fields(string(output)) {
		if imported == "net/http" || strings.HasPrefix(imported, "net/http/") {
			t.Errorf("kvraft imports %s: the state machine must not know about HTTP; that belongs in internal/kvhttp", imported)
		}
	}
}
