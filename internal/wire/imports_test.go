package wire

import (
	"os/exec"
	"strings"
	"testing"
)

func TestWireDependsOnlyOnTheStandardLibrary(t *testing.T) {
	output, err := exec.Command("go", "list", "-f", `{{join .Imports " "}}`, "github.com/theaveasso/YAD/internal/wire").CombinedOutput()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, output)
	}
	for _, imported := range strings.Fields(string(output)) {
		if strings.Contains(imported, "theaveasso/YAD") {
			t.Errorf("wire imports %s: the client and the server both depend on wire, so it must depend on neither", imported)
		}
	}
}

func TestPrefixRangeCoversExactlyThePrefix(t *testing.T) {
	keyRange := PrefixRange([]byte("{shop}order/"))
	for key, inside := range map[string]bool{"{shop}order/": true, "{shop}order/9": true, "{shop}order0": false, "{shop}user/1": false} {
		if keyRange.Contains([]byte(key)) != inside {
			t.Errorf("PrefixRange({shop}order/).Contains(%q) = %v, want %v", key, !inside, inside)
		}
	}
	if !keyRange.Valid() {
		t.Error("a prefix range inside one {tag} must be valid")
	}
}
