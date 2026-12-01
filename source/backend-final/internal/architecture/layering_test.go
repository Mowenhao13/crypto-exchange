package architecture_test

import (
	"os/exec"
	"strings"
	"testing"
)

func TestMatchingEngineHasNoStorageDependencies(t *testing.T) {
	assertNoForbiddenDependencies(t, "./internal/engine")
}

func TestGatewayHasNoStorageDependencies(t *testing.T) {
	assertNoForbiddenDependencies(t, "./internal/gateway/http")
}

func assertNoForbiddenDependencies(t *testing.T, pkg string) {
	t.Helper()
	command := exec.Command("go", "list", "-deps", pkg)
	command.Dir = "../.."
	output, err := command.Output()
	if err != nil {
		t.Fatalf("go list -deps %s: %v", pkg, err)
	}

	forbiddenExact := []string{
		"database/sql",
	}
	forbiddenPrefixes := []string{
		"github.com/go-sql-driver/mysql",
		"github.com/jmoiron/sqlx",
		"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/",
	}
	for _, dependency := range strings.Fields(string(output)) {
		for _, exact := range forbiddenExact {
			if dependency == exact {
				t.Fatalf("%s must not depend on %s", pkg, dependency)
			}
		}
		for _, prefix := range forbiddenPrefixes {
			if strings.HasPrefix(dependency, prefix) {
				t.Fatalf("%s must not depend on %s", pkg, dependency)
			}
		}
	}
}
