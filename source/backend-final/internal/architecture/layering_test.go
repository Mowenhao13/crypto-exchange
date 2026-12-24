package architecture_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"unsafe"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/contract"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/core/matching"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/core/risk"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/ringbuffer/mpsc"
)

func TestMatchingEngineHasNoStorageDependencies(t *testing.T) {
	assertNoForbiddenDependencies(t, "./internal/engine")
}

func TestGatewayHasNoStorageDependencies(t *testing.T) {
	assertNoForbiddenDependencies(t, "./internal/gateway/http")
}

func TestContractPurity(t *testing.T) {
	assertNoDirectImports(t, "./internal/contract", []string{
		"context",
		"database/sql",
		"encoding/json",
		"math/rand",
		"math/rand/v2",
		"crypto/rand",
		"net",
		"net/http",
		"os",
		"sync",
		"sync/atomic",
		"syscall",
		"time",
	})
	assertNoPackageDependencies(t, "./internal/contract", []string{
		"context",
		"database/sql",
		"encoding/json",
		"net",
		"net/http",
	}, []string{
		"github.com/go-sql-driver/mysql",
		"github.com/jmoiron/sqlx",
		"github.com/sirupsen/logrus",
		"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/",
		"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/",
		"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/sequencer",
		"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/",
		"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/",
	})
}

func TestDeterministicCorePurity(t *testing.T) {
	pkgs := []string{"./internal/core/matching", "./internal/core/risk", "./internal/core/pipeline"}
	forbiddenDirect := []string{
		"context",
		"database/sql",
		"encoding/json",
		"fmt",
		"log",
		"math/rand",
		"math/rand/v2",
		"crypto/rand",
		"net",
		"net/http",
		"os",
		"sync",
		"sync/atomic",
		"syscall",
		"time",
	}
	forbiddenTransitiveExact := []string{
		"context",
		"database/sql",
		"encoding/json",
		"net",
		"net/http",
	}
	forbiddenPrefixes := []string{
		"github.com/go-sql-driver/mysql",
		"github.com/jmoiron/sqlx",
		"github.com/sirupsen/logrus",
		"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/",
		"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/",
		"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/sequencer",
		"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/",
		"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/",
	}
	for _, pkg := range pkgs {
		assertNoDirectImports(t, pkg, forbiddenDirect)
		assertNoPackageDependencies(t, pkg, forbiddenTransitiveExact, forbiddenPrefixes)
		assertNoGoOrChanInDir(t, filepath.Join("..", "..", pkg))
	}
}

func TestHotPathTypesArePointerFree(t *testing.T) {
	types := []reflect.Type{
		reflect.TypeOf(contract.MarketRules{}),
		reflect.TypeOf(contract.Command{}),
		reflect.TypeOf(contract.OrderSnapshot{}),
		reflect.TypeOf(contract.OrderStateEvent{}),
		reflect.TypeOf(contract.TradeEvent{}),
		reflect.TypeOf(contract.BalanceEvent{}),
		reflect.TypeOf(contract.Event{}),
		reflect.TypeOf(contract.CommandOutcome{}),
		reflect.TypeOf(matching.Order{}),
		reflect.TypeOf(matching.Limit{}),
		reflect.TypeOf(risk.UserAssetKey{}),
		reflect.TypeOf(risk.AccountSlot{}),
		reflect.TypeOf(risk.ReservationSlot{}),
		reflect.TypeOf(risk.MarketPair{}),
	}
	for _, typ := range types {
		assertPointerFree(t, typ, typ.String(), map[reflect.Type]bool{})
	}
}

func TestHotPathMemoryLayout(t *testing.T) {
	orderSize := unsafe.Sizeof(matching.Order{})
	if orderSize > 80 {
		t.Fatalf("matching.Order size = %d bytes, want <= 80", orderSize)
	}
	oType := reflect.TypeOf(matching.Order{})
	poolSlotField, ok := oType.FieldByName("poolSlot")
	if !ok {
		t.Fatalf("matching.Order missing poolSlot field")
	}
	if end := poolSlotField.Offset + poolSlotField.Type.Size(); end > 64 {
		t.Fatalf("matching.Order hot matching fields end at offset %d, want <= 64 (single cache line)", end)
	}
}

func assertNoGoOrChanInDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir %s: %v", dir, err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatalf("ParseFile %s: %v", path, err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch n.(type) {
			case *ast.GoStmt:
				t.Fatalf("%s: core package must not spawn goroutines", path)
			case *ast.ChanType:
				t.Fatalf("%s: core package must not declare channels", path)
			}
			return true
		})
	}
}

func TestRingBufferCacheLinePadding(t *testing.T) {
	var q mpsc.Queue[uint64]
	tVal := reflect.TypeOf(&q).Elem()
	enq, ok := tVal.FieldByName("enqueue")
	if !ok {
		t.Fatalf("mpsc.Queue missing enqueue field")
	}
	deq, ok := tVal.FieldByName("dequeue")
	if !ok {
		t.Fatalf("mpsc.Queue missing dequeue field")
	}
	wait, ok := tVal.FieldByName("waiting")
	if !ok {
		t.Fatalf("mpsc.Queue missing waiting field")
	}
	if diff := deq.Offset - enq.Offset; diff < 64 {
		t.Fatalf("enqueue->dequeue offset = %d, want >= 64", diff)
	}
	if diff := wait.Offset - deq.Offset; diff < 64 {
		t.Fatalf("dequeue->waiting offset = %d, want >= 64", diff)
	}
	if unsafe.Sizeof(q) == 0 {
		t.Fatalf("unexpected zero size")
	}
}

func assertPointerFree(t *testing.T, typ reflect.Type, path string, seen map[reflect.Type]bool) {
	t.Helper()
	switch typ.Kind() {
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128:
		return
	case reflect.Array:
		assertPointerFree(t, typ.Elem(), path+"[]", seen)
		return
	case reflect.Struct:
		if seen[typ] {
			return
		}
		seen[typ] = true
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			assertPointerFree(t, f.Type, path+"."+f.Name, seen)
		}
		return
	default:
		t.Fatalf("hot-path type violation at %s: kind %s (%s) contains pointer or heap reference", path, typ.Kind(), typ)
	}
}

func assertNoForbiddenDependencies(t *testing.T, pkg string) {
	t.Helper()
	assertNoPackageDependencies(t, pkg, []string{
		"database/sql",
	}, []string{
		"github.com/go-sql-driver/mysql",
		"github.com/jmoiron/sqlx",
		"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/",
	})
}

func assertNoDirectImports(t *testing.T, pkg string, forbiddenExact []string) {
	t.Helper()
	command := exec.Command("go", "list", "-f", "{{range .Imports}}{{.}}\n{{end}}", pkg)
	command.Dir = "../.."
	output, err := command.Output()
	if err != nil {
		t.Fatalf("go list imports %s: %v", pkg, err)
	}
	for _, imp := range strings.Fields(string(output)) {
		for _, exact := range forbiddenExact {
			if imp == exact {
				t.Fatalf("%s must not directly import %s", pkg, imp)
			}
		}
	}
}

func assertNoPackageDependencies(
	t *testing.T,
	pkg string,
	forbiddenExact []string,
	forbiddenPrefixes []string,
) {
	t.Helper()
	command := exec.Command("go", "list", "-deps", pkg)
	command.Dir = "../.."
	output, err := command.Output()
	if err != nil {
		t.Fatalf("go list -deps %s: %v", pkg, err)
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
