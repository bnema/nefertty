package nefertty_test

import (
	"bufio"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const modulePath = "github.com/bnema/nefertty"

type importViolation struct {
	file       string
	importPath string
}

var (
	stdlibOnce sync.Once
	stdlib     map[string]struct{}
	stdlibErr  error
)

func standardLibraryPackages() (map[string]struct{}, error) {
	stdlibOnce.Do(func() {
		output, err := exec.Command("go", "list", "std").Output()
		if err != nil {
			stdlibErr = fmt.Errorf("go list std: %w", err)
			return
		}
		stdlib = make(map[string]struct{})
		scanner := bufio.NewScanner(strings.NewReader(string(output)))
		for scanner.Scan() {
			stdlib[scanner.Text()] = struct{}{}
		}
		if err := scanner.Err(); err != nil {
			stdlibErr = fmt.Errorf("scan go list std: %w", err)
		}
	})
	return stdlib, stdlibErr
}

// findImportViolations checks every Go import in the architecture layers.
func findImportViolations(root string) ([]importViolation, error) {
	stdlib, err := standardLibraryPackages()
	if err != nil {
		return nil, err
	}
	var violations []importViolation
	err = filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || filepath.Ext(path) != ".go" {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		layer := architectureLayer(rel)
		if layer == "" {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return fmt.Errorf("parse %s: %w", rel, err)
		}
		for _, spec := range file.Imports {
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return fmt.Errorf("unquote import path %q in %s: %w", spec.Path.Value, rel, err)
			}
			if _, ok := stdlib[importPath]; ok || importAllowed(layer, rel, importPath) {
				continue
			}
			violations = append(violations, importViolation{file: rel, importPath: importPath})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(violations, func(i, j int) bool {
		if violations[i].file == violations[j].file {
			return violations[i].importPath < violations[j].importPath
		}
		return violations[i].file < violations[j].file
	})
	return violations, nil
}

func architectureLayer(rel string) string {
	for _, layer := range []string{"domain", "ports", "usecase", "adapters", "app"} {
		if strings.HasPrefix(rel, "internal/"+layer+"/") {
			return layer
		}
	}
	if strings.HasPrefix(rel, "cmd/") {
		return "cmd"
	}
	return ""
}

func importAllowed(layer, file, importPath string) bool {
	const portsMocksPath = modulePath + "/internal/ports/mocks"
	if importPath == portsMocksPath {
		mockEligibleLayer := layer == "ports" || layer == "usecase" || layer == "adapters" || layer == "app"
		return mockEligibleLayer && strings.HasSuffix(file, "_test.go") && !strings.HasPrefix(file, "internal/ports/mocks/")
	}

	if !strings.HasPrefix(importPath, modulePath+"/internal/") {
		return layer != "domain" && layer != "cmd"
	}

	allowed := map[string][]string{
		"domain":   {"internal/domain"},
		"ports":    {"internal/ports", "internal/domain"},
		"usecase":  {"internal/usecase", "internal/ports", "internal/domain"},
		"adapters": {"internal/adapters", "internal/ports", "internal/domain"},
		"app":      {"internal/app", "internal/usecase", "internal/ports", "internal/domain", "internal/adapters"},
		"cmd":      {"internal/app"},
	}
	for _, path := range allowed[layer] {
		if importPath == modulePath+"/"+path || strings.HasPrefix(importPath, modulePath+"/"+path+"/") {
			return true
		}
	}
	return false
}
