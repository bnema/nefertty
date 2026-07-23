package nefertty_test

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestPackageImportBoundaries(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "repository",
			check: func(t *testing.T) {
				root, err := os.Getwd()
				if err != nil {
					t.Fatal(err)
				}
				violations, err := findImportViolations(root)
				if err != nil {
					t.Fatal(err)
				}
				if len(violations) != 0 {
					t.Fatalf("architecture import violations: %#v", violations)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestArchitectureLayer(t *testing.T) {
	tests := []struct {
		name string
		path string
		want string
	}{
		{
			name: "native domain path",
			path: filepath.Join("internal", "domain", "sample.go"),
			want: "domain",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// filepath.Join uses slashes on Linux, so this regression is observable only on other GOOSes.
			got := architectureLayer(filepath.ToSlash(tt.path))
			if got != tt.want {
				t.Fatalf("architectureLayer(%q) = %q, want %q", tt.path, got, tt.want)
			}
		})
	}
}

func TestFindImportViolations(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "FindImportViolations",
			check: func(t *testing.T) {
				root := t.TempDir()
				for _, file := range []struct {
					path, source string
				}{
					{"internal/domain/allowed.go", "package domain\nimport (\n \"fmt\"\n \"github.com/bnema/nefertty/internal/domain\"\n)\n"},
					{"internal/domain/forbidden.go", "package domain\nimport \"github.com/example/thirdparty\"\n"},
					{"internal/domain/cgo.go", "package domain\nimport \"C\"\n"},
					{"internal/domain/ports.go", "package domain\nimport \"github.com/bnema/nefertty/internal/ports\"\n"},
					{"internal/domain/mock_test.go", "package domain_test\nimport \"github.com/bnema/nefertty/internal/ports/mocks\"\n"},
					{"internal/ports/allowed.go", "package ports\nimport (\n \"github.com/bnema/nefertty/internal/ports\"\n \"github.com/bnema/nefertty/internal/domain\"\n)\n"},
					{"internal/ports/forbidden.go", "package ports\nimport \"github.com/bnema/nefertty/internal/usecase\"\n"},
					{"internal/usecase/allowed.go", "package usecase\nimport (\n \"github.com/bnema/nefertty/internal/usecase\"\n \"github.com/bnema/nefertty/internal/ports\"\n \"github.com/bnema/nefertty/internal/domain\"\n)\n"},
					{"internal/usecase/forbidden.go", "package usecase\nimport \"github.com/bnema/nefertty/internal/adapters\"\n"},
					{"internal/usecase/mock_test.go", "package usecase_test\nimport \"github.com/bnema/nefertty/internal/ports/mocks\"\n"},
					{"internal/usecase/mock.go", "package usecase\nimport \"github.com/bnema/nefertty/internal/ports/mocks\"\n"},
					{"internal/ports/mocks/self_test.go", "package mocks\nimport \"github.com/bnema/nefertty/internal/ports/mocks\"\n"},
					{"internal/adapters/allowed.go", "package adapters\nimport (\n \"github.com/bnema/nefertty/internal/adapters\"\n \"github.com/bnema/nefertty/internal/ports\"\n \"github.com/bnema/nefertty/internal/domain\"\n)\n"},
					{"internal/adapters/forbidden.go", "package adapters\nimport \"github.com/bnema/nefertty/internal/usecase\"\n"},
					{"internal/app/allowed.go", "package app\nimport (\n \"github.com/bnema/nefertty/internal/app\"\n \"github.com/bnema/nefertty/internal/usecase\"\n \"github.com/bnema/nefertty/internal/ports\"\n \"github.com/bnema/nefertty/internal/domain\"\n \"github.com/bnema/nefertty/internal/adapters\"\n)\n"},
					{"internal/app/allowed_thirdparty.go", "package app\nimport \"github.com/example/thirdparty\"\n"},
					{"cmd/nefertty/allowed.go", "package main\nimport \"github.com/bnema/nefertty/internal/app\"\n"},
					{"cmd/nefertty/third_party.go", "package main\nimport \"github.com/example/thirdparty\"\n"},
					{"cmd/nefertty/raw_stdlib.go", "package main\nimport `fmt`\n"},
					{"cmd/nefertty/forbidden.go", "package main\nimport \"github.com/bnema/nefertty/internal/domain\"\n"},
					{"cmd/nefertty/mock_test.go", "package main\nimport \"github.com/bnema/nefertty/internal/ports/mocks\"\n"},
				} {
					path := filepath.Join(root, file.path)
					if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, []byte(file.source), 0o600); err != nil {
						t.Fatal(err)
					}
				}

				got, err := findImportViolations(root)
				if err != nil {
					t.Fatal(err)
				}
				want := []importViolation{
					{file: "cmd/nefertty/forbidden.go", importPath: "github.com/bnema/nefertty/internal/domain"},
					{file: "cmd/nefertty/mock_test.go", importPath: "github.com/bnema/nefertty/internal/ports/mocks"},
					{file: "cmd/nefertty/third_party.go", importPath: "github.com/example/thirdparty"},
					{file: "internal/adapters/forbidden.go", importPath: "github.com/bnema/nefertty/internal/usecase"},
					{file: "internal/domain/cgo.go", importPath: "C"},
					{file: "internal/domain/forbidden.go", importPath: "github.com/example/thirdparty"},
					{file: "internal/domain/mock_test.go", importPath: "github.com/bnema/nefertty/internal/ports/mocks"},
					{file: "internal/domain/ports.go", importPath: "github.com/bnema/nefertty/internal/ports"},
					{file: "internal/ports/forbidden.go", importPath: "github.com/bnema/nefertty/internal/usecase"},
					{file: "internal/ports/mocks/self_test.go", importPath: "github.com/bnema/nefertty/internal/ports/mocks"},
					{file: "internal/usecase/forbidden.go", importPath: "github.com/bnema/nefertty/internal/adapters"},
					{file: "internal/usecase/mock.go", importPath: "github.com/bnema/nefertty/internal/ports/mocks"},
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("findImportViolations() = %#v, want %#v", got, want)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}
