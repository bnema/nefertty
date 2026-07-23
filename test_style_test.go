package nefertty_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

func TestAllGoTestsAreTableDriven(t *testing.T) {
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
				files, err := goTestFiles(root)
				if err != nil {
					t.Fatal(err)
				}
				for _, file := range files {
					parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
					if err != nil {
						t.Fatalf("parse %s: %v", file, err)
					}
					for _, declaration := range parsed.Decls {
						function, ok := declaration.(*ast.FuncDecl)
						if !ok || !strings.HasPrefix(function.Name.Name, "Test") {
							continue
						}
						if !isTableDriven(function, parsed.Decls...) {
							t.Errorf("%s: %s must assign a non-empty struct slice or array literal, range over it, and bind t.Run's name and callback/check to the range value", file, function.Name.Name)
						}
					}
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestIsTableDriven(t *testing.T) {
	tests := []struct {
		name   string
		source string
		want   bool
	}{
		{
			name: "accepts a linked non-empty slice table range and subtest",
			source: `package example
import "testing"
func TestExample(t *testing.T) {
	tests := []struct{name string; check func(*testing.T)}{{name: "case", check: func(t *testing.T) {}}}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}`,
			want: true,
		},
		{
			name: "accepts a linked non-empty array table range and subtest",
			source: `package example
import "testing"
func TestExample(t *testing.T) {
	tests := [1]struct{name string; check func(*testing.T)}{{name: "case", check: func(t *testing.T) {}}}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}`,
			want: true,
		},
		{
			name: "accepts a local named struct row type",
			source: `package example
import "testing"
func TestExample(t *testing.T) {
	type testCase struct{name string; check func(*testing.T)}
	tests := []testCase{{name: "case", check: func(t *testing.T) {}}}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}`,
			want: true,
		},
		{
			name: "accepts a package named struct row type",
			source: `package example
import "testing"
type testCase struct{name string; check func(*testing.T)}
func TestExample(t *testing.T) {
	tests := []testCase{{name: "case", check: func(t *testing.T) {}}}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}`,
			want: true,
		},
		{
			name: "rejects a name-only table whose callback ignores the range value",
			source: `package example
import "testing"
func TestExample(t *testing.T) {
	tests := []struct{name string}{{name: "case"}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {})
	}
}`,
			want: false,
		},
		{
			name: "rejects a callback that shadows the range value",
			source: `package example
import "testing"
func TestExample(t *testing.T) {
	tests := []struct{name string}{{name: "case"}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt := struct{name string}{name: "shadow"}
			_ = tt
		})
	}
}`,
			want: false,
		},
		{
			name: "rejects an empty table",
			source: `package example
import "testing"
func TestExample(t *testing.T) {
	tests := []struct{name string}{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {})
	}
}`,
			want: false,
		},
		{
			name: "rejects a range over another identifier",
			source: `package example
import "testing"
func TestExample(t *testing.T) {
	tests := []struct{name string}{{name: "case"}}
	other := tests
	for _, tt := range other {
		t.Run(tt.name, func(t *testing.T) {})
	}
}`,
			want: false,
		},
		{
			name: "rejects a constant subtest name",
			source: `package example
import "testing"
func TestExample(t *testing.T) {
	tests := []struct{name string}{{name: "case"}}
	for _, tt := range tests {
		t.Run("constant", func(t *testing.T) {})
	}
}`,
			want: false,
		},
		{
			name: "rejects Run outside the range",
			source: `package example
import "testing"
func TestExample(t *testing.T) {
	tests := []struct{name string}{{name: "case"}}
	for _, tt := range tests {
		_ = tt.name
	}
	t.Run("outside", func(t *testing.T) {})
}`,
			want: false,
		},
		{
			name: "rejects a receiver other than the testing parameter",
			source: `package example
import "testing"
func TestExample(testingParam *testing.T) {
	tests := []struct{name string}{{name: "case"}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {})
	}
}`,
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parsed, err := parser.ParseFile(token.NewFileSet(), "example_test.go", tt.source, 0)
			if err != nil {
				t.Fatal(err)
			}
			var function *ast.FuncDecl
			for _, declaration := range parsed.Decls {
				candidate, ok := declaration.(*ast.FuncDecl)
				if ok && candidate.Name.Name == "TestExample" {
					function = candidate
					break
				}
			}
			if function == nil {
				t.Fatal("TestExample declaration not found")
			}
			if got := isTableDriven(function, parsed.Decls...); got != tt.want {
				t.Errorf("isTableDriven() = %v, want %v", got, tt.want)
			}
		})
	}
}

func goTestFiles(root string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if path != root && strings.HasPrefix(entry.Name(), ".") {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(entry.Name(), "_test.go") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	return files, nil
}

func isTableDriven(function *ast.FuncDecl, declarations ...ast.Decl) bool {
	testingParameter, ok := testingParameterName(function)
	if !ok || function.Body == nil {
		return false
	}
	structTypes := make(map[string]struct{})
	for _, declaration := range declarations {
		recordStructTypes(declaration, structTypes)
	}
	return blockIsTableDriven(function.Body, testingParameter, structTypes)
}

func testingParameterName(function *ast.FuncDecl) (string, bool) {
	if function.Type.Params == nil {
		return "", false
	}
	for _, field := range function.Type.Params.List {
		pointer, ok := field.Type.(*ast.StarExpr)
		if !ok {
			continue
		}
		selector, ok := pointer.X.(*ast.SelectorExpr)
		if !ok || selector.Sel.Name != "T" {
			continue
		}
		pkg, ok := selector.X.(*ast.Ident)
		if !ok || pkg.Name != "testing" || len(field.Names) != 1 || field.Names[0].Name == "_" {
			continue
		}
		return field.Names[0].Name, true
	}
	return "", false
}

func blockIsTableDriven(block *ast.BlockStmt, testingParameter string, structTypes map[string]struct{}) bool {
	tables := make(map[string]struct{})
	for _, statement := range block.List {
		if declaration, ok := statement.(*ast.DeclStmt); ok {
			recordStructTypes(declaration.Decl, structTypes)
		}
		if assignment, ok := statement.(*ast.AssignStmt); ok {
			if name, ok := nonEmptyStructSliceAssignment(assignment, structTypes); ok {
				tables[name] = struct{}{}
			}
		}

		rangeStatement, ok := statement.(*ast.RangeStmt)
		if !ok || rangeStatement.Tok != token.DEFINE {
			continue
		}
		table, ok := rangeStatement.X.(*ast.Ident)
		if !ok {
			continue
		}
		if _, ok := tables[table.Name]; !ok {
			continue
		}
		value, ok := rangeStatement.Value.(*ast.Ident)
		if !ok || value.Name == "_" {
			continue
		}
		if containsBoundTRun(rangeStatement.Body, testingParameter, value.Name) {
			return true
		}
	}
	return false
}

func recordStructTypes(declaration ast.Decl, structTypes map[string]struct{}) {
	general, ok := declaration.(*ast.GenDecl)
	if !ok || general.Tok != token.TYPE {
		return
	}
	for _, specification := range general.Specs {
		typeSpecification, ok := specification.(*ast.TypeSpec)
		if !ok {
			continue
		}
		if _, ok := typeSpecification.Type.(*ast.StructType); ok {
			structTypes[typeSpecification.Name.Name] = struct{}{}
		} else {
			delete(structTypes, typeSpecification.Name.Name)
		}
	}
}

func nonEmptyStructSliceAssignment(assignment *ast.AssignStmt, structTypes map[string]struct{}) (string, bool) {
	if assignment.Tok != token.DEFINE || len(assignment.Lhs) != 1 || len(assignment.Rhs) != 1 {
		return "", false
	}
	identifier, ok := assignment.Lhs[0].(*ast.Ident)
	if !ok || identifier.Name == "_" {
		return "", false
	}
	literal, ok := assignment.Rhs[0].(*ast.CompositeLit)
	if !ok || len(literal.Elts) == 0 {
		return "", false
	}
	tableType, ok := literal.Type.(*ast.ArrayType)
	if !ok {
		return "", false
	}
	switch element := tableType.Elt.(type) {
	case *ast.StructType:
	case *ast.Ident:
		if _, ok := structTypes[element.Name]; !ok {
			return "", false
		}
	default:
		return "", false
	}
	return identifier.Name, true
}

func containsBoundTRun(block *ast.BlockStmt, testingParameter, rangeValue string) bool {
	for _, statement := range block.List {
		if shadowsIdentifier(statement, testingParameter) || shadowsIdentifier(statement, rangeValue) {
			return false
		}
		expression, ok := statement.(*ast.ExprStmt)
		if !ok {
			continue
		}
		call, ok := expression.X.(*ast.CallExpr)
		if !ok || len(call.Args) < 2 {
			continue
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || selector.Sel.Name != "Run" {
			continue
		}
		receiver, ok := selector.X.(*ast.Ident)
		if !ok || receiver.Name != testingParameter || !expressionReferences(call.Args[0], rangeValue) {
			continue
		}
		for _, argument := range call.Args[1:] {
			if expressionReferences(argument, rangeValue) {
				return true
			}
		}
	}
	return false
}

func shadowsIdentifier(statement ast.Stmt, name string) bool {
	assignment, ok := statement.(*ast.AssignStmt)
	if !ok || assignment.Tok != token.DEFINE {
		return false
	}
	for _, expression := range assignment.Lhs {
		identifier, ok := expression.(*ast.Ident)
		if ok && identifier.Name == name {
			return true
		}
	}
	return false
}

func expressionReferences(expression ast.Expr, name string) bool {
	shadowed := false
	ast.Inspect(expression, func(node ast.Node) bool {
		if nodeBindsIdentifier(node, name) {
			shadowed = true
			return false
		}
		return !shadowed
	})
	if shadowed {
		return false
	}

	found := false
	ast.Inspect(expression, func(node ast.Node) bool {
		identifier, ok := node.(*ast.Ident)
		if ok && identifier.Name == name {
			found = true
		}
		return !found
	})
	return found
}

func nodeBindsIdentifier(node ast.Node, name string) bool {
	var identifiers []*ast.Ident
	switch node := node.(type) {
	case *ast.FuncLit:
		if node.Type.Params != nil {
			for _, field := range node.Type.Params.List {
				identifiers = append(identifiers, field.Names...)
			}
		}
	case *ast.AssignStmt:
		if node.Tok == token.DEFINE {
			for _, expression := range node.Lhs {
				if identifier, ok := expression.(*ast.Ident); ok {
					identifiers = append(identifiers, identifier)
				}
			}
		}
	case *ast.RangeStmt:
		if node.Tok == token.DEFINE {
			for _, expression := range []ast.Expr{node.Key, node.Value} {
				if identifier, ok := expression.(*ast.Ident); ok {
					identifiers = append(identifiers, identifier)
				}
			}
		}
	case *ast.ValueSpec:
		identifiers = append(identifiers, node.Names...)
	}
	for _, identifier := range identifiers {
		if identifier.Name == name {
			return true
		}
	}
	return false
}
