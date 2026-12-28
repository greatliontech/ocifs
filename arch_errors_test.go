package ocifs

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

type parsedArchFile struct {
	relPath string
	file    *ast.File
	isTest  bool
}

func TestArchitectureStructuredErrorPurity(t *testing.T) {
	fset := token.NewFileSet()
	var violations []string
	var scannedNonTest, scannedTest int

	byPkg := make(map[string][]parsedArchFile)
	var pkgOrder []string

	err := filepath.WalkDir(".", func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			name := d.Name()
			if name != "." && (strings.HasPrefix(name, ".") || name == "testdata" || name == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") {
			return nil
		}
		isTest := strings.HasSuffix(p, "_test.go")
		if isTest {
			scannedTest++
		} else {
			scannedNonTest++
		}
		file, parseErr := parser.ParseFile(fset, p, nil, 0)
		if parseErr != nil {
			t.Fatalf("parse %s: %v", p, parseErr)
		}
		key := filepath.Dir(p) + "\x00" + file.Name.Name
		if _, seen := byPkg[key]; !seen {
			pkgOrder = append(pkgOrder, key)
		}
		byPkg[key] = append(byPkg[key], parsedArchFile{
			relPath: p,
			file:    file,
			isTest:  isTest,
		})
		return nil
	})
	if err != nil {
		t.Fatalf("walk repository: %v", err)
	}
	if scannedNonTest == 0 || scannedTest == 0 {
		t.Fatalf("unexpectedly scanned nonTest=%d test=%d files", scannedNonTest, scannedTest)
	}

	for _, key := range pkgOrder {
		group := byPkg[key]
		astFiles := make([]*ast.File, len(group))
		for i, pf := range group {
			astFiles[i] = pf.file
		}
		errTypes := collectPackageErrorTypes(astFiles)
		for _, pf := range group {
			violations = append(violations, auditStructuredErrorASTWithTypes(fset, pf.relPath, pf.file, pf.isTest, errTypes)...)
		}
	}

	if len(violations) > 0 {
		t.Fatalf("structured error architecture violations:\n%s", strings.Join(violations, "\n"))
	}
}

func TestArchitectureStructuredErrorPurityDetectsViolations(t *testing.T) {
	cases := []struct {
		name   string
		isTest bool
		src    string
	}{
		{
			name: "non_test_fmt_errorf",
			src: `package p
import "fmt"
func f() error { return fmt.Errorf("bad") }`,
		},
		{
			name: "non_test_parenthesized_fmt_errorf",
			src: `package p
import "fmt"
func f() error { return (fmt.Errorf)("bad") }`,
		},
		{
			name: "non_test_parenthesized_pkg_fmt_errorf",
			src: `package p
import "fmt"
func f() error { return ((fmt).Errorf)("bad") }`,
		},
		{
			name: "non_test_first_class_errors_new_value",
			src: `package p
import "errors"
func f() error {
	mk := errors.New
	return mk("bad")
}`,
		},
		{
			name: "non_test_aliased_errors_new",
			src: `package p
import stderrors "errors"
func f() error { return stderrors.New("bad") }`,
		},
		{
			name: "non_test_errors_join",
			src: `package p
import "errors"
func f(a, b error) error { return errors.Join(a, b) }`,
		},
		{
			name: "non_test_dot_imported_errorf",
			src: `package p
import . "fmt"
func f() error { return Errorf("bad") }`,
		},
		{
			name: "non_test_dot_imported_first_class_new",
			src: `package p
import . "errors"
func f() error {
	mk := New
	return mk("bad")
}`,
		},
		{
			name: "non_test_multi_error_unwrap_method",
			src: `package p
type T struct{ errs []error }
func (e *T) Unwrap() []error { return e.errs }`,
		},
		{
			name: "non_test_pkg_var_error_type",
			src: `package p
var ErrMutable error`,
		},
		{
			name: "non_test_pkg_var_parenthesized_ptr_error_type",
			src: `package p
type StoreError struct{}
var hidden (*(StoreError))`,
		},
		{
			name: "non_test_pkg_var_Error_type",
			src: `package p
type Error string
var ErrMutable Error = "bad"`,
		},
		{
			name: "non_test_pkg_var_qualified_Error_type",
			src: `package p
import "github.com/greatliontech/ocifs/internal/oci"
var ErrMutable oci.Error = "bad"`,
		},
		{
			name: "non_test_pkg_var_group_err_name_and_reexport",
			src: `package p
import "github.com/greatliontech/ocifs/internal/store"
var (
	ErrFoo = store.ErrGone
)`,
		},
		{
			name: "non_test_pkg_var_hidden_name_sentinel_alias",
			src: `package p
import "os"
var hiddenAlias = (os.ErrNotExist)`,
		},
		{
			name: "non_test_pkg_var_err_prefix_name_only",
			src: `package p
var ErrStringOnly = "not-even-typed"`,
		},
		{
			name: "non_test_pkg_var_custom_error_method_conversion",
			src: `package p
type customErr string
func (e customErr) Error() string { return string(e) }
var errCustom = customErr("x")`,
		},
		{
			name: "non_test_pkg_var_hidden_name_custom_error_conversion",
			src: `package p
type customErr string
func (e customErr) Error() string { return string(e) }
var hiddenCustom = (customErr)("x")`,
		},
		{
			name: "non_test_pkg_var_composite_lit_ptr",
			src: `package p
type StoreError struct{}
func (e *StoreError) Error() string { return "bad" }
var p = &StoreError{}`,
		},
		{
			name: "non_test_pkg_var_parenthesized_Error_conversion",
			src: `package p
type Error string
var x = (Error)("x")`,
		},
		{
			name:   "test_pkg_var_sentinel_errors_new",
			isTest: true,
			src: `package p
import "errors"
var errTestMutable = errors.New("bad")`,
		},
		{
			name:   "test_pkg_var_error_type",
			isTest: true,
			src: `package p
var errTestMutable error`,
		},
		{
			name:   "test_pkg_var_composite_lit_error_struct",
			isTest: true,
			src: `package p
var testStructErr = &StoreError{}`,
		},
	}

	for _, tc := range cases {
		fset := token.NewFileSet()
		name := "sample.go"
		if tc.isTest {
			name = "sample_test.go"
		}
		file, err := parser.ParseFile(fset, name, tc.src, 0)
		if err != nil {
			t.Fatalf("%s: parse failed: %v", tc.name, err)
		}
		got := auditStructuredErrorAST(fset, name, file, tc.isTest)
		if len(got) == 0 {
			t.Fatalf("%s: expected AST audit violation, got none", tc.name)
		}
	}
}

func unwrapParens(expr ast.Expr) ast.Expr {
	for {
		p, ok := expr.(*ast.ParenExpr)
		if !ok {
			return expr
		}
		expr = p.X
	}
}

func unwrapTypeExpr(expr ast.Expr) ast.Expr {
	for {
		switch t := expr.(type) {
		case *ast.ParenExpr:
			expr = t.X
		case *ast.StarExpr:
			expr = t.X
		case *ast.IndexExpr:
			expr = t.X
		case *ast.IndexListExpr:
			expr = t.X
		default:
			return expr
		}
	}
}

func unwrapAddrAndParens(expr ast.Expr) ast.Expr {
	for {
		expr = unwrapParens(expr)
		if u, ok := expr.(*ast.UnaryExpr); ok && u.Op == token.AND {
			expr = u.X
			continue
		}
		return expr
	}
}

func isZeroArgStringResult(ft *ast.FuncType) bool {
	if ft == nil {
		return false
	}
	if ft.Params != nil && len(ft.Params.List) != 0 {
		return false
	}
	if ft.Results == nil || len(ft.Results.List) != 1 || len(ft.Results.List[0].Names) > 1 {
		return false
	}
	id, ok := unwrapParens(ft.Results.List[0].Type).(*ast.Ident)
	return ok && id.Name == "string"
}

func isKnownErrorType(expr ast.Expr, errTypes map[string]bool) bool {
	if expr == nil {
		return false
	}
	switch t := unwrapTypeExpr(expr).(type) {
	case *ast.Ident:
		return t.Name == "error" || t.Name == "Error" || strings.HasSuffix(t.Name, "Error") || errTypes[t.Name]
	case *ast.SelectorExpr:
		return t.Sel.Name == "Error" || strings.HasSuffix(t.Sel.Name, "Error")
	case *ast.InterfaceType:
		if t.Methods == nil {
			return false
		}
		for _, field := range t.Methods.List {
			if len(field.Names) == 0 && isKnownErrorType(field.Type, errTypes) {
				return true
			}
			ft, ok := unwrapParens(field.Type).(*ast.FuncType)
			if !ok || !isZeroArgStringResult(ft) {
				continue
			}
			for _, name := range field.Names {
				if name.Name == "Error" {
					return true
				}
			}
		}
		return false
	default:
		return false
	}
}

func collectPackageErrorTypes(files []*ast.File) map[string]bool {
	errTypes := map[string]bool{
		"error": true,
		"Error": true,
	}
	for _, file := range files {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv == nil || len(fn.Recv.List) == 0 || fn.Name == nil || fn.Name.Name != "Error" {
				continue
			}
			if !isZeroArgStringResult(fn.Type) {
				continue
			}
			if id, ok := unwrapTypeExpr(fn.Recv.List[0].Type).(*ast.Ident); ok && id.Name != "" {
				errTypes[id.Name] = true
			}
		}
	}

	changed := true
	for changed {
		changed = false
		for _, file := range files {
			for _, decl := range file.Decls {
				gen, ok := decl.(*ast.GenDecl)
				if !ok || gen.Tok != token.TYPE {
					continue
				}
				for _, spec := range gen.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if !ok || ts.Name == nil || errTypes[ts.Name.Name] {
						continue
					}
					if isKnownErrorType(ts.Type, errTypes) {
						errTypes[ts.Name.Name] = true
						changed = true
					}
				}
			}
		}
	}
	return errTypes
}

func isErrSentinelRef(expr ast.Expr) bool {
	switch v := unwrapParens(expr).(type) {
	case *ast.Ident:
		return strings.HasPrefix(v.Name, "Err") || strings.HasPrefix(v.Name, "err")
	case *ast.SelectorExpr:
		return strings.HasPrefix(v.Sel.Name, "Err") || strings.HasPrefix(v.Sel.Name, "err")
	default:
		return false
	}
}

func isErrorConstructorRef(expr ast.Expr) bool {
	switch v := unwrapParens(expr).(type) {
	case *ast.Ident:
		return strings.HasPrefix(v.Name, "New") && strings.HasSuffix(v.Name, "Error")
	case *ast.SelectorExpr:
		return strings.HasPrefix(v.Sel.Name, "New") && strings.HasSuffix(v.Sel.Name, "Error")
	default:
		return false
	}
}

func auditStructuredErrorAST(fset *token.FileSet, relPath string, file *ast.File, isTest bool) []string {
	return auditStructuredErrorASTWithTypes(fset, relPath, file, isTest, collectPackageErrorTypes([]*ast.File{file}))
}

func auditStructuredErrorASTWithTypes(
	fset *token.FileSet,
	relPath string,
	file *ast.File,
	isTest bool,
	errTypes map[string]bool,
) []string {
	fmtNames := map[string]bool{}
	errorsNames := map[string]bool{}
	dotFmt := false
	dotErrors := false

	for _, imp := range file.Imports {
		pkgPath, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		localName := filepath.Base(pkgPath)
		if imp.Name != nil {
			localName = imp.Name.Name
		}
		if localName == "_" {
			continue
		}
		switch pkgPath {
		case "fmt":
			if localName == "." {
				dotFmt = true
			} else {
				fmtNames[localName] = true
			}
		case "errors":
			if localName == "." {
				dotErrors = true
			} else {
				errorsNames[localName] = true
			}
		}
	}
	if len(fmtNames) == 0 && !dotFmt {
		fmtNames["fmt"] = true
	}
	if len(errorsNames) == 0 && !dotErrors {
		errorsNames["errors"] = true
	}

	var violations []string
	record := func(pos token.Pos, msg string) {
		p := fset.Position(pos)
		violations = append(violations, relPath+":"+strconv.Itoa(p.Line)+": "+msg)
	}

	isBannedRef := func(expr ast.Expr) (string, bool) {
		switch fn := unwrapParens(expr).(type) {
		case *ast.SelectorExpr:
			id, ok := unwrapParens(fn.X).(*ast.Ident)
			if !ok {
				return "", false
			}
			if fmtNames[id.Name] && fn.Sel.Name == "Errorf" {
				return id.Name + ".Errorf", true
			}
			if errorsNames[id.Name] && (fn.Sel.Name == "New" || fn.Sel.Name == "Join") {
				return id.Name + "." + fn.Sel.Name, true
			}
		case *ast.Ident:
			if dotFmt && fn.Name == "Errorf" {
				return "Errorf", true
			}
			if dotErrors && (fn.Name == "New" || fn.Name == "Join") {
				return fn.Name, true
			}
		}
		return "", false
	}

	for _, decl := range file.Decls {
		if !isTest {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv != nil && fn.Name != nil && fn.Name.Name == "Unwrap" {
				if fn.Type != nil && fn.Type.Results != nil {
					for _, res := range fn.Type.Results.List {
						if arr, ok := unwrapParens(res.Type).(*ast.ArrayType); ok && arr.Len == nil {
							record(fn.Pos(), "multi-error Unwrap() []error method is forbidden")
						}
					}
				}
			}
		}

		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.VAR {
			continue
		}
		for _, spec := range gen.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			hasNonBlank := false
			for _, ident := range vs.Names {
				if ident.Name == "_" {
					continue
				}
				hasNonBlank = true
				if strings.HasPrefix(ident.Name, "Err") || strings.HasPrefix(ident.Name, "err") {
					record(ident.Pos(), "package-level var "+ident.Name+" naming Err*/err* is forbidden (use const sentinel)")
				}
			}
			if !hasNonBlank {
				continue
			}
			if isKnownErrorType(vs.Type, errTypes) {
				record(vs.Pos(), "package-level var of error type is forbidden (use const sentinel)")
			}
			for _, rawVal := range vs.Values {
				val := unwrapAddrAndParens(rawVal)
				switch v := val.(type) {
				case *ast.CompositeLit:
					if isKnownErrorType(v.Type, errTypes) {
						record(rawVal.Pos(), "package-level var initialized with error composite literal is forbidden")
					}
				case *ast.CallExpr:
					if name, banned := isBannedRef(v.Fun); banned {
						record(v.Pos(), "package-level var initialized with "+name+" is forbidden (use const sentinel)")
					} else if isKnownErrorType(v.Fun, errTypes) || isErrorConstructorRef(v.Fun) {
						record(v.Pos(), "package-level var initialized as error value is forbidden (use const sentinel)")
					}
				default:
					if name, banned := isBannedRef(val); banned {
						record(rawVal.Pos(), "package-level var initialized with "+name+" is forbidden")
					} else if isErrSentinelRef(val) {
						record(rawVal.Pos(), "package-level var aliasing Err*/err* sentinel is forbidden (use const sentinel)")
					}
				}
			}
		}
	}

	if !isTest {
		nonRefIdents := map[*ast.Ident]bool{}
		if file.Name != nil {
			nonRefIdents[file.Name] = true
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.ImportSpec:
				if node.Name != nil {
					nonRefIdents[node.Name] = true
				}
			case *ast.SelectorExpr:
				if node.Sel != nil {
					nonRefIdents[node.Sel] = true
				}
			case *ast.FuncDecl:
				if node.Name != nil {
					nonRefIdents[node.Name] = true
				}
			case *ast.TypeSpec:
				if node.Name != nil {
					nonRefIdents[node.Name] = true
				}
			case *ast.ValueSpec:
				for _, id := range node.Names {
					nonRefIdents[id] = true
				}
			case *ast.Field:
				for _, id := range node.Names {
					nonRefIdents[id] = true
				}
			case *ast.LabeledStmt:
				if node.Label != nil {
					nonRefIdents[node.Label] = true
				}
			case *ast.BranchStmt:
				if node.Label != nil {
					nonRefIdents[node.Label] = true
				}
			}
			return true
		})

		ast.Inspect(file, func(n ast.Node) bool {
			switch expr := n.(type) {
			case *ast.SelectorExpr:
				if name, banned := isBannedRef(expr); banned {
					record(expr.Pos(), "forbidden "+name+" reference in non-test file")
				}
			case *ast.Ident:
				if !nonRefIdents[expr] {
					if name, banned := isBannedRef(expr); banned {
						record(expr.Pos(), "forbidden "+name+" reference in non-test file")
					}
				}
			}
			return true
		})
	}

	return violations
}
