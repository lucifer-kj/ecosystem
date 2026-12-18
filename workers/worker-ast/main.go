package main

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"regexp"
	"strings"
	"time"
)

type JobInput struct {
	TraceID  string `json:"trace_id"`
	Language string `json:"language"`
	Path     string `json:"path"`
	Content  string `json:"content"`
}

type Symbol struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
	Line int    `json:"line"`
}

type JobOutput struct {
	Status    string   `json:"status"`
	Worker    string   `json:"worker"`
	TraceID   string   `json:"trace_id"`
	Language  string   `json:"language"`
	Imports   []string `json:"imports"`
	Symbols   []Symbol `json:"symbols"`
	Timestamp string   `json:"timestamp"`
}

var (
	rePySymbol = regexp.MustCompile(`^(?:async\s+)?(def|class)\s+([A-Za-z_][A-Za-z0-9_]*)`)
	reRsSymbol = regexp.MustCompile(`^(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?(fn|struct|enum|trait)\s+([A-Za-z_][A-Za-z0-9_]*)`)
)

func parseGoAST(src string) ([]string, []Symbol, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "input.go", src, parser.SkipObjectResolution)
	if err != nil {
		return nil, nil, err
	}
	var imports []string
	for _, imp := range f.Imports {
		imports = append(imports, strings.Trim(imp.Path.Value, `"`))
	}
	var symbols []Symbol
	for _, decl := range f.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			symbols = append(symbols, Symbol{
				Kind: "func",
				Name: d.Name.Name,
				Line: fset.Position(d.Pos()).Line,
			})
		case *ast.GenDecl:
			for _, spec := range d.Specs {
				if ts, ok := spec.(*ast.TypeSpec); ok {
					symbols = append(symbols, Symbol{
						Kind: "type",
						Name: ts.Name.Name,
						Line: fset.Position(ts.Pos()).Line,
					})
				}
			}
		}
	}
	return imports, symbols, nil
}

func parseLineSymbols(src string, re *regexp.Regexp) []Symbol {
	var symbols []Symbol
	for i, line := range strings.Split(src, "\n") {
		if m := re.FindStringSubmatch(strings.TrimSpace(line)); len(m) == 3 {
			symbols = append(symbols, Symbol{Kind: m[1], Name: m[2], Line: i + 1})
		}
	}
	return symbols
}

func processJob(in JobInput) (JobOutput, error) {
	src := in.Content
	if strings.TrimSpace(src) == "" && strings.TrimSpace(in.Path) != "" {
		b, err := os.ReadFile(in.Path)
		if err != nil {
			return JobOutput{}, fmt.Errorf("read %s: %w", in.Path, err)
		}
		src = string(b)
	}
	if strings.TrimSpace(src) == "" {
		return JobOutput{}, fmt.Errorf("content or path is required")
	}

	lang := strings.ToLower(strings.TrimSpace(in.Language))
	if lang == "" {
		switch {
		case strings.HasSuffix(in.Path, ".py"):
			lang = "python"
		case strings.HasSuffix(in.Path, ".rs"):
			lang = "rust"
		default:
			lang = "go"
		}
	}

	var imports []string
	var symbols []Symbol
	var err error
	switch lang {
	case "go":
		imports, symbols, err = parseGoAST(src)
		if err != nil {
			return JobOutput{}, fmt.Errorf("go parse: %w", err)
		}
	case "python", "py":
		symbols = parseLineSymbols(src, rePySymbol)
	case "rust", "rs":
		symbols = parseLineSymbols(src, reRsSymbol)
	default:
		return JobOutput{}, fmt.Errorf("unsupported language %q", lang)
	}

	return JobOutput{
		Status:    "done",
		Worker:    "worker-ast",
		TraceID:   in.TraceID,
		Language:  lang,
		Imports:   imports,
		Symbols:   symbols,
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}, nil
}

func main() {
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, 4<<20))
	if err != nil {
		fmt.Fprintf(os.Stderr, "read stdin: %v\n", err)
		os.Exit(1)
	}
	var in JobInput
	if err := json.Unmarshal(raw, &in); err != nil {
		fmt.Fprintf(os.Stderr, "invalid json: %v\n", err)
		os.Exit(1)
	}
	out, err := processJob(in)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = json.NewEncoder(os.Stdout).Encode(out)
}
