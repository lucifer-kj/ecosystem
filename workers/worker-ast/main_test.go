package main

import "testing"

func TestParseGoAndPythonAST(t *testing.T) {
	goOut, err := processJob(JobInput{
		TraceID:  "t-ast-1",
		Language: "go",
		Content:  "package main\nimport \"fmt\"\ntype Foo struct{}\nfunc Bar() { fmt.Println() }\n",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(goOut.Imports) != 1 || goOut.Imports[0] != "fmt" || len(goOut.Symbols) != 2 {
		t.Fatalf("unexpected go AST: %+v", goOut)
	}

	pyOut, err := processJob(JobInput{
		TraceID:  "t-ast-2",
		Language: "python",
		Content:  "class Agent:\n    pass\nasync def run():\n    pass\n",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(pyOut.Symbols) != 2 || pyOut.Symbols[0].Name != "Agent" || pyOut.Symbols[1].Name != "run" {
		t.Fatalf("unexpected python symbols: %+v", pyOut)
	}
}
