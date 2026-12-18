package main

import "testing"

func TestProcessHTMLDoc(t *testing.T) {
	out, err := processJob(JobInput{
		TraceID: "t-doc-1",
		Content: `<html><head><title>Test Page</title><script>bad()</script></head><body><h1>Intro</h1><a href="https://example.com">Link</a><p>Hello world.</p></body></html>`,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.Title != "Test Page" || len(out.Headings) != 1 || out.Headings[0] != "Intro" {
		t.Fatalf("unexpected doc metadata: %+v", out)
	}
	if len(out.Links) != 1 || out.Links[0] != "https://example.com" {
		t.Fatalf("unexpected links: %+v", out.Links)
	}
	if out.Text != "Test Page Intro Link Hello world." {
		t.Fatalf("unexpected text: %q", out.Text)
	}
}
