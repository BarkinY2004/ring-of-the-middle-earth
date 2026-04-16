package pipeline

import "testing"

func TestInterceptPositiveWindow(t *testing.T) {
	s := InterceptScore(10, 4, 10)
	if s <= 0 {
		t.Fatalf("expected positive score, got %v", s)
	}
	want := 1.0 - 0.4
	if s < want-1e-9 || s > want+1e-9 {
		t.Fatalf("want %v got %v", want, s)
	}
}

func TestInterceptNegativeWindow(t *testing.T) {
	s := InterceptScore(3, 10, 10)
	if s != 0 {
		t.Fatalf("expected 0, got %v", s)
	}
}
