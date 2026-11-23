//go:build linux

package maws

import "testing"

// TestEngineSpinBudgetDefault: an unset or negative SpinBudget never spins, a positive one is kept
func TestEngineSpinBudgetDefault(t *testing.T) {
	for _, tt := range []struct{ in, want int }{{0, 0}, {-1, 0}, {1, 1}, {128, 128}} {
		e, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 1, SpinBudget: tt.in})
		if err != nil {
			t.Fatal(err)
		}
		got := e.spinBudget
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		if got != tt.want {
			t.Errorf("SpinBudget %d resolved to %d, want %d", tt.in, got, tt.want)
		}
	}
}
