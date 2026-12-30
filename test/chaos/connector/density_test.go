//go:build e2e && density

package connector_test

import "testing"

func TestGracefulDensityDrain(t *testing.T) {
	gracefulDrain(t, 100000)
}
