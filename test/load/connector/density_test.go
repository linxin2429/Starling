//go:build e2e && density

package connector

import "testing"

func TestSingleNodeDensity(t *testing.T) {
	singleNodeCapacity(t, 100000)
}
