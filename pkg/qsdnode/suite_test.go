// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	if dir := os.Getenv(helperEnv); dir != "" {
		helperMain(dir)
		return
	}
	os.Exit(m.Run())
}
