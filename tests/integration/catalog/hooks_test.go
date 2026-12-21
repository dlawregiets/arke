// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package catalog

import "testing"

func TestIsDisconnectMethod(t *testing.T) {
	if !IsDisconnectMethod("/arke.Producer/Disconnect") || !IsDisconnectMethod("/arke.Consumer/Disconnect") {
		t.Fatal("expected disconnect methods")
	}
	if IsDisconnectMethod("/arke.Producer/PublishOne") || IsDisconnectMethod("") {
		t.Fatal("unexpected match")
	}
}
