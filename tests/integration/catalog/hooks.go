// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package catalog

import pb "github.com/sassoftware/arke/api"

// IsDisconnectMethod reports whether a gRPC full method name is a producer or
// consumer Disconnect call.
func IsDisconnectMethod(method string) bool {
	return method == pb.Producer_Disconnect_FullMethodName || method == pb.Consumer_Disconnect_FullMethodName
}
