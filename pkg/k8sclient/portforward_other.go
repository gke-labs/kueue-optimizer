// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !unix

package k8sclient

import (
	"errors"
	"net"
	"syscall"
)

const (
	winEACCES       = syscall.Errno(10013) // WSAEACCES
	winEADDRINUSE   = syscall.Errno(10048) // WSAEADDRINUSE
	winECONNREFUSED = syscall.Errno(10061) // WSAECONNREFUSED
)

func listenConfigForPortProbe(_ bool) net.ListenConfig {
	return net.ListenConfig{}
}

func isBindInUseOrAccessError(err error) bool {
	return errors.Is(err, syscall.EADDRINUSE) ||
		errors.Is(err, syscall.EACCES) ||
		errors.Is(err, winEADDRINUSE) ||
		errors.Is(err, winEACCES)
}

func isConnRefusedError(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, winECONNREFUSED)
}
