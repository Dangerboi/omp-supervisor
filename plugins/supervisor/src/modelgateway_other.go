//go:build !linux

package main

import "os/exec"

var gatewayLeavesOrphans = true

func startGatewayServer(cmd *exec.Cmd) error { return cmd.Start() }
