//go:build !linux

package main

import "os/exec"

const gatewayLeavesOrphans = true

func startGatewayServer(cmd *exec.Cmd) error { return cmd.Start() }
