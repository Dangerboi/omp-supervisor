//go:build !linux && !darwin && !windows

package main

import (
	"context"
	"errors"
)

func measureLocalLoad(context.Context) (hostLoad, error) {
	return hostLoad{}, errors.New("this system's load cannot be measured")
}
