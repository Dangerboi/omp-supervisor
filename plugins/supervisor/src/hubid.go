package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var hubIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,80}$`)

// hubID names this hub in the ownership marker a host keeps for each checkout.
func hubID() (string, error) {
	dir := syncDataDir()
	path := filepath.Join(dir, "hub-id")
	if id, err := readHubID(path); !errors.Is(err, os.ErrNotExist) {
		return id, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(dir, "hub-id-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.WriteString(hex.EncodeToString(random[:]))
	if err := errors.Join(err, tmp.Sync(), tmp.Close()); err != nil {
		return "", err
	}
	// Linking fails when the file exists, so the first writer wins and none sees it half written.
	if err := os.Link(tmp.Name(), path); err != nil && !errors.Is(err, os.ErrExist) {
		return "", err
	}
	return readHubID(path)
}

func readHubID(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(data))
	if !hubIDPattern.MatchString(id) {
		return "", fmt.Errorf("%s does not hold a hub id; delete it and launch again", path)
	}
	return id, nil
}

func syncRepoKey(hub, commonDir string) string {
	sum := sha256.Sum256([]byte(hub + "\x00" + commonDir))
	return hex.EncodeToString(sum[:8])
}
