package main

import (
	"context"
	"io"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// ownSSHD returns the ssh arguments that reach an sshd of this test, started per connection without a port.
func ownSSHD(t *testing.T) []string {
	t.Helper()
	sshd := "/usr/sbin/sshd"
	for _, path := range []string{sshd, "/usr/bin/ssh-keygen", "/usr/bin/ssh"} {
		if _, err := os.Stat(path); err != nil {
			t.Skip("no OpenSSH server here")
		}
	}
	me, err := user.Current()
	if err != nil {
		t.Skip(err)
	}
	dir := t.TempDir()
	for _, name := range []string{"host", "user"} {
		if out, err := exec.Command("/usr/bin/ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", filepath.Join(dir, name)).CombinedOutput(); err != nil {
			t.Fatalf("ssh-keygen: %v: %s", err, out)
		}
	}
	config := filepath.Join(dir, "sshd_config")
	lines := []string{"HostKey " + filepath.Join(dir, "host"), "AuthorizedKeysFile " + filepath.Join(dir, "user.pub"), "StrictModes no", "UsePAM no", "PidFile none", "PermitUserRC no"}
	if err := os.WriteFile(config, []byte(strings.Join(lines, "\n")+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(sshd, "-t", "-f", config).CombinedOutput(); err != nil {
		t.Skipf("sshd cannot run here: %v: %s", err, out)
	}
	return []string{"-F", "none", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=" + os.DevNull,
		"-o", "IdentitiesOnly=yes", "-i", filepath.Join(dir, "user"), "-o", "ProxyCommand=" + sshd + " -i -f " + config, "-l", me.Username}
}

// On both loopback addresses the port would be free on one of them only, and omp could reach another program on the other.
func TestTheGatewayForwardListensWhereOmpConnects(t *testing.T) {
	if l, err := net.Listen("tcp", "[::1]:0"); err != nil {
		t.Skip("no IPv6 loopback here")
	} else {
		l.Close()
	}
	gateway, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.Close()
	go func() {
		for {
			conn, err := gateway.Accept()
			if err != nil {
				return
			}
			_, _ = io.WriteString(conn, "ours")
			conn.Close()
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	args := append(ownSSHD(t), forwardArgs(gateway.Addr().String())...)
	cmd := exec.CommandContext(ctx, "/usr/bin/ssh", append(args, "own-sshd", "cat")...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	said, err := os.Create(filepath.Join(t.TempDir(), "stderr"))
	if err != nil {
		t.Fatal(err)
	}
	defer said.Close()
	port, wait, err := startForward(ctx, cmd, said, "own-sshd", 20*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		stdin.Close()
		_ = wait()
	}()
	conn, err := net.Dial("tcp", "127.0.0.1:"+strconv.Itoa(port))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if got, _ := io.ReadAll(conn); string(got) != "ours" {
		t.Fatalf("read %q", got)
	}
	if other, err := net.Dial("tcp", "[::1]:"+strconv.Itoa(port)); err == nil {
		other.Close()
		t.Fatal("the forward also listens on ::1, so its port may belong to another program on 127.0.0.1")
	}
}
