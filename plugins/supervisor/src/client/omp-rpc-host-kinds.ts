// What the launcher tests need to run the same job as a git checkout and as an ovnfs one.
import { spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

export type Kind = "git" | "ovnfs";
export const KINDS: Kind[] = ["git", "ovnfs"];

// A daemon of the test's own, under its home: the user's state, mount and settings are never used.
export function ovnfsEnv(home: string): Record<string, string> {
	return { OVNFS_STATE: path.join(home, "ovnfs-state"), OVNFS_MOUNT: path.join(home, "ovnfs-mount") };
}

export function ovnfs(env: Record<string, string | undefined>, ...args: string[]) {
	return spawnSync("ovnfs", args, { env, encoding: "utf8", timeout: 60_000 });
}

function probe(): boolean {
	const home = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "rpc-host-probe-")));
	const env = { PATH: process.env.PATH, HOME: home, ...ovnfsEnv(home) };
	fs.mkdirSync(path.join(home, "folder"));
	const opened = ovnfs(env, "new", "--name", "probe", path.join(home, "folder"));
	ovnfs(env, "stop");
	fs.rmSync(home, { recursive: true, force: true });
	return opened.status === 0;
}

// False where ovnfs is not installed or cannot mount.
export const hasOvnfs = probe();
