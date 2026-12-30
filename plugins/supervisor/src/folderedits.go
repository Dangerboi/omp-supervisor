package main

// What the user has edited in a job's folder since the job's snapshot.

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Past this many paths git is asked about the whole folder.
const teamPathsNamed = 100

// userOverlaps are, per job, the files it changes that the user has edited in the folder since the
// job's snapshot and not committed.
func userOverlaps(ctx context.Context, sides []teamSide) []teamSide {
	// Jobs can come from different worktrees; each is compared with the folder it came from.
	var out []teamSide
	for i, side := range sides {
		if !slices.ContainsFunc(sides[:i], func(other teamSide) bool { return other.root == side.root }) {
			from := slices.DeleteFunc(slices.Clone(sides), func(other teamSide) bool { return other.root != side.root })
			out = append(out, folderOverlaps(ctx, side.root, from)...)
		}
	}
	return out
}

func folderOverlaps(ctx context.Context, root string, sides []teamSide) []teamSide {
	changed := map[string]bool{}
	for _, side := range sides {
		for _, file := range side.files {
			changed[file] = true
		}
	}
	if len(changed) == 0 {
		return nil
	}
	args := []string{"--no-optional-locks", "status", "--porcelain=v1", "-z", "--no-renames", "--untracked-files=all"}
	if len(changed) <= teamPathsNamed {
		args = append(args, "--")
		for file := range changed {
			args = append(args, ":(literal)"+file)
		}
	}
	status, err := gitOutput(ctx, root, nil, args...)
	if err != nil {
		log.Printf("the changes in %s could not be listed: %v", root, err)
		return nil
	}
	edited := map[string]bool{}
	for _, entry := range strings.Split(status, "\x00") {
		if len(entry) > 3 {
			edited[entry[3:]] = true
		}
	}
	var out []teamSide
	for _, side := range sides {
		files := slices.DeleteFunc(slices.Clone(side.files), func(file string) bool { return !edited[file] })
		if files = differing(ctx, root, side.base, files); len(files) > 0 {
			out = append(out, teamSide{job: side.job, files: files})
		}
	}
	return out
}

// differing are the files whose content in the folder is not what the snapshot holds: an edit from
// before the snapshot is one the job has.
func differing(ctx context.Context, root, snapshot string, files []string) []string {
	if len(files) == 0 {
		return nil
	}
	before := map[string]string{}
	args := []string{"ls-tree", "-z", snapshot, "--"}
	for _, file := range files {
		args = append(args, ":(literal)"+file)
	}
	tree, err := gitOutput(ctx, root, nil, args...)
	if err != nil {
		log.Printf("the snapshot %s could not be listed: %v", snapshot, err)
		return nil
	}
	for _, entry := range strings.Split(tree, "\x00") {
		if meta, path, ok := strings.Cut(entry, "\t"); ok {
			before[path] = meta[strings.LastIndexByte(meta, ' ')+1:]
		}
	}
	// A file that is gone reads as "", like one the snapshot does not hold.
	now := map[string]string{}
	var regular []string
	for _, file := range files {
		info, err := os.Lstat(filepath.Join(root, file))
		switch {
		case err != nil:
		case info.Mode()&os.ModeSymlink != 0:
			// git holds a link's target, while hash-object of its path reads what it points to.
			target, err := os.Readlink(filepath.Join(root, file))
			if err == nil {
				var id strings.Builder
				if runGit(ctx, root, nil, strings.NewReader(target), &id, "hash-object", "--stdin") == nil {
					now[file] = strings.TrimSuffix(id.String(), "\n")
				}
			}
		case info.Mode().IsRegular():
			regular = append(regular, file)
		}
	}
	if len(regular) > 0 {
		ids, err := gitOutput(ctx, root, nil, append([]string{"hash-object", "--"}, regular...)...)
		if err == nil {
			for i, id := range strings.Split(ids, "\n") {
				now[regular[i]] = id
			}
		} else {
			if ctx.Err() != nil {
				log.Printf("the files in %s could not be read: %v", root, err)
				return nil
			}
			// One file that cannot be read fails them all, so each is read alone.
			for _, file := range regular {
				id, err := gitOutput(ctx, root, nil, "hash-object", "--", file)
				if err != nil {
					log.Printf("%s in %s could not be read: %v", file, root, err)
					id = before[file]
				}
				now[file] = id
			}
		}
	}
	return slices.DeleteFunc(files, func(file string) bool { return before[file] == now[file] })
}
