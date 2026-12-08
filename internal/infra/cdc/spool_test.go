// ///////////////////////////////////////////////////////////////////////////
//
// # ACE - Active Consistency Engine
//
// Copyright (C) 2023 - 2026, pgEdge (https://www.pgedge.com/)
//
// This software is released under the PostgreSQL License:
// https://opensource.org/license/postgresql
//
// ///////////////////////////////////////////////////////////////////////////

package cdc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// readSpool returns the header and the entries of the spool file at path.
func readSpool(t *testing.T, path string) (spoolHeader, []spoolEntry) {
	t.Helper()
	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()
	rd, err := newSpoolReader(file)
	require.NoError(t, err)
	body, err := rd.next()
	require.NoError(t, err)
	head, err := decodeHeader(body)
	require.NoError(t, err)
	var entries []spoolEntry
	for {
		body, err := rd.next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		e, err := decodeEntry(body)
		require.NoError(t, err)
		entries = append(entries, e)
	}
	return head, entries
}

// testSource is the source of the spools of the tests.
var testSource = spoolSource{slot: "s", node: "n1", system: 7300000000000000001}

// change returns the entry of a change with op and key.
func change(op string, key ...string) spoolEntry {
	return spoolEntry{change: queries.MtreeKeyChange{Op: op, Key: key}}
}

func TestSpoolAddAndOpen(t *testing.T) {
	base := t.TempDir()
	src := spoolSource{slot: "slot/1", node: "../n1", system: 1 << 63}
	sp, err := openSpool(base, src, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	assert.False(t, sp.pending())

	ref := tableRef{schema: "public", table: "My Table"}
	require.NoError(t, addTrees(t, sp, []spoolTree{{
		ref: ref, oid: 42,
		changes: []queries.MtreeKeyChange{{Op: queries.MtreeOpInsert, Key: []string{"1", "a\tb\n"}}},
	}}))
	// A key keeps its bytes, also when they are not UTF-8, and an empty
	// text stays a text.
	require.NoError(t, addTrees(t, sp, []spoolTree{{
		ref: ref, oid: 42, markAll: true,
		changes: []queries.MtreeKeyChange{{Op: queries.MtreeOpDelete, Key: []string{"caf\xe9", ""}}},
	}}))
	require.True(t, sp.pending())
	tree := sp.treeOf("public", "My Table")
	f := sp.files[tree]
	require.NotNil(t, f)
	assert.Equal(t, filepath.Join(base, "slot%2F1", "9223372036854775808", "%2E.%2Fn1"), filepath.Dir(f.path),
		"the names of the slot and of the node are escaped in the directory")

	head, entries := readSpool(t, f.path)
	assert.Equal(t, spoolHeader{source: src, schema: "public", table: "My Table", oid: 42, gen: f.gen}, head)
	assert.NotEqual(t, spoolGen{}, f.gen, "a new file gets a generation")
	assert.Equal(t, []spoolEntry{
		change(queries.MtreeOpInsert, "1", "a\tb\n"),
		change(queries.MtreeOpDelete, "caf\xe9", ""),
		{markAll: true},
	}, entries)

	info, err := os.Stat(f.path)
	require.NoError(t, err)
	assert.Equal(t, info.Size(), sp.size)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	names, err := os.ReadDir(sp.dir)
	require.NoError(t, err)
	require.Len(t, names, 2, "a new file leaves no temporary file")
	assert.Equal(t, filepath.Base(f.path), names[0].Name())
	assert.Equal(t, spoolLockName, names[1].Name())

	sp.close()
	again, err := openSpool(base, src, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(again.close)
	g := again.files[tree]
	require.NotNil(t, g)
	assert.Equal(t, *f, *g)
	assert.Equal(t, sp.size, again.size)

	for _, other := range []spoolSource{
		{slot: "slot2", node: src.node, system: src.system},
		{slot: src.slot, node: "n2", system: src.system},
		{slot: src.slot, node: src.node, system: 1},
	} {
		sp, err := openSpool(base, other, "ace", 0)
		require.NoError(t, err)
		t.Cleanup(sp.close)
		assert.False(t, sp.pending(), "the files of a source are not seen by %s", other)
	}
}

// Every node has a slot of the same name. The spools of two nodes, also of
// two clusters with the same node names, do not share their files, and a
// file of another source in the directory of a spool stays where it is and
// is not used.
func TestSpoolSourcesAreApart(t *testing.T) {
	base := t.TempDir()
	ref := tableRef{schema: "public", table: "t"}
	sources := []spoolSource{
		{slot: "ace_mtree_slot", node: "n1", system: 1},
		{slot: "ace_mtree_slot", node: "n2", system: 1},
		{slot: "ace_mtree_slot", node: "n1", system: 2},
	}
	paths := make([]string, len(sources))
	for i, src := range sources {
		sp, err := openSpool(base, src, "ace", 0)
		require.NoError(t, err)
		t.Cleanup(sp.close)
		ch := []queries.MtreeKeyChange{{Op: queries.MtreeOpDelete, Key: []string{strconv.Itoa(i)}}}
		require.NoError(t, addTrees(t, sp, []spoolTree{{ref: ref, oid: uint32(10 + i), changes: ch}}))
		paths[i] = sp.files[sp.treeOf("public", "t")].path
		sp.close()
	}
	for i, src := range sources {
		sp, err := openSpool(base, src, "ace", 0)
		require.NoError(t, err)
		t.Cleanup(sp.close)
		f := sp.files[sp.treeOf("public", "t")]
		require.NotNil(t, f, "the file of %s", src)
		assert.Equal(t, paths[i], f.path)
		assert.Equal(t, uint32(10+i), f.oid)
		head, entries := readSpool(t, f.path)
		assert.Equal(t, src, head.source)
		assert.Equal(t, []spoolEntry{change(queries.MtreeOpDelete, strconv.Itoa(i))}, entries)
		sp.close()
	}

	// A file of n2 put in the directory of n1.
	moved := filepath.Join(filepath.Dir(paths[0]), "moved"+spoolSuffix)
	data, err := os.ReadFile(paths[1])
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(moved, data, 0o600))
	sp, err := openSpool(base, sources[0], "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	f := sp.files[sp.treeOf("public", "t")]
	require.NotNil(t, f)
	assert.Equal(t, paths[0], f.path, "the file of another source is not used")
	_, err = os.Stat(moved)
	assert.NoError(t, err, "a file of another source is not removed")
}

// A file has the name of its tree and its generation. A file of the tree
// under another name is not used, and it stays as it is, also when its
// last frame is damaged.
func TestSpoolOpenFileUnderOtherName(t *testing.T) {
	base := t.TempDir()
	path := spoolWithChanges(t, base, 1)
	copied := filepath.Join(filepath.Dir(path), "copied"+spoolSuffix)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	data = append(data, 0, 0, 0)
	require.NoError(t, os.WriteFile(copied, data, 0o600))

	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	require.Len(t, sp.files, 1)
	assert.Equal(t, path, sp.files[sp.treeOf("public", "t")].path)
	for _, p := range []string{path, copied} {
		_, err = os.Stat(p)
		assert.NoError(t, err, "%s stays", p)
	}
	got, err := os.ReadFile(copied)
	require.NoError(t, err)
	assert.Equal(t, data, got, "a file under another name is not changed")
}

// One spool directory has one owner: an open of a spool that is open fails
// before it reads or changes a file, until the spool is closed. The spools
// of other sources are not affected.
func TestSpoolOpenIsExclusive(t *testing.T) {
	base := t.TempDir()
	path := spoolWithChanges(t, base, 1)
	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	require.True(t, sp.pending())
	require.NoError(t, os.WriteFile(filepath.Join(sp.dir, "x"+spoolTempSuffix), nil, 0o600))

	_, err = openSpool(base, testSource, "ace", 0)
	require.ErrorIs(t, err, errSpoolBusy)
	assert.Contains(t, err.Error(), sp.dir)
	_, err = os.Stat(filepath.Join(sp.dir, "x"+spoolTempSuffix))
	assert.NoError(t, err, "a spool that is busy is not read")

	other := testSource
	other.node = "n2"
	o, err := openSpool(base, other, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(o.close)
	o.close()

	sp.close()
	sp.close()
	again, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(again.close)
	assert.Equal(t, path, again.files[again.treeOf("public", "t")].path)
}

// An open that fails releases the lock of the directory.
func TestSpoolOpenErrorReleasesLock(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a file without permissions")
	}
	base := t.TempDir()
	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	sp.close()

	// The directory can be searched and written, so the lock is taken, but
	// it cannot be read.
	require.NoError(t, os.Chmod(sp.dir, 0o300))
	defer os.Chmod(sp.dir, 0o700)
	_, err = openSpool(base, testSource, "ace", 0)
	require.ErrorIs(t, err, os.ErrPermission)
	require.NoError(t, os.Chmod(sp.dir, 0o700))
	again, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(again.close)
	again.close()
}

func TestSpoolOpenCreatesMissingParents(t *testing.T) {
	root := t.TempDir()
	rootInfo, err := os.Stat(root)
	require.NoError(t, err)
	base := filepath.Join(root, "a", "b")

	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	for _, d := range []string{filepath.Join(root, "a"), base, sp.dir} {
		info, err := os.Stat(d)
		require.NoError(t, err)
		assert.True(t, info.IsDir())
		assert.Equal(t, os.FileMode(0o700), info.Mode().Perm(), d)
	}
	info, err := os.Stat(root)
	require.NoError(t, err)
	assert.Equal(t, rootInfo.Mode(), info.Mode(), "a directory that exists is not changed")
}

// A relative spool_dir is an error for a listener and for a drain, and
// nothing is created in the working directory.
func TestOpenSlotSpoolRefusesRelativeDir(t *testing.T) {
	wd := t.TempDir()
	t.Chdir(wd)
	for _, continuous := range []bool{true, false} {
		_, err := openSlotSpool("spool", 0, 10, testSource, "ace", continuous)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "absolute path")
	}
	_, err := os.Stat(filepath.Join(wd, "spool"))
	assert.ErrorIs(t, err, os.ErrNotExist)

	// An absolute directory that does not exist is no spool for a drain.
	sp, err := openSlotSpool(filepath.Join(wd, "abs"), 0, 10, testSource, "ace", false)
	require.NoError(t, err)
	assert.Nil(t, sp)
}

// A spool_max_mb whose size in bytes does not fit in an int64 is an error.
func TestOpenSlotSpoolRefusesTooLargeLimit(t *testing.T) {
	dir := t.TempDir()
	_, err := openSlotSpool(dir, math.MaxInt64>>20+1, 10, testSource, "ace", true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "spool_max_mb")

	sp, err := openSlotSpool(dir, math.MaxInt64>>20, 10, testSource, "ace", true)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	assert.Equal(t, int64(math.MaxInt64>>20)<<20, sp.maxBytes)
}

// A relative $HOME gives no default spool directory: a listener stops with
// an error, a drain has no spool to apply, and nothing is created in the
// working directory.
func TestOpenSlotSpoolRefusesRelativeDefaultDir(t *testing.T) {
	wd := t.TempDir()
	t.Chdir(wd)
	t.Setenv("HOME", "home")
	t.Setenv("XDG_CONFIG_HOME", "")

	_, err := openSlotSpool("", 0, 10, testSource, "ace", true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "relative")

	sp, err := openSlotSpool("", 0, 10, testSource, "ace", false)
	require.NoError(t, err)
	assert.Nil(t, sp)

	_, err = os.Stat(filepath.Join(wd, "home"))
	assert.ErrorIs(t, err, os.ErrNotExist)
}

// Bytes after the last good frame are replaced with a mark of all leaves,
// also when they are zero bytes: a confirmed frame can be damaged to zeros.
func TestSpoolOpenMarksIncompleteFrame(t *testing.T) {
	for name, tail := range map[string][]byte{
		"short head": {0, 0, 1},
		"short body": {0, 0, 0, 9, 1, 2, 3, 4, 'I'},
		"zeros":      make([]byte, 64),
	} {
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			sp, err := openSpool(base, testSource, "ace", 0)
			require.NoError(t, err)
			t.Cleanup(sp.close)
			ref := tableRef{schema: "public", table: "t"}
			var changes []queries.MtreeKeyChange
			for i := 0; i < 5000; i++ {
				changes = append(changes, queries.MtreeKeyChange{Op: queries.MtreeOpUpdate, Key: []string{"1"}})
			}
			require.NoError(t, addTrees(t, sp, []spoolTree{{ref: ref, oid: 7, changes: changes}}))
			f := sp.files[sp.treeOf("public", "t")]
			full := sp.size

			file, err := os.OpenFile(f.path, os.O_WRONLY|os.O_APPEND, 0)
			require.NoError(t, err)
			_, werr := file.Write(tail)
			cerr := file.Close()
			require.NoError(t, werr)
			require.NoError(t, cerr)

			sp.close()
			again, err := openSpool(base, testSource, "ace", 0)
			require.NoError(t, err)
			t.Cleanup(again.close)
			want := full + int64(len(appendMarkAll(nil)))
			assert.Equal(t, want, again.size)
			info, err := os.Stat(f.path)
			require.NoError(t, err)
			assert.Equal(t, want, info.Size())
			_, entries := readSpool(t, f.path)
			require.Len(t, entries, 5001)
			assert.Equal(t, spoolEntry{markAll: true}, entries[5000])
		})
	}
}

// A temporary file is a new file that a crash left before it got its
// name. Its changes were not confirmed, so it is removed.
func TestSpoolOpenRemovesTempFile(t *testing.T) {
	base := t.TempDir()
	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	tmp := filepath.Join(sp.dir, "partial"+spoolTempSuffix)
	require.NoError(t, os.WriteFile(tmp, []byte(spoolMagic+"\x00\x00"), 0o600))
	keep := filepath.Join(sp.dir, "notes.txt")
	require.NoError(t, os.WriteFile(keep, []byte("x"), 0o600))

	sp.close()
	again, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(again.close)
	assert.False(t, again.pending())
	_, err = os.Stat(tmp)
	assert.True(t, os.IsNotExist(err), "a temporary file is removed")
	_, err = os.Stat(keep)
	assert.NoError(t, err, "a file without the suffix is not touched")
}

// spoolWithChanges makes a spool in base with one file of n updates of the
// keys 0 to n-1, closes the spool and returns the path of the file.
func spoolWithChanges(t *testing.T, base string, n int) string {
	t.Helper()
	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	var changes []queries.MtreeKeyChange
	for i := 0; i < n; i++ {
		changes = append(changes, queries.MtreeKeyChange{Op: queries.MtreeOpUpdate, Key: []string{strconv.Itoa(i)}})
	}
	require.NoError(t, addTrees(t, sp, []spoolTree{{ref: tableRef{schema: "public", table: "t"}, oid: 7, changes: changes}}))
	sp.close()
	return sp.files[sp.treeOf("public", "t")].path
}

func TestSpoolOpenMarksDamagedFrame(t *testing.T) {
	for name, tc := range map[string]struct {
		// damage changes the file and returns the end of the last good
		// frame.
		damage func(t *testing.T, path string) int64
		// kept is the number of changes before the damaged frame.
		kept int
		// marks is the number of marks of all leaves after these changes.
		marks int
	}{
		// A complete frame at the end whose body does not match its CRC.
		"bad crc at the end": {kept: 5000, marks: 1, damage: func(t *testing.T, path string) int64 {
			info, err := os.Stat(path)
			require.NoError(t, err)
			file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
			require.NoError(t, err)
			defer file.Close()
			_, err = file.Write(append(appendFrame(nil, []byte{kindMarkAll})[:8:8], 'X'))
			require.NoError(t, err)
			return info.Size()
		}},
		// A changed byte in a frame in the middle: the frames after it
		// are valid.
		"bad byte in the middle": {kept: 2000, marks: 1, damage: func(t *testing.T, path string) int64 {
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			rd, err := newSpoolReader(bytes.NewReader(data))
			require.NoError(t, err)
			for i := 0; i < 2001; i++ {
				_, err := rd.next()
				require.NoError(t, err)
			}
			data[rd.end+9] ^= 0xff
			require.NoError(t, os.WriteFile(path, data, 0o600))
			return rd.end
		}},
		// The last frame, of a confirmed change, is damaged to zero
		// bytes; the size of the file does not change.
		"zeroed last frame": {kept: 4999, marks: 1, damage: func(t *testing.T, path string) int64 {
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			last, err := appendChange(nil, queries.MtreeKeyChange{Op: queries.MtreeOpUpdate, Key: []string{"4999"}})
			require.NoError(t, err)
			cut := len(data) - len(last)
			require.Equal(t, last, data[cut:])
			clear(data[cut:])
			require.NoError(t, os.WriteFile(path, data, 0o600))
			return int64(cut)
		}},
		// A crash after the mark was written over a torn frame and synced,
		// before the cut: the bytes after the mark are cut and marked too.
		"mark not cut": {kept: 5000, marks: 2, damage: func(t *testing.T, path string) int64 {
			info, err := os.Stat(path)
			require.NoError(t, err)
			file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
			require.NoError(t, err)
			defer file.Close()
			mark := appendMarkAll(nil)
			torn := withChange(nil)
			_, err = file.Write(append(mark, torn[len(mark):len(torn)-1]...))
			require.NoError(t, err)
			return info.Size() + int64(len(mark))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			path := spoolWithChanges(t, base, 5000)
			cut := tc.damage(t, path)

			again, err := openSpool(base, testSource, "ace", 0)
			require.NoError(t, err)
			t.Cleanup(again.close)
			info, err := os.Stat(path)
			require.NoError(t, err)
			mark := int64(len(appendMarkAll(nil)))
			assert.Equal(t, cut+mark, info.Size())
			assert.Equal(t, cut+mark, again.size)
			_, entries := readSpool(t, path)
			require.Len(t, entries, tc.kept+tc.marks)
			for _, e := range entries[tc.kept:] {
				assert.Equal(t, spoolEntry{markAll: true}, e,
					"the changes from the damaged frame are covered by a mark of all leaves")
			}
			assert.Equal(t, change(queries.MtreeOpUpdate, "0"), entries[0])
		})
	}
}

// A file gets its name only after its header is synced, so any problem of
// the header is damage. The open does not use the file, and the file stays
// as it is until the mark of its tree is found.
func TestSpoolOpenKeepsDamagedHeader(t *testing.T) {
	header := func() []byte {
		return appendHeader([]byte(spoolMagic), spoolHeader{source: testSource, schema: "a", table: "b", oid: 1})
	}
	for name, data := range map[string][]byte{
		"empty":            {},
		"short magic":      []byte(spoolMagic[:3]),
		"magic only":       []byte(spoolMagic),
		"short header":     []byte(spoolMagic + "\x00\x00"),
		"zeros":            make([]byte, 100),
		"not a spool file": []byte("{\"slot\":\"s\"}\n"),
		"bad header crc": func() []byte {
			b := header()
			b[len(b)-1] ^= 0xff
			return withChange(b)
		}(),
		// The length of the header points past the end of the file.
		"header length past the end": func() []byte {
			b := withChange(header())
			binary.BigEndian.PutUint32(b[len(spoolMagic):], uint32(len(b)))
			return b
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			sp, err := openSpool(base, testSource, "ace", 0)
			require.NoError(t, err)
			t.Cleanup(sp.close)
			path := filepath.Join(sp.dir, "bad"+spoolSuffix)
			require.NoError(t, os.WriteFile(path, data, 0o600))

			sp.close()
			again, err := openSpool(base, testSource, "ace", 0)
			require.NoError(t, err)
			t.Cleanup(again.close)
			assert.Empty(t, again.files)
			assert.Equal(t, path, again.damaged["bad"+spoolSuffix])
			got, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.Equal(t, data, got, "a damaged file stays as it is")
		})
	}
}

// withChange appends the frame of an insert of the key 1 to buf.
func withChange(buf []byte) []byte {
	buf, _ = appendChange(buf, queries.MtreeKeyChange{Op: queries.MtreeOpInsert, Key: []string{"1"}})
	return buf
}

// A file that cannot be read waits for the marks, as a damaged file does:
// the open does not fail, and the file is not changed. A file that no mark
// finds stays, and a mark finds its file by the name.
func TestSpoolOpenKeepsUnreadableFile(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a file without permissions")
	}
	base := t.TempDir()
	path := spoolWithChanges(t, base, 10)
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	tree := sp.treeOf("public", "t")
	mark := markOf(tree, sp.files[tree])
	sp.close()
	require.NoError(t, os.Chmod(path, 0))
	defer os.Chmod(path, 0o600)

	for _, marks := range [][]queries.SpoolMark{nil, {mark}} {
		sp, err := openSpool(base, testSource, "ace", 0)
		require.NoError(t, err)
		t.Cleanup(sp.close)
		assert.Empty(t, sp.files)
		assert.Equal(t, path, sp.damaged[filepath.Base(path)])
		require.NoError(t, sp.adoptMarks(marks))
		if marks == nil {
			assert.False(t, sp.pending(), "a file that no mark finds is not used")
		} else {
			o := sp.orphans[orphanKey(tree, mark.Gen)]
			require.NotNil(t, o)
			assert.Equal(t, path, o.file, "the mark finds the file by its name")
		}
		sp.close()
	}
	require.NoError(t, os.Chmod(path, 0o600))
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, before, after, "a file that cannot be read stays as it is")
}

// A file without a mark that cannot be removed does not stop the start: its
// changes are in the tree already, so it stays and is not used.
func TestSpoolAdoptMarksKeepsFileThatCannotBeRemoved(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can remove a file from a directory without permissions")
	}
	base := t.TempDir()
	path := spoolWithChanges(t, base, 1)
	dir := filepath.Dir(path)
	require.NoError(t, os.Chmod(dir, 0o500))
	defer os.Chmod(dir, 0o700)

	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	require.Len(t, sp.files, 1)
	require.NoError(t, sp.adoptMarks(nil))
	assert.False(t, sp.pending())
	assert.Zero(t, sp.size)
	_, err = os.Stat(path)
	assert.NoError(t, err, "the file stays")
}

// A temporary file that cannot be removed does not stop the start: it
// stays and is not used.
func TestSpoolOpenKeepsTempFileThatCannotBeRemoved(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can remove a file from a directory without permissions")
	}
	base := t.TempDir()
	path := spoolWithChanges(t, base, 1)
	dir := filepath.Dir(path)
	tmp := filepath.Join(dir, "partial"+spoolTempSuffix)
	require.NoError(t, os.WriteFile(tmp, []byte(spoolMagic), 0o600))
	require.NoError(t, os.Chmod(dir, 0o500))
	defer os.Chmod(dir, 0o700)

	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	assert.Len(t, sp.files, 1)
	_, err = os.Stat(tmp)
	assert.NoError(t, err, "the temporary file stays")
}

// A file whose changes are in the tree leaves the spool also when it cannot
// be removed: it stays and is not used.
func TestSpoolRemoveKeepsFileThatCannotBeRemoved(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can remove a file from a directory without permissions")
	}
	base := t.TempDir()
	path := spoolWithChanges(t, base, 1)
	dir := filepath.Dir(path)
	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	tree := sp.treeOf("public", "t")
	require.Contains(t, sp.files, tree)
	require.NoError(t, os.Chmod(dir, 0o500))
	defer os.Chmod(dir, 0o700)

	sp.remove(tree)
	assert.False(t, sp.pending())
	assert.Zero(t, sp.size)
	_, err = os.Stat(path)
	assert.NoError(t, err, "the file stays")
}

// A replay whose stop is done starts no transaction: the files and the
// orphans stay for a later replay.
func TestSpoolReplayStops(t *testing.T) {
	orphan := queries.SpoolMark{Tree: "other", OID: 8, Gen: make([]byte, len(spoolGen{}))}
	stop, cancel := context.WithCancel(context.Background())
	cancel()

	t.Run("file and orphan", func(t *testing.T) {
		base := t.TempDir()
		spoolWithChanges(t, base, 1)
		sp, err := openSpool(base, testSource, "ace", 0)
		require.NoError(t, err)
		t.Cleanup(sp.close)
		tree := sp.treeOf("public", "t")
		require.Contains(t, sp.files, tree)
		require.NoError(t, sp.adoptMarks([]queries.SpoolMark{markOf(tree, sp.files[tree]), orphan}))
		require.Len(t, sp.orphans, 1)

		require.NoError(t, sp.replay(context.Background(), stop, nil, true))
		assert.Contains(t, sp.files, tree)
		assert.Len(t, sp.orphans, 1)
	})
	t.Run("orphan only", func(t *testing.T) {
		sp, err := openSpool(t.TempDir(), testSource, "ace", 0)
		require.NoError(t, err)
		t.Cleanup(sp.close)
		require.NoError(t, sp.adoptMarks([]queries.SpoolMark{orphan}))
		require.Empty(t, sp.files)
		require.Len(t, sp.orphans, 1)

		require.NoError(t, sp.replay(context.Background(), stop, nil, true))
		assert.Len(t, sp.orphans, 1)
	})
}

// flipStop is a stop that is not done at its first check and is done at
// each later check.
type flipStop struct {
	context.Context
	checks int
}

func (s *flipStop) Err() error {
	s.checks++
	if s.checks == 1 {
		return nil
	}
	return context.Canceled
}

// When an attempt of replay runs and fails and the stop is done after it
// started, the replay ends without an error, keeps the file and logs the
// file and the error.
func TestSpoolReplayLogsFailureAfterStop(t *testing.T) {
	base := t.TempDir()
	spoolWithChanges(t, base, 1)
	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	tree := sp.treeOf("public", "t")
	require.Contains(t, sp.files, tree)
	require.NoError(t, sp.adoptMarks([]queries.SpoolMark{markOf(tree, sp.files[tree])}))
	path := sp.files[tree].path

	// No server listens on this socket, so the attempt fails.
	cfg, err := pgxpool.ParseConfig("port=1 connect_timeout=1")
	require.NoError(t, err)
	cfg.ConnConfig.Host = t.TempDir()
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	out, err := os.CreateTemp(t.TempDir(), "log")
	require.NoError(t, err)
	logger.SetOutput(out)
	t.Cleanup(func() {
		logger.SetOutput(os.Stderr)
		out.Close()
	})

	stop := &flipStop{Context: context.Background()}
	require.NoError(t, sp.replay(context.Background(), stop, pool, false))
	assert.Contains(t, sp.files, tree, "the file stays for a later replay")
	log, err := os.ReadFile(out.Name())
	require.NoError(t, err)
	assert.Contains(t, string(log), "applying the spool file "+path+" failed")
	assert.Contains(t, string(log), "failed to begin the replay of the spool file")
}

// A non-regular entry with the suffix of a spool file is not read: a read
// of a named pipe would wait without end. It stays and is not used.
func TestSpoolOpenSkipsNonRegularFile(t *testing.T) {
	base := t.TempDir()
	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	fifo := filepath.Join(sp.dir, "pipe"+spoolSuffix)
	require.NoError(t, syscall.Mkfifo(fifo, 0o600))
	sp.close()

	again, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(again.close)
	assert.Empty(t, again.files)
	assert.Empty(t, again.damaged)
	_, err = os.Lstat(fifo)
	assert.NoError(t, err, "the pipe stays")
}

// failingReader returns data and then err.
type failingReader struct {
	data []byte
	err  error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

func TestSpoolReaderReturnsReadError(t *testing.T) {
	ioErr := errors.New("input/output error")
	data := appendHeader([]byte(spoolMagic), spoolHeader{source: testSource, schema: "a", table: "b", oid: 1})
	data = withChange(data)

	_, err := newSpoolReader(&failingReader{data: data[:3], err: ioErr})
	assert.ErrorIs(t, err, ioErr)

	for _, cut := range []int{len(data) - 4, len(data) - 12} {
		rd, err := newSpoolReader(&failingReader{data: data[:cut], err: ioErr})
		require.NoError(t, err)
		_, err = rd.next()
		require.NoError(t, err)
		_, err = rd.next()
		assert.ErrorIs(t, err, ioErr, "an error of the read is not a torn frame")
	}

	rd, err := newSpoolReader(bytes.NewReader(data[:len(data)-4]))
	require.NoError(t, err)
	_, err = rd.next()
	require.NoError(t, err)
	_, err = rd.next()
	assert.ErrorIs(t, err, errTornFrame, "the end of the file inside a frame is a torn frame")
}

func TestSpoolNewOIDReplacesFile(t *testing.T) {
	sp, err := openSpool(t.TempDir(), testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	ref := tableRef{schema: "public", table: "t"}
	ch := []queries.MtreeKeyChange{{Op: queries.MtreeOpInsert, Key: []string{"1"}}}
	require.NoError(t, addTrees(t, sp, []spoolTree{{ref: ref, oid: 1, changes: ch}}))
	require.NoError(t, addTrees(t, sp, []spoolTree{{ref: ref, oid: 2, changes: ch}}))
	f := sp.files[sp.treeOf("public", "t")]
	head, entries := readSpool(t, f.path)
	assert.Equal(t, uint32(2), head.oid)
	assert.Len(t, entries, 1)
	info, err := os.Stat(f.path)
	require.NoError(t, err)
	assert.Equal(t, info.Size(), sp.size)
}

func TestSpoolFullAndRemove(t *testing.T) {
	sp, err := openSpool(t.TempDir(), testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	sp.maxBytes = 100
	ref := tableRef{schema: "public", table: "t"}
	var ch []queries.MtreeKeyChange
	for i := 0; i < 10; i++ {
		ch = append(ch, queries.MtreeKeyChange{Op: queries.MtreeOpInsert, Key: []string{"12345"}})
	}
	require.NoError(t, addTrees(t, sp, []spoolTree{{ref: ref, oid: 1, changes: ch}}))
	assert.True(t, sp.full())
	tree := sp.treeOf("public", "t")
	path := sp.files[tree].path
	sp.remove(tree)
	assert.False(t, sp.full())
	assert.False(t, sp.pending())
	assert.Equal(t, int64(0), sp.size)
	_, err = os.Stat(path)
	assert.True(t, os.IsNotExist(err))
}

func TestSpoolDecodeRejectsBadBodies(t *testing.T) {
	for name, body := range map[string][]byte{
		"empty":          {},
		"unknown kind":   {'X'},
		"mark with tail": {kindMarkAll, 0},
		"too many keys":  {kindInsert, 5, 1, 'a'},
		"text too long":  {kindInsert, 1, 9, 'a'},
		"extra bytes":    {kindInsert, 1, 1, 'a', 'b'},
	} {
		_, err := decodeEntry(body)
		assert.Error(t, err, name)
	}
	huge := binary.AppendUvarint([]byte{kindInsert}, 1<<63)
	assert.NotPanics(t, func() {
		_, err := decodeEntry(huge)
		assert.Error(t, err, "a huge number of keys")
	})
	// A count above the column limit is rejected even when the body has
	// one byte for each of its key columns.
	wide := binary.AppendUvarint([]byte{kindInsert}, maxSpoolKeyColumns+1)
	wide = append(wide, make([]byte, maxSpoolKeyColumns+1)...)
	_, err := decodeEntry(wide)
	assert.Error(t, err, "more key columns than a table can have")
	widest := binary.AppendUvarint([]byte{kindInsert}, maxSpoolKeyColumns)
	widest = append(widest, make([]byte, maxSpoolKeyColumns)...)
	e, err := decodeEntry(widest)
	require.NoError(t, err, "the largest number of key columns")
	assert.Len(t, e.change.Key, maxSpoolKeyColumns)
	_, err = decodeHeader([]byte{kindHeader, 1, 's'})
	assert.Error(t, err, "a header without its fields")
}

// statementTx records the number of changes in each statement of a replay
// and the number of marks of all leaves.
type statementTx struct {
	pgx.Tx
	sizes []int
	marks int
}

// Exec records the number of keys in the statement and sends nothing to a
// server. The first argument of a statement of a replay is the array of
// keys; the mark of all leaves has no arguments.
func (tx *statementTx) Exec(_ context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
	if len(args) == 0 {
		tx.marks++
		return pgconn.CommandTag{}, nil
	}
	tx.sizes = append(tx.sizes, len(args[0].([]string)))
	return pgconn.CommandTag{}, nil
}

// A replay returns an error of the read of the header or of a frame, and
// does not mark all leaves, so that its transaction rolls back and the file
// stays. A frame that is not complete or not valid marks all leaves.
func TestSpoolReplayReturnsReadError(t *testing.T) {
	ioErr := errors.New("input/output error")
	data := appendHeader([]byte(spoolMagic), spoolHeader{source: testSource, schema: "a", table: "b", oid: 1})
	data = withChange(data)
	whole := len(data)
	data = withChange(data)
	f := &spoolFile{path: "test.spool", schema: "a", table: "b", oid: 1}
	sp := &spool{}
	ctx := context.Background()

	tx := &statementTx{}
	_, err := sp.applyFrames(ctx, tx, f, &failingReader{data: data[:whole], err: ioErr}, "tree", "", []string{"integer"})
	assert.ErrorIs(t, err, ioErr, "an error of the read stops the replay")
	assert.Zero(t, tx.marks, "an error of the read does not mark all leaves")

	tx = &statementTx{}
	_, err = sp.applyFrames(ctx, tx, f, &failingReader{data: []byte(spoolMagic), err: ioErr}, "tree", "", []string{"integer"})
	assert.ErrorIs(t, err, ioErr, "an error of the read of the header is returned")
	assert.Zero(t, tx.marks, "an error of the read of the header does not mark all leaves")

	tx = &statementTx{}
	n, err := sp.applyFrames(ctx, tx, f, bytes.NewReader(data[:len(data)-4]), "tree", "", []string{"integer"})
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, 1, tx.marks, "an incomplete frame marks all leaves")

	bad := bytes.Clone(data)
	bad[len(bad)-1] ^= 0xff
	tx = &statementTx{}
	n, err = sp.applyFrames(ctx, tx, f, bytes.NewReader(bad), "tree", "", []string{"integer"})
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, 1, tx.marks, "a damaged frame marks all leaves")
}

// A replay puts at most batchSize changes in one statement, and zero means
// the default batch size.
func TestSpoolReplayUsesBatchSize(t *testing.T) {
	sp, err := openSpool(t.TempDir(), testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	ref := tableRef{schema: "public", table: "t"}
	var ch []queries.MtreeKeyChange
	for i := 0; i < 7; i++ {
		ch = append(ch, queries.MtreeKeyChange{Op: queries.MtreeOpInsert, Key: []string{strconv.Itoa(i)}})
	}
	require.NoError(t, addTrees(t, sp, []spoolTree{{ref: ref, oid: 1, changes: ch}}))
	tree := sp.treeOf("public", "t")

	sp.batchSize = 3
	tx := &statementTx{}
	n, err := sp.applyFile(context.Background(), tx, sp.files[tree], tree, "", []string{"integer"})
	require.NoError(t, err)
	assert.Equal(t, 7, n)
	assert.Equal(t, []int{3, 3, 1}, tx.sizes, "a statement has at most batchSize changes")

	sp.batchSize = 0
	tx = &statementTx{}
	n, err = sp.applyFile(context.Background(), tx, sp.files[tree], tree, "", []string{"integer"})
	require.NoError(t, err)
	assert.Equal(t, 7, n)
	assert.Equal(t, []int{7}, tx.sizes, "zero means the default batch size")
}

// addTrees gives each of trees that needs a new file a generation, as the
// apply transaction does with its marks, and adds trees to sp.
func addTrees(t *testing.T, sp *spool, trees []spoolTree) error {
	t.Helper()
	for _, tr := range trees {
		tree := sp.treeOf(tr.ref.schema, tr.ref.table)
		if f := sp.files[tree]; f == nil || f.oid != tr.oid {
			gen, err := newSpoolGen()
			require.NoError(t, err)
			sp.nextGen[tree] = gen
		}
	}
	return sp.add(trees)
}

// A damaged file that no mark finds stays where it is and is not used.
func TestSpoolDamagedFileWithoutMarkStays(t *testing.T) {
	base := t.TempDir()
	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	path := filepath.Join(sp.dir, "copied"+spoolSuffix)
	require.NoError(t, os.WriteFile(path, []byte(spoolMagic), 0o600))
	sp.close()

	again, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(again.close)
	require.NoError(t, again.adoptMarks(nil))
	assert.False(t, again.pending())
	_, err = os.Stat(path)
	assert.NoError(t, err, "a damaged file that no mark finds stays")
}

// markOf returns the mark of the file f of tree, as the server keeps it.
func markOf(tree string, f *spoolFile) queries.SpoolMark {
	return queries.SpoolMark{Tree: tree, OID: f.oid, Gen: append([]byte(nil), f.gen[:]...)}
}

// A new file of a tree has a new name, so it does not replace any file in
// the directory: not a file of another source with the name of the tree,
// not a damaged file of the tree, not a file of the tree under another
// name.
func TestSpoolNewFileKeepsOtherFiles(t *testing.T) {
	base := t.TempDir()
	other := testSource
	other.node = "n2"
	osp, err := openSpool(base, other, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(osp.close)
	ref := tableRef{schema: "public", table: "t"}
	require.NoError(t, addTrees(t, osp, []spoolTree{{ref: ref, oid: 7, changes: []queries.MtreeKeyChange{{Op: queries.MtreeOpDelete, Key: []string{"1"}}}}}))
	foreign := osp.files[osp.treeOf("public", "t")].path
	osp.close()

	sp, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(sp.close)
	tree := sp.treeOf("public", "t")
	gen, err := newSpoolGen()
	require.NoError(t, err)
	foreignData, err := os.ReadFile(foreign)
	require.NoError(t, err)
	ownData, err := os.ReadFile(spoolWithChanges(t, t.TempDir(), 1))
	require.NoError(t, err)
	files := map[string][]byte{
		filepath.Join(sp.dir, filepath.Base(foreign)):      foreignData,
		filepath.Join(sp.dir, spoolFileName(tree, gen[:])): []byte(spoolMagic),
		filepath.Join(sp.dir, "copied"+spoolSuffix):        ownData,
	}
	for path, b := range files {
		require.NoError(t, os.WriteFile(path, b, 0o600))
	}
	sp.close()

	again, err := openSpool(base, testSource, "ace", 0)
	require.NoError(t, err)
	t.Cleanup(again.close)
	require.NoError(t, again.adoptMarks(nil))
	require.False(t, again.pending())
	require.NoError(t, addTrees(t, again, []spoolTree{{ref: ref, oid: 7, changes: []queries.MtreeKeyChange{{Op: queries.MtreeOpInsert, Key: []string{"2"}}}}}))
	f := again.files[tree]
	require.NotNil(t, f)
	for path, b := range files {
		assert.NotEqual(t, path, f.path)
		got, err := os.ReadFile(path)
		require.NoError(t, err, "%s stays", path)
		assert.Equal(t, b, got, "%s is not changed", path)
	}
}

// Two good files of one tree in one directory: a file without a mark was
// applied and is removed, and of two marked files the replay applies one
// and marks all leaves dirty for the other.
func TestSpoolAdoptMarksSecondFile(t *testing.T) {
	setup := func(t *testing.T) (*spool, string, *spoolFile, *spoolFile) {
		base := t.TempDir()
		path := spoolWithChanges(t, base, 1)
		second := spoolWithChanges(t, t.TempDir(), 2)
		require.NoError(t, os.Rename(second, filepath.Join(filepath.Dir(path), filepath.Base(second))))
		sp, err := openSpool(base, testSource, "ace", 0)
		require.NoError(t, err)
		t.Cleanup(sp.close)
		tree := sp.treeOf("public", "t")
		byPath := make(map[string]*spoolFile)
		for _, f := range append([]*spoolFile{sp.files[tree]}, sp.spare...) {
			byPath[filepath.Base(f.path)] = f
		}
		require.Len(t, byPath, 2)
		return sp, tree, byPath[filepath.Base(path)], byPath[filepath.Base(second)]
	}

	t.Run("one mark", func(t *testing.T) {
		sp, tree, first, second := setup(t)
		require.NoError(t, sp.adoptMarks([]queries.SpoolMark{markOf(tree, second)}))
		assert.Equal(t, second.path, sp.files[tree].path)
		assert.Equal(t, second.size, sp.size)
		assert.Empty(t, sp.orphans)
		_, err := os.Stat(first.path)
		assert.True(t, os.IsNotExist(err), "the file without a mark is removed")
	})
	t.Run("two marks", func(t *testing.T) {
		sp, tree, first, second := setup(t)
		require.NoError(t, sp.adoptMarks([]queries.SpoolMark{markOf(tree, first), markOf(tree, second)}))
		assert.Equal(t, first.path, sp.files[tree].path)
		assert.Equal(t, first.size+second.size, sp.size, "the file of the orphan counts in the size")
		require.Len(t, sp.orphans, 1)
		o := sp.orphans[orphanKey(tree, second.gen[:])]
		require.NotNil(t, o)
		assert.Equal(t, second.path, o.file)
	})
}

// A new file is never written over a file with its name.
func TestCreateSyncedKeepsExistingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x"+spoolSuffix)
	require.NoError(t, os.WriteFile(path, []byte("old"), 0o600))
	require.Error(t, createSynced(path, []byte("new")))
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, []byte("old"), got)
}
