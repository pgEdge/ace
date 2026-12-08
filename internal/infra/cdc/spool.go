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
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/pkg/logger"
)

// spoolSuffix ends the name of a spool file.
const spoolSuffix = ".spool"

// spoolTempSuffix ends the name of a new spool file until it is complete.
const spoolTempSuffix = ".spool.tmp"

// spoolLockName is the name of the lock file in the directory of a spool.
const spoolLockName = "lock"

// errSpoolBusy means that another open spool holds the lock of the spool
// directory.
var errSpoolBusy = errors.New("another ACE process uses the spool directory")

// spoolFile is the spool file of one tree.
type spoolFile struct {
	path   string
	schema string
	table  string
	oid    uint32
	gen    spoolGen
	size   int64
}

// spoolSource is the source of the changes in a spool: the replication
// slot on one node. Every node has a slot of the same name, and the nodes
// of two clusters can have the same names, so the name of the node and the
// system identifier of its server are also part of it.
type spoolSource struct {
	slot   string
	node   string
	system uint64
}

// String returns the source for a message.
func (s spoolSource) String() string {
	return fmt.Sprintf("slot %s of node %s (system identifier %d)", s.slot, s.node, s.system)
}

// errOtherSource means that a spool file has the changes of another source.
var errOtherSource = errors.New("the spool file is of another source")

// errOtherName means that the name of a spool file is not the name of its
// tree and generation.
var errOtherName = errors.New("the spool file does not have the name of its tree and generation")

// errReplayStopped is the result of an attempt of replay that does not
// start because its stop is done.
var errReplayStopped = errors.New("the replay of the spool is stopped")

// spool keeps the changes of the trees whose lock a command holds, in one
// file for each tree in the directory of its source. mtree listen appends the
// changes of such a tree to its file after the commit of the apply
// transaction and syncs the file before it confirms the position of the
// changes. So after the confirmation the file is the only copy of these
// changes, and a replay applies them when the lock of the tree is free
// again. A replay that commits removes the file.
//
// The apply transaction also writes a mark of the tree to the server, and
// the replay removes it in the transaction that applies the file. A mark
// that has no file here is an orphan: its changes are lost to this spool,
// and the replay marks all leaves of its tree dirty instead.
//
// A spool is used by one goroutine at a time, and a spool directory by one
// open spool at a time: the spool holds the lock of its directory until it
// is closed.
type spool struct {
	dir         string
	lock        *os.File
	source      spoolSource
	mtreeSchema string
	// maxBytes is the size limit of all files. It is checked before each
	// item, so the files can grow past it by the work of one item. Zero
	// means no limit.
	maxBytes int64
	// batchSize is the largest number of changes in one statement of a
	// replay, as in one batch of the stream. Zero or less means the
	// default of cdc_flush_batch_size.
	batchSize int
	files     map[string]*spoolFile
	size      int64
	// orphans are the marks of the slot on the server that have no file of
	// their generation in this spool, by tree and generation. Their changes
	// are lost here, so the replay marks all leaves of each such tree dirty.
	orphans map[string]*spoolOrphan
	// nextGen is the generation of the next new file of a tree, the one that
	// the last apply transaction gave to the mark of the tree.
	nextGen map[string]spoolGen
	// damaged are the files that cannot be read or whose header is damaged,
	// by file name. The name of a file comes from its tree and its
	// generation, so the mark of the file finds it.
	damaged map[string]string
	// spare are the good files of a tree that already has a file in files,
	// until the marks decide which file of the tree is used.
	spare []*spoolFile
	// host is the name of the ACE host, for the marks.
	host string
	// warnedFull is true after the warning that the spool is full.
	warnedFull bool
}

// spoolOrphan is a mark that has no file in the spool that the replay can
// apply, and the path and the size of the file of the mark that is not
// applied, if there is one: a damaged file, or a second file of the same
// tree. The size counts in the size of the spool until the file is removed.
type spoolOrphan struct {
	mark queries.SpoolMark
	file string
	size int64
}

// newSpool returns an empty spool of source in the directory dir, with no
// lock. A spool with no directory only marks the trees of its orphans.
func newSpool(dir string, source spoolSource, mtreeSchema string, maxBytes int64) *spool {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	return &spool{
		dir:         dir,
		source:      source,
		mtreeSchema: mtreeSchema,
		maxBytes:    maxBytes,
		files:       make(map[string]*spoolFile),
		orphans:     make(map[string]*spoolOrphan),
		nextGen:     make(map[string]spoolGen),
		damaged:     make(map[string]string),
		host:        host,
	}
}

// defaultSpoolDir returns the directory of the spool files when the config
// does not set one: the ace directory in the configuration directory of the
// user. A relative configuration directory, which a relative $HOME gives, is
// an error: it depends on the working directory of each command, so a
// listener and a drain could use two directories.
func defaultSpoolDir() (string, error) {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("no directory for the spool files of CDC: %w", err)
	}
	if !filepath.IsAbs(dir) {
		return "", fmt.Errorf("no directory for the spool files of CDC: the configuration directory %q is relative", dir)
	}
	return filepath.Join(dir, "ace", "spool"), nil
}

// openSpool opens the spool of source in base, and reads the files that it
// has. A temporary file that a crash left is removed. If a crash of the
// host lost the new name of a file after its changes were confirmed, the
// mark of the file finds no file when the marks are read, and all leaves of
// its tree are marked dirty. A file that cannot be read, or whose header is
// damaged, waits for the marks.
// A file of another source, or with a name that is not the name of its
// tree and its generation, is not a file of this spool: it stays in place
// with a warning and is not used. A new file always has a new name, so no
// file in the directory is replaced.
//
// Before it reads the directory, it takes the lock of the directory, and
// the spool holds it until it is closed. Two processes that read, append
// to and remove the same files can lose confirmed changes, so a second
// open of the same spool fails with errSpoolBusy. The lock is a flock on
// the lock file: it ends with the process also when the process does not
// close the spool.
func openSpool(base string, source spoolSource, mtreeSchema string, maxBytes int64) (_ *spool, err error) {
	sp := newSpool(spoolDirOf(base, source), source, mtreeSchema, maxBytes)
	if err := os.MkdirAll(sp.dir, 0o700); err != nil {
		return nil, fmt.Errorf("failed to create the spool directory %s: %w", sp.dir, err)
	}
	if sp.lock, err = lockSpoolDir(sp.dir); err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			sp.close()
		}
	}()
	entries, err := os.ReadDir(sp.dir)
	if err != nil {
		return nil, fmt.Errorf("failed to read the spool directory %s: %w", sp.dir, err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		path := filepath.Join(sp.dir, entry.Name())
		if strings.HasSuffix(entry.Name(), spoolTempSuffix) {
			logger.Warn("removing the incomplete spool file %s", path)
			sp.discard(path)
			continue
		}
		if !strings.HasSuffix(entry.Name(), spoolSuffix) {
			continue
		}
		// ACE writes only regular files. A read of another entry, such as
		// a named pipe, can wait without end while the spool holds the
		// lock of the directory.
		if !entry.Type().IsRegular() {
			logger.Warn("the spool directory has %s, which is not a regular file; it stays and is not used", path)
			continue
		}
		f, err := sp.readFile(path)
		if errors.Is(err, errOtherSource) || errors.Is(err, errOtherName) {
			logger.Warn("%v; it stays and is not used", err)
			continue
		}
		if err != nil {
			// The name of a file has its tree and its generation, so the
			// mark of the file finds it without its header. A file that no
			// mark finds was applied already or is not of this spool.
			logger.Warn("the spool file %s is damaged or cannot be read: %v", path, err)
			sp.damaged[entry.Name()] = path
			continue
		}
		tree := sp.treeOf(f.schema, f.table)
		if sp.files[tree] != nil {
			sp.spare = append(sp.spare, f)
			continue
		}
		sp.files[tree] = f
		sp.size += f.size
	}
	return sp, nil
}

// lockSpoolDir takes an exclusive flock on the lock file in dir without a
// wait, and returns the open lock file. The lock stays while the file is
// open. If another open file holds the lock, in this process or in another
// one, the error is errSpoolBusy.
func lockSpoolDir(dir string) (*os.File, error) {
	path := filepath.Join(dir, spoolLockName)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("failed to open the lock file of the spool %s: %w", path, err)
	}
	for {
		err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err == nil {
		return file, nil
	}
	file.Close()
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return nil, fmt.Errorf("%w %s", errSpoolBusy, dir)
	}
	return nil, fmt.Errorf("failed to lock the spool directory %s: %w", dir, err)
}

// close releases the lock of the spool directory. The spool must not be
// used after it.
func (sp *spool) close() {
	if sp == nil || sp.lock == nil {
		return
	}
	if err := sp.lock.Close(); err != nil {
		logger.Warn("failed to close the lock file of the spool %s: %v", sp.dir, err)
	}
	sp.lock = nil
}

// spoolDirOf returns the directory of the spool files of source in base:
// the slot, the system identifier and the node, one directory for each.
func spoolDirOf(base string, source spoolSource) string {
	return filepath.Join(base, spoolPathName(source.slot),
		strconv.FormatUint(source.system, 10), spoolPathName(source.node))
}

// spoolPathName returns name as the name of one directory: a separator is
// escaped, and so is a leading dot, so that "." and ".." are not special.
func spoolPathName(name string) string {
	s := url.PathEscape(name)
	if strings.HasPrefix(s, ".") {
		s = "%2E" + s[1:]
	}
	return s
}

// readFile reads the header of the spool file at path and checks its
// frames.
//
// A spool file gets its name only after its header is synced, so a header
// that is not complete or not valid is damage: it gives errBadFrame and the
// file is not changed. A header of another source gives errOtherSource. ACE
// writes the changes of a tree only to a file whose name has the tree and
// the generation of the file, so a file under another name gives
// errOtherName. In both cases the file is not changed.
// Bytes after the last good frame can be a torn last append, zero bytes, or
// a damaged frame with frames of confirmed changes after it. The reader
// cannot distinguish these cases, so the bytes are always replaced with a
// mark of all leaves, and the replay marks all leaves of the tree dirty.
// An error of the file system is returned as it is.
func (sp *spool) readFile(path string) (*spoolFile, error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var body []byte
	rd, err := newSpoolReader(file)
	if err == nil {
		body, err = rd.next()
	}
	// The end of the file right after the magic is a missing header.
	if err == io.EOF || errors.Is(err, errTornFrame) {
		return nil, fmt.Errorf("%w: the header is not complete", errBadFrame)
	}
	if err != nil {
		return nil, err
	}
	head, err := decodeHeader(body)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadFrame, err)
	}
	if head.schema == "" || head.table == "" || head.oid == 0 {
		return nil, fmt.Errorf("%w: the header has no table or OID", errBadFrame)
	}
	if head.source != sp.source {
		return nil, fmt.Errorf("%w: %s has the changes of %s.%s of %s, not of %s", errOtherSource, path, head.schema, head.table, head.source, sp.source)
	}
	if filepath.Base(path) != spoolFileName(sp.treeOf(head.schema, head.table), head.gen[:]) {
		return nil, fmt.Errorf("%w: %s has the changes of %s.%s", errOtherName, path, head.schema, head.table)
	}
	// The reader stops at the end of the file or at a frame that is not
	// complete or not valid; its end is the end of the last good frame.
	for {
		if _, err = rd.next(); err != nil {
			break
		}
	}
	size := rd.end
	if err != io.EOF {
		if !errors.Is(err, errTornFrame) && !errors.Is(err, errBadFrame) {
			return nil, err
		}
		logger.Warn("the spool file %s has an incomplete or damaged frame at byte %d; removing the bytes from it and marking all leaves of %s.%s dirty",
			path, rd.end, head.schema, head.table)
		if size, err = markTail(file, rd.end); err != nil {
			return nil, err
		}
	}
	return &spoolFile{path: path, schema: head.schema, table: head.table, oid: head.oid, gen: head.gen, size: size}, nil
}

// markTail replaces the bytes of file from position off to its end with a
// mark of all leaves, and returns the new size of the file. The mark is
// synced before the file is cut, and the cut is synced. So a crash at any
// step leaves a mark or bad bytes after the last good frame, and never a
// file that is cut without the mark.
func markTail(file *os.File, off int64) (int64, error) {
	mark := appendMarkAll(nil)
	if _, err := file.WriteAt(mark, off); err != nil {
		return 0, err
	}
	if err := file.Sync(); err != nil {
		return 0, err
	}
	size := off + int64(len(mark))
	if err := file.Truncate(size); err != nil {
		return 0, err
	}
	if err := file.Sync(); err != nil {
		return 0, err
	}
	return size, nil
}

// treeOf returns the quoted name of the tree table of the table schema.table.
func (sp *spool) treeOf(schema, table string) string {
	return pgx.Identifier{sp.mtreeSchema, fmt.Sprintf("ace_mtree_%s_%s", schema, table)}.Sanitize()
}

// pending reports whether the spool has a file or an orphan.
func (sp *spool) pending() bool {
	return len(sp.files) > 0 || len(sp.orphans) > 0
}

// adoptMarks takes the marks of the slot from the server and compares them
// with the files of the spool. The name of a file has its tree and its
// generation, so a mark finds its file by the name. A good file that has no
// mark was applied already, by a replay that committed before the file was
// removed: it is removed, or stays with a warning when it cannot be
// removed. A mark that has no good file of its name shows changes that the
// slot confirmed and that this spool cannot apply: the file is in another
// directory or on another host, a crash of the host removed it, or it is
// damaged. The mark becomes an orphan: the replay marks all leaves of its
// tree dirty, so the next update computes all its hashes again, and then
// the replay removes the file of the mark if there is one. A replay applies
// one file of a tree, so a second marked file of the same tree becomes an
// orphan in the same way. A damaged file that no mark finds stays with a
// warning: its header cannot be read, so it is not known to be a file of
// this spool.
func (sp *spool) adoptMarks(marks []queries.SpoolMark) error {
	found := make(map[string]*spoolFile)
	for _, f := range sp.files {
		found[filepath.Base(f.path)] = f
	}
	for _, f := range sp.spare {
		found[filepath.Base(f.path)] = f
	}
	sp.files = make(map[string]*spoolFile)
	sp.spare = nil
	sp.size = 0
	marked := make(map[string]bool)
	for _, m := range marks {
		marked[spoolFileName(m.Tree, m.Gen)] = true
	}
	for name, f := range found {
		if !marked[name] {
			logger.Info("removing the spool file %s: it has no mark, so its changes were applied", f.path)
			sp.discard(f.path)
			delete(found, name)
		}
	}
	for _, m := range marks {
		name := spoolFileName(m.Tree, m.Gen)
		f := found[name]
		if f != nil && sp.files[m.Tree] == nil {
			sp.files[m.Tree] = f
			sp.size += f.size
			continue
		}
		o := &spoolOrphan{mark: m}
		if f != nil {
			o.file = f.path
			o.size = f.size
			logger.Warn("the tree %s has a second spool file %s; all leaves of the tree will be marked dirty", m.Tree, f.path)
		} else if path, ok := sp.damaged[name]; ok {
			o.file = path
			if info, err := os.Stat(path); err == nil {
				o.size = info.Size()
			}
			delete(sp.damaged, name)
			logger.Warn("the spool file %s of the tree %s is damaged; all leaves of the tree will be marked dirty", path, m.Tree)
		} else {
			logger.Warn("a spool file of the tree %s, written in %s on host %s, is not in %s; all leaves of the tree will be marked dirty if the tree has not been built again",
				m.Tree, m.Dir, m.Host, sp.dir)
		}
		sp.size += o.size
		sp.orphans[orphanKey(m.Tree, m.Gen)] = o
	}
	for _, path := range sp.damaged {
		logger.Warn("the spool file %s is damaged and no mark finds it; it stays and is not used", path)
	}
	return nil
}

// orphanKey returns the key of the orphan of the generation gen of tree.
func orphanKey(tree string, gen []byte) string {
	return tree + "\x00" + string(gen)
}

// marksOf returns the marks that the apply transaction of works writes: one
// for each work that does not have the lock of its tree. A tree that has a
// file of the same OID gets the mark of that file again. A command on
// another host that does not have the file takes such a mark for a lost
// file: it marks all leaves of the tree dirty and removes the mark. The
// changes that came before are covered by that dirty mark, and the mark
// written again keeps the changes that come after it. Another tree gets a
// new generation for its next file. It returns the trees, their OIDs and
// the generations.
func (sp *spool) marksOf(works []*treeWork, locked []bool, oids []uint32) ([]string, []uint32, [][]byte, error) {
	var trees []string
	var treeOIDs []uint32
	var gens [][]byte
	for i, w := range works {
		if locked[i] {
			continue
		}
		if f := sp.files[w.tree]; f != nil && f.oid == oids[i] {
			trees = append(trees, w.tree)
			treeOIDs = append(treeOIDs, oids[i])
			gens = append(gens, append([]byte(nil), f.gen[:]...))
			continue
		}
		gen, err := newSpoolGen()
		if err != nil {
			return nil, nil, nil, err
		}
		sp.nextGen[w.tree] = gen
		trees = append(trees, w.tree)
		treeOIDs = append(treeOIDs, oids[i])
		gens = append(gens, gen[:])
	}
	return trees, treeOIDs, gens, nil
}

// newSpoolGen returns a new random generation.
func newSpoolGen() (spoolGen, error) {
	var gen spoolGen
	if _, err := rand.Read(gen[:]); err != nil {
		return gen, fmt.Errorf("failed to make a spool generation: %w", err)
	}
	return gen, nil
}

// full reports whether the files have reached the size limit.
func (sp *spool) full() bool {
	return sp.maxBytes > 0 && sp.size >= sp.maxBytes
}

// spoolTree is the work of an item on one tree that goes to the spool.
type spoolTree struct {
	ref     tableRef
	oid     uint32
	markAll bool
	changes []queries.MtreeKeyChange
}

// add appends the work of trees to their files and syncs each file. A new
// file is written complete with its header and its first frames before it
// gets its name. A file of the same tree with another OID is of an earlier
// tree of the table: it is removed first.
func (sp *spool) add(trees []spoolTree) error {
	for _, t := range trees {
		tree := sp.treeOf(t.ref.schema, t.ref.table)
		f := sp.files[tree]
		if f != nil && f.oid != t.oid {
			logger.Warn("removing the spool file %s of an earlier tree of %s.%s", f.path, f.schema, f.table)
			sp.remove(tree)
			f = nil
		}
		var buf []byte
		var gen spoolGen
		if f == nil {
			var ok bool
			if gen, ok = sp.nextGen[tree]; !ok {
				return fmt.Errorf("the tree %s has no mark for a new spool file", tree)
			}
			delete(sp.nextGen, tree)
			buf = append(buf, spoolMagic...)
			buf = appendHeader(buf, spoolHeader{source: sp.source, schema: t.ref.schema, table: t.ref.table, oid: t.oid, gen: gen})
		}
		for _, ch := range t.changes {
			var err error
			if buf, err = appendChange(buf, ch); err != nil {
				return err
			}
		}
		if f == nil {
			name := spoolFileName(tree, gen[:])
			f = &spoolFile{path: filepath.Join(sp.dir, name), schema: t.ref.schema, table: t.ref.table, oid: t.oid, gen: gen}
		}
		if t.markAll {
			buf = appendMarkAll(buf)
		}
		created := f.size == 0
		write := appendSynced
		if created {
			write = createSynced
		}
		if err := write(f.path, buf); err != nil {
			return fmt.Errorf("failed to write the spool file %s: %w", f.path, err)
		}
		if created {
			sp.files[tree] = f
			logger.Info("a command writes the hashes of the tree of %s.%s; keeping its changes in %s until the command ends",
				t.ref.schema, t.ref.table, f.path)
		}
		f.size += int64(len(buf))
		sp.size += int64(len(buf))
	}
	if sp.full() && !sp.warnedFull {
		sp.warnedFull = true
		logger.Warn("the spool files of %s have reached %d bytes; the apply waits for the locks of the trees until they are applied", sp.source, sp.maxBytes)
	}
	return nil
}

// spoolFileName returns the name of the spool file of the generation gen of
// tree. A table name can have any character and can be long, so the tree is
// a hash in the name. Each new file has a new random generation, so its name
// is not the name of any file that is already in the directory.
func spoolFileName(tree string, gen []byte) string {
	sum := sha256.Sum256([]byte(tree))
	return hex.EncodeToString(sum[:16]) + "-" + hex.EncodeToString(gen) + spoolSuffix
}

// appendSynced appends data to the file at path and syncs it.
func appendSynced(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

// createSynced creates the file at path with data. It writes data to a
// temporary file in the same directory, syncs it and gives it the name
// path. So a file at path is always complete, and only a temporary file
// can be incomplete. The directory is not synced: a crash of the host can
// remove the new file, and the mark of its tree on the server then has no
// file, so all leaves of the tree are marked dirty.
//
// A file at path is never replaced: the name of a new file has a new
// generation, so a file with this name is not a file of this spool.
func createSynced(path string, data []byte) error {
	if _, err := os.Lstat(path); err == nil {
		return fmt.Errorf("the file %s already exists", path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tmp := strings.TrimSuffix(path, spoolSuffix) + spoolTempSuffix
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	if cerr := file.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		if rerr := os.Remove(tmp); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			err = errors.Join(err, rerr)
		}
		return err
	}
	return nil
}

// remove drops the file of tree from the spool and deletes it.
func (sp *spool) remove(tree string) {
	f := sp.files[tree]
	if f == nil {
		return
	}
	sp.discard(f.path)
	delete(sp.files, tree)
	sp.release(f.size)
}

// release subtracts size bytes from the size of the spool.
func (sp *spool) release(size int64) {
	sp.size -= size
	if !sp.full() {
		sp.warnedFull = false
	}
}

// discard removes the file at path, which the spool does not use any more.
// A file that cannot be removed does not stop the work: it stays with a
// warning, and it is not used.
func (sp *spool) discard(path string) {
	if err := sp.removePath(path); err != nil {
		logger.Warn("%v; it stays and is not used", err)
	}
}

// removePath removes the file at path. The directory is not synced, so a
// crash of the host can bring the file back. Its mark is gone then, so the
// next open of the spool takes it for an applied file and removes it again.
func (sp *spool) removePath(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("failed to remove the spool file %s: %w", path, err)
	}
	return nil
}

// replay applies the files of the spool to their trees, one tree in one
// transaction, and removes each file after the commit. With wait it waits
// for the lock of each tree. Without it, a tree whose lock is not free
// keeps its file for a later replay.
//
// A file whose tree table no longer exists, or has another OID because the
// tree was built again, is removed with a warning: its changes are of a
// tree that is gone. The transaction that applies a file also removes the
// mark of its tree. An orphan gets all leaves of its tree marked dirty in
// the same way, and its file, if it has one, is removed.
//
// A deadlock or a serialization failure in the transaction of a tree is
// tried again a few times in a new transaction, as for the changes of the
// stream.
//
// When stop is done, replay starts no new transaction, not even a new
// attempt after a deadlock, and returns nil: the files and orphans that are
// left stay for a later replay. The transaction in progress uses ctx, so
// stop does not cancel it.
func (sp *spool) replay(ctx, stop context.Context, pool *pgxpool.Pool, wait bool) error {
	trees := make([]string, 0, len(sp.files))
	for tree := range sp.files {
		trees = append(trees, tree)
	}
	sort.Strings(trees)
	for _, tree := range trees {
		var applied bool
		what := "applying the spool file " + sp.files[tree].path
		err := retryApply(stop, what, func() error {
			if stop.Err() != nil {
				return errReplayStopped
			}
			var err error
			applied, err = sp.replayTree(ctx, pool, tree, wait)
			return err
		})
		if err != nil {
			if replayStopped(stop, what, err) {
				return nil
			}
			return err
		}
		if applied {
			sp.remove(tree)
		}
	}
	keys := make([]string, 0, len(sp.orphans))
	for key := range sp.orphans {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		o := sp.orphans[key]
		var done bool
		what := "marking all leaves of the tree " + o.mark.Tree + " dirty"
		err := retryApply(stop, what, func() error {
			if stop.Err() != nil {
				return errReplayStopped
			}
			var err error
			done, err = sp.replayOrphan(ctx, pool, o, wait)
			return err
		})
		if err != nil {
			if replayStopped(stop, what, err) {
				return nil
			}
			return err
		}
		if done {
			if o.file != "" {
				sp.discard(o.file)
				sp.release(o.size)
			}
			delete(sp.orphans, key)
		}
	}
	return nil
}

// replayStopped reports whether the replay ends without an error after the
// error err of the work what, because stop is done. The error of an attempt
// that ran is logged, because the stop hides it.
func replayStopped(stop context.Context, what string, err error) bool {
	if stop.Err() == nil {
		return false
	}
	if !errors.Is(err, errReplayStopped) {
		logger.Warn("%s failed: %v; the work stays for a later replay", what, err)
	}
	return true
}

// replayOrphan marks all leaves of the tree of an orphan dirty and removes
// its mark, in one transaction. It returns true when the orphan is done:
// the leaves are marked, or the tree is gone and only the mark is removed.
func (sp *spool) replayOrphan(ctx context.Context, pool *pgxpool.Pool, o *spoolOrphan, wait bool) (bool, error) {
	m := o.mark
	tree := m.Tree
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("failed to begin the transaction for the spool mark of %s: %w", tree, err)
	}
	defer tx.Rollback(ctx)

	gone := func() (bool, error) {
		logger.Info("removing the spool mark of %s: the tree was dropped or built again", tree)
		if err := sp.deleteMark(ctx, tx, tree, m.Gen); err != nil {
			return false, err
		}
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("failed to remove the spool mark of %s: %w", tree, err)
		}
		return true, nil
	}
	oid, found, err := queries.TreeOID(ctx, tx, tree)
	if err != nil {
		return false, err
	}
	if !found || oid != m.OID {
		return gone()
	}
	if locked, err := lockTreeForReplay(ctx, tx, tree, wait); err != nil || !locked {
		return false, err
	}
	exists, err := queries.RelationExists(ctx, tx, m.OID)
	if err != nil {
		return false, err
	}
	if !exists {
		return gone()
	}
	n, err := queries.MarkAllLeavesDirty(ctx, tx, tree)
	if err != nil {
		return false, fmt.Errorf("failed to mark all leaves of %s dirty: %w", tree, err)
	}
	if err := sp.deleteMark(ctx, tx, tree, m.Gen); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("failed to mark all leaves of %s dirty: %w", tree, err)
	}
	logger.Warn("marked all %d leaves of %s dirty: its spooled changes were not found", n, tree)
	return true, nil
}

// lockTreeForReplay takes the lock of tree in shared mode for tx. With wait
// it waits for the lock; without it, it returns false when the lock is not
// free.
func lockTreeForReplay(ctx context.Context, tx pgx.Tx, tree string, wait bool) (bool, error) {
	if wait {
		if err := queries.LockTreesShared(ctx, tx, []string{tree}); err != nil {
			return false, err
		}
		return true, nil
	}
	locked, _, err := queries.TryLockTreesShared(ctx, tx, []string{tree})
	if err != nil {
		return false, err
	}
	return locked[0], nil
}

// deleteMark removes the mark of the generation gen of tree for the slot of
// the spool, in tx.
func (sp *spool) deleteMark(ctx context.Context, tx pgx.Tx, tree string, gen []byte) error {
	return queries.DeleteSpoolMark(ctx, tx, sp.mtreeSchema, sp.source.slot, tree, gen)
}

// replayTree applies the file of tree in one transaction. It returns true
// when the file is to be removed: it was applied, or it is of a tree that
// is gone. When the table has no primary key now, all leaves of the tree
// are marked dirty in place of the changes of the file.
func (sp *spool) replayTree(ctx context.Context, pool *pgxpool.Pool, tree string, wait bool) (bool, error) {
	f := sp.files[tree]
	// The isolation level is set here and not taken from the server or the
	// role: under REPEATABLE READ or SERIALIZABLE the statements after the
	// lock of the tree keep a snapshot from before the lock and miss the
	// hashes and the leaves that a command committed before the lock was
	// taken.
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("failed to begin the replay of the spool file %s: %w", f.path, err)
	}
	defer tx.Rollback(ctx)

	// A tree dropped or built again after the file was written has none of
	// its changes. This is checked before the lock, because the lock of a
	// dropped tree is an error, and again under the lock, because a build
	// can commit while the lock waits. The second check looks for the OID
	// in pg_class: a lookup by name in this transaction can still give the
	// OID that it found before the wait.
	stale := func() (bool, error) {
		logger.Warn("removing the spool file %s: the tree of %s.%s was dropped or built again", f.path, f.schema, f.table)
		if err := sp.deleteMark(ctx, tx, tree, f.gen[:]); err != nil {
			return false, err
		}
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("failed to remove the spool mark of %s: %w", tree, err)
		}
		return true, nil
	}
	oid, found, err := queries.TreeOID(ctx, tx, tree)
	if err != nil {
		return false, err
	}
	if !found || oid != f.oid {
		return stale()
	}
	if locked, err := lockTreeForReplay(ctx, tx, tree, wait); err != nil || !locked {
		return false, err
	}
	exists, err := queries.RelationExists(ctx, tx, f.oid)
	if err != nil {
		return false, err
	}
	if !exists {
		return stale()
	}

	pk, err := queries.GetPrimaryKey(ctx, tx, f.schema, f.table)
	if err != nil {
		return false, fmt.Errorf("primary key of %s.%s: %w", f.schema, f.table, err)
	}
	if len(pk) == 0 {
		// The tree is the same, but the keys of the file cannot be put in
		// a leaf without a primary key. The slot has confirmed these
		// changes, so all leaves are marked dirty: none of them keeps a
		// hash that the changes made old.
		logger.Warn("%s.%s has no primary key now; marking all leaves of the tree dirty for the spool file %s", f.schema, f.table, f.path)
		if _, err := queries.MarkAllLeavesDirty(ctx, tx, tree); err != nil {
			return false, fmt.Errorf("failed to mark all leaves dirty for the spool file %s: %w", f.path, err)
		}
		if err := sp.deleteMark(ctx, tx, tree, f.gen[:]); err != nil {
			return false, err
		}
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("failed to commit the replay of the spool file %s: %w", f.path, err)
		}
		return true, nil
	}
	types, err := queries.GetCastTypes(ctx, tx, f.schema, f.table)
	if err != nil {
		return false, fmt.Errorf("cast types of %s.%s: %w", f.schema, f.table, err)
	}
	castTypes := make([]string, len(pk))
	for i, col := range pk {
		castTypes[i] = types[col]
		if castTypes[i] == "" {
			return false, fmt.Errorf("no cast type for the primary key column %s of %s.%s", col, f.schema, f.table)
		}
	}
	keyType := pgx.Identifier{sp.mtreeSchema, fmt.Sprintf("%s_%s_key_type", f.schema, f.table)}.Sanitize()

	n, err := sp.applyFile(ctx, tx, f, tree, keyType, castTypes)
	if err != nil {
		return false, err
	}
	if err := sp.deleteMark(ctx, tx, tree, f.gen[:]); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("failed to commit the replay of the spool file %s: %w", f.path, err)
	}
	logger.Info("applied %d spooled changes of %s.%s", n, f.schema, f.table)
	return true, nil
}

// applyFile applies the frames of f to tree in tx. It returns the number of
// changes.
func (sp *spool) applyFile(ctx context.Context, tx pgx.Tx, f *spoolFile, tree, keyType string, castTypes []string) (int, error) {
	file, err := os.Open(f.path)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	return sp.applyFrames(ctx, tx, f, io.LimitReader(file, f.size), tree, keyType, castTypes)
}

// applyFrames applies the frames that r reads from the file f to tree in
// tx, in statements of at most batchSize changes. A frame that is not
// complete or not valid, or a change whose key has another number of
// columns than the primary key now, cannot be put in a leaf: instead all
// leaves are marked dirty. An error of the read itself is returned, so that
// the transaction rolls back and the file stays: the frames after it can
// hold confirmed changes that exist only in the file. It returns the number
// of changes.
func (sp *spool) applyFrames(ctx context.Context, tx pgx.Tx, f *spoolFile, r io.Reader, tree, keyType string, castTypes []string) (int, error) {
	rd, err := newSpoolReader(r)
	if err != nil {
		return 0, fmt.Errorf("spool file %s: %w", f.path, err)
	}
	if _, err := rd.next(); err != nil {
		return 0, fmt.Errorf("failed to read the header of the spool file %s: %w", f.path, err)
	}

	batchSize := sp.batchSize
	if batchSize <= 0 {
		batchSize = FlushBatchSize
	}
	markAll := false
	var chunk []queries.MtreeKeyChange
	total := 0
	flush := func() error {
		sql, args, err := queries.UpdateMtreeCountersSQL(tree, keyType, castTypes, chunk)
		if err != nil || sql == "" {
			return err
		}
		// The statement has only the names of the tree, of its key type
		// and of the cast types, quoted; the keys are parameters.
		if _, err := tx.Exec(ctx, sql, args...); err != nil { // nosemgrep
			return fmt.Errorf("failed to apply the spool file %s: %w", f.path, err)
		}
		total += len(chunk)
		chunk = chunk[:0]
		return nil
	}
	for {
		body, err := rd.next()
		if err == io.EOF {
			break
		}
		if err != nil && !errors.Is(err, errTornFrame) && !errors.Is(err, errBadFrame) {
			return 0, fmt.Errorf("failed to read the spool file %s: %w", f.path, err)
		}
		var e spoolEntry
		if err == nil {
			e, err = decodeEntry(body)
		}
		if err != nil {
			logger.Warn("bad frame in the spool file %s: %v; marking all leaves of %s.%s dirty", f.path, err, f.schema, f.table)
			markAll = true
			break
		}
		if e.markAll || len(e.change.Key) != len(castTypes) {
			markAll = true
			continue
		}
		chunk = append(chunk, e.change)
		if len(chunk) >= batchSize {
			if err := flush(); err != nil {
				return 0, err
			}
		}
	}
	if err := flush(); err != nil {
		return 0, err
	}
	if markAll {
		if _, err := queries.MarkAllLeavesDirty(ctx, tx, tree); err != nil {
			return 0, fmt.Errorf("failed to mark all leaves dirty for the spool file %s: %w", f.path, err)
		}
	}
	return total, nil
}
