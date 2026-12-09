package lsm

// Compaction keeps the number of tables small. Without it, every flush adds
// a table, and every Get for a missing key checks all of them.
//
// M1 policy: when there are L0CompactionTrigger tables, merge ALL of them
// into one ("full compaction"). Simple, and it lets us drop tombstones.
//
//	before:  000009.sst  a=3  c=DEL           (newest)
//	         000008.sst  a=2  b=1
//	         000007.sst  c=1  d=4
//	         000006.sst  a=1  d=2             (oldest)
//	after:   000010.sst  a=3  b=1  d=4        (c is gone for good)

// maybeCompact merges every table into one when there are too many.
// Caller holds db.mu. Called after every flush.
//
// TODO(you) — Task 11, Step 3:
//  1. If len(db.tables) < db.options.L0CompactionTrigger → return nil.
//  2. Build the sources: one Iter() per table, in db.tables order (newest
//     first — the merge iterator needs that to pick the newest version).
//  3. Wrap NewMergeIterator(sources) in a dropTombstones iterator (below):
//     tombstones are safe to drop ONLY because this merge includes every
//     table — no older table is left that could still hold the key.
//  4. name := fmt.Sprintf("%06d.sst", db.nextFileNumber)
//     WriteSSTable(db.path(name), iterator, expectedKeys) — for expectedKeys
//     use 1024 * len(db.tables) (a rough upper bound; it only sizes the bloom
//     filter). Then newTable, err := OpenSSTable(db.path(name)); db.nextFileNumber++.
//  5. Remember oldTables, oldNames := db.tables, db.tableNames.
//     Replace them: db.tables = []*SSTable{newTable}, db.tableNames = []string{name}.
//  6. db.writeManifest() — from this moment the new table is the truth.
//  7. Close every old table, then os.Remove(db.path(oldName)) for each.
//     (Windows can't delete an open file: close first.)
//
// Crash safety check: a crash before step 6 leaves the old MANIFEST pointing
// at the old tables (the new file is an unreferenced leftover). A crash after
// step 6 leaves the new table as the truth. Data is never lost either way.
func (db *DB) maybeCompact() error {
	return nil
}

// dropTombstonesIterator passes every entry through except deletes.
type dropTombstonesIterator struct {
	Iterator
}

func (iterator dropTombstonesIterator) Next() bool {
	for iterator.Iterator.Next() {
		if iterator.Iterator.Entry().Kind != KindDelete {
			return true
		}
	}
	return false
}
