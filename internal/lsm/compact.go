package lsm

import (
	"fmt"
	"os"
)

func (db *DB) maybeCompact() error {
	if len(db.tables) < db.options.L0CompactionTrigger {
		return nil
	}

	expectedKeys := 0 // sizes the new table's bloom filter
	for _, table := range db.tables {
		expectedKeys += table.maxEntries()
	}

	var sources []Iterator
	for _, table := range db.tables {
		sources = append(sources, table.Iter())
	}

	merged := dropTombstonesIterator{NewMergeIterator(sources)}

	newName := fmt.Sprintf("%06d.sst", db.nextFileNumber)
	if _, err := WriteSSTable(db.path(newName), merged, expectedKeys); err != nil {
		return err
	}
	newTable, err := OpenSSTable(db.path(newName))
	if err != nil {
		return err
	}
	db.nextFileNumber++

	db.compactions++
	oldTables, oldNames := db.tables, db.tableNames
	db.tables = []*SSTable{newTable}
	db.tableNames = []string{newName}

	if err := db.writeManifest(); err != nil {
		return err
	}

	for position, oldTable := range oldTables {
		oldTable.Close()
		if err := os.Remove(db.path(oldNames[position])); err != nil {
			return err
		}
	}
	return nil
}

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
