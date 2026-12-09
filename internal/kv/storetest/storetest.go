package storetest

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
)

func Run(t *testing.T, open func(t *testing.T) kv.Store) {
	t.Helper()
	fresh := func(t *testing.T) kv.Store {
		s := open(t)
		t.Cleanup(func() { _ = s.Close() })
		return s
	}

	t.Run("PutGet", func(t *testing.T) {
		s := fresh(t)
		mustPut(t, s, "a", "1")
		wantValue(t, s, "a", "1")
	})

	t.Run("Missing", func(t *testing.T) {
		s := fresh(t)
		wantMissing(t, s, "nope")
	})

	t.Run("Overwrite", func(t *testing.T) {
		s := fresh(t)
		mustPut(t, s, "a", "1")
		mustPut(t, s, "a", "2")
		wantValue(t, s, "a", "2")
	})

	t.Run("Delete", func(t *testing.T) {
		s := fresh(t)
		mustPut(t, s, "a", "1")
		if err := s.Delete([]byte("a")); err != nil {
			t.Fatalf("Delete(a) = %v", err)
		}
		wantMissing(t, s, "a")
		if err := s.Delete([]byte("never")); err != nil {
			t.Fatalf("Delete(missing) = %v, want nil", err)
		}
	})

	t.Run("EmptyKey", func(t *testing.T) {
		s := fresh(t)
		if err := s.Put([]byte{}, []byte("x")); !errors.Is(err, kv.ErrEmptyKey) {
			t.Fatalf("Put(empty key) = %v, want ErrEmptyKey", err)
		}
	})

	t.Run("EmptyValue", func(t *testing.T) {
		s := fresh(t)
		if err := s.Put([]byte("a"), []byte{}); err != nil {
			t.Fatalf("Put(a, empty) = %v", err)
		}
		got, err := s.Get([]byte("a"))
		if err != nil || len(got) != 0 {
			t.Fatalf("Get(a) = %q, %v; want empty value, nil", got, err)
		}
	})

	t.Run("ScanRange", func(t *testing.T) {
		s := fresh(t)
		for _, k := range []string{"d", "b", "a", "c", "e"} {
			mustPut(t, s, k, "v"+k)
		}
		if err := s.Delete([]byte("e")); err != nil {
			t.Fatal(err)
		}
		wantScan(t, s, "b", "d", []string{"b", "c"})
		wantScanNilEnd(t, s, "b", []string{"b", "c", "d"})
	})

	t.Run("CopiesInput", func(t *testing.T) {
		s := fresh(t)
		v := []byte("x")
		if err := s.Put([]byte("a"), v); err != nil {
			t.Fatal(err)
		}
		v[0] = 'y'
		wantValue(t, s, "a", "x")
	})

	t.Run("CopiesOutput", func(t *testing.T) {
		s := fresh(t)
		mustPut(t, s, "a", "x")
		g, err := s.Get([]byte("a"))
		if err != nil {
			t.Fatal(err)
		}
		g[0] = 'y'
		wantValue(t, s, "a", "x")
	})

	t.Run("Concurrent", func(t *testing.T) {
		s := fresh(t)
		var workers sync.WaitGroup
		for worker := range 4 {
			workers.Go(func() {
				for round := range 200 {
					key := []byte(fmt.Sprintf("w%d-k%d", worker, round%10))
					if err := s.Put(key, []byte("v")); err != nil {
						t.Error(err)
						return
					}
					if _, err := s.Get(key); err != nil {
						t.Error(err)
						return
					}
					if err := s.Delete(key); err != nil {
						t.Error(err)
						return
					}
					if _, err := s.Scan(nil, nil); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		workers.Wait()
	})
}

func RunPersistent(t *testing.T, open func(t *testing.T, dir string) kv.Store) {
	t.Helper()

	t.Run("Reopen", func(t *testing.T) {
		dir := t.TempDir()
		s := open(t, dir)
		mustPut(t, s, "a", "1")
		mustPut(t, s, "b", "2")
		mustClose(t, s)
		s = open(t, dir)
		defer s.Close()
		wantValue(t, s, "a", "1")
		wantValue(t, s, "b", "2")
	})

	t.Run("DeleteSurvivesReopen", func(t *testing.T) {
		dir := t.TempDir()
		s := open(t, dir)
		mustPut(t, s, "a", "1")
		if err := s.Delete([]byte("a")); err != nil {
			t.Fatal(err)
		}
		mustClose(t, s)
		s = open(t, dir)
		defer s.Close()
		wantMissing(t, s, "a")
	})
}

func mustPut(t *testing.T, s kv.Store, k, v string) {
	t.Helper()
	if err := s.Put([]byte(k), []byte(v)); err != nil {
		t.Fatalf("Put(%q) = %v", k, err)
	}
}

func mustClose(t *testing.T, s kv.Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatalf("Close() = %v", err)
	}
}

func wantValue(t *testing.T, s kv.Store, k, want string) {
	t.Helper()
	got, err := s.Get([]byte(k))
	if err != nil {
		t.Fatalf("Get(%q) error = %v, want %q", k, err, want)
	}
	if !bytes.Equal(got, []byte(want)) {
		t.Fatalf("Get(%q) = %q, want %q", k, got, want)
	}
}

func wantMissing(t *testing.T, s kv.Store, k string) {
	t.Helper()
	if got, err := s.Get([]byte(k)); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("Get(%q) = %q, %v; want ErrNotFound", k, got, err)
	}
}

func wantScan(t *testing.T, s kv.Store, start, end string, want []string) {
	t.Helper()
	got, err := s.Scan([]byte(start), []byte(end))
	checkScan(t, start+".."+end, got, err, want)
}

func wantScanNilEnd(t *testing.T, s kv.Store, start string, want []string) {
	t.Helper()
	got, err := s.Scan([]byte(start), nil)
	checkScan(t, start+"..", got, err, want)
}

func checkScan(t *testing.T, label string, got []kv.KV, err error, want []string) {
	t.Helper()
	if err != nil {
		t.Fatalf("Scan(%s) error = %v", label, err)
	}
	keys := make([]string, len(got))
	for i, p := range got {
		keys[i] = string(p.Key)
		if string(p.Value) != "v"+keys[i] {
			t.Errorf("Scan(%s)[%d] value = %q, want %q", label, i, p.Value, "v"+keys[i])
		}
	}
	if len(keys) != len(want) {
		t.Fatalf("Scan(%s) keys = %v, want %v", label, keys, want)
	}
	for i := range want {
		if keys[i] != want[i] {
			t.Fatalf("Scan(%s) keys = %v, want %v", label, keys, want)
		}
	}
}
