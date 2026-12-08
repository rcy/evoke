package evoke

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type testOpened struct{ Name string }
type testRenamed struct{ Name string }

func newTestNATSStore(t *testing.T) *natsStore {
	t.Helper()

	srv, err := server.NewServer(&server.Options{
		Port:      -1,
		JetStream: true,
		StoreDir:  t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(5 * time.Second) {
		t.Fatal("nats server not ready")
	}
	t.Cleanup(srv.Shutdown)

	nc, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}

	store, err := NewNATSStore(js, NATSStoreConfig{})
	if err != nil {
		t.Fatal(err)
	}
	RegisterEvent(store, &testOpened{})
	RegisterEvent(store, &testRenamed{})
	return store
}

type recordingPublisher struct{ recs []RecordedEvent }

func (p *recordingPublisher) Publish(rec RecordedEvent, replay bool) error {
	p.recs = append(p.recs, rec)
	return nil
}

func TestNATSStore(t *testing.T) {
	store := newTestNATSStore(t)
	pub := &recordingPublisher{}
	store.RegisterPublisher(pub)

	a := uuid.New()
	b := uuid.New()

	// empty stream
	recs, err := store.LoadStream(a)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 0 {
		t.Fatalf("expected empty stream, got %d", len(recs))
	}

	store.MustRecord(a, []Event{testOpened{Name: "a"}})
	store.MustRecord(b, []Event{testOpened{Name: "b"}})
	store.MustRecord(a, []Event{testRenamed{Name: "a2"}, testRenamed{Name: "a3"}})

	if len(pub.recs) != 4 {
		t.Fatalf("expected 4 published, got %d", len(pub.recs))
	}
	if pub.recs[3].Sequence != 4 || pub.recs[3].EventType != "testRenamed" {
		t.Fatalf("unexpected published rec: %+v", pub.recs[3])
	}

	recs, err = store.LoadStream(a)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 {
		t.Fatalf("expected 3 events for a, got %d", len(recs))
	}
	wantSeq := []int64{1, 3, 4}
	for i, rec := range recs {
		if rec.Sequence != wantSeq[i] {
			t.Errorf("rec %d: sequence %d, want %d", i, rec.Sequence, wantSeq[i])
		}
		if rec.AggregateID != a {
			t.Errorf("rec %d: aggregate %s, want %s", i, rec.AggregateID, a)
		}
		if rec.RecordedAt == 0 {
			t.Errorf("rec %d: missing RecordedAt", i)
		}
	}
	if ev, ok := recs[0].Event.(testOpened); !ok || ev.Name != "a" {
		t.Errorf("rec 0: got %#v", recs[0].Event)
	}
	if ev, ok := recs[2].Event.(testRenamed); !ok || ev.Name != "a3" {
		t.Errorf("rec 2: got %#v", recs[2].Event)
	}

	var replayed []int64
	err = store.ReplayFrom(2, func(rec RecordedEvent, replay bool) error {
		if !replay {
			t.Error("expected replay=true")
		}
		replayed = append(replayed, rec.Sequence)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(replayed) != 3 || replayed[0] != 2 || replayed[2] != 4 {
		t.Fatalf("ReplayFrom(2): got %v", replayed)
	}

	all, err := store.DebugEvents()
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 4 {
		t.Fatalf("DebugEvents: got %d", len(all))
	}
}

func TestNATSStoreManyEvents(t *testing.T) {
	store := newTestNATSStore(t)
	a := uuid.New()

	n := natsFetchBatch*2 + 10
	evs := make([]Event, n)
	for i := range evs {
		evs[i] = testRenamed{Name: "x"}
	}
	store.MustRecord(a, evs)

	recs, err := store.LoadStream(a)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != n {
		t.Fatalf("got %d, want %d", len(recs), n)
	}
	for i, rec := range recs {
		if rec.Sequence != int64(i+1) {
			t.Fatalf("rec %d: sequence %d", i, rec.Sequence)
		}
	}
}

func TestEmbeddedNATSStore(t *testing.T) {
	dir := t.TempDir()
	a := uuid.New()

	open := func() *natsStore {
		store, err := NewEmbeddedNATSStore(dir, NATSStoreConfig{})
		if err != nil {
			t.Fatal(err)
		}
		RegisterEvent(store, &testOpened{})
		RegisterEvent(store, &testRenamed{})
		return store
	}

	store := open()
	store.MustRecord(a, []Event{testOpened{Name: "a"}, testRenamed{Name: "a2"}})
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// reopen from the same directory: events persisted, sequence continues
	store = open()
	defer store.Close()

	store.MustRecord(a, []Event{testRenamed{Name: "a3"}})

	recs, err := store.LoadStream(a)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 {
		t.Fatalf("got %d events, want 3", len(recs))
	}
	if recs[2].Sequence != 3 {
		t.Errorf("sequence %d, want 3", recs[2].Sequence)
	}
	if ev, ok := recs[0].Event.(testOpened); !ok || ev.Name != "a" {
		t.Errorf("rec 0: got %#v", recs[0].Event)
	}
}

func TestEmbeddedNATSStoreJetStream(t *testing.T) {
	store, err := NewEmbeddedNATSStore(t.TempDir(), NATSStoreConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ctx := context.Background()
	obs, err := store.JetStream().CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: "files"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := obs.PutString(ctx, "hello", "world"); err != nil {
		t.Fatal(err)
	}
	got, err := obs.GetString(ctx, "hello")
	if err != nil || got != "world" {
		t.Fatalf("got %q, %v", got, err)
	}
}
