package evoke

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	headerEventType  = "Evoke-Event-Type"
	headerRecordedAt = "Evoke-Recorded-At"

	natsFetchBatch = 256
)

// natsStore is an EventStore backed by a NATS JetStream stream.
//
// Each event is a message on subject "<prefix>.<aggregateID>". The JetStream
// stream sequence is used as the global RecordedEvent.Sequence, and the
// per-subject filter gives the per-aggregate stream.
type natsStore struct {
	EventRegistry
	mu         sync.Mutex
	js         jetstream.JetStream
	stream     jetstream.Stream
	prefix     string
	timeout    time.Duration
	publishers []RecordedEventPublisher

	// set when the store owns an embedded server; see NewEmbeddedNATSStore
	nc   *nats.Conn
	srv  *server.Server
	lock *os.File
}

type NATSStoreConfig struct {
	// Name of the JetStream stream (default "EVOKE")
	Stream string
	// Subject prefix; events are stored on "<Prefix>.<aggregateID>" (default "evoke.events")
	SubjectPrefix string
	// Timeout for each JetStream operation (default 5s)
	Timeout time.Duration
	// ClientPort, if non-zero, makes the embedded server listen on this port
	// so external tools (e.g. `nats` CLI) can connect. Zero means no network listener.
	ClientPort int
	// LockWait is how long NewEmbeddedNATSStore waits for another process
	// to release the store directory, such as a previous run still shutting
	// down. Zero means fail at once with ErrStoreLocked.
	LockWait time.Duration
}

// ErrStreamStalled is returned when reading stops short of the messages the
// stream reported. It usually means the stream's state no longer matches its
// stored messages, as when two processes wrote the same store directory.
var ErrStreamStalled = errors.New("evoke: stream stopped delivering messages")

// NewNATSStore returns an EventStore backed by JetStream. The stream is created
// if it does not exist; an existing stream is used as-is and must capture
// "<SubjectPrefix>.>".
func NewNATSStore(js jetstream.JetStream, cfg NATSStoreConfig) (*natsStore, error) {
	if cfg.Stream == "" {
		cfg.Stream = "EVOKE"
	}
	if cfg.SubjectPrefix == "" {
		cfg.SubjectPrefix = "evoke.events"
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 5 * time.Second
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.Timeout)
	defer cancel()

	stream, err := js.Stream(ctx, cfg.Stream)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		stream, err = js.CreateStream(ctx, jetstream.StreamConfig{
			Name:     cfg.Stream,
			Subjects: []string{cfg.SubjectPrefix + ".>"},
			Storage:  jetstream.FileStorage,
		})
	}
	if err != nil {
		return nil, fmt.Errorf("stream %q: %w", cfg.Stream, err)
	}

	return &natsStore{
		js:      js,
		stream:  stream,
		prefix:  cfg.SubjectPrefix,
		timeout: cfg.Timeout,
	}, nil
}

// NewEmbeddedNATSStore runs a JetStream-enabled NATS server inside this process,
// persisting to storeDir, and returns a store connected to it in-process. Set
// ClientPort in cfg to expose a network port for external tools. Call Close to
// shut it down.
//
// Only one process may use storeDir at a time: it is locked until Close, and
// opening it while locked fails with ErrStoreLocked after cfg.LockWait.
func NewEmbeddedNATSStore(storeDir string, cfg NATSStoreConfig) (*natsStore, error) {
	lock, err := lockStoreDir(storeDir, cfg.LockWait)
	if err != nil {
		return nil, err
	}
	s, err := newEmbeddedNATSStore(storeDir, cfg)
	if err != nil {
		if lock != nil {
			_ = lock.Close()
		}
		return nil, err
	}
	s.lock = lock
	return s, nil
}

func newEmbeddedNATSStore(storeDir string, cfg NATSStoreConfig) (*natsStore, error) {
	opts := &server.Options{
		JetStream:  true,
		StoreDir:   storeDir,
		DontListen: cfg.ClientPort == 0,
		Port:       cfg.ClientPort,
		NoSigs:     true,
	}
	srv, err := server.NewServer(opts)
	if err != nil {
		return nil, fmt.Errorf("nats server: %w", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		return nil, errors.New("embedded nats server not ready")
	}

	nc, err := nats.Connect("", nats.InProcessServer(srv))
	if err != nil {
		srv.Shutdown()
		return nil, fmt.Errorf("nats connect: %w", err)
	}

	js, err := jetstream.New(nc)
	if err == nil {
		var s *natsStore
		s, err = NewNATSStore(js, cfg)
		if err == nil {
			s.nc, s.srv = nc, srv
			return s, nil
		}
	}
	nc.Close()
	srv.Shutdown()
	return nil, err
}

// Close shuts down the embedded server, if this store owns one, and then
// releases its directory. A store made with NewNATSStore does not own its
// connection, so Close does nothing.
func (s *natsStore) Close() error {
	if s.nc != nil {
		s.nc.Close()
	}
	if s.srv != nil {
		s.srv.Shutdown()
		s.srv.WaitForShutdown()
	}
	if s.lock != nil {
		err := s.lock.Close()
		s.lock = nil
		return err
	}
	return nil
}

// JetStream returns the store's JetStream context, so callers can use other
// JetStream features (key-value, object store) on the same connection. This
// is the only way to reach an embedded server that has no network listener.
func (s *natsStore) JetStream() jetstream.JetStream {
	return s.js
}

func (s *natsStore) RegisterPublisher(publisher RecordedEventPublisher) {
	s.publishers = append(s.publishers, publisher)
}

func (s *natsStore) subject(aggregateID uuid.UUID) string {
	return s.prefix + "." + aggregateID.String()
}

func (s *natsStore) appendEvents(aggregateID uuid.UUID, evs []Event) ([]RecordedEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(evs) == 0 {
		return nil, errors.New("no events to append")
	}

	out := make([]RecordedEvent, 0, len(evs))
	for _, e := range evs {
		data, err := json.Marshal(e)
		if err != nil {
			return nil, fmt.Errorf("Marshal: %w", err)
		}

		recordedAt := time.Now().Unix()
		eventType := TypeName(e)

		msg := nats.NewMsg(s.subject(aggregateID))
		msg.Data = data
		msg.Header.Set(headerEventType, eventType)
		msg.Header.Set(headerRecordedAt, strconv.FormatInt(recordedAt, 10))

		ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
		ack, err := s.js.PublishMsg(ctx, msg, jetstream.WithExpectStream(s.stream.CachedInfo().Config.Name))
		cancel()
		if err != nil {
			return nil, fmt.Errorf("PublishMsg: %w", err)
		}

		// Round-trip through the registry so recorded events look the same
		// whether they come from Record or from a load/replay.
		event, err := s.UnmarshalEvent(eventType, data)
		if err != nil {
			return nil, fmt.Errorf("UnmarshalEvent: %w", err)
		}

		out = append(out, RecordedEvent{
			Sequence:    int64(ack.Sequence),
			RecordedAt:  recordedAt,
			AggregateID: aggregateID,
			EventType:   eventType,
			Event:       event,
		})
	}
	return out, nil
}

func (s *natsStore) Record(aggregateID uuid.UUID, evs []Event) error {
	recs, err := s.appendEvents(aggregateID, evs)
	if err != nil {
		return err
	}

	for _, rec := range recs {
		for _, p := range s.publishers {
			err := p.Publish(rec, false)
			if err != nil {
				return fmt.Errorf("publish: %w", err)
			}
		}
	}

	return nil
}

func (s *natsStore) MustRecord(aggregateID uuid.UUID, evs []Event) {
	err := s.Record(aggregateID, evs)
	if err != nil {
		panic(err)
	}
}

// Returns all events for a given aggregate
func (s *natsStore) LoadStream(aggregateID uuid.UUID) ([]RecordedEvent, error) {
	var recs []RecordedEvent
	err := s.read(jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{s.subject(aggregateID)},
		DeliverPolicy:  jetstream.DeliverAllPolicy,
	}, func(rec RecordedEvent) error {
		recs = append(recs, rec)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return recs, nil
}

func (s *natsStore) ReplayFrom(seq int64, handler RecordedEventHandlerFunc) error {
	cfg := jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{s.prefix + ".>"},
		DeliverPolicy:  jetstream.DeliverAllPolicy,
	}
	if seq > 1 {
		cfg.DeliverPolicy = jetstream.DeliverByStartSequencePolicy
		cfg.OptStartSeq = uint64(seq)
	}
	return s.read(cfg, func(rec RecordedEvent) error {
		if err := handler(rec, true); err != nil {
			return fmt.Errorf("callback error: %w", err)
		}
		return nil
	})
}

// Return all events, not really a long term method here
func (s *natsStore) DebugEvents() ([]RecordedEvent, error) {
	var recs []RecordedEvent
	err := s.ReplayFrom(1, func(rec RecordedEvent, _ bool) error {
		recs = append(recs, rec)
		return nil
	})
	return recs, err
}

// read delivers every message currently matching cfg, in stream order, then
// returns. It does not wait for new messages.
func (s *natsStore) read(cfg jetstream.OrderedConsumerConfig, fn func(RecordedEvent) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()

	cons, err := s.stream.OrderedConsumer(ctx, cfg)
	if err != nil {
		return fmt.Errorf("OrderedConsumer: %w", err)
	}

	info, err := cons.Info(ctx)
	if err != nil {
		return fmt.Errorf("consumer Info: %w", err)
	}
	if info.NumPending == 0 {
		return nil
	}

	iter, err := cons.Messages(jetstream.PullMaxMessages(natsFetchBatch))
	if err != nil {
		return fmt.Errorf("Messages: %w", err)
	}
	defer iter.Stop()

	// Next blocks indefinitely; stop the iterator if no message arrives within
	// the timeout so a stalled read surfaces as an error instead of a hang.
	var stalled atomic.Bool
	watchdog := time.AfterFunc(s.timeout, func() {
		stalled.Store(true)
		iter.Stop()
	})
	defer watchdog.Stop()

	var got uint64
	for {
		msg, err := iter.Next()
		if err != nil && stalled.Load() {
			return fmt.Errorf("%w: got %d of %d messages, then none for %s", ErrStreamStalled, got, info.NumPending, s.timeout)
		}
		if err != nil {
			return fmt.Errorf("Next: %w", err)
		}
		got++
		watchdog.Reset(s.timeout)
		meta, err := msg.Metadata()
		if err != nil {
			return fmt.Errorf("Metadata: %w", err)
		}

		rec, err := s.recordedEvent(msg, meta)
		if err != nil {
			return err
		}
		if err := fn(rec); err != nil {
			return err
		}

		if meta.NumPending == 0 {
			break
		}
	}

	return nil
}

func (s *natsStore) recordedEvent(msg jetstream.Msg, meta *jetstream.MsgMetadata) (RecordedEvent, error) {
	aggregateID, err := uuid.Parse(msg.Subject()[len(s.prefix)+1:])
	if err != nil {
		return RecordedEvent{}, fmt.Errorf("parse aggregate id from subject %q: %w", msg.Subject(), err)
	}

	eventType := msg.Headers().Get(headerEventType)
	event, err := s.UnmarshalEvent(eventType, msg.Data())
	if err != nil {
		return RecordedEvent{}, fmt.Errorf("UnmarshalEvent: %w", err)
	}

	recordedAt := meta.Timestamp.Unix()
	if v := msg.Headers().Get(headerRecordedAt); v != "" {
		if ts, err := strconv.ParseInt(v, 10, 64); err == nil {
			recordedAt = ts
		}
	}

	return RecordedEvent{
		Sequence:    int64(meta.Sequence.Stream),
		RecordedAt:  recordedAt,
		AggregateID: aggregateID,
		EventType:   eventType,
		Event:       event,
	}, nil
}
