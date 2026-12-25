package liveapi

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	dbtable "github.com/SORNISITH/db-table"
)

const (
	busEvery = 500 * time.Millisecond
	busBack  = 10 * time.Second // looks back so far: a late save and a slightly wrong clock lose nothing
	busKeep  = time.Minute
)

// note [Private]: one event for the other servers.
type note struct {
	ID        string `db:"id,key,size=26"`
	Server    string `db:"server,size=26"`
	Topic     string `db:"topic,size=191"`
	Message   string `db:"message"`
	CreatedAt int64  `db:"created_at,index"` // nanoseconds, always growing on one server
}

// bus [Private]: carries events between servers through the database.
type bus struct {
	module *Module
	table  dbtable.Table[note]
	me     string
	out    chan note
	stop   chan struct{}
	once   sync.Once
	busy   sync.WaitGroup
	seen   map[string]int64 // ID -> CreatedAt
	mu     sync.Mutex
	last   int64 // CreatedAt of the newest event
}

// openBus [Private]: creates the table and starts to send and read.
func (m *Module) openBus() error {
	b := &bus{module: m, me: rand.Text(), out: make(chan note, 1000), stop: make(chan struct{}), seen: map[string]int64{},
		table: dbtable.Table[note]{DB: m.config.DB, Dialect: m.config.Dialect, Name: m.config.Table}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := b.table.Sync(ctx); err != nil {
		return fmt.Errorf("live-api: %w", err)
	}
	m.bus = b
	b.busy.Go(b.send)
	b.busy.Go(b.read)
	return nil
}

// add [Private]: queues an event for the other servers.
func (b *bus) add(topic, message string) error {
	if len(topic) > 191 {
		return errors.New("live-api: the topic is too long, 191 letters at most")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.last = max(time.Now().UnixNano(), b.last+1)
	select {
	case b.out <- note{rand.Text(), b.me, topic, message, b.last}:
		return nil
	default:
		return errors.New("live-api: the database is too slow, other servers miss an event")
	}
}

// send [Private]: saves the queued events, also the last ones before the end.
func (b *bus) send() {
	for {
		select {
		case n := <-b.out:
			b.save(n)
		case <-b.stop:
			for {
				select {
				case n := <-b.out:
					b.save(n)
				default:
					return
				}
			}
		}
	}
}

// save [Private]: writes one event.
func (b *bus) save(n note) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.table.Insert(ctx, n); err != nil {
		b.module.config.Logger.Error("live-api: send to the other servers", "error", err)
	}
}

// read [Private]: looks for events of the other servers and deletes old ones.
func (b *bus) read() {
	tick := time.NewTicker(busEvery)
	defer tick.Stop()
	for cleaned := time.Now(); ; {
		select {
		case <-b.stop:
			return
		case now := <-tick.C:
			if err := b.look(now); err != nil {
				b.module.config.Logger.Warn("live-api: read from the other servers", "error", err)
			}
			if now.Sub(cleaned) < busKeep {
				continue
			}
			cleaned = now
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if _, err := b.table.Exec(ctx, "DELETE FROM {t} WHERE created_at < ?", now.Add(-busKeep).UnixNano()); err != nil {
				b.module.config.Logger.Warn("live-api: clean", "error", err)
			}
			cancel()
		}
	}
}

// look [Private]: gives new events to the pages of this server.
func (b *bus) look(now time.Time) error {
	b.module.mu.Lock()
	pages := b.module.total
	b.module.mu.Unlock()
	if pages == 0 {
		return nil // a new page loads its state after "ready"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	from := now.Add(-busBack).UnixNano()
	notes, err := b.table.Find(ctx, "WHERE created_at > ? AND server <> ? ORDER BY created_at", from, b.me)
	if err != nil {
		return err
	}
	for _, n := range notes {
		if _, known := b.seen[n.ID]; !known {
			b.seen[n.ID] = n.CreatedAt
			b.module.deliver(n.Topic, []byte(n.Message))
		}
	}
	for id, at := range b.seen {
		if at <= from {
			delete(b.seen, id)
		}
	}
	return nil
}

// end [Private]: saves the last events and stops.
func (b *bus) end() {
	b.once.Do(func() { close(b.stop) })
	b.busy.Wait()
}
