// Package liveapi:
//
//	live := liveapi.New(liveapi.Config{Router: r, Auth: auth})
//	err := live.Init()
//	live.Publish("user:"+user.ID, "order", order)
//
// Routes: GET /api/live?topic=user:me&topic=public:news
// Many servers: Config{DB: db.DB, Dialect: string(db.Dialect)}
// Custom: Config{Allow: func(user authapi.User, topic string) bool { return topic == "team" && user.ID != "" }}
package liveapi

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	authapi "github.com/SORNISITH/auth-api"
	"github.com/gin-gonic/gin"
)

// Config [Public]: settings and dependencies.
type Config struct {
	Router    gin.IRouter                                // r, or nil -> no route
	Auth      authapi.Authenticator                      // required with Router
	Prefix    string                                     // "/api/live" (default)
	Allow     func(user authapi.User, topic string) bool // more topics; "public:*" and the own "user:ID" are always open
	MaxOpen   int                                        // 10000 (default), open pages at once
	MaxPerKey int                                        // 20 (default), open pages of one user, or of one IP address without login
	DB        *sql.DB                                    // many servers: events go to the pages of all of them; nil (default) -> one server
	Dialect   string                                     // "sqlite" (default) | "postgres" | "mysql"
	Table     string                                     // "nz_live" (default), with DB
	Logger    *slog.Logger                               // slog.Default() (default)
	Ping      time.Duration                              // 15 * time.Second (default), keeps the connection open
	MaxAge    time.Duration                              // 30 * time.Minute (default), then the page connects again and the login is checked again
}

// Module [Public]: sends events to open pages.
type Module struct {
	config Config
	mu     sync.Mutex
	topics map[string]map[*page]bool
	open   map[string]int // pages of one key
	total  int
	closed bool
	bus    *bus // nil with one server
}

// page [Private]: one open page.
type page struct {
	events chan []byte
	gone   chan struct{} // closed when the page is too slow or the server stops
	once   sync.Once
}

// New [Public]: creates the module.
func New(config Config) *Module {
	if config.Prefix == "" {
		config.Prefix = "/api/live"
	}
	if config.MaxOpen <= 0 {
		config.MaxOpen = 10_000
	}
	if config.MaxPerKey <= 0 {
		config.MaxPerKey = 20
	}
	if config.Ping <= 0 {
		config.Ping = 15 * time.Second
	}
	if config.MaxAge <= 0 {
		config.MaxAge = 30 * time.Minute
	}
	if config.Dialect == "" {
		config.Dialect = "sqlite"
	}
	if config.Table == "" {
		config.Table = "nz_live"
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	return &Module{config: config, topics: map[string]map[*page]bool{}, open: map[string]int{}}
}

// Init [Public]: checks the config and mounts the route.
func (m *Module) Init() error {
	if m.config.DB != nil {
		if err := m.openBus(); err != nil {
			return err
		}
	}
	if m.config.Router == nil {
		return nil
	}
	if m.config.Auth == nil {
		return errors.New("live-api: Auth is required with Router")
	}
	m.config.Router.GET(m.config.Prefix, m.config.Auth.InjectUser(), m.handleLive)
	return nil
}

// Publish [Public]: sends an event to every open page of the topic; it never waits.
func (m *Module) Publish(topic, event string, value any) error {
	if event == "" || strings.ContainsAny(event, "\r\n") {
		return fmt.Errorf("live-api: wrong event name %q", event)
	}
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("live-api: %s: %w", event, err)
	}
	message := "event: " + event + "\ndata: " + string(data) + "\n\n"
	m.deliver(topic, []byte(message))
	if m.bus != nil {
		return m.bus.add(topic, message)
	}
	return nil
}

// deliver [Private]: gives a message to the open pages of this server.
func (m *Module) deliver(topic string, message []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for p := range m.topics[topic] {
		select {
		case p.events <- message:
		default:
			// Too slow: it connects again and loads the newest state.
			p.close()
		}
	}
}

// Online [Public]: returns the number of open pages of a topic on this server.
func (m *Module) Online(topic string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.topics[topic])
}

// Close [Public]: ends all connections, call it before http.Server.Shutdown.
func (m *Module) Close() {
	if m.bus != nil {
		m.bus.end()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	for _, pages := range m.topics {
		for p := range pages {
			p.close()
		}
	}
}

// close [Private]: ends the connection of the page.
func (p *page) close() { p.once.Do(func() { close(p.gone) }) }

// join [Private]: adds a page to its topics; leave removes it.
func (m *Module) join(key string, topics []string) (p *page, leave func(), ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.total >= m.config.MaxOpen || m.open[key] >= m.config.MaxPerKey {
		return nil, nil, false
	}
	p = &page{events: make(chan []byte, 32), gone: make(chan struct{})}
	m.total++
	m.open[key]++
	for _, topic := range topics {
		if m.topics[topic] == nil {
			m.topics[topic] = map[*page]bool{}
		}
		m.topics[topic][p] = true
	}
	return p, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.total--
		if m.open[key]--; m.open[key] == 0 {
			delete(m.open, key)
		}
		for _, topic := range topics {
			delete(m.topics[topic], p)
			if len(m.topics[topic]) == 0 {
				delete(m.topics, topic)
			}
		}
	}, true
}

// allowed [Private]: tells if the user can read the topic.
func (m *Module) allowed(user authapi.User, topic string) bool {
	return strings.HasPrefix(topic, "public:") || user.ID != "" && topic == "user:"+user.ID || m.config.Allow != nil && m.config.Allow(user, topic)
}

// handleLive [Route]: GET /api/live?topic=user:me
func (m *Module) handleLive(c *gin.Context) {
	user, signedIn := m.config.Auth.CurrentUser(c)
	key := "ip:" + c.ClientIP()
	if signedIn {
		key = "user:" + user.ID
	} else {
		user = authapi.User{}
	}
	topics := slices.Clone(c.QueryArray("topic"))
	if len(topics) == 0 || len(topics) > 20 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "1 to 20 topics"})
		return
	}
	for i, topic := range topics {
		if topic == "user:me" && signedIn {
			topics[i] = "user:" + user.ID
		}
		if !m.allowed(user, topics[i]) {
			if !signedIn {
				c.JSON(http.StatusUnauthorized, gin.H{"authenticated": false})
			} else {
				c.JSON(http.StatusForbidden, gin.H{"error": "topic not allowed"})
			}
			return
		}
	}
	p, leave, ok := m.join(key, topics)
	if !ok {
		c.Header("Retry-After", "30")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "too many open pages"})
		return
	}
	defer leave()

	h := c.Writer.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Accel-Buffering", "no") // nginx sends at once
	c.Status(http.StatusOK)
	control := http.NewResponseController(c.Writer)
	send := func(message []byte) bool {
		// The server can have a short WriteTimeout, this connection stays open.
		_ = control.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if _, err := c.Writer.Write(message); err != nil {
			return false
		}
		return control.Flush() == nil
	}
	// After "ready" the page loads its state again: events before it can be lost.
	if !send([]byte("retry: 2000\nevent: ready\ndata: {}\n\n")) {
		return
	}
	ping, end := time.NewTicker(m.config.Ping), time.NewTimer(m.config.MaxAge)
	defer ping.Stop()
	defer end.Stop()
	for {
		select {
		case message := <-p.events:
			if !send(message) {
				return
			}
		case <-ping.C:
			if !send([]byte(": ping\n\n")) {
				return
			}
		case <-p.gone:
			return
		case <-end.C:
			return
		case <-c.Request.Context().Done():
			return
		}
	}
}
