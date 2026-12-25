package liveapi

import (
	"bufio"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	authapi "github.com/SORNISITH/auth-api"
	dbconnector "github.com/SORNISITH/db-connector"
	"github.com/gin-gonic/gin"
)

type headerAuth struct{}

func (headerAuth) CurrentUser(c *gin.Context) (authapi.User, bool) {
	id := c.GetHeader("X-User")
	return authapi.User{ID: id}, id != ""
}
func (headerAuth) InjectUser() gin.HandlerFunc  { return func(*gin.Context) {} }
func (headerAuth) RequireAuth() gin.HandlerFunc { return func(*gin.Context) {} }

func testServer(t *testing.T, config Config) (*Module, func(user, query string, status int) *bufio.Scanner) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	config.Router, config.Auth = r, headerAuth{}
	m := New(config)
	if err := m.Init(); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(r)
	server.Config.WriteTimeout = 200 * time.Millisecond
	server.Start()
	t.Cleanup(func() { m.Close(); server.Close() })
	return m, func(user, query string, status int) *bufio.Scanner {
		t.Helper()
		q, _ := http.NewRequest("GET", server.URL+"/api/live?"+query, nil)
		q.Header.Set("X-User", user)
		w, err := http.DefaultClient.Do(q)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { w.Body.Close() })
		if w.StatusCode != status {
			t.Fatalf("%s %s: %d, want %d", user, query, w.StatusCode, status)
		}
		return bufio.NewScanner(w.Body)
	}
}

func next(t *testing.T, s *bufio.Scanner, want string) {
	t.Helper()
	for s.Scan() {
		if strings.Contains(s.Text(), want) {
			return
		}
	}
	t.Fatal("the connection ended before ", want)
}

func TestLive(t *testing.T) {
	m, open := testServer(t, Config{Ping: 50 * time.Millisecond, Allow: func(user authapi.User, topic string) bool { return topic == "team" && user.ID == "ann" }})
	open("", "", 400)
	open("", "topic=user:me", 401)
	open("bob", "topic=user:ann", 403)
	open("bob", "topic=public:news&topic=team", 403)

	ann, guest := open("ann", "topic=user:me&topic=team", 200), open("", "topic=public:news", 200)
	next(t, ann, "event: ready")
	next(t, guest, "event: ready")
	time.Sleep(400 * time.Millisecond) // longer than WriteTimeout
	for topic, text := range map[string]string{"user:bob": "secret", "user:ann": "a\nb", "public:news": "hello"} {
		if err := m.Publish(topic, "note", text); err != nil {
			t.Fatal(err)
		}
	}
	next(t, ann, `data: "a\nb"`)
	next(t, guest, `data: "hello"`)
	next(t, ann, ": ping")
	if m.Publish("team", "a\nb", 1) == nil || m.Publish("team", "a", func() {}) == nil {
		t.Error("a wrong event is sent")
	}
	if m.Online("user:ann") != 1 || m.Online("user:bob") != 0 {
		t.Error("wrong count")
	}
	m.Close()
	for ann.Scan() {
	}
	open("ann", "topic=team", 503)
	for range 100 {
		if m.Online("user:ann") == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Error("the page is still in the list")
}

func TestLimits(t *testing.T) {
	m, open := testServer(t, Config{MaxPerKey: 1, MaxOpen: 2})
	page := open("ann", "topic=user:me", 200)
	next(t, page, "ready")
	open("ann", "topic=user:me", 503)
	next(t, open("bob", "topic=user:me", 200), "ready")
	open("eve", "topic=user:me", 503)

	p, leave, ok := New(Config{}).join("x", []string{"a"})
	if !ok {
		t.Fatal("no place")
	}
	leave()
	slow := New(Config{})
	p, _, _ = slow.join("x", []string{"a"})
	for range 100 {
		_ = slow.Publish("a", "n", 1)
	}
	select {
	case <-p.gone:
	default:
		t.Error("a slow page is not closed")
	}
	_ = m
}

func TestManyServers(t *testing.T) {
	db, err := dbconnector.Open(t.Context(), dbconnector.Config{Dialect: dbconnector.SQLite, DSN: filepath.Join(t.TempDir(), "a.db")})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	one, _ := testServer(t, Config{DB: db.DB})
	two, open := testServer(t, Config{DB: db.DB})
	page := open("ann", "topic=user:me", 200)
	next(t, page, "event: ready")
	for _, text := range []string{"first", "second"} {
		if err := one.Publish("user:ann", "note", text); err != nil {
			t.Fatal(err)
		}
	}
	next(t, page, `data: "first"`)
	next(t, page, `data: "second"`)
	time.Sleep(2 * busEvery)
	if err := two.Publish("user:ann", "note", "third"); err != nil {
		t.Fatal(err)
	}
	for page.Scan() {
		if text := page.Text(); strings.Contains(text, "first") || strings.Contains(text, "second") {
			t.Fatal("an event came twice: ", text)
		} else if strings.Contains(text, "third") {
			return
		}
	}
}
