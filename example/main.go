// Demo of live-api: go run ./example, then open http://127.0.0.1:8105
package main

import (
	_ "embed"
	"html/template"
	"log"
	"net/http"
	"time"

	authapi "github.com/SORNISITH/auth-api"
	liveapi "github.com/SORNISITH/live-api"
	themeui "github.com/SORNISITH/theme-ui"
	"github.com/gin-gonic/gin"
)

//go:embed index.html
var pageText string

var page = template.Must(template.New("page").Parse(pageText))

// demoAuth [Private]: everyone is the demo user, never use it in a real app.
type demoAuth struct{}

// CurrentUser [Private]: the demo user.
func (demoAuth) CurrentUser(*gin.Context) (authapi.User, bool) {
	return authapi.User{ID: "demo", Email: "demo@example.com", Username: "demo"}, true
}

// InjectUser [Private]: does nothing.
func (demoAuth) InjectUser() gin.HandlerFunc { return func(*gin.Context) {} }

// RequireAuth [Private]: lets everyone pass.
func (demoAuth) RequireAuth() gin.HandlerFunc { return func(*gin.Context) {} }

// check [Private]: stops the demo on a setup error.
func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	r := gin.New()
	check(themeui.New(themeui.Config{Router: r, Pick: func(c *gin.Context) themeui.Theme {
		name, _ := c.Cookie("theme")
		theme, _ := themeui.Find(name)
		return theme
	}}).Init())
	r.GET("/", func(c *gin.Context) {
		if name, set := c.GetQuery("theme"); set {
			if theme, ok := themeui.Find(name); ok {
				c.SetCookie("theme", theme.Name, 0, "/", "", false, true)
			} else {
				c.SetCookie("theme", "", -1, "/", "", false, true)
			}
			c.Redirect(http.StatusSeeOther, "/")
			return
		}
		name, _ := c.Cookie("theme")
		theme, _ := themeui.Find(name)
		c.Header("Content-Type", "text/html; charset=utf-8")
		if err := page.Execute(c.Writer, gin.H{"Themes": themeui.Themes, "Theme": theme}); err != nil {
			log.Print(err)
		}
	})
	live := liveapi.New(liveapi.Config{Router: r, Auth: demoAuth{}})
	check(live.Init())
	defer live.Close()
	r.POST("/demo/publish", func(c *gin.Context) {
		var in struct {
			Topic, Event, Text string
		}
		if err := c.ShouldBindJSON(&in); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON body"})
			return
		}
		if in.Topic == "" {
			in.Topic = "user:demo"
		}
		if in.Event == "" {
			in.Event = "order"
		}
		err := live.Publish(in.Topic, in.Event, map[string]any{"text": in.Text, "at": time.Now().Format("15:04:05")})
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"ok": true, "online": live.Online(in.Topic)})
	})
	check(r.Run("127.0.0.1:8105"))
}
