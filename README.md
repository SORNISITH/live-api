# live-api: Live events for open pages

**[Example](https://sornisith.github.io/example/live-api)**

Send events from Go to open pages at once: a new order, a message, a position on a map. It uses Server-Sent Events, so the browser connects again by itself and no library is needed.

## Configuration

```go
live := liveapi.New(liveapi.Config{Router: r, Auth: auth})
err := live.Init()
err = live.Publish("user:"+user.ID, "order", order)
defer live.Close() // before http.Server.Shutdown
```

### Config

| Field | Type | Default |
| --- | --- | --- |
| `Router` | `gin.IRouter` | none = no route |
| `Auth` | `authapi.Authenticator` | required with `Router` |
| `DB` | `*sql.DB` | none = one server; with it events go to the pages of all servers |
| `Dialect` | `string` | `"sqlite"`, `"postgres"`, `"mysql"` |
| `Table` | `string` | `"nz_live"` |
| `Logger` | `*slog.Logger` | `slog.Default()` |
| `Prefix` | `string` | `"/api/live"` |
| `Allow` | `func(user authapi.User, topic string) bool` | only `public:*` and the own `user:ID` |
| `MaxOpen` | `int` | `10000` open pages |
| `MaxPerKey` | `int` | `20` for each user or IP address |
| `Ping` | `time.Duration` | `15s` |
| `MaxAge` | `time.Duration` | `30m`, then the page connects again |

## Custom

```go
liveapi.Config{Allow: func(user authapi.User, topic string) bool {
	return topic == "shop" && perms.Can(user.ID, "shop", "manage")
}}
```

## API

- `liveapi.New(config Config) *Module`, `(m *Module) Init() error`
- `Publish(topic, event string, value any) error`: never waits
- `Online(topic) int`, `Close()`

## Endpoints

| Method | Path | Returns |
| --- | --- | --- |
| `GET` | `/api/live?topic=user:me&topic=public:news` | events; `401` `403` topic not allowed; `503` too many |

## In the page

```js
const live = new EventSource("/api/live?topic=user:me")
live.addEventListener("ready", load) // load the newest state, also after a lost connection
live.addEventListener("order", e => show(JSON.parse(e.data)))
addEventListener("pagehide", () => live.close())                         // a browser has 6 connections, left pages keep theirs
addEventListener("pageshow", e => { if (e.persisted) location.reload() }) // "Back"
```

## Limits

- More than one server: set `DB`. Events of other servers come a moment later. `Online` counts only this server.
- Events are not saved: load the state again on `ready`.
- Without HTTPS (HTTP/2) a browser opens only 6 connections to one address.
