package main

import (
	"encoding/json"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

func l(s string) {
	fmt.Printf("%s  %s\n", time.Now(), s)
}

func main() {
	http.HandleFunc("/", handleHome)
	http.HandleFunc("/how-to", handleHowTo)
	http.HandleFunc("/ws/join", handleWsJoin)

	log.Fatal(http.ListenAndServe(":8080", nil))
}

func getUsername(w http.ResponseWriter, r *http.Request) string {
	usernames, ok := r.Header["Tailscale-User-Name"]
	if !ok || len(usernames) == 0 || usernames[0] == "" {
		http.Error(w, "user not found", 400)
		return ""
	}
	return usernames[0]
	//return usernames[0] + r.Header["User-Agent"][0]
}

func handleHowTo(w http.ResponseWriter, r *http.Request) {
	fmt.Println("how-to", r.Header["User-Agent"][0], getUsername(w, r))
	var tmplFile = "howto.tmpl"
	tmpl, err := template.New(tmplFile).ParseFiles(tmplFile)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	err = tmpl.Execute(w, map[string]string{})
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
}

func handleHome(w http.ResponseWriter, r *http.Request) {
	fmt.Println("home", r.Header["User-Agent"][0])
	username := getUsername(w, r)
	if username == "" {
		return
	}
	var tmplFile = "home.tmpl"
	tmpl, err := template.New(tmplFile).ParseFiles(tmplFile)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	err = tmpl.Execute(w, map[string]interface{}{
		"Username": username,
		"ID":       "home",
		"Admin":    username == "Fran Bull",
		//"Admin":    username == "Fran BullMozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36", // "Fran Bull",
	})
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
}

var upgrader = websocket.Upgrader{} // use default options

func handleWsJoin(w http.ResponseWriter, r *http.Request) {
	username := getUsername(w, r)
	if username == "" {
		return
	}
	c, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		l(fmt.Sprintf("upgrade errored: %v", err))
		http.Error(w, err.Error(), 500)
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	id := q.Get("id")
	if id == "" {
		http.Error(w, "no id", 400)
		return
	}
	gs := getGameState(id)
	gs.addPlayer(username, c)
	go func() { handleWsMessages(username, c, gs) }()
	gs.broadcastPlayers()
}

type player struct {
	Username string
	Guessed  bool
	Guess    string
	conn     *websocket.Conn
}

type wsMessage struct {
	Kind    string
	Content string
	Players map[string]*player
	Reveal  bool
}

func handleWsMessages(username string, c *websocket.Conn, gs *GameState) {
	for {
		mt, message, err := c.ReadMessage()
		if err != nil {
			l(fmt.Sprintf("read errored: %v", err))
			break
		}
		var m wsMessage
		err = json.Unmarshal(message, &m)
		if err != nil {
			l(fmt.Sprintf("unmarshal errored: %v", err))
			break
		}
		if m.Kind == "title" {
			gs.broadcast(mt, wsMessage{Kind: "title", Content: m.Content})
		}
		if m.Kind == "reveal" {
			gs.mu.Lock()
			gs.reveal = true
			gs.mu.Unlock()
			gs.broadcastPlayers()
		}
		if m.Kind == "hide" {
			gs.mu.Lock()
			gs.reveal = false
			gs.mu.Unlock()
			gs.broadcastPlayers()
		}
		if m.Kind == "reset" {
			gs.broadcast(mt, wsMessage{Kind: "reset", Content: ""})
			gs.mu.Lock()
			for _, v := range gs.players {
				v.Guessed = false
				v.Guess = ""
			}
			gs.mu.Unlock()
			gs.broadcastPlayers()
		}
		if m.Kind == "guess" {
			gs.mu.Lock()
			p := gs.players[username]
			p.Guess = m.Content
			p.Guessed = true
			gs.mu.Unlock()
			gs.broadcastPlayers()
		}
	}
}

// GameState keeps all the sockets and players on a page
type GameState struct {
	players map[string]*player
	reveal  bool
	mu      sync.Mutex
}

func (gs *GameState) setPlayer(username string, p *player) {
	gs.mu.Lock()
	defer gs.mu.Unlock()
	if gs.players == nil {
		gs.players = make(map[string]*player)
	}
	gs.players[username] = p
}

func (gs *GameState) getPlayer(username string) *player {
	gs.mu.Lock()
	defer gs.mu.Unlock()
	return gs.players[username]
}

func (gs *GameState) addPlayer(username string, c *websocket.Conn) {
	if gs.players == nil {
		gs.players = make(map[string]*player)
	}
	gs.players[username] = &player{
		Username: username,
		conn:     c,
	}
}

func (gs *GameState) broadcast(mt int, m wsMessage) {
	bs, err := json.Marshal(m)
	if err != nil {
		l(err.Error())
		return
	}
	gs.mu.Lock()
	defer gs.mu.Unlock()
	for _, v := range gs.players {
		v.conn.WriteMessage(mt, bs)
	}
}

func (gs *GameState) broadcastPlayers() {
	gs.broadcast(websocket.TextMessage, wsMessage{
		Kind:    "players",
		Players: gs.players,
		Reveal:  gs.reveal,
	})
}

// one game state per page id
var state map[string]*GameState

func getGameState(page string) *GameState {
	if state == nil {
		state = make(map[string]*GameState)
	}
	s, ok := state[page]
	if !ok {
		s = &GameState{}
		state[page] = s
	}
	return s
}
