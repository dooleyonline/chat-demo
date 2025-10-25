package main

import (
	"log/slog"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/labstack/echo/v4"
)

// type Hub struct {
// 	rooms map[string]map[*Client]bool

// 	broadcast chan *Message

// 	register chan *Client

// 	unregister chan *Client
// }

var (
	// connMap stores connections per room ID.
	// A mutex is used to protect concurrent access.
	connMap  = make(map[string][]*websocket.Conn)
	mu       sync.Mutex
	upgrader = websocket.Upgrader{}
)

func main() {
	e := echo.New()
	e.HideBanner = true
	e.HidePort = true

	// Serve the frontend static files. This allows you to navigate to
	// http://localhost:8080/your-room-name and it will serve index.html.
	e.Static("/", "frontend")
	e.File("/:roomId", "frontend/index.html")

	// The WebSocket endpoint
	e.GET("/:roomId/ws", handleConnections)

	slog.Info("Server starting on http://localhost:8080")
	e.Logger.Fatal(e.Start(":8080"))
}

var m sync.Map

func handleConnections(c echo.Context) error {
	roomID := c.Param("roomId")
	if roomID == "" {
		return c.String(http.StatusBadRequest, "Room ID is required")
	}

	conn, err := upgrader.Upgrade(c.Response(), c.Request(), nil)
	if err != nil {
		return err
	}
	// The defer conn.Close() is crucial to close the connection when the function returns.
	defer conn.Close()

	// Add the new connection to our map.
	mu.Lock()
	connMap[roomID] = append(connMap[roomID], conn)
	mu.Unlock()
	slog.Info("Client joined room", slog.String("room", roomID))

	// This defer function ensures that when a client disconnects, their
	// connection is removed from our map.
	defer func() {
		mu.Lock()
		defer mu.Unlock()

		// Find and remove the connection from the slice.
		connections := connMap[roomID]
		for i, c := range connections {
			if c == conn {
				connMap[roomID] = append(connections[:i], connections[i+1:]...)
				break
			}
		}

		// If the room is empty after the client leaves, delete it from the map.
		if len(connMap[roomID]) == 0 {
			delete(connMap, roomID)
		}
		slog.Info("Client left room", slog.String("room", roomID))
	}()

	// Infinite loop to listen for new messages from the client.
	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			// Differentiate between a normal closure and an actual error.
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				slog.Warn("Unexpected close error", "error", err)
			}
			// Break the loop on any error, which will trigger the deferred cleanup.
			break
		}
		broadcastMessage(roomID, string(message))
	}

	return nil
}

func broadcastMessage(roomID string, message string) {
	mu.Lock()
	// Create a copy of the connections to avoid locking during the send operation.
	// This prevents blocking other clients from connecting/disconnecting while a message is being sent.
	connections := make([]*websocket.Conn, len(connMap[roomID]))
	copy(connections, connMap[roomID])
	mu.Unlock()

	slog.Info("Broadcasting message", slog.String("room", roomID), slog.String("message", message))

	for _, conn := range connections {
		if err := conn.WriteMessage(websocket.TextMessage, []byte(message)); err != nil {
			slog.Warn("Failed to write message", "error", err)
		}
	}
}
