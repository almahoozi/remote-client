package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/net/websocket"
)

const (
	SingleRegistration = true
)

const (
	defaultPort    = 8082
	defaultOrigin  = "http://localhost:8080"
	allowedOrigins = ".example.com"

	// WARN: Temp placeholder for authenticated connection and messages
	tempCode = "secret"
)

type (
	ctxKeyMessageID struct{}
)

type message struct {
	Resp bool   `json:"resp,omitempty"`
	ID   string `json:"id"`
	Type string `json:"type"`
	Err  string `json:"error,omitempty"`
	Data any    `json:"data"`
}

type requestMessage struct {
	URL     *url.URL    `json:"url"`
	Headers http.Header `json:"headers"`
	Method  string      `json:"method"`
	Body    []byte      `json:"body,omitempty"`
}
type responseMessage struct {
	StatusCode int         `json:"status_code"`
	Headers    http.Header `json:"headers"`
	Body       []byte      `json:"body"`
}

func (m *message) String() string {
	data, err := json.Marshal(m)
	if err != nil {
		return fmt.Sprintf(`{"error": "failed to marshal message: %s"}`, err.Error())
	}
	return string(data)
}

type Route struct {
	Pattern string        `json:"pattern"`
	Type    ResponseType  `json:"type"`
	Timeout time.Duration `json:"timeout"`
}
type ResponseType string

const (
	ResponseTypeOK       ResponseType = "ok"
	ResponseTypeAccepted ResponseType = "accepted"
	ResponseTypeSync     ResponseType = "sync"
)

type Client struct {
	id     string
	conn   *websocket.Conn
	routes []Route
}

type application struct {
	muWs        *sync.Mutex
	clients     map[string]*Client
	mux         *http.ServeMux
	muRespChans *sync.RWMutex
	respChans   map[string]chan<- responseMessage
}

func (app *application) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	fmt.Println("Received request:", r.Method, r.URL.Path, r.Host, r.Header)
	if r.URL.Path == "/ws" {
		app.WS().ServeHTTP(w, r)
		return
	}

	app.mux.ServeHTTP(w, r)
}

func NewApp() *application {
	return &application{&sync.Mutex{}, make(map[string]*Client), http.NewServeMux(), &sync.RWMutex{}, make(map[string]chan<- responseMessage)}
}

func (app *application) WS() http.Handler {
	if !app.muWs.TryLock() {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Println("WebSocket is already in use, rejecting new connection")
			http.Error(w, "WebSocket is already in use", http.StatusServiceUnavailable)
		})
	}
	defer app.muWs.Unlock()

	return middleware(websocket.Handler(app.wsHandler))
}

// WaitAndRespond waits for a response from the client with the same ID and writes it to the response writer.
// If the context gets canceled, we write a timeout error to the response writer.
// Depending on the cancellation reason.
func (app *application) WaitAndRespond(ctx context.Context, conn *websocket.Conn, id string, w http.ResponseWriter) {
	app.muRespChans.RLock()
	if _, ok := app.respChans[id]; ok {
		app.muRespChans.RUnlock()
		http.Error(w, "Multiple requests with the same ID are not allowed", http.StatusConflict)
		return
	}
	app.muRespChans.RUnlock()

	ch := make(chan responseMessage, 1)
	app.muRespChans.Lock()
	app.respChans[id] = ch
	app.muRespChans.Unlock()
	defer func() {
		app.muRespChans.Lock()
		defer app.muRespChans.Unlock()
		close(app.respChans[id])
		delete(app.respChans, id)
	}()

	select {
	case <-ctx.Done():
		if ctx.Err() == context.Canceled {
			http.Error(w, "Request canceled", http.StatusRequestTimeout)
		} else if ctx.Err() == context.DeadlineExceeded {
			http.Error(w, "Request timeout", http.StatusGatewayTimeout)
		}
		return
	case msg, ok := <-ch:
		if !ok {
			http.Error(w, "Response channel closed", http.StatusInternalServerError)
			return
		}
		// Write the response to the response writer
		for k, v := range msg.Headers {
			for _, val := range v {
				w.Header().Add(k, val)
			}
		}
		w.WriteHeader(msg.StatusCode)
		if len(msg.Body) > 0 {
			if _, err := w.Write(msg.Body); err != nil {
				http.Error(w, "Failed to write response body", http.StatusInternalServerError)
				return
			}
		}
		fmt.Println("Response sent successfully:", msg)
		return
	}
}

func (app *application) wsHandler(ws *websocket.Conn) {
	respond := func(msg message) {
		msg.Resp = true
		if err := websocket.Message.Send(ws, msg.String()); err != nil {
			fmt.Println("send error:", err)
			return
		}
		fmt.Println("sent:", msg.String())
	}

	defer func() {
		if err := ws.Close(); err != nil {
			fmt.Println("error closing websocket:", err)
		}

		// find the websocket client and remove it
		for id, client := range app.clients {
			if client.conn == ws {
				client.conn = nil        // Set the connection to nil
				app.clients[id] = client // Update the client in the map
				fmt.Printf("Removed client %s (%s) due to connection closed\n", id, client.id)
				break
			}
		}
		fmt.Println("websocket connection closed")
	}()

	app.clients["_"] = &Client{
		id:   "_",
		conn: ws,
		routes: []Route{{
			Pattern: "/",
			Type:    ResponseTypeSync,
			Timeout: 1 * time.Minute, // Default timeout for the root route
		}},
	}
	app.mux = http.NewServeMux() // Reset the mux for new routes
	app.mux.Handle("/", requestHandler(app, app.clients["_"], ResponseTypeSync, 1*time.Minute))

	for {
		var msg []byte
		if err := websocket.Message.Receive(ws, &msg); err != nil {
			if err == io.EOF {
				fmt.Println("websocket connection closed by client")
				break
			}
			fmt.Println("recv error:", err)
			break
		}

		if len(msg) == 0 {
			fmt.Println("received empty message, skipping")
			continue // Skip empty messages
		}

		fmt.Println("received:", string(msg), len(msg))

		var m message
		if err := json.Unmarshal(msg, &m); err != nil {
			fmt.Println("unmarshal error:", err)
			m := message{
				Type: "error",
				Err:  "failed to unmarshal message",
			}
			respond(m)
			continue
		}

		if m.ID == "" {
			fmt.Println("message ID is required")
			m.Err = "message ID is required"
			respond(m)
			continue
		}

		if m.Type == "" {
			fmt.Println("message type is required")
			m.Err = "message type is required"
			respond(m)
			continue
		}

		ctx := context.Background()
		ctx = context.WithValue(ctx, ctxKeyMessageID{}, m.ID)

		var hnd func(context.Context, *websocket.Conn, any) (any, error)
		switch m.Type {
		case "ping":
			hnd = app.Ping
		case "echo":
			hnd = app.Echo
		case "register":
			hnd = app.Register
		case "response":
			hnd = app.HandleResponse
		default:
			hnd = app.Unhandled
		}

		d, err := hnd(ctx, ws, m.Data)
		if err != nil {
			m.Err = err.Error()
		}
		m.Data = d

		respond(m)
		fmt.Println("message processed successfully")
	}
}

func (app *application) Unhandled(_ context.Context, _ *websocket.Conn, data any) (any, error) {
	fmt.Println("Unhandled called with data:", data)
	return data, fmt.Errorf("unhandled message type")
}

func (app *application) Ping(context.Context, *websocket.Conn, any) (any, error) {
	fmt.Println("Ping called")
	return map[string]string{"status": "pong"}, nil
}

func (app *application) Echo(_ context.Context, _ *websocket.Conn, data any) (any, error) {
	fmt.Println("Echo called with data:", data)
	return data, nil
}

func (app *application) HandleResponse(ctx context.Context, _ *websocket.Conn, data any) (any, error) {
	fmt.Println("HandleResponse called with data:", data)
	if respData, ok := data.(map[string]any); ok {
		id, ok := ctx.Value(ctxKeyMessageID{}).(string)
		if !ok || id == "" {
			return nil, fmt.Errorf("message ID is required in context")
		}

		statusCode, ok := respData["status_code"].(float64)
		if !ok {
			return nil, fmt.Errorf("response status code is required")
		}

		headers, ok := respData["headers"].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("response headers are required")
		}

		fmt.Println("BODY", respData["body"], fmt.Sprintf("%T", respData["body"]))

		var bodyBytes []byte
		body, ok := respData["body"].(map[string]any)
		if ok {
			if len(body) > 0 {
				bodyData, err := json.Marshal(body)
				if err != nil {
					return nil, fmt.Errorf("failed to marshal response body: %w", err)
				}
				bodyBytes = bodyData
			}
		}

		if !ok {
			bodyStr, ok := respData["body"].(string)
			if !ok {
				return nil, fmt.Errorf("response body is required (str)")
			}
			bodyB, err := base64.StdEncoding.DecodeString(bodyStr)
			if err != nil {
				return nil, fmt.Errorf("failed to decode response body: %w", err)
			}
			bodyBytes = bodyB
		}

		if len(bodyBytes) == 0 {
			return nil, fmt.Errorf("response body is required (all)")
		}

		respMsg := responseMessage{
			StatusCode: int(statusCode),
			Headers:    make(http.Header),
			Body:       bodyBytes,
		}

		for k, v := range headers {
			if value, ok := v.(string); ok {
				respMsg.Headers.Add(k, value)
			} else if values, ok := v.([]string); ok {
				for _, value := range values {
					respMsg.Headers.Add(k, value)
				}
			} else if values, ok := v.([]any); ok {
				for _, value := range values {
					if valStr, ok := value.(string); ok {
						respMsg.Headers.Add(k, valStr)
					}
				}
			}
		}

		app.muRespChans.RLock()
		ch, exists := app.respChans[id]
		app.muRespChans.RUnlock()

		if exists {
			ch <- respMsg
			return map[string]string{"status": "response sent"}, nil
		} else {
			return nil, fmt.Errorf("no response channel found for ID %s", id)
		}
	}

	return nil, fmt.Errorf("invalid response data format")
}

func (app *application) Register(ctx context.Context, conn *websocket.Conn, data any) (any, error) {
	if SingleRegistration {
		return nil, fmt.Errorf("single registration mode is enabled, registration is not allowed")
	}

	fmt.Println("Register called with data:", data)

	regMsg, ok := data.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("invalid registration data format")
	}

	id, ok := regMsg["id"].(string)
	if !ok || id == "" {
		return nil, fmt.Errorf("registration ID is required")
	}

	routesData, ok := regMsg["routes"].([]any)
	if !ok {
		return nil, fmt.Errorf("registration routes are required")
	}

	if len(routesData) == 0 {
		return nil, fmt.Errorf("at least one route is required")
	}

	if _, exists := app.clients[id]; exists {
		// TODO: Is there a leak here?
		delete(app.clients, id) // Remove existing client if it exists
		fmt.Printf("Client %s already exists, replacing with new registration\n", id)
	}

	app.mux = http.NewServeMux() // Reset the mux for new routes
	for _, client := range app.clients {
		for _, route := range client.routes {
			app.mux.Handle(route.Pattern, requestHandler(app, client, route.Type, route.Timeout))
		}
	}

	cid := uuid.Must(uuid.NewV7()).String()
	c := &Client{cid, conn, nil}
	fmt.Printf("Creating new client %s with ID %s\n", cid, id)

	for _, r := range routesData {
		routeMap, ok := r.(map[string]any)
		if !ok {
			continue
		}
		pattern, ok := routeMap["pattern"].(string)
		if !ok || pattern == "" {
			continue
		}

		timeout := 1 * time.Minute
		if timeoutStr, ok := routeMap["timeout"].(string); ok && timeoutStr != "" {
			if t, err := time.ParseDuration(timeoutStr); err == nil {
				timeout = t
			} else {
				return nil, fmt.Errorf("invalid timeout format: %s", timeoutStr)
			}
		} else if timeoutSec, ok := routeMap["timeout"].(float64); ok && timeoutSec > 0 {
			timeout = time.Duration(timeoutSec) * time.Second
		}

		if timeout <= 0 {
			return nil, fmt.Errorf("timeout must be greater than zero")
		}

		var rt ResponseType
		if rtStr, ok := routeMap["type"].(string); ok && rtStr != "" {
			switch strings.ToLower(rtStr) {
			case "sync":
				rt = ResponseTypeSync
			case "ok":
				rt = ResponseTypeOK
			case "accepted":
				rt = ResponseTypeAccepted
			default:
				return nil, fmt.Errorf("invalid route type: %s", rtStr)
			}

			c.routes = append(c.routes, Route{pattern, rt, timeout})

			// TODO: On registration we need to create a new mux, then register everything.
			// That way we can evolve, and unregister routes, and validate on registration.

			app.mux.Handle(pattern, requestHandler(app, c, rt, timeout))
		}

		// TODO: Track disconnection
		// TODO: Index routes
		// TODO: Validate routes before registration (ex: check for conflicts)
		// TODO: Validate Client ID uniqueness
		app.clients[id] = c
		fmt.Printf("Registered client %s with routes %v\n", id, c.routes)
	}

	return map[string]string{"status": "registered"}, nil
}

func requestHandler(app *application, client *Client, rt ResponseType, timeout time.Duration) http.HandlerFunc {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn := client.conn
		if conn == nil {
			fmt.Println("WebSocket connection is closed")
			http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
			return
		}
		fmt.Println("Handling request:", r.Method, r.URL.Path, r.Host, r.Header)
		fmt.Println("Client ID:", client.id, "Route Type:", rt, "Timeout:", timeout)

		var body []byte
		if r.Body != nil && r.Body != http.NoBody && r.ContentLength > 0 {
			body = make([]byte, r.ContentLength)
			if n, err := r.Body.Read(body); err != nil && err != io.EOF {
				fmt.Println("Failed to read body", n, err, r.ContentLength)
				http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
				return
			}
		}
		msg := message{
			ID:   uuid.Must(uuid.NewV7()).String(),
			Type: "request",
			Data: requestMessage{
				URL:     r.URL,
				Headers: r.Header,
				Method:  r.Method,
				Body:    body,
			},
		}
		if err := websocket.Message.Send(conn, msg.String()); err != nil {
			// handle "use of closed network connection" error
			if strings.Contains(err.Error(), "use of closed network connection") {
				fmt.Println("WebSocket connection is closed, cannot send message", conn)
				http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
				return
			}
			fmt.Println("send error:", err)
			http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
			return
		}
		fmt.Println("sent route message:", msg.String())

		switch rt {
		case ResponseTypeOK:
			w.WriteHeader(http.StatusOK)
			if n, err := w.Write([]byte("OK")); err != nil {
				fmt.Println("Failed to write response body", n, err)
				http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
				return
			}
		case ResponseTypeAccepted:
			w.WriteHeader(http.StatusAccepted)
			if n, err := w.Write([]byte("Accepted")); err != nil {
				fmt.Println("Failed to write response body", n, err)
				http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
				return
			}
		case ResponseTypeSync:
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			app.WaitAndRespond(ctx, conn, msg.ID, w)
		}
	})
}

func middleware(h http.Handler) http.Handler {
	return originMiddleware(authMiddleware(h))
}

func originMiddleware(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin == "" {
			origin = defaultOrigin
			fmt.Println("No Origin header found, using default:", origin)
			r.Header.Set("Origin", origin)
			h.ServeHTTP(w, r)
			return
		}

		// WARN: Disallow http in production
		if !strings.HasPrefix(origin, "http://") && !strings.HasPrefix(origin, "https://") {
			http.Error(w, "Invalid Origin header", http.StatusBadRequest)
			return
		}

		// WARN: Use actual allowed origin(s)
		if !strings.HasSuffix(origin, ".example.com") && !strings.HasSuffix(origin, ".example.org") {
			http.Error(w, "Origin not allowed", http.StatusForbidden)
			return
		}

		h.ServeHTTP(w, r)
	})
}

func authMiddleware(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		code := r.URL.Query().Get("code")

		if code == "" {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}

		if len(code) > 64 {
			http.Error(w, http.StatusText(http.StatusBadRequest), http.StatusBadRequest)
			return
		}

		if code != tempCode {
			http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
			return
		}

		h.ServeHTTP(w, r)
	})
}

func main() {
	ctx := context.Background()

	logger := log.New(os.Stderr, "[SRV] ", log.LstdFlags|log.Lmicroseconds|log.LUTC|log.Llongfile|log.Lmsgprefix)

	addr := fmt.Sprintf(":%d", defaultPort)
	if pStr, ok := os.LookupEnv("PORT"); ok {
		if p, err := strconv.Atoi(pStr); err == nil && p > 0 && p < 65536 {
			addr = fmt.Sprintf(":%d", p)
		} else {
			logger.Fatalf("Invalid PORT environment variable: %s", pStr)
		}
	} else if a, ok := os.LookupEnv("ADDR"); ok {
		addr = a
	}

	app := NewApp()
	srv := &http.Server{
		Addr:    addr,
		Handler: app,
		ConnState: func(conn net.Conn, state http.ConnState) {
			addr := conn.RemoteAddr().String()
			fmt.Printf("%s -> [CONN:%s]\n", addr, strings.ToUpper(state.String()))
			if state == http.StateClosed {
				if err := conn.Close(); err != nil {
					logger.Println("Error closing connection:", err)
				}
			}
		},
		ErrorLog:    logger,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		logger.Fatal("Failed to listen:", err)
	}
	fmt.Println("Server listening on", addr)
	if err := srv.Serve(listener); err != nil && err != http.ErrServerClosed {
		logger.Fatal("Server error:", err)
	}
	fmt.Println("Server stopped gracefully")
	if err := listener.Close(); err != nil {
		logger.Println("Error closing listener:", err)
	} else {
		fmt.Println("Listener closed")
	}
	if err := srv.Shutdown(ctx); err != nil {
		logger.Println("Error shutting down server:", err)
	} else {
		fmt.Println("Server shutdown completed")
	}
	if err := srv.Close(); err != nil {
		logger.Println("Error closing server:", err)
	} else {
		fmt.Println("Server closed")
	}
	fmt.Println("Server exited successfully")
}
