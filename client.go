package remoteclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

type requestMessage struct {
	ID       string      `json:"id"`
	Type     string      `json:"type"`
	Data     requestData `json:"data"`
	Error    string      `json:"error,omitempty"`
	Response bool        `json:"resp,omitempty"`
}

type requestData struct {
	URL     *url.URL    `json:"url"`
	Headers http.Header `json:"headers"`
	Method  string      `json:"method"`
	Body    []byte      `json:"body"`
}

type Client struct {
	server *http.Server
	conn   *websocket.Conn
}

// TODO: Authenticate and auto-register

func (c *Client) Connect(ctx context.Context) error {
	// TODO: If closed return error

	if c.server == nil {
		c.server = &http.Server{}
	}

	// TODO: Separate server address from websocket address
	addr := c.server.Addr
	if addr == "" {
		addr = "ws://localhost:80"
		c.server.Addr = addr
	}

	if c.server.Handler == nil {
		// TODO: http does more (handled OPTIONS and *)
		c.server.Handler = http.DefaultServeMux
	}

	conn, resp, err := websocket.Dial(ctx, addr, nil)
	if err != nil {
		if resp != nil {
			byteResp, rErr := io.ReadAll(resp.Body)
			if rErr != nil {
				return errors.Join(err, rErr)
			}

			return fmt.Errorf("failed to connect to websocket server %s: %s: %w", addr, string(byteResp), err)
		} else {
			return fmt.Errorf("failed to connect to websocket server %s: %w", addr, err)
		}
	}

	// TODO: Handle disconnection and reconnection logic
	c.conn = conn

	return c.listen(ctx)
}

func Connect(ctx context.Context, server *http.Server) error {
	client := &Client{server, nil}
	return client.Connect(ctx)
}

func (c *Client) listen(ctx context.Context) error {
	if c.conn == nil {
		return errors.New("client is not connected")
	}

	var req requestMessage
	for {
		err := wsjson.Read(ctx, c.conn, &req)
		if err != nil {
			if websocket.CloseStatus(err) == websocket.StatusNormalClosure {
				fmt.Println("Connection closed normally")
				return nil // Connection closed normally
			}
			return fmt.Errorf("failed to read message: %w", err)
		}
		fmt.Printf("Received request: ID=%s, Type=%s, URL=%s, Method=%s\n", req.ID, req.Type, req.Data.URL, req.Data.Method)
		if req.Type == "response" && req.Error == "" {
			continue
		} else if req.Type == "response" {
			fmt.Printf("Error in response: %s, Message: %#v\n", req.Error, req)
			continue
		} else if req.Type != "request" {
			fmt.Printf("unexpected message type: %s, Message: %#v\n", req.Type, req)
			continue
		}
		if err := c.handleReq(ctx, req); err != nil {
			return err
		}
	}
}

func (c *Client) handleReq(ctx context.Context, msg requestMessage) error {
	w, err := c.conn.Writer(ctx, websocket.MessageBinary)
	if err != nil {
		return fmt.Errorf("failed to create writer: %w", err)
	}
	defer func() {
		if closeErr := w.Close(); closeErr != nil {
			fmt.Printf("failed to close writer: %v\n", closeErr)
		}
	}()

	var b io.ReadCloser
	if msg.Data.Body != nil {
		b = io.NopCloser(bytes.NewReader(msg.Data.Body))
	}
	c.server.Handler.ServeHTTP(NewWriter(w, msg), &http.Request{
		Method:        msg.Data.Method,
		URL:           msg.Data.URL,
		Header:        msg.Data.Headers,
		Body:          b,
		ContentLength: int64(len(msg.Data.Body)),
	})
	return nil
}

func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close(websocket.StatusNormalClosure, "")
	}
	return nil
}

func (c *Client) CloseReason(reason string) error {
	if c.conn != nil {
		return c.conn.Close(websocket.StatusNormalClosure, reason)
	}
	return nil
}

func (c *Client) CloseStatus(status websocket.StatusCode, reason string) error {
	if c.conn != nil {
		return c.conn.Close(status, reason)
	}
	return nil
}

func (c *Client) CloseNow() error {
	if c.conn != nil {
		return c.conn.CloseNow()
	}
	return nil
}
