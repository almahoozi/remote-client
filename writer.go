package remoteclient

import (
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strconv"
)

var EmptyStatusCodes = map[int]bool{
	http.StatusNoContent: true,
}

var _ http.ResponseWriter = (*writer)(nil)

type responseMessage struct {
	ID   string   `json:"id"`
	Type string   `json:"type"`
	Data response `json:"data"`
}

// writer is an http.ResponseWriter that writes to a Response.
type writer struct {
	msg responseMessage
	w   io.Writer
}

func NewWriter(w io.Writer, msg requestMessage) *writer {
	return &writer{responseMessage{msg.ID, "response", response{}}, w}
}

type response struct {
	StatusCode int         `json:"status_code"`
	Headers    http.Header `json:"headers"`
	Body       []byte      `json:"body"`
}

func (w *writer) Header() http.Header {
	if w.msg.Data.StatusCode != 0 {
		// At this point we are not accepting any new headers
		return make(http.Header)
	}

	if w.msg.Data.Headers == nil {
		w.msg.Data.Headers = make(http.Header)
	}

	return w.msg.Data.Headers
}

func (w *writer) Write(data []byte) (int, error) {
	if w.w == nil {
		if len(data) > 0 {
			return 0, http.ErrContentLength
		}
		return 0, nil
	}

	if w.msg.Data.StatusCode == 0 {
		// Default to 200 OK if no status code set
		w.WriteHeader(http.StatusOK)
	} else if w.msg.Data.StatusCode < 100 || w.msg.Data.StatusCode >= 600 {
		return 0, http.ErrNotSupported
	}

	if EmptyStatusCodes[w.msg.Data.StatusCode] {
		// Already written via WriteHeader
		return 0, nil
	}

	if len(data) > 0 {
		w.msg.Data.Body = slices.Clone(data)
	}

	d, err := json.Marshal(w.msg)
	if err != nil {
		return 0, err
	}

	w.msg.Data.Headers.Set("Content-Length", strconv.Itoa(len(d)))
	if len(data) > 0 && w.msg.Data.Headers.Get("Content-Type") == "" {
		mime := http.DetectContentType(data)
		if mime == "application/octet-stream" && data[0] == '{' && data[len(data)-1] == '}' {
			// Let's just assume it's json if it looks like it might be
			mime = "application/json"
		}
		w.msg.Data.Headers.Set("Content-Type", mime)
	}

	n, err := w.w.Write(d)
	if err != nil {
		return n, err
	}

	w.w = nil
	return len(data), nil
	// return n, nil // TODO: Should probably return len(data) instead of n
}

func (w *writer) WriteHeader(statusCode int) {
	if w.msg.Data.StatusCode != 0 {
		return // Status already set
	}

	if statusCode < 200 {
		// TODO: Handle 1xx status codes if needed
		return // Ignore 1xx status codes
	}

	// NOTE: References to the previous response header are not valid anymore
	w.msg.Data.Headers = w.Header().Clone()

	w.msg.Data.StatusCode = statusCode

	if w.w == nil {
		return // No writer set, cannot write response
	}

	// TODO: If this is a response with no content we should just write at this
	// point. That is, if the status code is 204 No Content or 304 Not Modified.
	// Could be other status codes as well. Also if Content-Length is explicitly
	// set to 0, we should not write a body.

	if EmptyStatusCodes[w.msg.Data.StatusCode] {
		data, err := json.Marshal(w.msg)
		if err != nil {
			// TODO: Somehow we need to handle this error
			return
		}

		if _, err = w.w.Write(data); err != nil {
			return
		}
	}
}
