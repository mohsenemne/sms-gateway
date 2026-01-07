package api

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"gitlab.com/mohsenemne/sms-gateway/internal/store"
	"gitlab.com/mohsenemne/sms-gateway/pkg/logger"
)

type Handler interface {
	SendSMS(w http.ResponseWriter, r *http.Request)
	ListMessages(w http.ResponseWriter, r *http.Request)
}

type handler struct {
	svc Servicer
}

func NewHandler(svc Servicer) Handler {
	return &handler{svc: svc}
}

func (h *handler) SendSMS(w http.ResponseWriter, r *http.Request) {
	var req SendRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", 400)
		return
	}
	req.IdempotencyKey = r.Header.Get("Idempotency-Key")

	if req.ClientID == "" || req.To == "" || req.Message == "" || req.IdempotencyKey == "" || req.Lane == "" {
		http.Error(w, "missing fields", 400)
		return
	}

	msgID, err := h.svc.SendSMS(req)

	if _, ok := err.(*store.InsufficientBalanceError); ok {
		http.Error(w, "Insufficient Balance", 402)
		return
	} else if err != nil {
		logger.Log.Errorf("error sending sms: %v", err)
		http.Error(w, "internal error", 500)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"id": msgID})
}

func (h *handler) ListMessages(w http.ResponseWriter, r *http.Request) {
	limit, err := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	if err != nil {
		http.Error(w, "Invalid argument limit", 400)
		return
	}

	var cursor *time.Time
	if c := r.URL.Query().Get("cursor"); c != "" {
		if t, err := time.Parse(time.RFC3339Nano, c); err == nil {
			cursor = &t
		} else {
			http.Error(w, "Invalid argument cursor", 400)
			return
		}
	} else {
		now := time.Now()
		cursor = &now
	}

	req := ListMessagesRequest{
		ClientID: chi.URLParam(r, "id"),
		Limit:    limit,
		Cursor:   cursor,
	}

	if req.ClientID == "" {
		http.Error(w, "missing fields", 400)
		return
	}

	messages, err := h.svc.ListMessages(req)

	if err != nil {
		http.Error(w, "internal error", 500)
		return
	}

	if messages == nil {
		messages = make([]*Message, 0)
	}
	json.NewEncoder(w).Encode(messages)
}
