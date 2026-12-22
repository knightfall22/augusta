package kms

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/knightfall22/augusta/kms/keygen"
	"github.com/knightfall22/augusta/utils"
	"github.com/sirupsen/logrus"
)

type KeyStore interface {
	Create(ctx context.Context, record CreateRecord) error
	Revoke(ctx context.Context, id string, reason string) error
	GetKey(ctx context.Context, id string) (*Record, error)
	List(ctx context.Context, status KeyStatus, page, limit int) (*PaginatedList[Record], error)
}

type AugustaKMS struct {
	KeyStore   KeyStore
	Storage    KeyStore
	DefaultTTl int //in seconds

	validate *validator.Validate
	srv      *http.Server
	logger   *logrus.Logger
	router   *http.ServeMux
	address  string
}

// NewAugustaKMS creates a KMS that serves its API on address, e.g. ":8029".
func NewAugustaKMS(address string, store KeyStore) *AugustaKMS {
	return &AugustaKMS{
		Storage:  store,
		address:  address,
		logger:   logrus.New(),
		validate: validator.New(),
	}
}

func (as *AugustaKMS) Start() error {
	as.initRouter()
	as.srv = &http.Server{
		Addr:    as.address,
		Handler: as.router,
	}

	go func() {
		as.logger.Infof("Starting KMS server on %s", as.address)
		if err := as.srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("Listen and serve error: %v\n", err)
		}
	}()

	return nil
}

func (as *AugustaKMS) initRouter() {
	as.router = http.NewServeMux()

	as.router.HandleFunc("POST /keys", as.CreateKey)
	as.router.HandleFunc("GET /keys", as.GetKeys)
	as.router.HandleFunc("GET /keys/{id}", as.GetKey)
	as.router.HandleFunc("POST /keys/{id}/revoke", as.RevokeKey)
}

func (as *AugustaKMS) CreateKey(w http.ResponseWriter, r *http.Request) {
	logger := as.logger.WithContext(r.Context()).WithField("method", "CreateKey")
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()

	w.Header().Set("Content-Type", "application/json")

	var postKey PostRecord
	if err := d.Decode(&postKey); err != nil {
		logger.Error(err)

		w.WriteHeader(http.StatusInternalServerError)
		response := APIResponse{
			Status:  "error",
			Error:   true,
			Message: "error decoding request body",
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)
		return
	}

	if err := as.validate.Struct(postKey); err != nil {
		logger.Error(err)

		w.WriteHeader(http.StatusBadRequest)
		response := APIResponse{
			Status:  "error",
			Error:   true,
			Message: err.Error(),
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)
		return
	}

	key, err := as.createKey(r.Context(), postKey)
	if err != nil {
		logger.Error(err)

		w.WriteHeader(http.StatusBadRequest)
		response := APIResponse{
			Status:  "error",
			Error:   true,
			Message: "an error has occured",
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)
		return
	}

	as.logger.Infof("generated key for %s", postKey.Name)
	w.WriteHeader(http.StatusCreated)
	response := APIResponse{
		Status:  "ok",
		Error:   false,
		Message: "Key create successfully",
		Data: struct {
			Key string `json:"key"`
		}{
			Key: key,
		},
	}
	json.NewEncoder(w).Encode(response)
}

func (as *AugustaKMS) createKey(ctx context.Context, record PostRecord) (string, error) {
	duration := time.Duration(record.TTLSeconds * int(time.Second))
	key, rec, err := keygen.Generate(record.Name, duration)
	if err != nil {
		return "", err
	}

	if err := as.Storage.Create(ctx, CreateRecord{
		Name:      record.Name,
		Hash:      rec.Hash,
		Hint:      rec.Hint,
		ExpiresAt: time.Now().Add(duration),
	}); err != nil {
		return "", err
	}

	return key, nil
}

func (as *AugustaKMS) GetKey(w http.ResponseWriter, r *http.Request) {
	logger := as.logger.WithContext(r.Context()).WithField("method", "GetKey")

	w.Header().Set("Content-Type", "application/json")
	keyId := r.PathValue("id")

	record, err := as.Storage.GetKey(r.Context(), keyId)
	if err != nil {
		logger.Error(err)
		if errors.Is(err, ERRKeyNotFound) {
			w.WriteHeader(http.StatusNotFound)
			response := APIResponse{
				Status:  "error",
				Error:   true,
				Message: "key not found",
				Data:    nil,
			}
			json.NewEncoder(w).Encode(response)
			return
		}

		w.WriteHeader(http.StatusInternalServerError)
		response := APIResponse{
			Status:  "error",
			Error:   true,
			Message: "an error has occured",
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)
		return
	}

	w.WriteHeader(http.StatusOK)
	response := APIResponse{
		Status:  "ok",
		Error:   false,
		Message: "Key fetched successfully",
		Data:    record,
	}
	json.NewEncoder(w).Encode(response)
}

func (as *AugustaKMS) RevokeKey(w http.ResponseWriter, r *http.Request) {
	logger := as.logger.WithContext(r.Context()).WithField("method", "RevokeKey")
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()

	w.Header().Set("Content-Type", "application/json")
	keyId := r.PathValue("id")

	var body RevokeKey
	if err := d.Decode(&body); err != nil {
		logger.Error(err)

		w.WriteHeader(http.StatusInternalServerError)
		response := APIResponse{
			Status:  "error",
			Error:   true,
			Message: "error decoding request body",
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)
		return
	}

	if err := as.Storage.Revoke(r.Context(), keyId, body.Reason); err != nil {
		logger.Error(err)
		if errors.Is(err, ERRKeyNotFound) {
			w.WriteHeader(http.StatusNotFound)
			response := APIResponse{
				Status:  "error",
				Error:   true,
				Message: "key not found",
				Data:    nil,
			}
			json.NewEncoder(w).Encode(response)
			return
		}

		w.WriteHeader(http.StatusInternalServerError)
		response := APIResponse{
			Status:  "error",
			Error:   true,
			Message: "an error has occured",
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)
		return
	}

	w.WriteHeader(http.StatusOK)
	response := APIResponse{
		Status:  "ok",
		Error:   false,
		Message: "Key Revoked",
		Data:    nil,
	}
	json.NewEncoder(w).Encode(response)
}

func (as *AugustaKMS) GetKeys(w http.ResponseWriter, r *http.Request) {
	logger := as.logger.WithContext(r.Context()).WithField("method", "GetKeys")

	w.Header().Set("Content-Type", "application/json")

	status := r.URL.Query().Get("status")
	if status != "" {
		parsedStatus := KeyStatus(status)
		if parsedStatus != Active && parsedStatus != Revoked && parsedStatus != Expired {
			w.WriteHeader(http.StatusBadRequest)
			response := APIResponse{
				Status:  "error",
				Error:   true,
				Message: "invalid status value",
				Data:    nil,
			}
			json.NewEncoder(w).Encode(response)
			return
		}
	}

	limit, page := utils.ParsePagination(r)

	records, err := as.Storage.List(r.Context(), KeyStatus(status), page, limit)
	if err != nil {
		logger.Error(err)
		w.WriteHeader(http.StatusInternalServerError)
		response := APIResponse{
			Status:  "error",
			Error:   true,
			Message: "error getting keys",
			Data:    nil,
		}
		json.NewEncoder(w).Encode(response)
		return
	}

	w.WriteHeader(http.StatusOK)
	response := APIResponse{
		Status:  "ok",
		Error:   false,
		Message: "Keys fetched successfully",
		Data:    records,
	}
	json.NewEncoder(w).Encode(response)
}

func (s *AugustaKMS) Stop() error {
	ctx := context.Background()
	useLogger := s.logger.WithContext(ctx)

	if err := s.srv.Shutdown(ctx); err != nil {
		useLogger.Errorf("error closing server on %s", s.address)
		return err
	}

	useLogger.Infof("Stopped KMS server on %s", s.address)
	return nil
}
