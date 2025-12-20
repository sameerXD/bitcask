package main

import (
	"bitcask/src/bitcask"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
)

var store *bitcask.Store

func main() {
	var err error
	store, err = bitcask.Open("data")
	if err != nil {
		log.Fatal(err)
	}

	http.HandleFunc("/put", handlePut)
	http.HandleFunc("/get", handleGet)
	http.HandleFunc("/delete", handleDelete)
	http.HandleFunc("POST /truncate", handleTruncate)
	http.HandleFunc("POST /compact", handleCompaction)

	port := ":3000"

	fmt.Println("server is running on port ", port)
	log.Fatal(http.ListenAndServe(port, nil))
}

type PutRequest struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

func handlePut(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)

	var req PutRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "invalid Json", http.StatusBadRequest)
		return
	}

	if err := store.Put([]byte(req.Key), []byte(req.Value)); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}

func handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")

	if key == "" {
		http.Error(w, "key not provided", http.StatusBadRequest)
		return
	}

	value, err := store.Get([]byte(key))
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
	}
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(value))
}

func handleDelete(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")

	if key == "" {
		http.Error(w, "key not provided", http.StatusBadGateway)
		return
	}

	deleteCount, err := store.Delete([]byte(key))
	if err != nil {
		http.Error(w, `{"error":"`+err.Error()+`"}`, http.StatusInternalServerError)
		return
	}

	response := map[string]interface{}{
		"success":      true,
		"deletedCount": deleteCount,
		"key":          key,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(response)
}

func handleTruncate(w http.ResponseWriter, r *http.Request) {
	if err := store.Truncate(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func handleCompaction(w http.ResponseWriter, r *http.Request) {
	if err := store.Compaction(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}
