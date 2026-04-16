package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"
)

// CDR represents a single Call Detail Record
type CDR struct {
	RecordID    string  `json:"record_id"`
	CallerID    string  `json:"caller_id"`
	CalleeID    string  `json:"callee_id"`
	StartTime   string  `json:"start_time"`
	EndTime     string  `json:"end_time"`
	CallType    string  `json:"call_type"`
	DurationSec int     `json:"duration_sec"`
	Cost        float64 `json:"cost"`
}

func ingestHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var cdr CDR
	if err := json.NewDecoder(r.Body).Decode(&cdr); err != nil {
		http.Error(w, "Bad request", http.StatusBadRequest)
		return
	}

	// In a real scenario, we would write to Kafka or HDFS directly.
	// Here we simulate high-speed logging.
	log.Printf("Ingested CDR: %s from %s to %s", cdr.RecordID, cdr.CallerID, cdr.CalleeID)

	w.WriteHeader(http.StatusAccepted)
	fmt.Fprintf(w, "CDR %s accepted", cdr.RecordID)
}

func main() {
	port := "8086"
	if p := os.Getenv("PORT"); p != "" {
		port = p
	}

	http.HandleFunc("/v1/ingest", ingestHandler)

	fmt.Printf("CDR Ingestion Service starting on port %s...\n", port)
	server := &http.Server{
		Addr:         ":" + port,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	if err := server.ListenAndServe(); err != nil {
		log.Fatal(err)
	}
}
