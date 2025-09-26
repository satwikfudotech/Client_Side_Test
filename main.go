package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	pb "performance-testing/proto"
	"google.golang.org/grpc"
)

var targetURL = "http://128.24.73.17/" // 🌍 Replace with your test URL

func main() {
	// Connect to server
	conn, err := grpc.Dial("128.24.73.17:50051", grpc.WithInsecure())
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	client := pb.NewMetricsServiceClient(conn)

	// Start streaming metrics
	stream, err := client.StreamMetrics(context.Background(), &pb.MetricsRequest{})
	if err != nil {
		log.Fatalf("Failed to start stream: %v", err)
	}

	// Create CSV file
	file, err := os.Create("server_metrics.csv")
	if err != nil {
		log.Fatalf("Failed to create CSV: %v", err)
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()
	writer.Write([]string{"timestamp", "cpu_usage", "memory_usage", "disk_usage", "network_usage", "concurrency", "rps"})

	// Start load test loop
	concurrency := 10
	maxCPU := 80.0

	for {
		metrics, err := stream.Recv()
		if err != nil {
			log.Fatalf("Stream ended: %v", err)
		}

		log.Printf("Received metrics: CPU=%.2f%% Mem=%.2f%%", metrics.CpuUsage, metrics.MemoryUsage)

		// Run a short load test batch at current concurrency
		rps := runLoadTest(targetURL, concurrency, 5*time.Second)

		// Save row
		record := []string{
			metrics.Timestamp,
			fmt.Sprintf("%.2f", metrics.CpuUsage),
			fmt.Sprintf("%.2f", metrics.MemoryUsage),
			fmt.Sprintf("%.2f", metrics.DiskUsage),
			fmt.Sprintf("%.2f", metrics.NetworkUsage),
			fmt.Sprintf("%d", concurrency),
			fmt.Sprintf("%.2f", rps),
		}
		writer.Write(record)
		writer.Flush()

		// Adaptive scaling
		if float64(metrics.CpuUsage) < maxCPU {
			concurrency += 50 // increase load gradually
		} else {
			log.Println("⚠️ CPU near 80%, holding concurrency steady")
			// Optionally add small random variation here
		}
	}
}

// Run short load test
func runLoadTest(url string, concurrency int, duration time.Duration) float64 {
	var wg sync.WaitGroup
	var mu sync.Mutex
	reqCount := 0

	end := time.Now().Add(duration)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(end) {
				resp, err := http.Get(url)
				if err == nil {
					resp.Body.Close()
				}
				mu.Lock()
				reqCount++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	rps := float64(reqCount) / duration.Seconds()
	log.Printf("Load Test: concurrency=%d, RPS=%.2f", concurrency, rps)
	return rps
}
