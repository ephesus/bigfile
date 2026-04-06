package main

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"fmt"
	"io"
	"log"
	"sync"
)

func processFile(file io.Reader, numWorkers int, chunkSize int) {
	scanner := bufio.NewScanner(file)
	payloadChan := make(chan *Chunk, numWorkers)
	workerReportChan := make(chan int, numWorkers) // enough room for each worker to report one result
	var wg sync.WaitGroup

	for i := range numWorkers {
		wg.Add(1)
		go func(workerId int) {
			defer wg.Done()
			TokyoCount := 0
			for chunk := range payloadChan {
				for _, payload := range chunk.payloads {
					// Actual processing logic goes here
					// fmt.Println(string(payload.Data))
					r := csv.NewReader(bytes.NewReader(payload.Data))
					// r.ReuseRecord = true

					fields, err := r.Read()
					if err != nil {
						fmt.Println("CSV Error:", err)
						return
					}

					if fields[5] == "Tokyo" {
						TokyoCount++
					}

					releasePayload(payload)
				}

				releaseChunk(chunk)
			}
			fmt.Println(TokyoCount)
			workerReportChan <- TokyoCount
		}(i)
	}

	go func() {
		defer close(payloadChan)
		for {
			chunk := getChunk()
			for len(chunk.payloads) < chunkSize && scanner.Scan() {
				payload := getPayload()

				payload.Data = payload.Data[:0]
				payload.Data = append(payload.Data[:0], scanner.Bytes()...)

				chunk.payloads = append(chunk.payloads, payload)
			}

			if len(chunk.payloads) > 0 {
				payloadChan <- chunk
			} else {
				releaseChunk(chunk)
				break
			}
		}

		if err := scanner.Err(); err != nil {
			log.Printf("Scanner error: %v", err)
		}
	}()

	wg.Wait()

	finalTokyoCount := 0
	for range numWorkers {
		finalTokyoCount += <-workerReportChan
	}
	fmt.Println("Final Tokyo Count: ", finalTokyoCount)
}
