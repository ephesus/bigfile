package main

import (
	"bufio"
	"encoding/csv"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
)

func processFile(file io.Reader, numWorkers int, chunkSize int) {
	scanner := bufio.NewScanner(file)
	payloadChan := make(chan *Chunk, numWorkers)
	var wg sync.WaitGroup

	for i := range numWorkers {
		wg.Add(1)
		go func(workerId int) {
			defer wg.Done()
			var Tokyo_count int = 0
			for chunk := range payloadChan {
				for _, payload := range chunk.payloads {
					// Actual processing logic goes here
					// fmt.Println(string(payload.Data))
					r := csv.NewReader(strings.NewReader(string(payload.Data)))

					fields, err := r.Read()
					if err != nil {
						fmt.Println("CSV Error:", err)
						return
					}

					if fields[5] == "Tokyo" {
						Tokyo_count++
					}

					releasePayload(payload)
				}

				releaseChunk(chunk)
			}
			fmt.Println(Tokyo_count)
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
}
