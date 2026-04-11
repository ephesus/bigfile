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

func addToHashMap(hm *map[string]int, val string) {
	k := 10
	counters := *hm

	_, ok := counters[val]
	if ok {
		counters[val] = counters[val] + 1
	} else {
		counters[val] = 2

		if len(counters) > k-1 {
			for key := range counters {
				counters[key]--
				if counters[key] == 0 {
					delete(counters, key)
				}
			}
			//
			// if len(counters) > 0 {
			// 	for k, v := range counters {
			//
			// 		fmt.Printf("key: %v, val: %v", k, v)
			// 	}
			// 	fmt.Println("")
			// }
		}
	}
}

func processFile(file io.Reader, numWorkers int, chunkSize int) {
	scanner := bufio.NewScanner(file)
	payloadChan := make(chan *Chunk, numWorkers)
	workerReportChan := make(chan map[string]int, numWorkers) // enough room for each worker to report one result
	var wg sync.WaitGroup

	for i := range numWorkers {
		wg.Add(1)
		go func(workerId int) {
			defer wg.Done()

			counters := make(map[string]int)
			for chunk := range payloadChan {
				for _, payload := range chunk.payloads {
					// Actual processing logic
					// fmt.Println(string(payload.Data))
					r := csv.NewReader(bytes.NewReader(payload.Data))
					// r.ReuseRecord = true

					fields, err := r.Read()
					if err != nil {
						fmt.Println("CSV Error:", err)
						return
					}

					if len(fields) < 15 {
						continue
					}

					//pull the IP address field out
					addToHashMap(&counters, fields[14])
					//fmt.Printf("field14: %v", fields[14])

					releasePayload(payload)
				}

				releaseChunk(chunk)
			}
			fmt.Println("counter: ", counters)

			workerReportChan <- counters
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

	finalIPCount := make(map[string]int)

	for range numWorkers {
		tempIPCount := <-workerReportChan
		for k, v := range tempIPCount {
			_, ok := finalIPCount[k]
			if ok {
				finalIPCount[k] += v
			} else {
				finalIPCount[k] = v
			}
		}
	}

	for k, v := range finalIPCount {
		fmt.Printf("Final List of IPs: \t%v -> \t%v\n", k, v)
	}
}
