package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

func main() {

	start := time.Now()
	err := GenerateMockFiles("./", 50, 50)
	if err != nil {
		fmt.Println("Erro ao gerar arquivos: ", err)
		return
	}
	fmt.Println("Tempo para gerar arquivos: ", time.Since(start))

	start = time.Now()
	_ = ProcessSequential("./")
	fmt.Println("Tempo para processar sequencialmente: ", time.Since(start))

	// start = time.Now()
	// _ = ProcessConcurrentNaive("./")
	// fmt.Println("Tempo para processar concorrentemente: ", time.Since(start))

	start = time.Now()
	report := ProcessConcurrentLock("./")
	fmt.Println("Tempo para processar concorrentemente lock: ", time.Since(start))
	fmt.Println(report)

	files, err := filepath.Glob("log_*.json")
	if err != nil {
		fmt.Println("Erro ao listar logs:", err)
		return
	}
	start = time.Now()
	report = ProcessPipeline(files, 8)
	fmt.Println("Tempo para processar pipeline: ", time.Since(start))
	fmt.Println(report)
}

func ProcessSequential(dir string) *Report {
	report := NewReport()

	files, err := os.ReadDir(dir)
	if err != nil {
		report.AddError()
		return report
	}

	for _, file := range files {
		file, err := os.Open(filepath.Join(dir, file.Name()))
		if err != nil {
			report.AddError()
			continue
		}

		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			line := scanner.Bytes()
			if len(line) == 0 {
				continue
			}

			var event Event
			if err := json.Unmarshal(line, &event); err != nil {
				report.AddError()
				continue
			}

			report.AddEvent(event)
		}

		file.Close()
	}

	return report
}

func ProcessConcurrentNaive(dir string) *Report {
	report := NewReport()
	var wg sync.WaitGroup

	files, err := os.ReadDir(dir)
	if err != nil {
		report.AddError()
		return report
	}

	for _, file := range files {
		wg.Add(1)
		go func() {
			defer wg.Done()

			file, err := os.Open(filepath.Join(dir, file.Name()))
			if err != nil {
				report.AddError()
			}

			scanner := bufio.NewScanner(file)
			for scanner.Scan() {
				line := scanner.Bytes()
				if len(line) == 0 {
					continue
				}

				var event Event
				if err := json.Unmarshal(line, &event); err != nil {
					report.AddError()
					continue
				}

				report.AddEvent(event)
			}

			file.Close()
		}()
	}

	wg.Wait()
	return report
}

func ProcessConcurrentLock(dir string) *Report {
	report := NewReport()
	var wg sync.WaitGroup

	files, err := os.ReadDir(dir)
	if err != nil {
		report.AddError()
		return report
	}

	for _, file := range files {
		wg.Add(1)
		go func() {
			defer wg.Done()

			file, err := os.Open(filepath.Join(dir, file.Name()))
			if err != nil {
				report.AddErrorSafe()
			}

			scanner := bufio.NewScanner(file)
			for scanner.Scan() {
				line := scanner.Bytes()
				if len(line) == 0 {
					continue
				}

				var event Event
				if err := json.Unmarshal(line, &event); err != nil {
					report.AddErrorSafe()
					continue
				}

				report.AddEventSafe(event)
			}

			file.Close()
		}()
	}

	wg.Wait()
	return report
}

type ProcessResult struct {
	Event Event
	Err   error
}

func ProcessPipeline(files []string, numWorkers int) *Report {
	jobs := make(chan string, len(files))
	results := make(chan ProcessResult, 1000)

	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for filename := range jobs {
				processFileToResults(filename, results)
			}
		}()
	}

	report := NewReport()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for res := range results {
			if res.Err != nil {
				report.AddError()
				continue
			}
			report.AddEvent(res.Event)
		}
	}()

	for _, file := range files {
		jobs <- file
	}
	close(jobs)

	wg.Wait()
	close(results)
	<-done

	return report
}

func processFileToResults(filename string, results chan<- ProcessResult) {
	file, err := os.Open(filename)
	if err != nil {
		results <- ProcessResult{Err: err}
		return
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}

		var event Event
		if err := json.Unmarshal(line, &event); err != nil {
			results <- ProcessResult{Err: err}
			continue
		}

		results <- ProcessResult{Event: event}
	}

	if err := scanner.Err(); err != nil {
		results <- ProcessResult{Err: err}
	}
}
