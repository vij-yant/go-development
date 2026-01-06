package main

import (
	// "encoding/json"
	// "fmt"
	"strings"
)

type Log struct {
	Service string
	Level 	string
}

func aggregateLogs(processedLog <-chan *Log) map[string]map[string]int{
		result := make(map[string]map[string]int)
		
		for log := range processedLog {
			if result[log.Service] == nil {
				result[log.Service] = make(map[string]int)
			}
			result[log.Service][log.Level]++
		}
		
		return result
}

func processLogs(processedLog chan *Log, logs []string) map[string]map[string]int {
	
	done := make(chan bool)
	
	for _,log := range logs {

		go func(l string){
			parts := strings.Split(l,"|")
			logEntry := &Log{Service: parts[0], Level: parts[1]}
			processedLog <- logEntry
			done <- true
		}(log)
	}
	go func(){
		for i := 0; i < len(logs) ; i++ {
			<-done
		}
		close(processedLog)
	}()
	
	return aggregateLogs(processedLog)
}

func main() {
	
	inChan := make(chan *Log)
	
	logs := []string {
		"auth|INFO|user logged in",
    	"payment|ERROR|transaction failed",
     	"auth|ERROR|invalid token",
      	"order|INFO|order placed",
       "payment|INFO|payment success",
	}
	
	aggregatedLogs := processLogs(inChan,logs)
	
	jsonData, err := json.MarshalIndent(aggregatedLogs,""," ")
	
	if err != nil {
		fmt.Println("Error marshaling json :", err)
	}
	fmt.Println(string(jsonData))
}