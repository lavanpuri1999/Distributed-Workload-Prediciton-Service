package main

import (
	"bufio"
	"log"
	"os"
	"regexp"
	"strings"
)

// scanLogsInDirectory takes the query input and scans the directory for matching the query. This function returns a
// list of matched lines, its count and error if any
func scanLogsInDirectory(query string, isRegex bool, directory string) ([]string, int32, error) {
	files, err := os.ReadDir(directory)
	if err != nil {
		return nil, 0, err
	}

	var count int32
	var results []string

	for _, f := range files {
		file, err := os.Open(directory + "/" + f.Name())
		if err != nil {
			return nil, 0, err
		}
		defer file.Close()

		// Scan the file line by line and construct a list of matched lines
		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			line := scanner.Text()
			if isRegex { // if user input is regex query
				matched, err := regexp.MatchString(query, line)
				if err != nil {
					log.Printf("Error using regex find. Please check your input regular expression %v", err)
					return results, 0, err
				}
				if matched {
					// fmt.Println(line)
					count += 1
					results = append(results, line)
				}
			} else if strings.Contains(line, query) { // if user input is a string query
				// fmt.Println(line)
				count += 1
				results = append(results, line)
			}
		}
	}
	return results, count, err
}

// scanLogs takes the query input (string/regex pattern) and calls scanLogsInDirectory helper function
func scanLogs(query string, isRegex bool) ([]string, int32, error) {
	const LogDir = "./logs"
	return scanLogsInDirectory(query, isRegex, LogDir)
}
