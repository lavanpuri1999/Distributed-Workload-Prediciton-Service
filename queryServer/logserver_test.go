package main

import (
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

// Executing GREP command in OS
func grep(command string) int32 {
	cmd := exec.Command("bash", "-c", command)
	countBytes, _ := cmd.Output()
	countString := string(countBytes)
	countString = strings.TrimSuffix(countString, "\n")
	count, _ := strconv.Atoi(countString)
	return int32(count)
}

// Extracting expected count from regex grep command
func getExpectedRegexLineCount(grepQuery string, directory string) (expectedCount int32) {
	var expectedTotalCount int32
	files, _ := os.ReadDir(directory)
	for _, f := range files {
		command := "grep -Ec " + grepQuery + " " + directory + f.Name()
		expectedTotalCount += grep(command)
	}
	return expectedTotalCount
}

// Extracting expected count from string grep command
func getExpectedStringLineCount(grepQuery string, directory string) (expectedCount int32) {
	var expectedTotalCount int32
	files, _ := os.ReadDir(directory)
	for _, f := range files {
		command := "grep -c " + grepQuery + " " + directory + f.Name()
		expectedTotalCount += grep(command)
	}
	return expectedTotalCount
}

// Regex testcases type
type testCases struct {
	strQuery  string
	grepQuery string
}

// --------------TEST CASES-------------- //

// Test positive regex query for all files in log folder
func TestPositiveBulkRegexQueries(t *testing.T) {
	cases := []testCases{
		{"GET|PUT", "'GET|PUT'"},
		{"([A-Z])\\w+", "'([A-Z])\\w+'"},
	}
	directory := "../logs/"
	for _, tc := range cases {
		expectedCount := getExpectedRegexLineCount(tc.grepQuery, directory)
		t.Run(fmt.Sprintf("Query: %s Expected Count: %d", tc.strQuery, expectedCount), func(t *testing.T) {
			_, actualCount, err := scanLogsInDirectory(tc.strQuery, true, directory)
			if err != nil {
				t.Errorf(err.Error())
			}
			if expectedCount != actualCount {
				t.Errorf("found %d, expectedCount %d", actualCount, expectedCount)
			}
		})
	}
}

// Test negative regex query for all files in log folder
func TestNegativeBulkRegexQueries(t *testing.T) {
	cases := []testCases{
		{"[0-9][0-9//~", "[0-9][0-9//~"},
	}
	directory := "../logs/"
	for _, tc := range cases {
		expectedCount := getExpectedRegexLineCount(tc.grepQuery, directory)
		t.Run(fmt.Sprintf("Query: %s Expected Count: %d", tc.strQuery, expectedCount), func(t *testing.T) {
			_, _, err := scanLogsInDirectory(tc.strQuery, true, directory)
			if err == nil {
				t.Errorf(err.Error())
			}
		})
	}
}

// Test positive string query for all files in log folder
func TestPositiveBulkStringQueries(t *testing.T) {
	cases := []string{
		"GET",
		"400",
	}
	directory := "../logs/"
	for _, tc := range cases {
		expectedCount := getExpectedStringLineCount(tc, directory)
		t.Run(fmt.Sprintf("Query: %s Expected Count: %d", tc, expectedCount), func(t *testing.T) {
			_, actualCount, err := scanLogsInDirectory(tc, false, directory)
			if err != nil {
				t.Errorf(err.Error())
			}
			if expectedCount != actualCount {
				t.Errorf("found %d, expectedCount %d", actualCount, expectedCount)
			}
		})
	}
}

// Test negative string query for all files in log folder
func TestNegativeBulkStringQueries(t *testing.T) {
	cases := []string{
		"malformed string",
		"knvvkdf",
	}
	directory := "../logs/"
	for _, tc := range cases {
		expectedCount := getExpectedStringLineCount(tc, directory)
		t.Run(fmt.Sprintf("Query: %s Expected Count: %d", tc, expectedCount), func(t *testing.T) {
			_, actualCount, err := scanLogsInDirectory(tc, false, directory)
			if expectedCount != 0 {
				t.Errorf("Not a Negative case, found expectedCount %d", expectedCount)
			}
			if err != nil {
				t.Errorf(err.Error())
			}
			if expectedCount != actualCount {
				t.Errorf("found %d, expectedCount %d", actualCount, expectedCount)
			}
		})
	}
}
