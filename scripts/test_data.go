package main

import (
	"fmt"
	"os/exec"
	"time"
)

func main() {
	fmt.Println("Training model...")
	// Current directory is the root of the project, so add a path_to_dir
	//pathToDir := "scripts/"
	// save current timestamp
	timestamp := time.Now()
	cmd := exec.Command("zsh", "scripts/bash_scripts/test.sh")
	out, err := cmd.Output()
	if err != nil {
		fmt.Println("Error found:", err)
	}
	fmt.Println(string(out))

	difference := time.Since(timestamp)
	fmt.Println("Time taken:", difference)
}
