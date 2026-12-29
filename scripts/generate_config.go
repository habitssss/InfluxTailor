package main

import (
	"fmt"
	"os"

	"influxtailor/config"
)

func main() {
	// Create a default configuration
	cfg := &config.Config{
		DataPath:   "path/to/data",
		OutputPath: "output.lp.gz",
		Compress:   true,
	}

	// Save it to the specified file
	configPath := "config.yml"
	if len(os.Args) > 1 {
		configPath = os.Args[1]
	}

	if err := config.SaveConfig(cfg, configPath); err != nil {
		fmt.Fprintf(os.Stderr, "Error saving configuration: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Configuration saved to %s\n", configPath)
}
