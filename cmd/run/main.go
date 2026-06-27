package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

type event struct {
	Action string `json:"Action"`
	Test   string `json:"Test"`
	Output string `json:"Output"`
}

func main() {
	args := append([]string{"test", "-json"}, os.Args[1:]...)
	cmd := exec.Command("go", args...)
	cmd.Stderr = os.Stderr

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	var passed, failed []string
	failedSet := map[string]bool{}
	output := map[string][]string{}

	var packageErrors []string

	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		var e event
		if err := json.Unmarshal(scanner.Bytes(), &e); err != nil {
			continue
		}
		if e.Test == "" {
			// Ошибка уровня пакета (например TestMain упал до запуска тестов).
			if e.Action == "output" {
				line := strings.TrimRight(e.Output, "\n")
				trimmed := strings.TrimSpace(line)
				if trimmed != "" && !strings.HasPrefix(trimmed, "ok") && !strings.HasPrefix(trimmed, "FAIL\t") && trimmed != "PASS" {
					packageErrors = append(packageErrors, trimmed)
				}
			}
			continue
		}
		switch e.Action {
		case "pass":
			passed = append(passed, e.Test)
			fmt.Printf("  ✓  %s\n", e.Test)
		case "fail":
			failed = append(failed, e.Test)
			failedSet[e.Test] = true
			fmt.Printf("  ✗  %s\n", e.Test)
		case "output":
			line := strings.TrimRight(e.Output, "\n")
			trimmed := strings.TrimSpace(line)
			if trimmed == "" || strings.HasPrefix(trimmed, "---") || strings.HasPrefix(trimmed, "=== ") {
				continue
			}
			output[e.Test] = append(output[e.Test], line)
		}
	}
	cmd.Wait()

	if len(packageErrors) > 0 {
		fmt.Printf("\n  Setup error (TestMain failed before tests ran):\n")
		for _, line := range packageErrors {
			fmt.Printf("    %s\n", line)
		}
		os.Exit(1)
	}

	fmt.Printf("\n%s\n", strings.Repeat("─", 50))
	fmt.Printf("  Passed: %d   Failed: %d\n", len(passed), len(failed))

	if len(failed) > 0 {
		// Показываем только листовые фейлы (сабтесты), пропускаем родителей
		// у которых есть упавшие дети.
		fmt.Printf("\n  Failed tests:\n")
		for _, name := range failed {
			if isParentOfFailedSubtest(name, failedSet) {
				continue
			}
			fmt.Printf("    ✗  %s\n", name)
			for _, line := range output[name] {
				fmt.Printf("       %s\n", strings.TrimSpace(line))
			}
		}
		fmt.Println()
		os.Exit(1)
	}
	fmt.Println()
}

func isParentOfFailedSubtest(name string, failedSet map[string]bool) bool {
	prefix := name + "/"
	for failed := range failedSet {
		if strings.HasPrefix(failed, prefix) {
			return true
		}
	}
	return false
}
