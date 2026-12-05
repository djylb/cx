package main

import (
	"fmt"
	"slices"
)

func (r *runner) observeTurnItems(items []item) {
	if slices.ContainsFunc(items, func(i item) bool { return i.Type != "userMessage" }) {
		r.firstTurnWithoutActivity = false
	}
}

func (r *runner) retryableFirstFailure(id string) (bool, error) {
	if r.s.Finished != 0 {
		return false, nil
	}
	// A report can be durable before the status that selects it.
	ref, err := findTurnReport(r.dir, id)
	if err != nil {
		return false, err
	}
	if ref.Turn != "" {
		return ref.Retryable, nil
	}
	if !r.firstTurnWithoutActivity || r.s.ChangedFiles != 0 {
		return false, nil
	}
	// In-place jobs have no frozen baseline for patch collection.
	if r.provenanceWork == "" {
		return true, nil
	}
	result, err := Collect(r.baseContext(), r.provenanceWork)
	if err != nil {
		return false, nil
	}
	defer removeTreeBestEffort(result.Dir)
	return len(result.Repositories) == 0 && len(result.Artifacts) == 0, nil
}

func (r *runner) retrySubmissionHint() string {
	host := r.c.Host
	if host == "" {
		host = "local"
	}
	command := fmt.Sprintf("cx run %s ORIGINAL_DIR NEW_TAG ORIGINAL_PROMPT_FILE --engine %s", shellQuote(host), r.c.Engine)
	if r.s.Project != "" {
		command += " --project " + shellQuote(r.s.Project)
	}
	if r.c.Model != "" {
		command += " --model " + shellQuote(r.c.Model)
	}
	if r.provenanceSnapshot != "" {
		command += " --snapshot " + string(r.provenanceSnapshot)
	} else if r.provenanceWork == "" {
		command += " --inplace"
	}
	return "Safe to retry with a fresh tag and the original inputs and options: " + command
}
