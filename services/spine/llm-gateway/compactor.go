package main

import (
	"encoding/json"
	"fmt"
)

func estimateMsgTokens(msg map[string]any) int {
	b, _ := json.Marshal(msg["content"])
	return len(b) / 4
}

func compactMessages(payload map[string]any, tier string, maxTokensOverride int) {
	rawMsgs, ok := payload["messages"].([]any)
	if !ok || len(rawMsgs) == 0 {
		return
	}

	msgs := make([]map[string]any, 0, len(rawMsgs))
	var toolIndices []int
	for _, m := range rawMsgs {
		mm, ok := m.(map[string]any)
		if !ok {
			continue
		}
		if role, _ := mm["role"].(string); role == "tool" {
			toolIndices = append(toolIndices, len(msgs))
		}
		msgs = append(msgs, mm)
	}

	// Mask earlier tool outputs > 400 chars, keeping last 2 intact
	if len(toolIndices) > 2 {
		for _, idx := range toolIndices[:len(toolIndices)-2] {
			if s, ok := msgs[idx]["content"].(string); ok && len(s) > 400 {
				msgs[idx]["content"] = fmt.Sprintf("[omitted earlier tool output: %d chars to save context]", len(s))
			}
		}
	}

	softCap := 6000
	if tier == "deep" {
		softCap = 16000
	}
	if maxTokensOverride > 0 {
		softCap = maxTokensOverride
	}

	totalTokens := func(list []map[string]any) int {
		sum := 0
		for _, m := range list {
			sum += estimateMsgTokens(m)
		}
		return sum
	}

	// Preserve system messages, first user message, and last 4 messages
	firstUserIdx := -1
	for i, m := range msgs {
		if r, _ := m["role"].(string); r == "user" {
			firstUserIdx = i
			break
		}
	}

	for totalTokens(msgs) > softCap && len(msgs) > 5 {
		dropIdx := -1
		cutoff := len(msgs) - 4
		for i := 0; i < cutoff; i++ {
			role, _ := msgs[i]["role"].(string)
			if role == "system" || i == firstUserIdx {
				continue
			}
			dropIdx = i
			break
		}
		if dropIdx == -1 {
			break
		}
		msgs = append(msgs[:dropIdx], msgs[dropIdx+1:]...)
		if firstUserIdx > dropIdx {
			firstUserIdx--
		}
	}

	out := make([]any, len(msgs))
	for i, m := range msgs {
		out[i] = m
	}
	payload["messages"] = out
}
