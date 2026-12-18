package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/charmbracelet/glamour"
	"github.com/charmbracelet/lipgloss"
	"golang.org/x/term"
)

const opsThemeJSON = `{
  "document": { "color": "#E4E4E7", "margin": 0 },
  "heading":  { "color": "#D97757", "bold": true },
  "h1":       { "prefix": "◆ ", "color": "#D97757", "bold": true },
  "h2":       { "prefix": "▸ ", "color": "#D97757", "bold": true },
  "strong":   { "color": "#E4E4E7", "bold": true },
  "emph":     { "color": "#71717A", "italic": true },
  "list":        { "color": "#E4E4E7" },
  "enumeration": { "block_prefix": ". " },
  "item":        { "block_prefix": "• " },
  "code":     { "color": "#D97757", "background_color": "#27272A" },
  "table":    { "color": "#E4E4E7", "center_separator": "┼", "column_separator": "│", "row_separator": "─" }
}`

const customASCII = `
███████╗ ██████╗ ██████╗ ███████╗██╗   ██╗███████╗████████╗███████╗███╗   ███╗
██╔════╝██╔════╝██╔═══██╗██╔════╝╚██╗ ██╔╝██╔════╝╚══██╔══╝██╔════╝████╗ ████║
█████╗  ██║     ██║   ██║███████╗ ╚████╔╝ ███████╗   ██║   █████╗  ██╔████╔██║
██╔══╝  ██║     ██║   ██║╚════██║  ╚██╔╝  ╚════██║   ██║   ██╔══╝  ██║╚██╔╝██║
███████╗╚██████╗╚██████╔╝███████║   ██║   ███████║   ██║   ███████╗██║ ╚═╝ ██║
╚══════╝ ╚═════╝ ╚═════╝ ╚══════╝   ╚═╝   ╚══════╝   ╚═╝   ╚══════╝╚═╝     ╚═╝`

const compactASCII = `
 ██████╗ ██████╗ ███████╗
██╔═══██╗██╔══██╗██╔════╝
██║   ██║██████╔╝███████╗
██║   ██║██╔═══╝ ╚════██║
╚██████╔╝██║     ███████║
 ╚═════╝ ╚═╝     ╚══════╝`

var (
	// Single-Accent (#D97757 Ember Orange) + Single-Neutral (Zinc scale)
	accent     = lipgloss.Color("#D97757")
	terracotta = accent
	mint       = accent
	coral      = lipgloss.Color("#E4E4E7")
	amber      = accent
	cyan       = accent
	borderDim  = lipgloss.Color("#27272A")
	lavender   = accent
	muted      = lipgloss.Color("#71717A")
	dim        = lipgloss.Color("#52525B")
	textColor  = lipgloss.Color("#E4E4E7")

	welcomePillStyle = lipgloss.NewStyle().
				Border(lipgloss.RoundedBorder()).
				BorderForeground(terracotta).
				Padding(0, 2).
				Foreground(textColor)

	asciiStyle = lipgloss.NewStyle().
			Foreground(terracotta).
			Bold(true)

	okBadgeStyle = lipgloss.NewStyle().
			Foreground(mint).
			Background(lipgloss.Color("#27272A")).
			Padding(0, 1).
			Bold(true)

	errBadgeStyle = lipgloss.NewStyle().
			Foreground(coral).
			Background(lipgloss.Color("#27272A")).
			Padding(0, 1).
			Bold(true)

	subtleStyle = lipgloss.NewStyle().Foreground(muted)
	footerStyle = lipgloss.NewStyle().Foreground(dim)
	titleStyle  = lipgloss.NewStyle().Foreground(textColor).Bold(true)
)

type ProviderMetric struct {
	RPMRemaining     int   `json:"rpm_remaining"`
	RPMLimit         int   `json:"rpm_limit"`
	DailyUsed        int   `json:"daily_used,omitempty"`
	DailyLimit       int   `json:"daily_limit,omitempty"`
	Requests         int64 `json:"requests"`
	TotalTokens      int64 `json:"total_tokens"`
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	Failovers        int64 `json:"failovers"`
}

type GatewayMetrics struct {
	Groq       ProviderMetric `json:"groq"`
	OpenRouter ProviderMetric `json:"openrouter"`
}

func formatLimitsLine(m *GatewayMetrics) string {
	if m == nil {
		return "caps unavailable"
	}
	return fmt.Sprintf("⚡ %d/%d rpm (%d tok) · ◈ %d/%d day (%d tok)",
		m.Groq.RPMRemaining, m.Groq.RPMLimit, m.Groq.TotalTokens,
		m.OpenRouter.DailyUsed, m.OpenRouter.DailyLimit, m.OpenRouter.TotalTokens)
}

func renderWelcomeCard(gatewayURL, tier, model string, m *GatewayMetrics) string {
	w, _, err := term.GetSize(int(os.Stdout.Fd()))
	if err != nil || w <= 0 {
		w = 100
	}
	if os.Getenv("OPS_MOBILE") == "1" {
		w = 44
	}
	return renderWelcomeCardWithWidth(gatewayURL, tier, model, m, w)
}

func renderWelcomeCardWithWidth(gatewayURL, tier, model string, m *GatewayMetrics, termWidth int) string {
	var b strings.Builder
	compact := termWidth < 80

	pillText := "Welcome to " + titleStyle.Render("Ecosystem Ops") + " · Phase 4"
	banner := customASCII
	if compact {
		pillText = titleStyle.Render("Ecosystem Ops") + " · Mobile"
		banner = compactASCII
	}

	pill := welcomePillStyle.Render(
		lipgloss.NewStyle().Foreground(terracotta).Bold(true).Render("✻ ") + pillText,
	)
	b.WriteString("\n" + pill + "\n\n")
	b.WriteString(asciiStyle.Render(strings.TrimPrefix(banner, "\n")) + "\n\n")

	routeInfo := gatewayURL
	if model != "" {
		routeInfo += " · model: " + model
	}

	b.WriteString(titleStyle.Render("System & Phase 4 Spine:") + "\n\n")
	b.WriteString(fmt.Sprintf("  %s %s\n", subtleStyle.Render("1."), titleStyle.Render("Spine, MCP & Brains Online")))
	b.WriteString(fmt.Sprintf("     %s\n\n", subtleStyle.Render(routeInfo+" · NATS + job-spawner + mcp-{vault,dev,comms} + agents")))
	b.WriteString(fmt.Sprintf("  %s %s\n", subtleStyle.Render("2."), titleStyle.Render("Token & Rate-Limit Caps")))
	b.WriteString(fmt.Sprintf("     %s\n\n", subtleStyle.Render(formatLimitsLine(m))))
	b.WriteString(fmt.Sprintf("  %s %s\n", subtleStyle.Render("3."), titleStyle.Render("Quick-Start Workflows ("+tier+" tier)")))
	b.WriteString(fmt.Sprintf("     %s\n\n", subtleStyle.Render("Try @audit <url>, @gap-brief <topic>, @doc-triage <file>, @data-health <file> | Ctrl+K menu · Ctrl+B vault")))
	return b.String()
}

func renderToolCall(toolName, args, summary string, ok bool) string {
	dot := lipgloss.NewStyle().Foreground(accent).Bold(true).Render("◆")
	if !ok {
		dot = lipgloss.NewStyle().Foreground(textColor).Bold(true).Render("✗")
	}
	call := fmt.Sprintf("%s %s%s", dot, titleStyle.Render(toolName), subtleStyle.Render(" ("+args+")"))
	branch := subtleStyle.Render("  └─ ") + summary
	return call + "\n" + branch
}

func providerBadge(provider, model string) string {
	icon, fg := "⚡", amber
	if provider == "openrouter" {
		icon, fg = "◈", lavender
	}
	badge := lipgloss.NewStyle().
		Foreground(fg).
		Background(lipgloss.Color("#27272A")).
		Padding(0, 1).
		Bold(true).
		Render(icon + " " + provider)

	meta := ""
	if model != "" {
		meta = subtleStyle.Render(" " + model)
	}
	return "\n" + badge + meta
}

func renderFooter(ms int64, tokens int, m *GatewayMetrics) string {
	parts := []string{fmt.Sprintf("⏱ %dms", ms)}
	if tokens > 0 {
		parts = append(parts, fmt.Sprintf("%d tok", tokens))
	}
	if m != nil {
		parts = append(parts, formatLimitsLine(m))
	}
	return footerStyle.Render("╰─ " + strings.Join(parts, " · "))
}

func detectWrapWidth() int {
	w, _, err := term.GetSize(int(os.Stdout.Fd()))
	if err != nil || w <= 0 {
		return 92
	}
	wrap := w - 4
	if wrap < 60 {
		return 60
	}
	if wrap > 110 {
		return 110
	}
	return wrap
}

func renderResponse(provider, model, markdown string, ms int64, tokens int, m *GatewayMetrics) {
	fmt.Println(providerBadge(provider, model))

	r, err := glamour.NewTermRenderer(
		glamour.WithStylesFromJSONBytes([]byte(opsThemeJSON)),
		glamour.WithWordWrap(detectWrapWidth()),
	)
	if err != nil {
		fmt.Println(markdown)
	} else if out, err := r.Render(markdown); err != nil {
		fmt.Println(markdown)
	} else {
		fmt.Print(out)
	}
	fmt.Println(renderFooter(ms, tokens, m))
}

func renderLimitsCard(m *GatewayMetrics) string {
	if m == nil {
		return errBadgeStyle.Render("UNAVAILABLE") + " " + subtleStyle.Render("Could not fetch /metrics from llm-gateway")
	}
	bar := lipgloss.NewStyle().
		Border(lipgloss.NormalBorder(), false, false, false, true).
		BorderForeground(terracotta).
		PaddingLeft(1).
		Render(fmt.Sprintf(
			"%s\n  ⚡ groq       %d/%d rpm remaining · %d reqs · %d tokens · %d failovers\n  ◈ openrouter %d/%d daily free (%d/%d rpm) · %d reqs · %d tokens · %d failovers",
			titleStyle.Render("Token Usage & Rate-Limit Caps"),
			m.Groq.RPMRemaining, m.Groq.RPMLimit, m.Groq.Requests, m.Groq.TotalTokens, m.Groq.Failovers,
			m.OpenRouter.DailyUsed, m.OpenRouter.DailyLimit, m.OpenRouter.RPMRemaining, m.OpenRouter.RPMLimit,
			m.OpenRouter.Requests, m.OpenRouter.TotalTokens, m.OpenRouter.Failovers,
		))
	return bar
}

func renderTreeChecklist(labels, statuses, details []string) string {
	var b strings.Builder
	for i, lbl := range labels {
		icon := subtleStyle.Render("○")
		if i < len(statuses) {
			switch statuses[i] {
			case "done":
				icon = lipgloss.NewStyle().Foreground(mint).Render("✓")
			case "running":
				icon = lipgloss.NewStyle().Foreground(terracotta).Render("◉")
			case "failed":
				icon = lipgloss.NewStyle().Foreground(coral).Render("✗")
			}
		}
		b.WriteString(fmt.Sprintf("  %s %s\n", icon, lbl))
		if i < len(details) && details[i] != "" {
			prefix := "  ├── "
			if i == len(labels)-1 {
				prefix = "  └── "
			}
			b.WriteString(subtleStyle.Render(prefix+details[i]) + "\n")
		}
	}
	return b.String()
}

func renderApprovalCard(action, target, scope string) string {
	body := fmt.Sprintf("%s\nAction: %s\nTarget: %s\nScope:  %s\n\n%s",
		titleStyle.Render("Action Approval Required"),
		action, target, scope,
		subtleStyle.Render("[A] Approve once   [D] Deny   [V] View payload"),
	)
	return lipgloss.NewStyle().
		Border(lipgloss.RoundedBorder()).
		BorderForeground(terracotta).
		Padding(0, 1).
		Render(body)
}

func renderAttributionReceipt(provider, rule, strategy string) string {
	parts := []string{provider, "rule:" + rule}
	if strategy != "" {
		parts = append(parts, "strategy:"+strategy)
	}
	return subtleStyle.Render(strings.Join(parts, " · "))
}

func renderStatusBar(tier, workspace, sessionID string, drafts int) string {
	accent := lipgloss.NewStyle().Foreground(terracotta).Bold(true).Render("◆")
	return fmt.Sprintf("%s %s [%s] │ sess: %s │ %d drafts │ Ctrl+K menu",
		accent, tier, workspace, sessionID, drafts)
}

func renderMarkdown(md string) string {
	r, err := glamour.NewTermRenderer(
		glamour.WithStylesFromJSONBytes([]byte(opsThemeJSON)),
		glamour.WithWordWrap(96),
	)
	if err != nil {
		return md
	}
	out, err := r.Render(md)
	if err != nil {
		return md
	}
	return strings.TrimSpace(out)
}
