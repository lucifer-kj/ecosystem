package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/spinner"
	"github.com/charmbracelet/bubbles/textinput"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

type drawerKind string

const (
	drawerNone     drawerKind = ""
	drawerPalette  drawerKind = "palette"
	drawerVault    drawerKind = "vault"
	drawerSessions drawerKind = "sessions"
	drawerFiles    drawerKind = "files"
)

type paletteItem struct {
	Category string
	Title    string
	Insert   string
	Desc     string
}

type vaultItem struct {
	Workspace string
	DocID     string
	Title     string
	Tags      string
}

type sessionItem struct {
	SessionID string
	Workspace string
	Channel   string
	Title     string
}

type fileItem struct {
	Workspace string
	Filename  string
	Path      string
	Bytes     int64
}

type msgSender struct {
	prog *tea.Program
}

func (s *msgSender) send(msg tea.Msg) {
	if s != nil && s.prog != nil {
		s.prog.Send(msg)
	}
}

type stepProgressMsg struct {
	line string
}

type streamTokenMsg struct {
	token string
}

type tickElapsedMsg struct{}

type execDoneMsg struct {
	output     string
	newHistory []map[string]string
	newTier    string
	newModel   string
	newWS      string
	err        error
	shouldQuit bool
}

type drawerLoadedMsg struct {
	kind     drawerKind
	vault    []vaultItem
	sessions []sessionItem
	files    []fileItem
	err      error
}

type opsModel struct {
	gatewayURL string
	ingressURL string
	vaultURL   string
	spawnerURL string

	tier      string
	model     string
	workspace string
	sessionID string

	history   []map[string]string
	cmdHist   []string
	cmdIdx    int
	workflows []WorkflowSpec

	input        textinput.Model
	spinner      spinner.Model
	busy         bool
	status       string
	startedAt    time.Time
	streamBuf    strings.Builder
	activeCancel context.CancelFunc
	sender       *msgSender

	drawer         drawerKind
	drawerCursor   int
	drawerFilter   string
	sessionChannel string
	paletteItems   []paletteItem
	vaultItems     []vaultItem
	sessionItems   []sessionItem
	fileItems      []fileItem

	width int
}

func newOpsModel(gatewayURL, ingressURL, vaultURL, spawnerURL string, sender *msgSender) opsModel {
	ti := textinput.New()
	ti.Placeholder = "Ask anything, @workflow, @ref(ws:doc), file path, or F1 menu..."
	ti.Focus()
	ti.CharLimit = 8192
	ti.Width = 76
	ti.Prompt = ""

	sp := spinner.New()
	sp.Spinner = spinner.Dot
	sp.Style = lipgloss.NewStyle().Foreground(terracotta)

	wfs := loadWorkflows()
	return opsModel{
		gatewayURL:     gatewayURL,
		ingressURL:     ingressURL,
		vaultURL:       vaultURL,
		spawnerURL:     spawnerURL,
		tier:           "fast",
		workspace:      "personal",
		sessionID:      "cli-" + time.Now().Format("150405"),
		workflows:      wfs,
		input:          ti,
		spinner:        sp,
		sender:         sender,
		sessionChannel: "cli",
		paletteItems:   buildPaletteItems(wfs),
		width:          96,
	}
}

func buildPaletteItems(wfs []WorkflowSpec) []paletteItem {
	var items []paletteItem
	for _, wf := range wfs {
		alias := "@" + wf.ID
		if len(wf.Aliases) > 0 {
			alias = "@" + wf.Aliases[0]
		}
		cat := wf.Category
		if cat == "" {
			cat = "Workflows"
		}
		items = append(items, paletteItem{Category: cat, Title: alias, Insert: alias + " ", Desc: wf.Name})
	}
	builtins := []paletteItem{
		{Category: "Vault", Title: "/vault list", Insert: "/vault list", Desc: "List notes in active workspace"},
		{Category: "Vault", Title: "/vault search", Insert: "/vault search ", Desc: "BM25 search across vault"},
		{Category: "Vault", Title: "/vault promote", Insert: "/vault promote ", Desc: "Promote draft strategy to active"},
		{Category: "Session", Title: "/workspace", Insert: "/workspace ", Desc: "Switch active workspace"},
		{Category: "Session", Title: "/fast", Insert: "/fast", Desc: "Switch to fast tier (Groq)"},
		{Category: "Session", Title: "/deep", Insert: "/deep", Desc: "Switch to deep tier (OpenRouter)"},
		{Category: "Session", Title: "/agent", Insert: "/agent ", Desc: "Run agent-forger with vault memory"},
		{Category: "Session", Title: "/query", Insert: "/query ", Desc: "Run agent-query multi-tab research"},
		{Category: "System Ops", Title: "/limits", Insert: "/limits", Desc: "Show gateway rate-limit & token caps"},
		{Category: "System Ops", Title: "/gain", Insert: "/gain", Desc: "Show cache & compactor savings"},
		{Category: "Session", Title: "/clear", Insert: "/clear", Desc: "Clear conversation history"},
		{Category: "Session", Title: "/help", Insert: "/help", Desc: "Show command reference"},
	}
	return append(items, builtins...)
}

func elapsedTickCmd() tea.Cmd {
	return tea.Tick(200*time.Millisecond, func(time.Time) tea.Msg {
		return tickElapsedMsg{}
	})
}

func (m opsModel) Init() tea.Cmd {
	metrics := fetchMetrics(m.gatewayURL)
	welcome := renderWelcomeCard(m.gatewayURL, m.tier, m.model, metrics)
	return tea.Batch(textinput.Blink, tea.Println(welcome))
}

func (m opsModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
		if msg.Width > 18 {
			m.input.Width = msg.Width - 18
		}
		return m, nil

	case tickElapsedMsg:
		if m.busy {
			return m, elapsedTickCmd()
		}
		return m, nil

	case spinner.TickMsg:
		if m.busy {
			var cmd tea.Cmd
			m.spinner, cmd = m.spinner.Update(msg)
			return m, cmd
		}
		return m, nil

	case stepProgressMsg:
		return m, tea.Println(msg.line)

	case streamTokenMsg:
		m.streamBuf.WriteString(msg.token)
		return m, nil

	case drawerLoadedMsg:
		m.busy = false
		m.activeCancel = nil
		if msg.err != nil {
			m.drawer = drawerNone
			return m, tea.Println(errBadgeStyle.Render("ERROR") + " " + msg.err.Error())
		}
		m.drawer = msg.kind
		m.drawerCursor = 0
		m.vaultItems = msg.vault
		m.sessionItems = msg.sessions
		m.fileItems = msg.files
		return m, nil

	case execDoneMsg:
		elapsed := time.Since(m.startedAt).Seconds()
		m.busy = false
		m.status = ""
		m.activeCancel = nil
		streamed := strings.TrimSpace(m.streamBuf.String())
		m.streamBuf.Reset()

		if msg.shouldQuit {
			return m, tea.Quit
		}
		if msg.newTier != "" {
			m.tier = msg.newTier
		}
		if msg.newModel != "-" {
			m.model = msg.newModel
		}
		if msg.newWS != "" {
			m.workspace = msg.newWS
		}
		if msg.newHistory != nil {
			m.history = msg.newHistory
		}
		if msg.err != nil {
			if msg.err == context.Canceled {
				return m, tea.Println(subtleStyle.Render(fmt.Sprintf("⊘ Cancelled after %.1fs", elapsed)))
			}
			return m, tea.Println(errBadgeStyle.Render("ERROR") + " " + msg.err.Error())
		}
		if msg.output != "" {
			return m, tea.Println(msg.output)
		}
		if streamed != "" {
			return m, tea.Println(streamed)
		}
		return m, nil

	case tea.KeyMsg:
		key := msg.String()
		if m.busy {
			if key == "ctrl+c" {
				if m.activeCancel != nil {
					m.activeCancel()
				}
				m.busy = false
				m.status = ""
				m.streamBuf.Reset()
				return m, tea.Println(subtleStyle.Render("⊘ Cancelled active step (press Ctrl+C again to quit)"))
			}
			return m, nil
		}

		if m.drawer != drawerNone {
			return m.handleDrawerKey(msg)
		}

		switch key {
		case "ctrl+c":
			return m, tea.Quit
		case "ctrl+k", "alt+k", "f1":
			m.drawer = drawerPalette
			m.drawerCursor = 0
			m.drawerFilter = ""
			return m, nil
		case "ctrl+b", "alt+v", "f2":
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			m.busy = true
			m.startedAt = time.Now()
			m.status = "loading vault..."
			m.activeCancel = cancel
			return m, tea.Batch(m.spinner.Tick, elapsedTickCmd(), loadVaultDrawerCmd(ctx, m.vaultURL))
		case "ctrl+o", "alt+s", "f3":
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			m.busy = true
			m.startedAt = time.Now()
			m.status = "loading sessions..."
			m.activeCancel = cancel
			return m, tea.Batch(m.spinner.Tick, elapsedTickCmd(), loadSessionsDrawerCmd(ctx, m.vaultURL, m.sessionChannel))
		case "ctrl+u", "alt+f", "f4":
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			m.busy = true
			m.startedAt = time.Now()
			m.status = "loading files..."
			m.activeCancel = cancel
			return m, tea.Batch(m.spinner.Tick, elapsedTickCmd(), loadFilesDrawerCmd(ctx, m.ingressURL))
		case "tab", "ctrl+g", "alt+t":
			if m.tier == "fast" {
				m.tier = "deep"
			} else {
				m.tier = "fast"
			}
			return m, nil
		case "up":
			if len(m.cmdHist) > 0 && m.cmdIdx > 0 {
				m.cmdIdx--
				m.input.SetValue(m.cmdHist[m.cmdIdx])
				m.input.CursorEnd()
			}
			return m, nil
		case "down":
			if len(m.cmdHist) > 0 && m.cmdIdx < len(m.cmdHist)-1 {
				m.cmdIdx++
				m.input.SetValue(m.cmdHist[m.cmdIdx])
				m.input.CursorEnd()
			} else {
				m.cmdIdx = len(m.cmdHist)
				m.input.SetValue("")
			}
			return m, nil
		case "enter":
			line := strings.TrimSpace(m.input.Value())
			m.input.SetValue("")
			if line == "" {
				return m, nil
			}
			m.cmdHist = append(m.cmdHist, line)
			m.cmdIdx = len(m.cmdHist)

			echo := lipgloss.NewStyle().Foreground(cyan).Bold(true).Render("◆ "+m.tier+" ["+m.workspace+"] ❯ ") + line
			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
			m.busy = true
			m.startedAt = time.Now()
			m.status = "running..."
			m.streamBuf.Reset()
			m.activeCancel = cancel
			return m, tea.Batch(
				tea.Println(echo),
				m.spinner.Tick,
				elapsedTickCmd(),
				executeInputCmd(ctx, m, line),
			)
		}
	}

	var cmd tea.Cmd
	m.input, cmd = m.input.Update(msg)
	return m, cmd
}

func (m opsModel) handleDrawerKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "esc":
		m.drawer = drawerNone
		m.drawerFilter = ""
		return m, nil
	case "up":
		if m.drawerCursor > 0 {
			m.drawerCursor--
		}
		return m, nil
	case "down":
		if m.drawerCursor < m.drawerLen()-1 {
			m.drawerCursor++
		}
		return m, nil
	case "tab":
		if m.drawer == drawerSessions {
			if m.sessionChannel == "cli" {
				m.sessionChannel = "telegram"
			} else {
				m.sessionChannel = "cli"
			}
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			m.busy = true
			m.startedAt = time.Now()
			m.activeCancel = cancel
			return m, tea.Batch(m.spinner.Tick, elapsedTickCmd(), loadSessionsDrawerCmd(ctx, m.vaultURL, m.sessionChannel))
		}
		return m, nil
	case "backspace":
		if m.drawer == drawerPalette && len(m.drawerFilter) > 0 {
			m.drawerFilter = m.drawerFilter[:len(m.drawerFilter)-1]
			m.drawerCursor = 0
		}
		return m, nil
	case "enter":
		return m.activateDrawerSelection()
	default:
		if msg.Type == tea.KeyRunes {
			if m.drawer == drawerPalette {
				m.drawerFilter += string(msg.Runes)
				m.drawerCursor = 0
				return m, nil
			}
			if m.drawer == drawerVault && len(msg.Runes) == 1 && len(m.vaultItems) > 0 && m.drawerCursor < len(m.vaultItems) {
				it := m.vaultItems[m.drawerCursor]
				switch msg.Runes[0] {
				case 'i':
					m.input.SetValue(m.input.Value() + fmt.Sprintf("@ref(%s:%s) ", it.Workspace, it.DocID))
					m.input.CursorEnd()
					m.drawer = drawerNone
					return m, nil
				case 'p':
					_, err := callVaultTool(m.vaultURL, "vault_promote", map[string]any{"workspace_id": it.Workspace, "doc_id": it.DocID})
					m.drawer = drawerNone
					if err != nil {
						return m, tea.Println(errBadgeStyle.Render("ERROR") + " " + err.Error())
					}
					return m, tea.Println(okBadgeStyle.Render("PROMOTED") + " " + it.Workspace + ":" + it.DocID + " -> strategy")
				case 'd':
					_, err := callVaultTool(m.vaultURL, "vault_delete", map[string]any{"workspace_id": it.Workspace, "doc_id": it.DocID})
					m.drawer = drawerNone
					if err != nil {
						return m, tea.Println(errBadgeStyle.Render("ERROR") + " " + err.Error())
					}
					return m, tea.Println(okBadgeStyle.Render("DELETED") + " " + it.Workspace + ":" + it.DocID)
				}
			}
		}
	}
	return m, nil
}

func (m opsModel) filteredPalette() []paletteItem {
	if m.drawerFilter == "" {
		return m.paletteItems
	}
	q := strings.ToLower(m.drawerFilter)
	var out []paletteItem
	for _, it := range m.paletteItems {
		if strings.Contains(strings.ToLower(it.Title+" "+it.Category+" "+it.Desc), q) {
			out = append(out, it)
		}
	}
	return out
}

func (m opsModel) drawerLen() int {
	switch m.drawer {
	case drawerPalette:
		return len(m.filteredPalette())
	case drawerVault:
		return len(m.vaultItems)
	case drawerSessions:
		return len(m.sessionItems)
	case drawerFiles:
		return len(m.fileItems)
	}
	return 0
}

func (m opsModel) activateDrawerSelection() (tea.Model, tea.Cmd) {
	switch m.drawer {
	case drawerPalette:
		items := m.filteredPalette()
		if len(items) > 0 && m.drawerCursor < len(items) {
			m.input.SetValue(items[m.drawerCursor].Insert)
			m.input.CursorEnd()
		}
		m.drawer = drawerNone
		m.drawerFilter = ""
		return m, nil
	case drawerVault:
		if len(m.vaultItems) > 0 && m.drawerCursor < len(m.vaultItems) {
			it := m.vaultItems[m.drawerCursor]
			res, err := callVaultTool(m.vaultURL, "vault_get", map[string]any{"workspace_id": it.Workspace, "doc_id": it.DocID})
			m.drawer = drawerNone
			if err != nil {
				return m, tea.Println(errBadgeStyle.Render("ERROR") + " " + err.Error())
			}
			content, _ := res["content"].(string)
			return m, tea.Println(fmt.Sprintf("%s %s:%s\n%s", okBadgeStyle.Render("VAULT"), it.Workspace, it.DocID, content))
		}
		m.drawer = drawerNone
		return m, nil
	case drawerSessions:
		if len(m.sessionItems) > 0 && m.drawerCursor < len(m.sessionItems) {
			s := m.sessionItems[m.drawerCursor]
			m.sessionID = s.SessionID
			if s.Workspace != "" {
				m.workspace = s.Workspace
			}
			m.drawer = drawerNone
			return m, tea.Println(okBadgeStyle.Render("SESSION") + " Switched to " + s.SessionID + " (" + s.Channel + ")")
		}
		m.drawer = drawerNone
		return m, nil
	case drawerFiles:
		if len(m.fileItems) > 0 && m.drawerCursor < len(m.fileItems) {
			f := m.fileItems[m.drawerCursor]
			m.input.SetValue(f.Path)
			m.input.CursorEnd()
		}
		m.drawer = drawerNone
		return m, nil
	}
	return m, nil
}

func (m opsModel) View() string {
	var b strings.Builder

	if m.drawer != drawerNone {
		b.WriteString(m.renderDrawer() + "\n")
	}

	if m.streamBuf.Len() > 0 {
		b.WriteString(m.streamBuf.String() + "\n")
	}

	if m.busy {
		elapsed := time.Since(m.startedAt).Seconds()
		b.WriteString(fmt.Sprintf("%s %s %s\n",
			m.spinner.View(),
			subtleStyle.Render(m.status),
			subtleStyle.Render(fmt.Sprintf("(%.1fs · Ctrl+C cancel)", elapsed)),
		))
	}

	prompt := lipgloss.NewStyle().Foreground(terracotta).Bold(true).Render("◆ ") +
		lipgloss.NewStyle().Foreground(cyan).Bold(true).Render(m.tier) +
		subtleStyle.Render(" [") +
		lipgloss.NewStyle().Foreground(mint).Render(m.workspace) +
		subtleStyle.Render("] ❯ ")

	composerBox := lipgloss.NewStyle().
		Border(lipgloss.RoundedBorder()).
		BorderForeground(borderDim).
		Padding(0, 1).
		Render(prompt + m.input.View())

	b.WriteString(composerBox + "\n")
	b.WriteString(subtleStyle.Render("  Ctrl+K/Alt+K menu · Ctrl+B/Alt+V vault · Ctrl+O/Alt+S sessions · Ctrl+U/Alt+F files · Ctrl+G/Tab tier · Ctrl+C cancel"))
	return b.String()
}

func (m opsModel) renderDrawer() string {
	var title string
	var rows []string

	windowStart := func(total int) (int, int) {
		start := 0
		if m.drawerCursor >= 10 {
			start = m.drawerCursor - 9
		}
		end := start + 10
		if end > total {
			end = total
		}
		return start, end
	}

	switch m.drawer {
	case drawerPalette:
		items := m.filteredPalette()
		title = fmt.Sprintf("Command & Workflow Palette (%d)", len(items))
		if m.drawerFilter != "" {
			title += "  filter: " + m.drawerFilter
		}
		start, end := windowStart(len(items))
		for i := start; i < end; i++ {
			it := items[i]
			prefix := "  "
			style := subtleStyle
			if i == m.drawerCursor {
				prefix = lipgloss.NewStyle().Foreground(terracotta).Bold(true).Render("▸ ")
				style = titleStyle
			}
			cat := lipgloss.NewStyle().Foreground(cyan).Render(fmt.Sprintf("[%-14s]", it.Category))
			rows = append(rows, fmt.Sprintf("%s%s %-18s %s", prefix, cat, style.Render(it.Title), subtleStyle.Render(it.Desc)))
		}
		if len(items) == 0 {
			rows = append(rows, subtleStyle.Render("  No matching commands"))
		}
	case drawerVault:
		title = fmt.Sprintf("Vault Drawer [%s] (%d)  (Enter:view  i:@ref  p:promote  d:del  Esc:close)", m.workspace, len(m.vaultItems))
		start, end := windowStart(len(m.vaultItems))
		for i := start; i < end; i++ {
			it := m.vaultItems[i]
			prefix := "  "
			if i == m.drawerCursor {
				prefix = lipgloss.NewStyle().Foreground(terracotta).Bold(true).Render("▸ ")
			}
			tag := ""
			if it.Tags != "" {
				tag = lipgloss.NewStyle().Foreground(amber).Render(" #" + it.Tags)
			}
			rows = append(rows, fmt.Sprintf("%s%s:%s%s  %s", prefix, it.Workspace, titleStyle.Render(it.DocID), tag, subtleStyle.Render(it.Title)))
		}
		if len(m.vaultItems) == 0 {
			rows = append(rows, subtleStyle.Render("  Vault empty"))
		}
	case drawerSessions:
		title = fmt.Sprintf("Sessions [%s] (%d)  (Tab:toggle cli/telegram  Enter:resume  Esc:close)", m.sessionChannel, len(m.sessionItems))
		start, end := windowStart(len(m.sessionItems))
		for i := start; i < end; i++ {
			s := m.sessionItems[i]
			prefix := "  "
			if i == m.drawerCursor {
				prefix = lipgloss.NewStyle().Foreground(terracotta).Bold(true).Render("▸ ")
			}
			rows = append(rows, fmt.Sprintf("%s%-18s %-10s %s", prefix, titleStyle.Render(s.SessionID), subtleStyle.Render("["+s.Workspace+"]"), subtleStyle.Render(s.Title)))
		}
		if len(m.sessionItems) == 0 {
			rows = append(rows, subtleStyle.Render("  No saved sessions for channel: "+m.sessionChannel))
		}
	case drawerFiles:
		title = fmt.Sprintf("Uploaded Files [%s] (%d)  (Enter:attach  Esc:close)", m.workspace, len(m.fileItems))
		start, end := windowStart(len(m.fileItems))
		for i := start; i < end; i++ {
			f := m.fileItems[i]
			prefix := "  "
			if i == m.drawerCursor {
				prefix = lipgloss.NewStyle().Foreground(terracotta).Bold(true).Render("▸ ")
			}
			rows = append(rows, fmt.Sprintf("%s%-28s %s", prefix, titleStyle.Render(f.Filename), subtleStyle.Render(fmt.Sprintf("%dB", f.Bytes))))
		}
		if len(m.fileItems) == 0 {
			rows = append(rows, subtleStyle.Render("  No uploaded files"))
		}
	}

	content := lipgloss.NewStyle().Foreground(cyan).Bold(true).Render(title) + "\n" + strings.Join(rows, "\n")
	return lipgloss.NewStyle().
		Border(lipgloss.RoundedBorder()).
		BorderForeground(cyan).
		Padding(0, 1).
		Render(content)
}

func loadVaultDrawerCmd(ctx context.Context, vaultURL string) tea.Cmd {
	return func() tea.Msg {
		if ctx.Err() != nil {
			return drawerLoadedMsg{kind: drawerVault, err: ctx.Err()}
		}
		res, err := callVaultTool(vaultURL, "vault_list", map[string]any{"workspace_id": "all", "limit": 30})
		if err != nil {
			return drawerLoadedMsg{kind: drawerVault, err: err}
		}
		var items []vaultItem
		if rawDocs, ok := res["docs"].([]any); ok {
			for _, d := range rawDocs {
				if dm, ok := d.(map[string]any); ok {
					items = append(items, vaultItem{
						Workspace: fmt.Sprint(dm["workspace_id"]),
						DocID:     fmt.Sprint(dm["doc_id"]),
						Title:     fmt.Sprint(dm["title"]),
						Tags:      fmt.Sprint(dm["tags"]),
					})
				}
			}
		}
		return drawerLoadedMsg{kind: drawerVault, vault: items}
	}
}

func loadSessionsDrawerCmd(ctx context.Context, vaultURL, channel string) tea.Cmd {
	return func() tea.Msg {
		if ctx.Err() != nil {
			return drawerLoadedMsg{kind: drawerSessions, err: ctx.Err()}
		}
		res, err := callVaultTool(vaultURL, "session_list", map[string]any{"workspace_id": "all", "channel": channel, "limit": 20})
		if err != nil {
			return drawerLoadedMsg{kind: drawerSessions, err: err}
		}
		var items []sessionItem
		if rawSess, ok := res["sessions"].([]any); ok {
			for _, s := range rawSess {
				if sm, ok := s.(map[string]any); ok {
					items = append(items, sessionItem{
						SessionID: fmt.Sprint(sm["session_id"]),
						Workspace: fmt.Sprint(sm["workspace_id"]),
						Channel:   fmt.Sprint(sm["channel"]),
						Title:     fmt.Sprint(sm["title"]),
					})
				}
			}
		}
		return drawerLoadedMsg{kind: drawerSessions, sessions: items}
	}
}

func loadFilesDrawerCmd(ctx context.Context, ingressURL string) tea.Cmd {
	return func() tea.Msg {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ingressURL+"/files?workspace_id=all", nil)
		resp, err := newHTTPClient(5 * time.Second).Do(req)
		if err != nil {
			return drawerLoadedMsg{kind: drawerFiles, err: err}
		}
		defer resp.Body.Close()
		var out struct {
			Files []struct {
				WorkspaceID string `json:"workspace_id"`
				Filename    string `json:"filename"`
				Path        string `json:"path"`
				Bytes       int64  `json:"bytes"`
			} `json:"files"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return drawerLoadedMsg{kind: drawerFiles, err: err}
		}
		var items []fileItem
		for _, f := range out.Files {
			items = append(items, fileItem{Workspace: f.WorkspaceID, Filename: f.Filename, Path: f.Path, Bytes: f.Bytes})
		}
		return drawerLoadedMsg{kind: drawerFiles, files: items}
	}
}

func uploadLocalFile(ctx context.Context, ingressURL, workspaceID, localPath string) (string, error) {
	f, err := os.Open(localPath)
	if err != nil {
		return "", err
	}
	defer f.Close()

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	_ = mw.WriteField("workspace_id", workspaceID)
	fw, err := mw.CreateFormFile("file", filepath.Base(localPath))
	if err != nil {
		return "", err
	}
	if _, err := io.Copy(fw, f); err != nil {
		return "", err
	}
	mw.Close()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ingressURL+"/upload", &body)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := newHTTPClient(30 * time.Second).Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("upload HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	var out struct {
		Path string `json:"path"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return out.Path, nil
}

func executeInputCmd(ctx context.Context, m opsModel, line string) tea.Cmd {
	return func() tea.Msg {
		expanded := expandVaultRefs(line, m.vaultURL)
		if strings.HasPrefix(expanded, "/") {
			return handleSlashInTUI(ctx, m, expanded)
		}

		emit := func(s string) {
			m.sender.send(stepProgressMsg{line: s})
		}

		decision := ClassifyInput(expanded, m.workflows)
		switch decision.Kind {
		case RouteFileUpload:
			emit(subtleStyle.Render("◇ Uploading " + filepath.Base(decision.FilePath) + "..."))
			remotePath, err := uploadLocalFile(ctx, m.ingressURL, m.workspace, decision.FilePath)
			if err != nil {
				return execDoneMsg{err: err, newModel: "-"}
			}
			emit(renderToolCall("omni-ingress", "POST /upload", remotePath, true))
			out, ms, err := dispatchWorker(m.spawnerURL, decision.FileTarget, map[string]any{
				"source": remotePath,
				"path":   remotePath,
			})
			if err != nil {
				return execDoneMsg{err: err, newModel: "-"}
			}
			emit(renderToolCall(decision.FileTarget, filepath.Base(remotePath), fmt.Sprintf("%d bytes (%dms)", len(out), ms), true))
			return execDoneMsg{output: out, newModel: "-"}

		case RouteWorkflow:
			err := executeWorkflow(ctx, decision.Workflow, decision.Arg, m.gatewayURL, m.spawnerURL, m.vaultURL, false, emit)
			if err != nil {
				return execDoneMsg{err: err, newModel: "-"}
			}
			hist := append(m.history, map[string]string{
				"role":    "assistant",
				"content": truncateSummary(fmt.Sprintf("[workflow:%s arg=%s] completed.", decision.Workflow.ID, decision.Arg), 2000),
			})
			saveCLISession(m.vaultURL, m.sessionID, m.workspace, decision.Workflow.ID+": "+decision.Arg, hist)
			return execDoneMsg{newHistory: hist, newModel: "-"}

		default:
			hist := append(m.history, map[string]string{"role": "user", "content": expanded})
			start := time.Now()
			reply, provider, toks, err := queryGatewayCtx(ctx, m.gatewayURL, m.tier, m.model, hist, func(tok string) {
				m.sender.send(streamTokenMsg{token: tok})
			})
			if err != nil {
				return execDoneMsg{err: err, newModel: "-"}
			}
			ms := time.Since(start).Milliseconds()
			metrics := fetchMetrics(m.gatewayURL)
			footer := renderFooter(ms, toks, metrics) + "\n" + renderAttributionReceipt(provider, "chat", "")
			emit(providerBadge(provider, m.model))
			hist = append(hist, map[string]string{"role": "assistant", "content": reply})
			saveCLISession(m.vaultURL, m.sessionID, m.workspace, truncateSummary(line, 48), hist)
			return execDoneMsg{output: renderMarkdown(reply) + "\n" + footer, newHistory: hist, newModel: "-"}
		}
	}
}

func handleSlashInTUI(ctx context.Context, m opsModel, line string) execDoneMsg {
	parts := strings.SplitN(line, " ", 2)
	cmd := strings.ToLower(parts[0])
	arg := ""
	if len(parts) > 1 {
		arg = strings.TrimSpace(parts[1])
	}
	switch cmd {
	case "/quit", "/exit", "/q":
		return execDoneMsg{shouldQuit: true}
	case "/fast":
		return execDoneMsg{newTier: "fast", newModel: "-", output: okBadgeStyle.Render("TIER") + " fast (Groq primary)"}
	case "/deep":
		return execDoneMsg{newTier: "deep", newModel: "-", output: okBadgeStyle.Render("TIER") + " deep (OpenRouter primary)"}
	case "/workspace", "/ws":
		if arg == "" {
			return execDoneMsg{newModel: "-", output: titleStyle.Render("workspace: ") + m.workspace}
		}
		return execDoneMsg{newWS: arg, newModel: "-", output: okBadgeStyle.Render("WORKSPACE") + " " + arg}
	case "/clear":
		return execDoneMsg{newHistory: []map[string]string{}, newModel: "-", output: subtleStyle.Render("History cleared.")}
	case "/limits":
		return execDoneMsg{newModel: "-", output: renderLimitsCard(fetchMetrics(m.gatewayURL))}
	case "/gain":
		return execDoneMsg{newModel: "-", output: renderPonytailGain(fetchMetrics(m.gatewayURL))}
	case "/help":
		return execDoneMsg{newModel: "-", output: titleStyle.Render("Shortcuts: ") + "Ctrl+K/F1 palette · Ctrl+V/F2 vault · Ctrl+S/F3 sessions · Ctrl+F/F4 files · Tab tier\n" +
			titleStyle.Render("Commands:  ") + "/fast /deep /workspace <id> /vault /agent /query /limits /gain /clear /quit"}
	case "/workflows":
		var b strings.Builder
		for _, wf := range m.workflows {
			alias := "@" + wf.ID
			if len(wf.Aliases) > 0 {
				alias = "@" + wf.Aliases[0]
			}
			b.WriteString(fmt.Sprintf("  %-14s [%s] %s\n", alias, wf.Category, wf.Name))
		}
		return execDoneMsg{newModel: "-", output: strings.TrimRight(b.String(), "\n")}
	case "/vault":
		if arg == "" {
			res, err := callVaultTool(m.vaultURL, "vault_list", map[string]any{"workspace_id": m.workspace, "limit": 20})
			if err != nil {
				return execDoneMsg{err: err, newModel: "-"}
			}
			b, _ := json.MarshalIndent(res, "", "  ")
			return execDoneMsg{newModel: "-", output: string(b)}
		}
		res, err := callVaultTool(m.vaultURL, "vault_search", map[string]any{"workspace_id": m.workspace, "query": arg, "limit": 5})
		if err != nil {
			return execDoneMsg{err: err, newModel: "-"}
		}
		b, _ := json.MarshalIndent(res, "", "  ")
		return execDoneMsg{newModel: "-", output: string(b)}
	case "/agent":
		if arg == "" {
			return execDoneMsg{newModel: "-", output: subtleStyle.Render("Usage: /agent <prompt>")}
		}
		traceID, _, err := callIngress(m.ingressURL, m.workspace, m.tier, arg)
		if err != nil {
			return execDoneMsg{err: err, newModel: "-"}
		}
		res, _, err := waitAgentResultProgressCtx(ctx, m.ingressURL, traceID, func(p string) {
			m.sender.send(stepProgressMsg{line: subtleStyle.Render("  ├── " + p)})
		})
		if err != nil {
			return execDoneMsg{err: err, newModel: "-"}
		}
		return execDoneMsg{newModel: "-", output: renderMarkdown(res.Reply)}
	case "/query":
		if arg == "" {
			return execDoneMsg{newModel: "-", output: subtleStyle.Render("Usage: /query <question>")}
		}
		traceID, _, err := callIngressTarget(m.ingressURL, m.workspace, "deep", arg, "agent-query")
		if err != nil {
			return execDoneMsg{err: err, newModel: "-"}
		}
		res, _, err := waitAgentResultProgressCtx(ctx, m.ingressURL, traceID, func(p string) {
			m.sender.send(stepProgressMsg{line: subtleStyle.Render("  ├── " + p)})
		})
		if err != nil {
			return execDoneMsg{err: err, newModel: "-"}
		}
		return execDoneMsg{newModel: "-", output: renderMarkdown(res.Reply)}
	default:
		return execDoneMsg{newModel: "-", output: errBadgeStyle.Render("UNKNOWN") + " Type /help or press Ctrl+K / F1"}
	}
}

func runBubbleTeaInteractive(gatewayURL, ingressURL, vaultURL, spawnerURL string) {
	sender := &msgSender{}
	p := tea.NewProgram(newOpsModel(gatewayURL, ingressURL, vaultURL, spawnerURL, sender))
	sender.prog = p
	if _, err := p.Run(); err != nil {
		fmt.Fprintf(os.Stderr, "ops tui error: %v\n", err)
		os.Exit(1)
	}
}

func saveCLISession(vaultURL, sessionID, workspace, title string, hist []map[string]string) {
	b, _ := json.Marshal(hist)
	_, _ = callVaultTool(vaultURL, "session_save", map[string]any{
		"session_id":    sessionID,
		"workspace_id":  workspace,
		"channel":       "cli",
		"title":         title,
		"messages_json": string(b),
	})
}
