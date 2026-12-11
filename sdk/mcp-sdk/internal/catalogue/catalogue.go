// Package catalogue owns the shape of a tool catalogue: what a native MCP tool declaration must contain to
// be published, how the Mcp tools_whitelist marks it, and the exact JSON of its entry in Mcp.status.tools.
// Tool declarations stay raw JSON; members are copied byte for byte and never go through float64.
package catalogue

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/zefir01/ai-platform/services/egregon/core/toolhelp"
)

const FilterReasonNotWhitelisted = "not_in_tools_whitelist"

type Tool struct {
	Name        string
	Declaration json.RawMessage
	entry       map[string]json.RawMessage
	// filterReason is why toolhelp filtered the tool (the reserved help argument, an unreadable declaration); empty when
	// the tool is published.
	filterReason string
}

// Parse validates and publishes the declarations an Implementation returned. Names must be unique.
//
// authored is the purpose of a tool that the platform itself owns: such a declaration must be a complete native one (an
// object inputSchema) with a non-empty authored summary, and a defect of it fails the whole catalogue because it is the
// owner's bug. With authored == nil the declarations belong to a third party: the purpose is toolhelp.ExternalSummary,
// and a declaration that is named but unreadable, or that declares the reserved help argument, is filtered with its
// reason while every other tool stays published. A declaration that is not an object or has no name cannot even name its
// entry: it is skipped and reported in skipped.
func Parse(raw []json.RawMessage, authored func(tool string) string) (tools []Tool, skipped []error, err error) {
	tools = make([]Tool, 0, len(raw))
	seen := map[string]bool{}
	for i, declaration := range raw {
		var members map[string]json.RawMessage
		if err := json.Unmarshal(declaration, &members); err != nil || members == nil {
			if authored != nil {
				return nil, nil, fmt.Errorf("tool %d is not a JSON object", i)
			}
			skipped = append(skipped, fmt.Errorf("tool %d is not a JSON object", i))
			continue
		}
		var name string
		if err := json.Unmarshal(members["name"], &name); err != nil || name == "" {
			if authored != nil {
				return nil, nil, fmt.Errorf("tool %d has no non-empty string name", i)
			}
			skipped = append(skipped, fmt.Errorf("tool %d has no non-empty string name", i))
			continue
		}
		if seen[name] {
			return nil, nil, fmt.Errorf("tool %q is declared twice", name)
		}
		seen[name] = true
		var published json.RawMessage
		if authored != nil {
			summary := authored(name)
			switch {
			case !isObject(members["inputSchema"]):
				return nil, nil, fmt.Errorf("tool %q has no inputSchema object", name)
			case strings.TrimSpace(summary) == "":
				return nil, nil, fmt.Errorf("tool %q has no authored summary", name)
			}
			if published, err = toolhelp.Publish(declaration, summary); err != nil {
				return nil, nil, err
			}
		} else if published, err = toolhelp.PublishExternal(declaration, toolhelp.ExternalSummary(declaration)); err != nil {
			skipped = append(skipped, fmt.Errorf("tool %q: %w", name, err))
			continue
		}
		tool := Tool{Name: name, Declaration: bytes.Clone(declaration)}
		if err := json.Unmarshal(published, &tool.entry); err != nil {
			return nil, nil, fmt.Errorf("tool %q: the published entry is not an object: %w", name, err)
		}
		var filtered bool
		if json.Unmarshal(tool.entry["filtered"], &filtered) == nil && filtered {
			json.Unmarshal(tool.entry["filter_reason"], &tool.filterReason)
		}
		tools = append(tools, tool)
	}
	return tools, skipped, nil
}

func isObject(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && trimmed[0] == '{'
}

func Find(tools []Tool, name string) (Tool, bool) {
	i := slices.IndexFunc(tools, func(t Tool) bool { return t.Name == name })
	if i < 0 {
		return Tool{}, false
	}
	return tools[i], true
}

func (t Tool) FilterReason() string { return t.filterReason }

func (t Tool) Help() (json.RawMessage, error) { return toolhelp.Result(t.Declaration) }

type Whitelist struct {
	names []string
	set   bool
}

// ParseWhitelist validates the field as the CRD does. A nil slice is an omitted field; an explicit empty list,
// an empty name, a duplicate and a partial wildcard are invalid.
func ParseWhitelist(names []string, present bool) (Whitelist, error) {
	if !present {
		return Whitelist{}, nil
	}
	if len(names) == 0 {
		return Whitelist{}, errors.New("tools_whitelist is present and empty")
	}
	for i, name := range names {
		switch {
		case name == "":
			return Whitelist{}, errors.New("tools_whitelist has an empty name")
		case name == "*" && len(names) != 1:
			return Whitelist{}, errors.New(`tools_whitelist: "*" must be the only entry`)
		case name != "*" && strings.Contains(name, "*"):
			return Whitelist{}, fmt.Errorf("tools_whitelist: %q is a partial wildcard", name)
		case slices.Contains(names[:i], name):
			return Whitelist{}, fmt.Errorf("tools_whitelist: %q is listed twice", name)
		}
	}
	return Whitelist{names: slices.Clone(names), set: true}, nil
}

func (w Whitelist) Allows(name string) bool {
	return !w.set || w.names[0] == "*" || slices.Contains(w.names, name)
}

func StatusTools(tools []Tool, whitelist Whitelist) (json.RawMessage, error) {
	items := make([]map[string]json.RawMessage, 0, len(tools))
	for _, tool := range tools {
		item := maps.Clone(tool.entry)
		if tool.filterReason == "" && !whitelist.Allows(tool.Name) {
			item["filtered"] = json.RawMessage("true")
			item["filter_reason"] = json.RawMessage(`"` + FilterReasonNotWhitelisted + `"`)
		}
		items = append(items, item)
	}
	return json.Marshal(items)
}
