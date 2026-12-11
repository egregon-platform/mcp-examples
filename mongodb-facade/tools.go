package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
)

const connectionIDArgument = "connectionId"

// exposedTools are the tools of the MongoDB MCP server that callers get: metadata, reads, the writes of documents and
// the index creation. The connection tools (connect, disconnect, list-connections), the Atlas and assistant tools,
// the export tool and the destructive schema tools stay hidden; DB grants decide what the login may do with the rest.
var exposedTools = []string{
	"list-databases", "list-collections", "collection-schema", "collection-indexes",
	"find", "aggregate", "count",
	"insert-many", "update-many", "delete-many",
	"create-index",
}

// callerArgumentsRejected are the top-level arguments a caller must not supply: the connection id of the session and
// the connection strings the hidden connect is made from. Nothing a caller sends changes where the facade connects.
var callerArgumentsRejected = []string{connectionIDArgument, "connectionString", "uri"}

// publicCatalogue is the catalogue of tool declarations the upstream listed, reduced to the exposed tools and without
// the connectionId argument. A missing exposed tool is an error: the upstream is not the version the facade was written
// for.
func publicCatalogue(listed []json.RawMessage) ([]json.RawMessage, error) {
	byName := make(map[string]json.RawMessage, len(listed))
	for _, declaration := range listed {
		var named struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(declaration, &named); err != nil {
			return nil, fmt.Errorf("a tool declaration of the MongoDB MCP server is not an object: %w", err)
		}
		byName[named.Name] = declaration
	}
	public := make([]json.RawMessage, 0, len(exposedTools))
	for _, name := range exposedTools {
		declaration, ok := byName[name]
		if !ok {
			return nil, fmt.Errorf("the MongoDB MCP server does not offer the tool %q", name)
		}
		stripped, err := withoutConnectionID(declaration)
		if err != nil {
			return nil, fmt.Errorf("tool %q: %w", name, err)
		}
		public = append(public, stripped)
	}
	return public, nil
}

func withoutConnectionID(declaration json.RawMessage) (json.RawMessage, error) {
	var tool map[string]json.RawMessage
	if err := json.Unmarshal(declaration, &tool); err != nil {
		return nil, err
	}
	var schema map[string]json.RawMessage
	if err := json.Unmarshal(tool["inputSchema"], &schema); err != nil {
		return nil, fmt.Errorf("inputSchema is not an object: %w", err)
	}
	var properties map[string]json.RawMessage
	if err := json.Unmarshal(schema["properties"], &properties); err != nil {
		return nil, fmt.Errorf("inputSchema has no properties object: %w", err)
	}
	if _, ok := properties[connectionIDArgument]; !ok {
		return nil, fmt.Errorf("inputSchema has no %s property", connectionIDArgument)
	}
	delete(properties, connectionIDArgument)
	var err error
	if schema["properties"], err = marshalPlain(properties); err != nil {
		return nil, err
	}
	if raw, ok := schema["required"]; ok {
		var required []string
		if err := json.Unmarshal(raw, &required); err != nil {
			return nil, fmt.Errorf("inputSchema required is not a list of names: %w", err)
		}
		required = slices.DeleteFunc(required, func(name string) bool { return name == connectionIDArgument })
		if len(required) == 0 {
			delete(schema, "required")
		} else if schema["required"], err = marshalPlain(required); err != nil {
			return nil, err
		}
	}
	if tool["inputSchema"], err = marshalPlain(schema); err != nil {
		return nil, err
	}
	return marshalPlain(tool)
}

// marshalPlain encodes without escaping <, > and &, which the tool descriptions contain.
func marshalPlain(v any) (json.RawMessage, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(out.Bytes(), "\n"), nil
}
