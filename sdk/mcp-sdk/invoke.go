package mcpsdk

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/zefir01/ai-platform/services/egregon/core"
	"github.com/zefir01/ai-platform/services/egregon/core/toolhelp"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/internal/catalogue"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/responder"
)

// Prepare is the Mcp part of the pre-effect pipeline; the assignment is the responder.Handler of its Mcp. It runs after
// Core admitted the command and after the command waited for a slot, and it ends with the check that must come last:
// the grant has not expired and the Mcp is still served by this controller lifetime.
func (a *assignment) Prepare(ctx context.Context, req responder.Request) responder.Decision {
	tool := req.Verb()
	call := &toolCall{req: req, cluster: a.m.doc.Workspace.LogicalCluster, started: time.Now()}
	a.calls.Store(req.CallID(), call)
	// The refusals of this function are tool-call events too; the gates that end the delivery without an answer
	// (interrupted, broker released, not served) are not calls.
	refuse := func(reason Reason, message string) responder.Decision {
		decision := responder.Refuse(reason, message)
		call.emitOnce(ctx, responder.OutcomeOf(responder.LocalRefusal(string(reason), "")))
		return decision
	}

	// First, before any refusal that says "no effect": an earlier delivery may have run the effect.
	if a.m.refuseRedelivered && req.Attempt() > 1 {
		return responder.RefuseRedelivered("the command was delivered again; an earlier delivery may have run its effect, so it is not run again and its outcome is unknown")
	}

	var obj mcpObject
	if decision, ok := req.StartGate(ctx, a.servedCheck(&obj, false)); !ok {
		return decision
	}
	call.obj = obj
	if obj.specError != nil {
		return refuse(ReasonInvalidSpec, obj.specError.Error())
	}
	request, err := req.Decode()
	if err != nil {
		return refuse(ReasonInvalidRequest, err.Error())
	}
	call.arguments = request.Arguments
	if !obj.whitelist.Allows(tool) {
		return refuse(ReasonToolNotAllowed, fmt.Sprintf("tool %q is not allowed by the Mcp tools_whitelist", tool))
	}
	credentials, key, reason, err := a.selectCredentials(obj, request.Override)
	if err != nil {
		return refuse(reason, err.Error())
	}
	call.credentials = credentials
	entry, err := a.catalogues.get(ctx, key, func(ctx context.Context) ([]catalogue.Tool, error) {
		return a.discover(ctx, obj, credentials)
	})
	if err != nil {
		if ctx.Err() != nil {
			return responder.Interrupted()
		}
		return refuse(ReasonCatalogueUnavailable, "the tool catalogue of the selected credential context is unknown")
	}
	found, ok := catalogue.Find(entry, tool)
	if !ok {
		return refuse(ReasonToolNotFound, fmt.Sprintf("tool %q is not in the catalogue of the selected credential context", tool))
	}
	if reason := found.FilterReason(); reason != "" {
		return refuse(ReasonToolNotFound, fmt.Sprintf("tool %q is filtered in the catalogue of the selected credential context: %s", tool, reason))
	}

	var final mcpObject
	if decision, ok := req.StartGate(ctx, a.servedCheck(&final, true)); !ok {
		return decision
	}
	if final.generation != obj.generation {
		return refuse(ReasonBindingUnverifiable, "the Mcp changed while the call was being prepared")
	}
	help, err := toolhelp.Parse(request.Arguments)
	if err != nil {
		return refuse(ReasonInvalidRequest, err.Error())
	}
	if help {
		result, err := found.Help()
		if err != nil {
			return refuse(ReasonToolNotFound, fmt.Sprintf("the declaration of tool %q cannot be rendered as help: %v", tool, err))
		}
		call.obj = final
		answer := responder.Result(result)
		call.emitOnce(ctx, responder.OutcomeOf(answer))
		return responder.RefuseWith(answer)
	}
	invocation := Call{
		Mcp: final.public(), Tool: tool, Arguments: request.Arguments, Credentials: credentials,
		CallID: req.CallID(), Attempt: req.Attempt(), progress: req.Progress(),
	}
	call.obj = final
	return responder.Proceed(func(ctx context.Context) (Outcome, error) {
		call.effectStarted.Store(time.Now().UnixNano())
		outcome, err := a.m.impl.Invoke(ctx, invocation)
		if err == nil {
			call.emitOnce(ctx, responder.OutcomeOf(outcome))
		}
		return outcome, err
	})
}

// With live set the binding is proven by a read of the Mcp from the API server, not from the watch cache: a stalled
// watch must not let a stale assignment begin work. A read that fails proves nothing either way; the gate keeps the
// delivery held and repeats the read.
func (a *assignment) servedCheck(into *mcpObject, live bool) responder.RecipientCheck {
	return func(ctx context.Context) error {
		var obj mcpObject
		var err error
		if live {
			obj, err = a.m.servedMcpLive(ctx, a.ns, a.name)
		} else {
			obj, err = a.m.servedMcp(ctx, a.ns, a.name)
		}
		if errors.Is(err, core.ErrUnknownRecipient) || (err == nil && obj.uid != a.uid) {
			if live {
				a.m.log.Warn("the Mcp read from the API server is no longer served by this controller; the assignment stops", "mcp", a.ns+"/"+a.name, "mcp_uid", a.uid)
				a.cancel()
			}
			return &responder.NotServedError{Message: "the Mcp is not served by this controller lifetime"}
		}
		if err != nil {
			return err
		}
		*into = obj
		return nil
	}
}
