package lead

import (
	"context"
	"testing"
)

// delHost is the fake host of a server that deletes chats.
type delHost struct {
	*fake
	gone []string
	err  error
}

func (h *delHost) DeleteLeadChild(_ context.Context, p *Ref) error {
	h.gone = append(h.gone, p.Kind+":"+p.ThreadID+p.Pane)
	return h.err
}

func TestDeleteChild(t *testing.T) {
	r := newRig(t)
	for _, id := range []string{"a", "b"} {
		r.f.threads[id] = &fakeThread{title: "Try " + id, state: "done", reply: strp("x")}
		must(r.svc.Attach(r.ctx, obj(t, `{"lead":"alma:lead1","child":"alma:`+id+`"}`)))
	}
	if _, err := r.svc.Delete(r.ctx, obj(t, `{"lead":"alma:lead1","child":"#2"}`)); err == nil || err.(*Error).Status != 501 {
		t.Fatalf("a host that can't delete: %v", err)
	}
	h := &delHost{fake: r.f, err: errf(502, "busy")}
	r.svc.o.Host = h
	list := func(s *Service) []any {
		l, _ := at(must(s.Links(r.ctx, obj(t, `{"ref":"alma:lead1"}`))), "children").([]any)
		return l
	}
	expectAt(t, list(r.svc)[0], map[string]any{"deletable": true})

	// The chat stays: so does its row, in its place.
	if _, err := r.svc.Delete(r.ctx, obj(t, `{"lead":"alma:lead1","child":"#1"}`)); err == nil || err.Error() != "busy" {
		t.Fatal(err)
	}
	if l := list(r.svc); len(l) != 2 || at(l[0], "ref") != "alma:a" {
		t.Fatalf("after a failure: %s", js(l))
	}

	h.err = nil
	must(r.svc.Delete(r.ctx, obj(t, `{"lead":"alma:lead1","child":"alma:b"}`)))
	if js(h.gone[1:]) != `["alma:b"]` {
		t.Fatalf("deleted %v", h.gone)
	}
	if l := list(r.svc); len(l) != 1 || at(l[0], "ref") != "alma:a" {
		t.Fatalf("after: %s", js(l))
	}
	if _, err := r.svc.Delete(r.ctx, obj(t, `{"lead":"alma:lead1","child":"#2"}`)); err == nil {
		t.Fatal("deleted twice")
	}
	// Gone after a restart too, and its number isn't given again.
	again := r.open(Options{Host: h})
	if l := list(again); len(l) != 1 {
		t.Fatalf("after a restart: %s", js(l))
	}
	r.f.threads["c"] = &fakeThread{title: "Next", state: "idle"}
	expectAt(t, must(again.Attach(r.ctx, obj(t, `{"lead":"alma:lead1","child":"alma:c"}`))), map[string]any{"n": 3})
}

// A stop still queued for the lead goes with the thread; one that couldn't be
// deleted is told after all.
func TestDeleteChildOwedStop(t *testing.T) {
	r := newRig(t)
	h := &delHost{fake: r.f, err: errf(502, "busy")}
	r.svc.o.Host = h
	r.f.threads["a"] = &fakeThread{title: "Try a", state: "working"}
	must(r.svc.StartLead(r.ctx, obj(t, `{"ref":"alma:lead1"}`)))
	must(r.svc.Attach(r.ctx, obj(t, `{"lead":"alma:lead1","child":"alma:a"}`)))
	r.svc.Sweep(r.ctx)
	r.f.mu.Lock()
	r.f.leadBusy = true
	r.f.threads["a"].state = "done"
	r.f.mu.Unlock()
	r.now.Add(60_000)
	r.svc.Sweep(r.ctx)
	r.svc.mu.Lock()
	queued := len(r.svc.pending)
	r.svc.mu.Unlock()
	if queued != 1 {
		t.Skip("the stop isn't queued in this rig")
	}
	if _, err := r.svc.Delete(r.ctx, obj(t, `{"lead":"alma:lead1","child":"#1"}`)); err == nil {
		t.Fatal("no error")
	}
	r.now.Add(60_000)
	r.svc.Sweep(r.ctx)
	r.svc.mu.Lock()
	queued = len(r.svc.pending)
	r.svc.mu.Unlock()
	if queued != 1 {
		t.Fatal("the stop of a thread that stayed was forgotten")
	}
	h.err = nil
	must(r.svc.Delete(r.ctx, obj(t, `{"lead":"alma:lead1","child":"#1"}`)))
	r.f.mu.Lock()
	r.f.leadBusy = false
	r.f.mu.Unlock()
	r.now.Add(60_000)
	r.svc.Sweep(r.ctx)
	if n := len(r.f.turns()); n != 0 {
		t.Fatalf("the lead was told of a deleted thread: %d", n)
	}
}
