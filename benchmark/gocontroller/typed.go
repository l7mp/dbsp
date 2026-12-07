package main

import (
	"fmt"
	"slices"

	"github.com/l7mp/dbsp/engine/datamodel"
	dbspruntime "github.com/l7mp/dbsp/engine/runtime"
	"github.com/l7mp/dbsp/engine/zset"
)

// pod is the decoded part of a Pod the controller reads.
type pod struct {
	app, ip string
}

// endpoints is a decoded observed Endpoints object. It keeps the document
// it was decoded from: a delete or an update retracts the object as the
// system holds it.
type endpoints struct {
	addrs []string
	doc   datamodel.Document
}

// typedReconciler works on Go structs decoded on ingest, the way a
// controller built on generated API types reads its informer caches. The
// caches are keyed by object name; a Service is its selector.
type typedReconciler struct {
	pods      map[string]pod
	services  map[string]string
	endpoints map[string]endpoints
}

// ingest decodes the delta into the cache of its kind. Retractions go
// first and are content-checked, as in the document cache.
func (r *typedReconciler) ingest(ev dbspruntime.Event) error {
	for _, retract := range []bool{true, false} {
		var err error
		ev.Data.Iter(func(doc datamodel.Document, w zset.Weight) bool {
			if (w < 0) != retract || w == 0 {
				return true
			}
			err = r.decode(ev.Name, doc, retract)
			return err == nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *typedReconciler) decode(topic string, doc datamodel.Document, retract bool) error {
	name, err := stringField(doc, "$.metadata.name")
	if err != nil {
		return err
	}
	switch topic {
	case podsTopic:
		app, err := stringField(doc, "$.metadata.labels.app")
		if err != nil {
			return err
		}
		ip, err := stringField(doc, "$.status.podIP")
		if err != nil {
			return err
		}
		p := pod{app: app, ip: ip}
		if !retract {
			r.pods[name] = p
		} else if r.pods[name] == p {
			delete(r.pods, name)
		}
	case servicesTopic:
		app, err := stringField(doc, "$.spec.selector.app")
		if err != nil {
			return err
		}
		if !retract {
			r.services[name] = app
		} else if cur, ok := r.services[name]; ok && cur == app {
			delete(r.services, name)
		}
	case observedTopic:
		if retract {
			if cur, ok := r.endpoints[name]; ok && cur.doc.Hash() == doc.Hash() {
				delete(r.endpoints, name)
			}
			return nil
		}
		v, err := doc.GetField("$.endpoints")
		if err != nil {
			return fmt.Errorf("$.endpoints: %w", err)
		}
		list, ok := v.([]any)
		if !ok {
			return fmt.Errorf("$.endpoints: not a list: %v", v)
		}
		addrs := make([]string, len(list))
		for i, a := range list {
			if addrs[i], ok = a.(string); !ok {
				return fmt.Errorf("$.endpoints: not a string: %v", a)
			}
		}
		r.endpoints[name] = endpoints{addrs: addrs, doc: doc}
	}
	return nil
}

func (r *typedReconciler) reconcile() (zset.ZSet, error) {
	// The desired state: join the Services and the Pods on the app label
	// and collect the Pod addresses per Service.
	ips := map[string][]string{}
	for _, p := range r.pods {
		ips[p.app] = append(ips[p.app], p.ip)
	}
	desired := make(map[string][]string, len(r.services))
	for name, app := range r.services {
		addrs := ips[app]
		if len(addrs) == 0 {
			continue
		}
		slices.Sort(addrs)
		desired[name] = addrs
	}

	// Reconcile the desired state with the observed state.
	writes := zset.New()
	for name, addrs := range desired {
		u, ok := r.endpoints[name]
		if ok && slices.Equal(u.addrs, addrs) {
			continue
		}
		if ok {
			writes.Insert(u.doc, -1)
		}
		list := make([]any, len(addrs))
		for i, a := range addrs {
			list[i] = a
		}
		writes.Insert(endpointsDoc(name, list), 1)
	}
	for name, u := range r.endpoints {
		if _, ok := desired[name]; !ok {
			writes.Insert(u.doc, -1)
		}
	}
	return writes, nil
}
