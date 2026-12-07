package main

import (
	"context"
	"fmt"
	"sort"

	"github.com/go-logr/logr"

	"github.com/l7mp/dbsp/engine/datamodel"
	"github.com/l7mp/dbsp/engine/datamodel/unstructured"
	dbspruntime "github.com/l7mp/dbsp/engine/runtime"
	"github.com/l7mp/dbsp/engine/zset"
)

// The topics of the micro harness (benchmark/lib/endpoints.js).
const (
	podsTopic      = "pods"
	servicesTopic  = "services"
	observedTopic  = "observed"
	endpointsTopic = "endpoints"
)

// cache is the local copy of one object kind, keyed by object name: the
// informer cache of a Kubernetes controller. The bus carries deltas, the
// cache integrates them into the snapshot the reconciler lists.
type cache map[string]datamodel.Document

// apply integrates one delta. Retractions go first and are content-checked,
// so that the entry order within a delta never lets the retraction of the
// old version of an object remove its new version.
func (c cache) apply(delta zset.ZSet) error {
	var err error
	delta.Iter(func(doc datamodel.Document, w zset.Weight) bool {
		if w >= 0 {
			return true
		}
		var name string
		if name, err = stringField(doc, "$.metadata.name"); err != nil {
			return false
		}
		if cur, ok := c[name]; ok && cur.Hash() == doc.Hash() {
			delete(c, name)
		}
		return true
	})
	if err != nil {
		return err
	}
	delta.Iter(func(doc datamodel.Document, w zset.Weight) bool {
		if w <= 0 {
			return true
		}
		var name string
		if name, err = stringField(doc, "$.metadata.name"); err != nil {
			return false
		}
		c[name] = doc
		return true
	})
	return err
}

func stringField(doc datamodel.Document, path string) (string, error) {
	v, err := doc.GetField(path)
	if err != nil {
		return "", fmt.Errorf("%s: %w", path, err)
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("%s: not a string: %v", path, v)
	}
	return s, nil
}

// reconciler is the controller logic behind the bus: the caches and the
// reconcile pass, over one representation of the objects.
type reconciler interface {
	// ingest integrates one event into its cache.
	ingest(ev dbspruntime.Event) error
	// reconcile is one full pass. It returns the writes as a delta: an
	// upsert is the new object with weight 1, together with the object it
	// replaces with weight -1, and a delete is the object with weight -1.
	reconcile() (zset.ZSet, error)
}

// Controller is the Endpoints controller written the way Kubernetes
// controllers are written in Go: on every event it lists all Services and
// all Pods, computes the full desired state, and reconciles it with the
// observed Endpoints object by object (snapshot desired-state control). It
// is a plain element of the runtime pub/sub bus, subscribed to the topics
// the circuit realizations of the other models read and publishing its
// writes, the difference of the desired and the observed state, on the
// topic they write.
//
// The controller always keeps the cache of the Endpoints it writes current.
// With watch set an Endpoints event also triggers a reconcile pass, without
// it only Pod and Service events do. With typed set the caches hold Go
// structs decoded on ingest, as a controller built on generated API types
// would, otherwise they hold the documents of the bus.
type Controller struct {
	*dbspruntime.BaseProcessor
	watch bool
	reconciler
}

// NewController creates the controller and subscribes it to its topics.
func NewController(rt *dbspruntime.Runtime, watch, typed bool) (*Controller, error) {
	base, err := dbspruntime.NewBaseProcessor(dbspruntime.BaseProcessorConfig{
		Name:          "endpoints-go",
		Publisher:     rt.NewPublisher(),
		Subscriber:    rt.NewSubscriber(),
		ErrorReporter: rt,
		Logger:        logr.Discard(),
		Topics:        []string{podsTopic, servicesTopic, observedTopic},
	})
	if err != nil {
		return nil, err
	}
	c := &Controller{BaseProcessor: base, watch: watch}
	if typed {
		c.reconciler = &typedReconciler{pods: map[string]pod{}, services: map[string]string{}, endpoints: map[string]endpoints{}}
	} else {
		c.reconciler = &documentReconciler{pods: cache{}, services: cache{}, endpoints: cache{}}
	}
	return c, nil
}

// Start runs the controller until the context ends.
func (c *Controller) Start(ctx context.Context) error {
	return c.Run(ctx, c)
}

// Consume handles one event together with the backlog queued behind it:
// every queued delta goes into the caches and a single reconcile pass
// follows, as a work queue collapses the events of a busy controller.
func (c *Controller) Consume(_ context.Context, ev dbspruntime.Event) error {
	if err := c.ingest(ev); err != nil {
		return err
	}
	trigger := c.watch || ev.Name != observedTopic
	for n := c.QueueSize(); n > 0; n-- {
		next, ok := c.Next()
		if !ok {
			break
		}
		if err := c.ingest(next); err != nil {
			return err
		}
		trigger = trigger || c.watch || next.Name != observedTopic
	}
	if !trigger {
		return nil
	}

	writes, err := c.reconcile()
	if err != nil {
		return err
	}
	if writes.IsZero() {
		return nil
	}
	return c.Publish(dbspruntime.Event{Name: endpointsTopic, Data: writes})
}

// endpointsDoc builds the Endpoints object of a Service.
func endpointsDoc(name string, addrs []any) datamodel.Document {
	return unstructured.New(map[string]any{
		"kind":      "Endpoints",
		"metadata":  map[string]any{"name": name},
		"endpoints": addrs,
	})
}

// documentReconciler works on the documents of the bus.
type documentReconciler struct {
	pods, services, endpoints cache
}

func (r *documentReconciler) ingest(ev dbspruntime.Event) error {
	switch ev.Name {
	case podsTopic:
		return r.pods.apply(ev.Data)
	case servicesTopic:
		return r.services.apply(ev.Data)
	case observedTopic:
		return r.endpoints.apply(ev.Data)
	}
	return nil
}

func (r *documentReconciler) reconcile() (zset.ZSet, error) {
	// The desired state: join the Services and the Pods on the app label
	// and collect the Pod addresses per Service.
	ips := map[string][]any{}
	for _, pod := range r.pods {
		app, err := stringField(pod, "$.metadata.labels.app")
		if err != nil {
			return zset.ZSet{}, err
		}
		ip, err := stringField(pod, "$.status.podIP")
		if err != nil {
			return zset.ZSet{}, err
		}
		ips[app] = append(ips[app], ip)
	}
	desired := make(map[string]datamodel.Document, len(r.services))
	for name, svc := range r.services {
		app, err := stringField(svc, "$.spec.selector.app")
		if err != nil {
			return zset.ZSet{}, err
		}
		addrs := ips[app]
		if len(addrs) == 0 {
			continue
		}
		sort.Slice(addrs, func(i, j int) bool { return addrs[i].(string) < addrs[j].(string) })
		desired[name] = endpointsDoc(name, addrs)
	}

	// Reconcile the desired state with the observed state.
	writes := zset.New()
	for name, o := range desired {
		u, ok := r.endpoints[name]
		if ok && u.Hash() == o.Hash() {
			continue
		}
		if ok {
			writes.Insert(u, -1)
		}
		writes.Insert(o, 1)
	}
	for name, u := range r.endpoints {
		if _, ok := desired[name]; !ok {
			writes.Insert(u, -1)
		}
	}
	return writes, nil
}
