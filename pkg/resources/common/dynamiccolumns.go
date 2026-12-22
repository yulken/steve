package common

import (
	"context"
	"fmt"
	"os"

	"github.com/rancher/apiserver/pkg/types"
	"github.com/rancher/steve/pkg/attributes"
	"github.com/rancher/wrangler/v3/pkg/ratelimit"
	"github.com/sirupsen/logrus"
	"k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1beta1 "k8s.io/apimachinery/pkg/apis/meta/v1beta1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/rest"
)

type DynamicColumns struct {
	client *rest.RESTClient
}

type ColumnDefinition struct {
	metav1.TableColumnDefinition `json:",inline"`
	Field                        string `json:"field,omitempty"`
}

func NewDynamicColumns(config *rest.Config) (*DynamicColumns, error) {
	c, err := newClient(config)
	if err != nil {
		return nil, err
	}
	return &DynamicColumns{
		client: c,
	}, nil
}

func (d *DynamicColumns) SetColumns(ctx context.Context, schema *types.APISchema) error {
	if attributes.Columns(schema) != nil {
		return nil
	}

	gvr := attributes.GVR(schema)
	if gvr.Resource == "" {
		return nil
	}

	// Fault injection (test scaffolding, not product code): simulates a transient
	// Table-GET failure for a targeted resource, to reproduce the SetColumns-nil
	// conflation in which a nil column set is misread as a schema change and resets
	// the type's cache. Fires only when BOTH hold:
	//   * the marker file /tmp/steve-fault-injection exists (toggle at runtime:
	//     touch / rm), and
	//   * env STEVE_FAULT_INJECTION_RESOURCE equals this GVR's Resource (set at
	//     deploy time; empty means never fire — safety).
	// It takes the same path a real GET error takes (SetTable(false); return nil),
	// leaving Columns nil.
	if faultInjectionActive(gvr) {
		logrus.Warnf("fault injection: simulating SetColumns Table-GET failure for %s", gvr.String())
		attributes.SetTable(schema, false)
		return nil
	}

	r := d.client.Get()
	if gvr.Group == "" {
		r.Prefix("api")
	} else {
		r.Prefix("apis", gvr.Group)
	}
	r.Prefix(gvr.Version)
	r.Prefix(gvr.Resource)
	r.VersionedParams(&metav1.ListOptions{
		Limit: 1,
	}, metav1.ParameterCodec)

	obj, err := r.Do(ctx).Get()
	if err != nil {
		attributes.SetTable(schema, false)
		return nil
	}
	t, ok := obj.(*metav1.Table)
	if !ok {
		return nil
	}

	if len(t.ColumnDefinitions) > 0 {
		var cols []ColumnDefinition
		for i, colDef := range t.ColumnDefinitions {
			cols = append(cols, ColumnDefinition{
				TableColumnDefinition: colDef,
				Field:                 fmt.Sprintf("$.metadata.fields[%d]", i),
			})
		}
		attributes.SetColumns(schema, cols)
	}

	return nil
}

// faultInjectionMarker is the runtime toggle for the fault injection: its presence
// turns the injection on, its absence turns it off (touch/rm at runtime).
const faultInjectionMarker = "/tmp/steve-fault-injection"

// faultInjectionActive reports whether the fault injection should fire for this
// GVR. Gated by a runtime marker file plus a deploy-time env target, so it toggles
// without a rebuild or restart. See SetColumns.
func faultInjectionActive(gvr schema.GroupVersionResource) bool {
	target := os.Getenv("STEVE_FAULT_INJECTION_RESOURCE")
	if target == "" {
		return false
	}
	if gvr.Resource != target {
		return false
	}
	if _, err := os.Stat(faultInjectionMarker); err != nil {
		return false
	}
	return true
}

func newClient(config *rest.Config) (*rest.RESTClient, error) {
	scheme := runtime.NewScheme()
	if err := internalversion.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := metav1.AddMetaToScheme(scheme); err != nil {
		return nil, err
	}
	if err := metav1beta1.AddMetaToScheme(scheme); err != nil {
		return nil, err
	}

	config = rest.CopyConfig(config)
	config.RateLimiter = ratelimit.None
	config.UserAgent = rest.DefaultKubernetesUserAgent()
	config.AcceptContentTypes = "application/json;as=Table;v=v1;g=meta.k8s.io,application/json;as=Table;v=v1beta1;g=meta.k8s.io"
	config.GroupVersion = &schema.GroupVersion{}
	config.NegotiatedSerializer = serializer.NewCodecFactory(scheme)
	config.APIPath = "/"
	return rest.RESTClientFor(config)
}
