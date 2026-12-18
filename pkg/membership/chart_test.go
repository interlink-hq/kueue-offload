package membership

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	"github.com/interlink-hq/kueue-offload/api/v1alpha1"
)

// chartRenderEnv names a directory of helm template outputs, one release per
// file; make chart-test fills it from charts/kueue-offload/ci.
const chartRenderEnv = "CHART_RENDER_DIR"

// TestChartExecutorTemplates reads the executor and offboard templates of
// every OffloadConfig the chart renders, from the ConfigMaps of the same
// release, and renders them for a sample tenant as the controller does.
func TestChartExecutorTemplates(t *testing.T) {
	dir := os.Getenv(chartRenderEnv)
	if dir == "" {
		t.Skip(chartRenderEnv + " is unset: run make chart-test")
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatalf("no *.yaml in %s", dir)
	}
	checked := 0
	for _, f := range files {
		configs, objs := chartRelease(t, f)
		s := testScheme(t)
		mapper := testMapper(s)
		r := &Reconciler{Client: fake.NewClientBuilder().WithScheme(s).WithRESTMapper(mapper).WithObjects(objs...).Build(), Namespace: ownNS}
		for _, sc := range configs {
			st, err := resolveSite(sc)
			if err != nil {
				t.Errorf("%s: %v", filepath.Base(f), err)
				continue
			}
			queues := st.queueNames()
			data := TemplateData{
				Namespace:       "team-a",
				Site:            st.name,
				HPCUser:         "alice",
				Accounts:        []string{"proj42", "proj99"},
				Queues:          queues,
				QueuesOf:        map[string][]string{"proj42": queues, "proj99": {}},
				Image:           st.executorImage,
				ExecutorService: st.executorService,
				ExecutorPort:    st.executorPort,
			}
			if st.template != nil {
				checked++
				t.Run(filepath.Base(f)+"/"+sc.Name+"/"+st.template.Key, func(t *testing.T) {
					cm, err := r.readConfigMapData(context.Background(), *st.template)
					if err != nil {
						t.Fatal(err)
					}
					tmpl, err := ParseTemplate(cm, st.template.Key)
					if err != nil {
						t.Fatal(err)
					}
					rendered, err := renderObjects(tmpl, data)
					if err == nil {
						namespacedIfUnknown(mapper, rendered)
						err = r.prepareObjects(rendered, st, data.Namespace)
					}
					if err != nil {
						t.Fatal(err)
					}
					t.Logf("%d objects", len(rendered))
				})
			}
			if st.offboard != nil {
				checked++
				t.Run(filepath.Base(f)+"/"+sc.Name+"/"+st.offboard.Key, func(t *testing.T) {
					cm, err := r.readConfigMapData(context.Background(), *st.offboard)
					if err != nil {
						t.Fatal(err)
					}
					rendered, err := renderOffboard(cm, st.offboard.Key, data)
					if err == nil {
						namespacedIfUnknown(mapper, rendered)
						err = r.prepareObjects(rendered, st, data.Namespace)
					}
					if err != nil {
						t.Fatal(err)
					}
					t.Logf("%d objects", len(rendered))
				})
			}
		}
	}
	if checked == 0 {
		t.Fatalf("no OffloadConfig in %s names a template", dir)
	}
}

// namespacedIfUnknown maps the kinds of objs that the test scheme lacks, such
// as the kubeflow.org PodDefaults a site's parts may render, as namespaced:
// the cluster's discovery knows their scope, and a tenant part must be
// namespaced anyway.
func namespacedIfUnknown(m *meta.DefaultRESTMapper, objs []*unstructured.Unstructured) {
	for _, u := range objs {
		gvk := u.GroupVersionKind()
		if _, err := m.RESTMapping(gvk.GroupKind(), gvk.Version); meta.IsNoMatchError(err) {
			m.Add(gvk, meta.RESTScopeNamespace)
		}
	}
}

// chartRelease reads one helm template output: its OffloadConfigs, and its
// ConfigMaps for the client the templates are read through.
func chartRelease(t *testing.T, path string) ([]*v1alpha1.OffloadConfig, []client.Object) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var configs []*v1alpha1.OffloadConfig
	var objs []client.Object
	r := utilyaml.NewYAMLReader(bufio.NewReader(f))
	for i := 0; ; i++ {
		doc, err := r.Read()
		if errors.Is(err, io.EOF) {
			return configs, objs
		}
		if err != nil {
			t.Fatalf("%s: document %d: %v", path, i, err)
		}
		var head struct{ Kind string }
		if err := yaml.Unmarshal(doc, &head); err != nil {
			t.Fatalf("%s: document %d: %v", path, i, err)
		}
		var obj client.Object
		switch head.Kind {
		case "OffloadConfig":
			sc := &v1alpha1.OffloadConfig{}
			configs = append(configs, sc)
			obj = sc
		case "ConfigMap":
			cm := &corev1.ConfigMap{}
			objs = append(objs, cm)
			obj = cm
		default:
			continue
		}
		if err := yaml.UnmarshalStrict(doc, obj); err != nil {
			t.Fatalf("%s: document %d: %v", path, i, err)
		}
	}
}
