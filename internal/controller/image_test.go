package controller

import (
	"testing"

	commons "github.com/zncdatadev/operator-go/pkg/apis/commons/v1alpha1"

	"github.com/zncdatadev/hdfs-operator/internal/constants"
	"github.com/zncdatadev/hdfs-operator/internal/util/version"
)

func TestHadoopImages(t *testing.T) {
	original := version.BuildVersion
	t.Cleanup(func() { version.BuildVersion = original })
	const prefix = "quay.io/zncdatadev/hadoop:"
	for _, build := range []string{"0.0.0-dev", "0.5.0-dev", "0.5.0"} {
		version.BuildVersion = build
		cr := crWithNameNodes()
		for _, tc := range []struct {
			image *commons.ImageSpec
			want  string
		}{
			{nil, prefix + "3.4.1-kubedoop" + build},
			{&commons.ImageSpec{ProductVersion: "3.3.6"}, prefix + "3.3.6-kubedoop" + build},
			{&commons.ImageSpec{KubedoopVersion: "0.4.0"}, prefix + "3.4.1-kubedoop0.4.0"},
			{&commons.ImageSpec{Custom: "example.org/hadoop:fixed"}, "example.org/hadoop:fixed"},
		} {
			cr.Spec.Image = tc.image
			main, err := cr.GetSpec().Image.ResolveImage(constants.ProductName, constants.ImageDefaults())
			if err != nil {
				t.Fatal(err)
			}
			for _, got := range []string{main, formatNameNodeContainer(cr, "conf").Image, zkfcContainer(cr, "conf").Image} {
				if got != tc.want {
					t.Fatalf("build %s got %s want %s", build, got, tc.want)
				}
			}
		}
		cr.Spec.Image = &commons.ImageSpec{ProductVersion: "bad/tag"}
		if got := resolveImage(cr); got != prefix+"3.4.1-kubedoop"+build {
			t.Fatalf("fallback %s", got)
		}
	}
}
