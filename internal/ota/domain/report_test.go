package domain

import "testing"

func TestReportGuardsAndReplay(t *testing.T) {
	install := Report{Status: "installing", InstallReady: true}
	success := Report{Status: "succeeded", RunningVersion: "2", SelfTestPassed: true}
	for _, tc := range []struct {
		phase        string
		expired      bool
		report       Report
		change, fail bool
	}{
		{"downloading", false, Report{Status: "installing"}, false, true},
		{"downloading", false, install, true, false},
		{"downloading", false, success, false, true},
		{"installing", false, install, false, false},
		{"installing", true, install, false, true},
		{"installing", true, success, false, true},
		{"installing", false, success, true, false},
		{"succeeded", true, success, false, false},
		{"installing", false, Report{Status: "succeeded", RunningVersion: "2"}, false, true},
	} {
		state := TargetState{Phase: tc.phase, Expired: tc.expired, Version: "2", Hardware: "A", RequiredHardware: "A"}
		if changed, err := state.Accept(tc.report); changed != tc.change || (err != nil) != tc.fail {
			t.Errorf("%+v: changed=%v err=%v", tc, changed, err)
		}
	}
}
